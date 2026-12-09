import * as crypto from "node:crypto";
import type { RotatingLogger } from "./logger.ts";
import type { McpEventsClient, T3ThreadReader } from "./mcpClient.ts";
import { parseLatestStatus } from "./phaseFilter.ts";
import type { OutboundRelayEvent } from "./webhook.ts";

export const WORKFLOW_STATE_SYNCED_TYPE = "workflow.state_synced";

const QUIET_WORKFLOWS: ReadonlySet<string> = new Set(["save-queue"]);
const ACTIVE_WORKFLOW_STATUSES: ReadonlySet<string> = new Set(["running", "waiting", "paused"]);
const ACTIVE_STEP_STATUSES: ReadonlySet<string> = new Set([
  "running",
  "waiting",
  "working",
  "starting",
  "queued",
  "preparing",
]);
const RECENT_ENDED_WINDOW_MS = 2 * 60 * 60 * 1000;
const MAX_RECENT_ENDED = 5;

export interface T3WorkflowStep {
  readonly name: string;
  readonly kind?: string;
  readonly status: string;
  readonly detail?: string | null;
  readonly threadId?: string | null;
  readonly result?: unknown;
  readonly said?: string | null;
  readonly startedAt?: string | null;
  readonly endedAt?: string | null;
}

export interface T3WorkflowRun {
  readonly runId: string;
  readonly workflow: string;
  readonly title: string;
  readonly status: string;
  readonly detail?: string | null;
  readonly result?: unknown;
  readonly pauses?: number;
  readonly tags?: ReadonlyArray<string>;
  readonly subject?: { readonly url?: string | null } | null;
  readonly startedAt?: string | null;
  readonly updatedAt?: string | null;
  readonly endedAt?: string | null;
}

export interface T3WorkflowRead {
  readonly run: T3WorkflowRun;
  readonly steps: ReadonlyArray<T3WorkflowStep>;
}

export interface T3WorkflowReader {
  listRuns(signal?: AbortSignal): Promise<ReadonlyArray<T3WorkflowRun>>;
  readRun(runId: string, signal?: AbortSignal): Promise<T3WorkflowRead | null>;
}

function asRec(v: unknown): Record<string, unknown> {
  return v && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : {};
}

function str(rec: Record<string, unknown>, key: string): string | null {
  const v = rec[key];
  return typeof v === "string" && v.trim().length > 0 ? v.trim() : null;
}

function num(rec: Record<string, unknown>, key: string): number | null {
  const v = rec[key];
  return typeof v === "number" && Number.isFinite(v) ? v : null;
}

function parseWorkflowRun(raw: unknown): T3WorkflowRun | null {
  const rec = asRec(raw);
  const runId = str(rec, "runId");
  if (!runId) return null;
  const tags = Array.isArray(rec.tags)
    ? rec.tags.filter((t): t is string => typeof t === "string" && t.length > 0)
    : undefined;
  const subj = asRec(rec.subject);
  return {
    runId,
    workflow: str(rec, "workflow") ?? "workflow",
    title: str(rec, "title") ?? "",
    status: str(rec, "status") ?? "running",
    detail: str(rec, "detail"),
    result: rec.result ?? null,
    pauses: num(rec, "pauses") ?? 0,
    ...(tags ? { tags } : {}),
    subject: str(subj, "url") ? { url: str(subj, "url") } : null,
    startedAt: str(rec, "startedAt"),
    updatedAt: str(rec, "updatedAt"),
    endedAt: str(rec, "endedAt"),
  };
}

function parseWorkflowStep(raw: unknown): T3WorkflowStep | null {
  const rec = asRec(raw);
  const name = str(rec, "name");
  if (!name) return null;
  return {
    name,
    kind: str(rec, "kind") ?? undefined,
    status: str(rec, "status") ?? "unknown",
    detail: str(rec, "detail"),
    threadId: str(rec, "threadId"),
    result: rec.result ?? null,
    said: str(rec, "said"),
    startedAt: str(rec, "startedAt"),
    endedAt: str(rec, "endedAt"),
  };
}

/** Reads workflow runs and steps from the local T3 MCP server (`t3_workflow`). */
export class McpWorkflowReader implements T3WorkflowReader {
  constructor(
    private readonly client: Pick<McpEventsClient, "callTool">,
    private readonly timeoutMs = 2_500,
  ) {}

  async listRuns(signal?: AbortSignal): Promise<ReadonlyArray<T3WorkflowRun>> {
    const raw = await this.client.callTool(
      "t3_workflow",
      { action: "list" },
      { signal, timeoutMs: this.timeoutMs },
    );
    const rec = asRec(raw);
    const runs = Array.isArray(rec.runs) ? rec.runs : [];
    return runs.map(parseWorkflowRun).filter((r): r is T3WorkflowRun => r !== null);
  }

  async readRun(runId: string, signal?: AbortSignal): Promise<T3WorkflowRead | null> {
    const raw = await this.client.callTool(
      "t3_workflow",
      { action: "read", runId },
      { signal, timeoutMs: this.timeoutMs },
    );
    const rec = asRec(raw);
    const run = parseWorkflowRun(rec.run);
    if (!run) return null;
    const steps = Array.isArray(rec.steps)
      ? rec.steps.map(parseWorkflowStep).filter((s): s is T3WorkflowStep => s !== null)
      : [];
    return { run, steps };
  }
}

const GITHUB_PR_RE = /https:\/\/github\.com\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+\/pull\/(\d+)/;
const VERCEL_PREVIEW_RE = /https:\/\/[a-z0-9][a-z0-9-]*\.vercel\.app(?:\/[^\s)"'`<>]*)?/i;
const SHA_RE = /^[0-9a-f]{7,40}$/i;
const REPO_TAG_RE = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;

function firstLine(text: string | null | undefined, max = 240): string | undefined {
  if (!text) return undefined;
  const line = text
    .split(/\r?\n/)
    .map((l) => l.trim())
    .find((l) => l.length > 0);
  if (!line) return undefined;
  return line.length > max ? `${line.slice(0, max - 1)}…` : line;
}

function stepResultSummary(result: unknown): string | undefined {
  if (!result) return undefined;
  if (typeof result === "string") {
    const trimmed = result.trim();
    if (trimmed.startsWith("{")) {
      try {
        const parsed = JSON.parse(trimmed) as Record<string, unknown>;
        const summary = str(parsed, "summary") ?? str(parsed, "message") ?? str(parsed, "verdict");
        if (summary) return firstLine(summary);
      } catch {
        // fall through to plain text
      }
    }
    return firstLine(trimmed);
  }
  const rec = asRec(result);
  return firstLine(str(rec, "summary") ?? str(rec, "message") ?? str(rec, "verdict"));
}

function extractWorkflowFields(
  read: T3WorkflowRead,
  matchedThreadId?: string | null,
): Record<string, unknown> {
  const { run, steps } = read;
  const resRec = asRec(run.result);
  const out: Record<string, unknown> = {
    workflowRunId: run.runId,
    workflow: run.workflow,
    workflowStatus: run.status,
  };
  if (run.title) out.title = run.title;
  if (run.startedAt) out.startedAt = run.startedAt;

  // Repo from run.result.repo or owner/repo tag.
  const repo = str(resRec, "repo") ?? run.tags?.find((t) => REPO_TAG_RE.test(t)) ?? null;
  if (repo) out.repo = repo;

  // Outcome from run.result.outcome (preserves "merged").
  const resultOutcome = str(resRec, "outcome");
  if (resultOutcome) out.outcome = resultOutcome;

  // Compact steps snapshot (names + statuses + timestamps only).
  if (steps.length > 0) {
    out.steps = steps.map((s) => ({
      name: s.name,
      status: s.status,
      ...(s.kind ? { kind: s.kind } : {}),
      ...(s.startedAt ? { startedAt: s.startedAt } : {}),
      ...(s.endedAt ? { endedAt: s.endedAt } : {}),
    }));
  }

  // Pick the step this event corresponds to: exact threadId match, else active step, else detail/latest.
  const matchedStep = matchedThreadId ? steps.find((s) => s.threadId === matchedThreadId) : undefined;
  const activeStep = [...steps].reverse().find((s) => ACTIVE_STEP_STATUSES.has(s.status.toLowerCase()));
  const latestStep = steps.length > 0 ? steps[steps.length - 1] : undefined;
  const focusStep = matchedStep ?? activeStep ?? latestStep;

  if (focusStep) {
    out.step = focusStep.name;
    const summary = firstLine(focusStep.said) ?? firstLine(focusStep.detail) ?? stepResultSummary(focusStep.result);
    if (summary) out.summary = summary;
  } else if (run.detail) {
    // e.g. "agent plan-v1"
    const m = /^agent\s+([A-Za-z0-9_.-]+)$/i.exec(run.detail);
    if (m) out.step = m[1];
  }

  if (run.status === "paused" && run.detail) {
    out.reason = firstLine(run.detail, 400);
  }

  // Links & SHAs from run.result, run.subject, and step outputs.
  let prUrl = str(resRec, "prUrl") ?? (run.subject?.url && GITHUB_PR_RE.test(run.subject.url) ? run.subject.url : null);
  let prNumber: number | null = num(resRec, "prNumber");
  let previewUrl = str(resRec, "previewUrl");
  let headSha = str(resRec, "headSha");
  let mergeSha = str(resRec, "mergeSha");

  // Scan steps newest-first to pick up PR/preview/SHA during in-flight runs (before run.result exists).
  for (let i = steps.length - 1; i >= 0; i--) {
    const s = steps[i]!;
    const sRec = asRec(s.result);
    if (!prUrl) prUrl = str(sRec, "prUrl");
    if (prNumber === null) prNumber = num(sRec, "prNumber");
    if (!previewUrl) previewUrl = str(sRec, "previewUrl");
    if (!headSha) headSha = str(sRec, "headSha");
    if (!mergeSha) mergeSha = str(sRec, "mergeSha");

    const blobs = [
      s.detail,
      s.said,
      typeof s.result === "string" ? s.result : s.result ? JSON.stringify(s.result) : null,
    ].filter((x): x is string => typeof x === "string" && x.length > 0);
    for (const blob of blobs) {
      if (!prUrl) {
        const m = GITHUB_PR_RE.exec(blob);
        if (m) {
          prUrl = m[0];
          if (prNumber === null) prNumber = Number(m[1]);
        }
      }
      if (!previewUrl) {
        const m = VERCEL_PREVIEW_RE.exec(blob);
        if (m) previewUrl = m[0];
      }
    }
  }

  if (prUrl) out.prUrl = prUrl;
  if (prNumber !== null) out.prNumber = prNumber;
  if (previewUrl) out.previewUrl = previewUrl;
  if (headSha && SHA_RE.test(headSha)) out.headSha = headSha;
  if (mergeSha && SHA_RE.test(mergeSha)) out.mergeSha = mergeSha;

  return out;
}

export interface EventEnricherOptions {
  readonly workflowReader?: T3WorkflowReader;
  readonly threadReader?: T3ThreadReader;
  readonly logger: RotatingLogger;
  readonly machineName: string;
  readonly now?: () => number;
}

/**
 * Enriches events for observability targets (`enrich: true` in routes.json, such as t3-board)
 * with live workflow/thread metadata from local T3 MCP, and polls active workflows for step
 * transitions so dashboards stay in sync even while long steps are running.
 * Never used for claude-routine targets (which remain strictly IDs-only).
 */
export class EventEnricher {
  private readonly workflowReader: T3WorkflowReader | undefined;
  private readonly threadReader: T3ThreadReader | undefined;
  private readonly logger: RotatingLogger;
  private readonly machineName: string;
  private readonly now: () => number;
  /** runId -> last emitted state signature. */
  private readonly lastSyncedSig = new Map<string, string>();

  constructor(options: EventEnricherOptions) {
    this.workflowReader = options.workflowReader;
    this.threadReader = options.threadReader;
    this.logger = options.logger;
    this.machineName = options.machineName;
    this.now = options.now ?? Date.now;
  }

  async enrich(event: OutboundRelayEvent, signal?: AbortSignal): Promise<OutboundRelayEvent> {
    if (event.type.startsWith("relay.")) return event;
    const data = asRec(event.data);
    const workflowRunId = str(data, "workflowRunId");
    const threadId = str(data, "threadId");

    if (workflowRunId && this.workflowReader) {
      try {
        const read = await this.workflowReader.readRun(workflowRunId, signal);
        if (read) {
          const extra = extractWorkflowFields(read, threadId);
          // Preserve explicit event fields where present, but let enriched outcome "merged" win over generic "completed".
          const merged: Record<string, unknown> = { ...data, ...extra };
          if (event.type === "thread.run_settled" && str(data, "outcome")) {
            merged.outcome = str(data, "outcome");
          }
          this.recordSignature(read, extra);
          return { ...event, data: merged };
        }
      } catch (err) {
        this.logger.warn("enricher could not read workflow; forwarding raw event", {
          eventId: event.eventId,
          workflowRunId,
          error: err instanceof Error ? err.message : String(err),
        });
      }
      return event;
    }

    if (threadId && !workflowRunId && this.threadReader) {
      try {
        const read = await this.threadReader.readThread(threadId, signal);
        const status = parseLatestStatus(read.agentMessages);
        const extra: Record<string, unknown> = {};
        if (read.thread.title) extra.title = read.thread.title;
        if (status?.phase) extra.phase = status.phase;
        if (status?.prNumber !== undefined) extra.prNumber = status.prNumber;
        if (status?.headSha) extra.headSha = status.headSha;
        if (Object.keys(extra).length > 0) {
          return { ...event, data: { ...data, ...extra } };
        }
      } catch (err) {
        this.logger.warn("enricher could not read thread; forwarding raw event", {
          eventId: event.eventId,
          threadId,
          error: err instanceof Error ? err.message : String(err),
        });
      }
    }

    return event;
  }

  private stateSignature(read: T3WorkflowRead, fields: Record<string, unknown>): string {
    return JSON.stringify({
      status: read.run.status,
      title: read.run.title,
      detail: read.run.detail ?? null,
      outcome: fields.outcome ?? null,
      prUrl: fields.prUrl ?? null,
      previewUrl: fields.previewUrl ?? null,
      headSha: fields.headSha ?? null,
      mergeSha: fields.mergeSha ?? null,
      steps: read.steps.map((s) => `${s.name}:${s.status}`),
    });
  }

  private recordSignature(read: T3WorkflowRead, fields: Record<string, unknown>): void {
    this.lastSyncedSig.set(read.run.runId, this.stateSignature(read, fields));
  }

  /**
   * Checks active (and recently ended) workflow runs in T3 Code and returns deterministic
   * `workflow.state_synced` events for any run whose state changed since last sync.
   */
  async pollWorkflowChanges(
    resolveProjectId: (runId: string) => string | null,
    signal?: AbortSignal,
  ): Promise<OutboundRelayEvent[]> {
    if (!this.workflowReader) return [];
    let runs: ReadonlyArray<T3WorkflowRun>;
    try {
      runs = await this.workflowReader.listRuns(signal);
    } catch (err) {
      this.logger.warn("workflow sync could not list runs; skipping", {
        error: err instanceof Error ? err.message : String(err),
      });
      return [];
    }

    const nowMs = this.now();
    const candidates: T3WorkflowRun[] = [];
    let recentEndedCount = 0;

    for (const run of runs) {
      if (QUIET_WORKFLOWS.has(run.workflow) && run.status === "completed") continue;
      if (ACTIVE_WORKFLOW_STATUSES.has(run.status)) {
        candidates.push(run);
        continue;
      }
      const endedMs = run.endedAt ? Date.parse(run.endedAt) : run.updatedAt ? Date.parse(run.updatedAt) : Number.NaN;
      if (
        recentEndedCount < MAX_RECENT_ENDED &&
        Number.isFinite(endedMs) &&
        nowMs - endedMs <= RECENT_ENDED_WINDOW_MS
      ) {
        candidates.push(run);
        recentEndedCount += 1;
      }
    }

    const out: OutboundRelayEvent[] = [];
    for (const candidate of candidates) {
      if (signal?.aborted) break;
      let read: T3WorkflowRead | null;
      try {
        read = await this.workflowReader.readRun(candidate.runId, signal);
      } catch (err) {
        this.logger.warn("workflow sync could not read run; skipping", {
          runId: candidate.runId,
          error: err instanceof Error ? err.message : String(err),
        });
        continue;
      }
      if (!read) continue;
      const fields = extractWorkflowFields(read);
      const sig = this.stateSignature(read, fields);
      if (this.lastSyncedSig.get(candidate.runId) === sig) continue;
      this.lastSyncedSig.set(candidate.runId, sig);

      const projectId = resolveProjectId(candidate.runId);
      if (projectId) fields.projectId = projectId;

      const digest = crypto
        .createHash("sha256")
        .update(`${candidate.runId}|${sig}`)
        .digest("hex")
        .slice(0, 24);
      out.push({
        source: "t3-relay",
        machine: this.machineName,
        eventId: `sync_${digest}`,
        type: WORKFLOW_STATE_SYNCED_TYPE,
        timestamp: read.run.updatedAt ?? new Date(nowMs).toISOString(),
        data: fields,
      });
    }

    return out;
  }
}
