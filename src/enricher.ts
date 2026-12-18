import * as crypto from "node:crypto";
import type { RotatingLogger } from "./logger.ts";
import type { McpEventsClient, T3ThreadReader } from "./mcpClient.ts";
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
const ENV_CACHE_TTL_MS = 60_000;
const ENV_MISS_COOLDOWN_MS = 3_000;

export type RuntimeLocationKind = "local" | "cloud" | "remote";

export interface T3EnvironmentInfo {
  readonly localId: string | null;
  readonly localLabel: string;
  readonly links: ReadonlyMap<string, string>;
}

export interface T3WorkflowStep {
  readonly name: string;
  readonly kind?: string;
  readonly status: string;
  readonly detail?: string | null;
  readonly threadId?: string | null;
  readonly environmentId?: string | null;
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
  readEnvironments?(signal?: AbortSignal): Promise<T3EnvironmentInfo | null>;
  detectBoatActivity?(threadId: string, signal?: AbortSignal, environmentId?: string): Promise<string | boolean>;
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

function friendlyLocalMachine(platformMachine: string | null, label: string | null, fallback: string): string {
  const m = (platformMachine ?? fallback).toLowerCase();
  if (m === "mac-mini" || m.includes("mac mini")) return "Mac mini";
  if (m === "mac-studio" || m.includes("mac studio")) return "Mac Studio";
  if (m === "macbook-pro" || m.includes("macbook")) return "MacBook";
  if (label && label.length <= 28) return label;
  return platformMachine ?? fallback;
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
    environmentId: str(rec, "environmentId"),
    result: rec.result ?? null,
    said: str(rec, "said"),
    startedAt: str(rec, "startedAt"),
    endedAt: str(rec, "endedAt"),
  };
}

/** Reads workflow runs, steps, and environment labels from the local T3 MCP server. */
export class McpWorkflowReader implements T3WorkflowReader {
  constructor(
    private readonly client: Pick<McpEventsClient, "callTool">,
    private readonly timeoutMs = 2_500,
    private readonly machineName = "local",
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

  async readEnvironments(signal?: AbortSignal): Promise<T3EnvironmentInfo | null> {
    const [envRaw, linksRaw] = await Promise.all([
      this.client.callTool("t3_environment_read", {}, { signal, timeoutMs: this.timeoutMs }).catch(() => null),
      this.client.callTool("t3_environment_links", {}, { signal, timeoutMs: this.timeoutMs }).catch(() => null),
    ]);
    const envRec = asRec(envRaw);
    const plat = asRec(envRec.platform);
    const linksRec = asRec(linksRaw);
    const links = new Map<string, string>();
    if (Array.isArray(linksRec.links)) {
      for (const item of linksRec.links) {
        const r = asRec(item);
        const id = str(r, "environmentId");
        const label = str(r, "label");
        if (id && label) links.set(id, label);
      }
    }
    return {
      localId: str(envRec, "environmentId") ?? str(linksRec, "environmentId"),
      localLabel: friendlyLocalMachine(str(plat, "machine"), str(envRec, "label"), this.machineName),
      links,
    };
  }

  /** Checks recent thread activity for Boat Sandbox tool calls (e.g. `Boat Sandbox Exec` / `bx_*`). */
  async detectBoatActivity(threadId: string, signal?: AbortSignal, environmentId?: string): Promise<string | boolean> {
    try {
      const raw = await this.client.callTool(
        "t3_thread_read",
        { threadId, ...(environmentId ? { environmentId } : {}), view: "activity", limit: 20, maxCharsPerItem: 2_000 },
        { signal, timeoutMs: this.timeoutMs },
      );
      const items = Array.isArray(asRec(raw).items) ? (asRec(raw).items as unknown[]) : [];
      let sawBoatTool = false;
      for (const item of items) {
        const rec = asRec(item);
        const title = str(rec, "title") ?? "";
        const text = str(rec, "text") ?? "";
        const m = BOAT_SANDBOX_RE.exec(title) ?? BOAT_SANDBOX_RE.exec(text);
        if (m) return m[1]!;
        if (/boat\s*sandbox|t3boat/i.test(title)) sawBoatTool = true;
      }
      return sawBoatTool;
    } catch {
      return false;
    }
  }
}

const GITHUB_PR_RE = /https:\/\/github\.com\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+\/pull\/(\d+)/;
const GITHUB_COMPARE_RE = /^https:\/\/github\.com\/[A-Za-z0-9-]+\/(?!\.{1,2}\/)[\w.-]+\/compare\/([\w.%+:/-]+)(?:\?[\w.+&=-]+)?$/;
const VERCEL_PREVIEW_RE = /https:\/\/[a-z0-9][a-z0-9-]*\.vercel\.app(?:\/[^\s)"'`<>]*)?/i;
const SHA_RE = /^[0-9a-f]{7,40}$/i;
const REPO_TAG_RE = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;
const BOAT_SANDBOX_RE = /\b(bx_[a-z0-9]{4,24})\b/i;
const BOAT_HINT_RE = /\bboat(?:\.dev|\s+vm|\s+sandbox)\b/i;
const BOAT_LABEL_RE = /^(?:box-|boat|bx_)/i;

function resultRecord(result: unknown): Record<string, unknown> {
  if (typeof result === "string" && result.trimStart().startsWith("{")) {
    try {
      return asRec(JSON.parse(result));
    } catch {
      // Plain text that starts with a brace.
    }
  }
  return asRec(result);
}

function publishedCommit(result: Record<string, unknown>): string | undefined {
  for (const key of ["publishedSha", "publishedLabSha"]) {
    const sha = str(result, key);
    if (sha && SHA_RE.test(sha)) return sha;
  }
  return undefined;
}

function githubCompareUrl(value: string | null): string | undefined {
  if (!value) return undefined;
  const match = GITHUB_COMPARE_RE.exec(value);
  if (!match) return undefined;
  try {
    // Validate decoded refs too, so encoded traversal cannot escape /compare/.
    const refs = decodeURIComponent(match[1]!).split(/\.{2,3}/);
    if (refs.length > 2) return undefined;
    for (const ref of refs) {
      if (ref.endsWith(".") || !/^(?:[\w-]+:)?[\w.+/-]+$/.test(ref)) return undefined;
      if (ref.split("/").some((part) => !part || part.startsWith("."))) return undefined;
    }
    return value;
  } catch {
    return undefined;
  }
}

function compareUrlFromText(text: string): string | undefined {
  for (const match of text.matchAll(/(?:^|[\s(<"'\x60\[])(https:\/\/github\.com\/[^\s)"'\x60<>\]]+)/g)) {
    const url = githubCompareUrl(match[1]!.replace(/[.,;!]$/, ""));
    if (url) return url;
  }
  return undefined;
}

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
  const rec = resultRecord(result);
  const summary = str(rec, "summary") ?? str(rec, "message") ?? str(rec, "verdict");
  return firstLine(summary ?? (typeof result === "string" ? result : null));
}

function extractSandboxId(step: T3WorkflowStep, threadText?: string): string | undefined {
  const sRec = asRec(step.result);
  if (Array.isArray(sRec.sandboxIds)) {
    const first = sRec.sandboxIds.find((x): x is string => typeof x === "string" && x.trim().length > 0);
    if (first) return first.trim();
  }
  const direct = str(sRec, "sandboxId");
  if (direct) return direct;
  for (const blob of [step.detail, step.said, threadText]) {
    if (!blob) continue;
    const m = BOAT_SANDBOX_RE.exec(blob);
    if (m) return m[1];
  }
  return undefined;
}

interface StepRuntimeMeta {
  readonly model?: string;
  readonly provider?: string;
  readonly where: string;
  readonly whereKind: RuntimeLocationKind;
  readonly sandboxId?: string;
}

function remoteEnvironmentId(step: T3WorkflowStep, info: T3EnvironmentInfo | null): string | undefined {
  const id = step.environmentId?.trim();
  return id && id !== info?.localId ? id : undefined;
}

function resolveStepWhere(
  step: T3WorkflowStep,
  envInfo: T3EnvironmentInfo | null,
  fallbackLocal: string,
  threadText?: string,
): { where: string; whereKind: RuntimeLocationKind; sandboxId?: string } {
  const sandboxId = extractSandboxId(step, threadText);
  const remoteId = remoteEnvironmentId(step, envInfo);
  const remoteLabel = remoteId && envInfo?.links.get(remoteId);
  if (remoteLabel) {
    if (!BOAT_LABEL_RE.test(remoteLabel)) return { where: remoteLabel, whereKind: "remote" };
    return { where: "boat.dev", whereKind: "cloud", sandboxId: sandboxId ?? remoteLabel };
  }
  if (sandboxId) {
    return { where: "boat.dev", whereKind: "cloud", sandboxId };
  }
  const sRec = asRec(step.result);
  if (Array.isArray(sRec.checksRun) && sRec.checksRun.some((c) => typeof c === "string" && /boat\s*vm/i.test(c))) {
    return { where: "boat.dev", whereKind: "cloud" };
  }
  if (threadText && BOAT_HINT_RE.test(threadText)) {
    return { where: "boat.dev", whereKind: "cloud" };
  }
  if (remoteId) {
    if (
      BOAT_LABEL_RE.test(remoteId) || BOAT_LABEL_RE.test(step.name) ||
      [step.detail, step.said].some((text) => text && BOAT_HINT_RE.test(text))
    ) {
      return { where: "boat.dev", whereKind: "cloud" };
    }
    return { where: "remote", whereKind: "remote" };
  }
  return { where: envInfo?.localLabel ?? fallbackLocal, whereKind: "local" };
}

// Only transmit counts and a verdict. Worker notes, evidence and the original goal stay local.
function swarmProgress({ run, steps }: T3WorkflowRead): Record<string, unknown> {
  if (run.workflow !== "run-swarm") return {};
  const result = resultRecord(run.result);
  const marker = steps.map((s) => /^snapshot\/stage-(\d+)-of-(\d+)\/goals-(\d+)$/.exec(s.name))
    .filter((m) => m !== null).sort((a, b) => Number(b[1]) - Number(a[1]))[0];
  if (!marker && !("stagesCompleted" in result)) return {};
  const rows = Array.isArray(result.criteriaResults) ? result.criteriaResults.map(asRec) : [];
  const total = Number(marker?.[3] ?? rows.length);
  const stage = Number(marker?.[1] ?? result.stagesCompleted);
  const stages = Number(marker?.[2] ?? result.stagesCompleted);
  const passed = rows.filter((r) => r.status === "pass" && str(r, "id") && str(r, "action") && str(r, "observed") && str(r, "evidence"));
  const progress = { goalStage: stage, goalStages: stages, criteriaTotal: total, criteriaPassed: passed.length };
  if (run.status !== "completed") return progress;
  const verified = result.outcome === "landed" && result.qaPassed === true &&
    typeof result.publishedSha === "string" && /^[a-f0-9]{40}$/.test(result.publishedSha) &&
    result.qaSha === result.publishedSha && result.candidateSha === result.publishedSha &&
    total > 0 && rows.length === total && passed.length === total && new Set(rows.map((r) => r.id)).size === total &&
    stage === stages && result.stagesCompleted === stages &&
    [result.bouncedSlices, result.deferredWork, result.uncoveredCriteria].every(
      (a) => a === undefined || (Array.isArray(a) && a.length === 0),
    );
  return { ...progress, goalVerified: verified };
}

// Mission workers and operator workflows never produce separate cards or routine wakes.
export const MISSION_INTERNALS: ReadonlySet<string> = new Set(["mission-wave", "mission-control", "mission-reconcile"]);

const MISSION_PHASES = new Set([
  "deciding", "running", "paused", "stopping", "final-qa", "blocked", "incomplete", "complete", "cancelled", "cleanup-pending",
]);
const MISSION_MARKER = /^mission\/(\d+)\/([a-z][a-z0-9-]{0,39})\/(\d+)\/(\d+)\/(\d+)\/(\d+)\/([a-f0-9]{40}|none)\/(\d+)$/;

// Build from scratch. In particular, run titles, results, instructions and raw step names
// can contain the brief or operator steering and must never leave the host.
function missionFields({ run, steps }: T3WorkflowRead, hasRoute?: (id: string) => boolean): Record<string, unknown> {
  const projectId = run.tags?.find((t) => /^project:[\w.:-]{1,200}$/.test(t))?.slice(8);
  const repo = run.tags?.find((t) => REPO_TAG_RE.test(t));
  const missionId = run.tags?.find((t) => /^mission:[a-z][a-z0-9-]{0,39}$/.test(t))?.slice(8);
  const outcome = str(resultRecord(run.result), "outcome");
  const out: Record<string, unknown> = {
    workflow: "run-mission", workflowRunId: run.runId, workflowStatus: run.status,
    ...(repo && { repo }), ...(missionId && { missionId }), ...(run.startedAt && { startedAt: run.startedAt }),
  };
  if (projectId && hasRoute?.(projectId)) out.projectId = projectId;
  if (outcome && ["complete", "blocked", "incomplete", "cancelled"].includes(outcome)) out.outcome = outcome;
  let latest = -1;
  for (const step of steps) {
    if (step.status !== "completed" && step.status !== "succeeded") continue;
    const m = MISSION_MARKER.exec(step.name);
    if (!m || !MISSION_PHASES.has(m[2]!)) continue;
    const missionRevision = Number(m[1]), missionWave = Number(m[3]), missionMaxWaves = Number(m[4]);
    const vmCreatesLeft = Number(m[5]), vmMinutesLeft = Number(m[6]), steeringRevision = Number(m[8]);
    if (![missionRevision, missionWave, missionMaxWaves, vmCreatesLeft, vmMinutesLeft, steeringRevision].every(Number.isSafeInteger)
      || missionMaxWaves < 1 || missionWave > missionMaxWaves || missionRevision <= latest) continue;
    latest = missionRevision;
    Object.assign(out, { missionRevision, missionPhase: m[2], missionWave, missionMaxWaves, vmCreatesLeft, vmMinutesLeft, steeringRevision });
    if (m[7] !== "none") out.missionSha = m[7];
    else delete out.missionSha;
  }
  return out;
}

function extractWorkflowFields(
  read: T3WorkflowRead,
  stepMetas: ReadonlyMap<string, StepRuntimeMeta>,
  envInfo: T3EnvironmentInfo | null,
  fallbackLocal: string,
  matchedThreadId?: string | null,
): Record<string, unknown> {
  const { run, steps } = read;
  const resRec = resultRecord(run.result);
  const out: Record<string, unknown> = {
    workflowRunId: run.runId,
    workflow: run.workflow,
    workflowStatus: run.status,
    ...swarmProgress(read),
  };
  if (run.title) out.title = run.title;
  if (run.startedAt) out.startedAt = run.startedAt;

  // Repo from run.result.repo or owner/repo tag.
  const repo = str(resRec, "repo") ?? run.tags?.find((t) => REPO_TAG_RE.test(t)) ?? null;
  if (repo) out.repo = repo;

  // Outcome from run.result.outcome (preserves "merged").
  const resultOutcome = str(resRec, "outcome");
  if (resultOutcome) out.outcome = resultOutcome;

  // Compact steps snapshot including model + where (local Mac mini / boat.dev cloud VM / remote).
  if (steps.length > 0) {
    out.steps = steps.map((s) => {
      const meta: StepRuntimeMeta = stepMetas.get(s.name) ?? resolveStepWhere(s, envInfo, fallbackLocal);
      return {
        name: s.name,
        status: s.status,
        ...(s.kind ? { kind: s.kind } : {}),
        ...(meta.model ? { model: meta.model } : {}),
        ...(meta.provider ? { provider: meta.provider } : {}),
        ...(s.kind === "agent" || meta.whereKind !== "local" ? { where: meta.where, whereKind: meta.whereKind } : {}),
        ...(meta.sandboxId ? { sandboxId: meta.sandboxId } : {}),
        ...(s.startedAt ? { startedAt: s.startedAt } : {}),
        ...(s.endedAt ? { endedAt: s.endedAt } : {}),
      };
    });
  }

  // Pick the step this event corresponds to: exact threadId match, else active step, else latest agent/stage step.
  const matchedStep = matchedThreadId ? steps.find((s) => s.threadId === matchedThreadId) : undefined;
  const activeStep = [...steps].reverse().find((s) => ACTIVE_STEP_STATUSES.has(s.status.toLowerCase()));
  const latestStep = steps.length > 0 ? steps[steps.length - 1] : undefined;
  const latestAgentStep = [...steps].reverse().find((s) => s.kind === "agent" || stepMetas.get(s.name)?.model);
  const focusStep = matchedStep ?? activeStep ?? latestStep;

  if (focusStep) {
    out.step = focusStep.name;
    const summary = firstLine(focusStep.said) ?? firstLine(focusStep.detail) ?? stepResultSummary(focusStep.result);
    if (summary) out.summary = summary;
  } else if (run.detail) {
    const m = /^agent\s+([A-Za-z0-9_.-]+)$/i.exec(run.detail);
    if (m) out.step = m[1];
  }

  // Current/latest model & runtime location for card-level visibility.
  const metaStep = (focusStep && stepMetas.get(focusStep.name)?.model ? focusStep : undefined) ?? latestAgentStep ?? focusStep;
  const focusMeta = metaStep ? stepMetas.get(metaStep.name) : undefined;
  if (focusMeta?.model) out.model = focusMeta.model;
  if (focusMeta?.provider) out.provider = focusMeta.provider;

  // Prefer active step's runtime; if a cloud VM was used in the active/focus step, surface boat.dev.
  const whereStep = activeStep ?? matchedStep ?? latestAgentStep ?? focusStep;
  const whereMeta = whereStep ? stepMetas.get(whereStep.name) ?? resolveStepWhere(whereStep, envInfo, fallbackLocal) : null;
  if (whereMeta) {
    out.where = whereMeta.where;
    out.whereKind = whereMeta.whereKind;
    if (whereMeta.sandboxId) out.sandboxId = whereMeta.sandboxId;
  } else {
    out.where = envInfo?.localLabel ?? fallbackLocal;
    out.whereKind = "local";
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
  const runOutput = resultRecord(run.result);
  let publishedSha = publishedCommit(runOutput);
  let compareUrl = githubCompareUrl(str(runOutput, "compareUrl"));
  let textCompareUrl: string | undefined;

  for (let i = steps.length - 1; i >= 0; i--) {
    const s = steps[i]!;
    const sRec = asRec(s.result);
    if (!prUrl) prUrl = str(sRec, "prUrl");
    if (prNumber === null) prNumber = num(sRec, "prNumber");
    if (!previewUrl) previewUrl = str(sRec, "previewUrl");
    if (!headSha) headSha = str(sRec, "headSha");
    if (!mergeSha) mergeSha = str(sRec, "mergeSha");
    const stepOutput = resultRecord(s.result);
    publishedSha ??= publishedCommit(stepOutput);
    compareUrl ??= githubCompareUrl(str(stepOutput, "compareUrl"));

    // Exclude structured URLs so text scanning can't salvage a substring of a rejected value.
    const resultText = "compareUrl" in stepOutput
      ? JSON.stringify(stepOutput, (key, value) => key === "compareUrl" ? undefined : value)
      : typeof s.result === "string" ? s.result : JSON.stringify(s.result);
    for (const blob of [s.detail, s.said, resultText]) {
      if (!blob) continue;
      if (!compareUrl) textCompareUrl ??= compareUrlFromText(blob);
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
  if (publishedSha) out.publishedSha = publishedSha;
  compareUrl ??= textCompareUrl;
  if (compareUrl) out.compareUrl = compareUrl;

  return out;
}

export interface EventEnricherOptions {
  readonly workflowReader?: T3WorkflowReader;
  readonly threadReader?: T3ThreadReader;
  readonly logger: RotatingLogger;
  readonly machineName: string;
  readonly hasProjectRoute?: (id: string) => boolean;
  readonly now?: () => number;
}

interface CachedThreadMeta {
  readonly model?: string;
  readonly provider?: string;
  readonly sandboxId?: string;
  readonly mentionsBoat?: boolean;
  readonly settled: boolean;
}

/**
 * Enriches events for observability targets (`enrich: true` in routes.json, such as t3-board)
 * with live workflow/thread metadata (models, local vs cloud VM location, steps) from local
 * T3 MCP, and polls active workflows for step transitions.
 * Routine targets receive IDs only, including when a Mission is resolved through its run tags.
 */
export class EventEnricher {
  private readonly workflowReader: T3WorkflowReader | undefined;
  private readonly threadReader: T3ThreadReader | undefined;
  private readonly logger: RotatingLogger;
  private readonly machineName: string;
  private readonly hasProjectRoute?: (id: string) => boolean;
  private readonly now: () => number;
  /** runId -> last emitted state signature. */
  private readonly lastSyncedSig = new Map<string, string>();
  /** Environment and thread ID -> cached model and Boat sandbox hint. */
  private readonly threadMetaCache = new Map<string, CachedThreadMeta>();
  private envCache: { fetchedAt: number; info: T3EnvironmentInfo | null } | null = null;
  private envRefresh?: Promise<T3EnvironmentInfo | null>;
  private lastEnvMissRefresh = -Infinity;

  constructor(options: EventEnricherOptions) {
    this.workflowReader = options.workflowReader;
    this.threadReader = options.threadReader;
    this.logger = options.logger;
    this.machineName = options.machineName;
    this.hasProjectRoute = options.hasProjectRoute;
    this.now = options.now ?? Date.now;
  }

  private fallbackLocalLabel(): string {
    return friendlyLocalMachine(this.machineName, null, this.machineName);
  }

  private async getEnvironments(
    signal?: AbortSignal,
    steps: readonly T3WorkflowStep[] = [],
  ): Promise<T3EnvironmentInfo | null> {
    if (!this.workflowReader?.readEnvironments) return null;
    if (this.envRefresh) return this.envRefresh;
    const nowMs = this.now();
    const cached = this.envCache;
    const hasMiss = (info: T3EnvironmentInfo | null) => steps.some((step) => {
      const id = remoteEnvironmentId(step, info);
      return id && !info?.links.has(id);
    });
    if (cached && nowMs - cached.fetchedAt < ENV_CACHE_TTL_MS) {
      if (nowMs - this.lastEnvMissRefresh < ENV_MISS_COOLDOWN_MS || !hasMiss(cached.info)) return cached.info;
      this.lastEnvMissRefresh = nowMs;
    }
    // Share a single refresh across simultaneous events and the workflow poller.
    this.envRefresh = this.workflowReader.readEnvironments(signal)
      .then((info) => info ?? cached?.info ?? null)
      .catch(() => cached?.info ?? null);
    try {
      const info = await this.envRefresh;
      this.envCache = { fetchedAt: nowMs, info };
      if (hasMiss(info)) this.lastEnvMissRefresh = nowMs;
      return info;
    } finally {
      this.envRefresh = undefined;
    }
  }

  private async resolveStepMetas(
    steps: ReadonlyArray<T3WorkflowStep>,
    envInfo: T3EnvironmentInfo | null,
    signal?: AbortSignal,
  ): Promise<Map<string, StepRuntimeMeta>> {
    const out = new Map<string, StepRuntimeMeta>();
    const fallbackLocal = this.fallbackLocalLabel();

    await Promise.all(
      steps.map(async (step) => {
        let model: string | undefined;
        let provider: string | undefined;
        let threadHint: string | undefined;

        if (step.threadId && this.threadReader) {
          const isRunning = ACTIVE_STEP_STATUSES.has(step.status.toLowerCase());
          const environmentId = remoteEnvironmentId(step, envInfo);
          const cacheKey = JSON.stringify([environmentId, step.threadId]);
          const cached = this.threadMetaCache.get(cacheKey);
          model = cached?.model;
          provider = cached?.provider;
          threadHint = cached?.sandboxId ?? (cached?.mentionsBoat ? "boat.dev" : undefined);
          if (!cached || !model || !provider || (isRunning && !cached.settled)) {
            try {
              const th = await this.threadReader.readThread(step.threadId, signal, environmentId);
              model = th.thread.model ?? cached?.model;
              provider = th.thread.providerInstanceId ?? cached?.provider;
              const allText = th.agentMessages.join("\n");
              let sb = cached?.sandboxId ?? BOAT_SANDBOX_RE.exec(allText)?.[1];
              let mentionsBoat = cached?.mentionsBoat === true || BOAT_HINT_RE.test(allText);
              // For running steps that haven't mentioned `bx_*` in text yet, check activity for Boat Sandbox tool calls.
              if (!sb && !mentionsBoat && isRunning && this.workflowReader?.detectBoatActivity) {
                const boatHit = await this.workflowReader.detectBoatActivity(step.threadId, signal, environmentId);
                if (typeof boatHit === "string") sb = boatHit;
                else if (boatHit === true) mentionsBoat = true;
              }
              threadHint = sb ?? (mentionsBoat ? "boat.dev" : undefined);
              this.threadMetaCache.set(cacheKey, {
                model,
                provider,
                sandboxId: sb,
                mentionsBoat,
                settled: !isRunning,
              });
              // Cap cache size to avoid unbounded growth across weeks of uptime.
              if (this.threadMetaCache.size > 500) {
                const firstKey = this.threadMetaCache.keys().next().value;
                if (firstKey) this.threadMetaCache.delete(firstKey);
              }
            } catch {
              // Retain any prior metadata and retry on the next sync while the VM links.
            }
          }
        }

        const loc = resolveStepWhere(step, envInfo, fallbackLocal, threadHint);
        out.set(step.name, {
          ...(model ? { model } : {}),
          ...(provider ? { provider } : {}),
          ...loc,
        });
      }),
    );

    return out;
  }

  // Thread events often have only workflowRunId. Resolve before *any* fan-out,
  // including plain targets which otherwise bypass enrichment entirely.
  async classify(event: OutboundRelayEvent, signal?: AbortSignal): Promise<{
    workflow: string | null; read?: T3WorkflowRead;
  } | null> {
    const data = asRec(event.data);
    const id = str(data, "workflowRunId");
    const workflow = str(data, "workflow");
    if (workflow === "run-mission" && !id) return null;
    if (workflow && workflow !== "workflow") return { workflow };
    if (!id) {
      if (event.type.startsWith("workflow.") || workflow || str(data, "parentWorkflowRunId")) return null;
      return { workflow: null };
    }
    try {
      const read = await this.workflowReader?.readRun(id, signal);
      if (read?.run.runId === id && read.run.workflow && read.run.workflow !== "workflow") {
        return { workflow: read.run.workflow, read };
      }
    } catch (err) {
      if (signal?.aborted) throw err;
      // Leave ingest's durable cursor at the previous occurrence on transport failures.
      if (event.type === "workflow.run_ended") throw new Error("Cannot classify terminal workflow event, retrying");
    }
    this.logger.warn("workflow identity unavailable; skipping unclassified event", { eventId: event.eventId });
    return null;
  }

  async enrich(event: OutboundRelayEvent, signal?: AbortSignal, existing?: T3WorkflowRead): Promise<OutboundRelayEvent> {
    if (event.type.startsWith("relay.")) return event;
    const data = asRec(event.data);
    const workflowRunId = str(data, "workflowRunId");
    const threadId = str(data, "threadId");
    const projectId = str(data, "projectId");
    if (str(data, "workflow") === "run-mission") {
      // Even when the lookup fails we can wake by ID. Sync will recover progress.
      const read = existing ?? (workflowRunId && this.workflowReader
        ? await this.workflowReader.readRun(workflowRunId, signal).catch(() => null) : null);
      const fields = read?.run.workflow === "run-mission" && read.run.runId === workflowRunId
        ? missionFields(read, this.hasProjectRoute) : { workflow: "run-mission", workflowRunId };
      return { ...event, data: { ...fields, ...(projectId && { projectId }) } };
    }

    if (workflowRunId && this.workflowReader) {
      try {
        const read = existing ?? await this.workflowReader.readRun(workflowRunId, signal);
        if (read) {
          if (read.run.workflow === "run-mission") return { ...event, data: missionFields(read, this.hasProjectRoute) };
          const envInfo = await this.getEnvironments(signal, read.steps);
          const stepMetas = await this.resolveStepMetas(read.steps, envInfo, signal);
          const extra = extractWorkflowFields(read, stepMetas, envInfo, this.fallbackLocalLabel(), threadId);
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
        const [read, envInfo] = await Promise.all([
          this.threadReader.readThread(threadId, signal),
          this.getEnvironments(signal),
        ]);
        const extra: Record<string, unknown> = {
          where: envInfo?.localLabel ?? this.fallbackLocalLabel(),
          whereKind: "local",
        };
        if (read.thread.title) extra.title = read.thread.title;
        if (read.thread.model) extra.model = read.thread.model;
        if (read.thread.providerInstanceId) extra.provider = read.thread.providerInstanceId;
        return { ...event, data: { ...data, ...extra } };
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
    if (read.run.workflow === "run-mission") return JSON.stringify(fields);
    const steps = Array.isArray(fields.steps) ? (fields.steps as Array<Record<string, unknown>>) : [];
    return JSON.stringify({
      status: read.run.status,
      title: read.run.title,
      detail: read.run.detail ?? null,
      outcome: fields.outcome ?? null,
      model: fields.model ?? null,
      where: fields.where ?? null,
      sandboxId: fields.sandboxId ?? null,
      prUrl: fields.prUrl ?? null,
      previewUrl: fields.previewUrl ?? null,
      headSha: fields.headSha ?? null,
      mergeSha: fields.mergeSha ?? null,
      goalVerified: fields.goalVerified,
      criteriaPassed: fields.criteriaPassed,
      publishedSha: fields.publishedSha ?? null,
      compareUrl: fields.compareUrl ?? null,
      steps: steps.map((s) => [s.name, s.status, s.model, s.provider, s.where, s.whereKind, s.sandboxId]),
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
      if (MISSION_INTERNALS.has(run.workflow)) continue;
      if (QUIET_WORKFLOWS.has(run.workflow) && run.status !== "paused" && run.status !== "stopped") continue;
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
      if (!read || read.run.runId !== candidate.runId || read.run.workflow !== candidate.workflow) continue;
      let fields: Record<string, unknown>;
      if (read.run.workflow === "run-mission") {
        fields = missionFields(read, this.hasProjectRoute);
      } else {
        const envInfo = await this.getEnvironments(signal, read.steps);
        const stepMetas = await this.resolveStepMetas(read.steps, envInfo, signal);
        fields = extractWorkflowFields(read, stepMetas, envInfo, this.fallbackLocalLabel());
      }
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
