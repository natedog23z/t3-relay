import * as crypto from "node:crypto";
import type { RotatingLogger } from "./logger.ts";
import type { T3ThreadReader, T3ThreadSummary } from "./mcpClient.ts";
import type { OutboundRelayEvent } from "./webhook.ts";

export const RELAY_STALL_TYPE = "relay.stall";

/** Event types an actionable target always receives. */
export const ALWAYS_FORWARD_TYPES: ReadonlySet<string> = new Set([
  "thread.needs_input",
  "relay.gap",
  "relay.stall",
  "relay.batch",
  "workflow.needs_input",
  "workflow.run_paused",
  "workflow.run_ended",
  "pr.watch_wake",
]);

/** Event types a workflow-only target receives (silences standalone thread noise). */
export const WORKFLOW_FORWARD_TYPES: ReadonlySet<string> = new Set([
  "relay.gap",
  "relay.stall",
  "relay.batch",
  "workflow.needs_input",
  "workflow.run_paused",
  "workflow.run_ended",
  "pr.watch_wake",
]);

/** Utility workflows whose routine completed runs should not wake a cloud manager. */
const QUIET_COMPLETED_WORKFLOWS: ReadonlySet<string> = new Set(["save-queue"]);

/** Intermediate STATUS phases: a completed run that ends in one of these is not a wake. */
export const DROP_PHASES: ReadonlySet<string> = new Set([
  "setup",
  "plan",
  "plan-review",
  "build",
  "pr",
  "qa",
  "ci",
  "cleanup",
]);

/** Thread statuses that mean a run is in progress (never a stall). */
const BUSY_STATUSES: ReadonlySet<string> = new Set(["preparing", "queued", "starting", "running"]);

export interface ParsedStatus {
  readonly tag: string;
  readonly phase: string;
  readonly prNumber?: number;
  readonly headSha?: string;
}

const STATUS_LINE_RE = /STATUS \[([^\]\s]+)\] ([a-z][a-z-]*):([^\n]*)/g;

/** Latest `STATUS [<tag>] <phase>: <detail>` line across agent messages (newest first). */
export function parseLatestStatus(agentMessagesNewestFirst: ReadonlyArray<string>): ParsedStatus | null {
  for (const text of agentMessagesNewestFirst) {
    const matches = Array.from(text.matchAll(STATUS_LINE_RE));
    const last = matches[matches.length - 1];
    if (!last) continue;
    const detail = last[3] ?? "";
    const pr = /PR #(\d+)/.exec(detail);
    const sha = /\bhead ([0-9a-f]{40})\b/.exec(detail);
    return {
      tag: last[1]!,
      phase: last[2]!,
      ...(pr ? { prNumber: Number(pr[1]) } : {}),
      ...(sha ? { headSha: sha[1] } : {}),
    };
  }
  return null;
}

export function isTaggedParent(title: string, status: ParsedStatus | null): boolean {
  if (title.includes("[epic-") || title.includes("[slice-")) return true;
  return !!status && (status.tag.startsWith("epic-") || status.tag.startsWith("slice-"));
}

export interface FilterDecision {
  readonly forward: boolean;
  /** The event to enqueue (annotated with phase / prNumber / headSha when parsed). */
  readonly event: OutboundRelayEvent;
  readonly reason: string;
}

export interface PhaseFilterOptions {
  /** Absent = every thread read "fails", so run_settled events fail open (forward). */
  readonly reader?: T3ThreadReader;
  readonly logger: RotatingLogger;
  /** A tagged parent idle at least this long, with no running child, is a stall. */
  readonly stallThresholdMs: number;
  readonly machineName: string;
  readonly now?: () => number;
}

function dataRecord(data: unknown): Record<string, unknown> {
  return data && typeof data === "object" && !Array.isArray(data) ? (data as Record<string, unknown>) : {};
}

function strField(data: unknown, key: string): string | null {
  const v = dataRecord(data)[key];
  return typeof v === "string" && v.length > 0 ? v : null;
}

/**
 * Decides which events an `filter: "actionable"` target sees, and produces synthetic relay.stall
 * events in place of blind relay.tick heartbeats. Thread reads fail OPEN for wakes (forward) and
 * fail CLOSED for stalls (skip), so a flaky T3 read never loses a real wake and never invents one.
 */
export class PhaseFilter {
  private readonly reader: T3ThreadReader | undefined;
  private readonly logger: RotatingLogger;
  readonly stallThresholdMs: number;
  private readonly machineName: string;
  private readonly now: () => number;
  /** `${target}|${threadId}|${phase}|${stallKind}` -> updatedAt already reported. */
  private readonly reportedStalls = new Map<string, string>();

  constructor(options: PhaseFilterOptions) {
    this.reader = options.reader;
    this.logger = options.logger;
    this.stallThresholdMs = options.stallThresholdMs;
    this.machineName = options.machineName;
    this.now = options.now ?? Date.now;
  }

  async evaluate(
    event: OutboundRelayEvent,
    signal?: AbortSignal,
    mode: "actionable" | "workflow" = "actionable",
  ): Promise<FilterDecision> {
    if (event.type === "workflow.run_ended") {
      const wf = strField(event.data, "workflow");
      const outcome = strField(event.data, "outcome");
      if (wf && QUIET_COMPLETED_WORKFLOWS.has(wf) && outcome === "completed") {
        return { forward: false, event, reason: `quiet completed workflow ${wf}` };
      }
      return { forward: true, event, reason: "workflow.run_ended" };
    }

    if (mode === "workflow") {
      if (WORKFLOW_FORWARD_TYPES.has(event.type)) {
        return { forward: true, event, reason: "workflow-forward" };
      }
      return { forward: false, event, reason: `not workflow-actionable: ${event.type}` };
    }

    if (ALWAYS_FORWARD_TYPES.has(event.type)) {
      return { forward: true, event, reason: "always-forward" };
    }
    if (event.type !== "thread.run_settled") {
      return { forward: false, event, reason: `not actionable: ${event.type}` };
    }

    // Internal agent steps owned by a durable T3 workflow manage their own retries/loops and
    // signal the manager via workflow.run_paused / workflow.run_ended when attention is needed.
    const workflowRunId = strField(event.data, "workflowRunId");
    if (workflowRunId) {
      this.logger.info("phase filter dropped internal workflow step settle", {
        eventId: event.eventId,
        workflowRunId,
        threadId: strField(event.data, "threadId"),
      });
      return { forward: false, event, reason: `workflow step (${workflowRunId})` };
    }

    const outcome = strField(event.data, "outcome");
    if (outcome === "failed" || outcome === "interrupted") {
      return { forward: true, event, reason: `outcome ${outcome}` };
    }

    const threadId = strField(event.data, "threadId");
    if (!threadId) {
      return { forward: true, event, reason: "no threadId; fail-open" };
    }
    if (!this.reader) {
      this.logger.warn("phase filter has no thread reader; forwarding (fail-open)", {
        eventId: event.eventId,
        threadId,
      });
      return { forward: true, event, reason: "no reader; fail-open" };
    }

    let status: ParsedStatus | null;
    try {
      const read = await this.reader.readThread(threadId, signal);
      status = parseLatestStatus(read.agentMessages);
    } catch (err) {
      this.logger.warn("phase filter could not read thread; forwarding (fail-open)", {
        eventId: event.eventId,
        threadId,
        error: err instanceof Error ? err.message : String(err),
      });
      return { forward: true, event, reason: "thread read failed; fail-open" };
    }

    if (!status) {
      return { forward: true, event, reason: "no STATUS line" };
    }
    if (DROP_PHASES.has(status.phase)) {
      this.logger.info("phase filter dropped completed run at intermediate phase", {
        eventId: event.eventId,
        threadId,
        tag: status.tag,
        phase: status.phase,
      });
      return { forward: false, event, reason: `intermediate phase ${status.phase}` };
    }

    const annotated: OutboundRelayEvent = {
      ...event,
      data: {
        ...dataRecord(event.data),
        phase: status.phase,
        ...(status.prNumber !== undefined ? { prNumber: status.prNumber } : {}),
        ...(status.headSha !== undefined ? { headSha: status.headSha } : {}),
      },
    };
    return { forward: true, event: annotated, reason: `phase ${status.phase}` };
  }

  /**
   * Local stall check for one project: tagged ([epic-]/[slice-]) top-level threads whose latest
   * phase is not `done`, idle past the threshold, with no running child or pending background task.
   * Returns IDs-only relay.stall events not yet reported for `target`. Read errors skip (no stall).
   */
  async findStalls(
    target: string,
    projectId: string,
    signal?: AbortSignal,
  ): Promise<OutboundRelayEvent[]> {
    if (!this.reader) return [];
    let threads: ReadonlyArray<T3ThreadSummary>;
    try {
      threads = await this.reader.listProjectThreads(projectId, signal);
    } catch (err) {
      this.logger.warn("stall check could not list project threads; skipping", {
        target,
        projectId,
        error: err instanceof Error ? err.message : String(err),
      });
      return [];
    }

    const nowMs = this.now();
    const busyParents = new Set(
      threads.filter((t) => t.parentThreadId && BUSY_STATUSES.has(t.status)).map((t) => t.parentThreadId!),
    );
    const out: OutboundRelayEvent[] = [];

    for (const t of threads) {
      if (t.parentThreadId || t.archived || t.settled) continue;
      if (BUSY_STATUSES.has(t.status) || busyParents.has(t.threadId) || t.pendingBackgroundTasks > 0) continue;
      const updatedMs = t.updatedAt ? Date.parse(t.updatedAt) : Number.NaN;
      if (!Number.isFinite(updatedMs) || nowMs - updatedMs < this.stallThresholdMs) continue;
      // Only titled [epic-]/[slice-] parents are candidates, so untagged threads cost no reads.
      if (!isTaggedParent(t.title, null)) continue;

      let status: ParsedStatus | null;
      try {
        const read = await this.reader.readThread(t.threadId, signal);
        status = parseLatestStatus(read.agentMessages);
      } catch (err) {
        this.logger.warn("stall check could not read thread; skipping", {
          target,
          projectId,
          threadId: t.threadId,
          error: err instanceof Error ? err.message : String(err),
        });
        continue;
      }
      const phase = status?.phase ?? "unknown";
      if (phase === "done") continue;

      const stallKind = "parent-idle";
      const key = `${target}|${t.threadId}|${phase}|${stallKind}`;
      const lastActivityAt = new Date(updatedMs).toISOString();
      // Dedupe per (thread, phase, kind); fresh activity followed by a new idle spell re-arms it.
      if (this.reportedStalls.get(key) === lastActivityAt) continue;
      this.reportedStalls.set(key, lastActivityAt);

      const digest = crypto
        .createHash("sha256")
        .update(`${t.threadId}|${phase}|${stallKind}|${lastActivityAt}`)
        .digest("hex")
        .slice(0, 24);
      out.push({
        source: "t3-relay",
        machine: this.machineName,
        // Deterministic: a restart re-finding the same stall is deduped by the target queue.
        eventId: `stall_${digest}`,
        type: RELAY_STALL_TYPE,
        timestamp: new Date(nowMs).toISOString(),
        data: { projectId, threadId: t.threadId, phase, stallKind, lastActivityAt },
      });
      this.logger.info("stall detected", { target, projectId, threadId: t.threadId, phase, stallKind, lastActivityAt });
    }
    return out;
  }
}
