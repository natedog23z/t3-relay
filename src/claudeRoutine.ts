import type { RotatingLogger } from "./logger.ts";
import { DEFAULT_ANTHROPIC_BETA, DEFAULT_ANTHROPIC_VERSION } from "./routing.ts";
import {
  parseRetryAfterMs,
  sleepAbortable,
  type DeliveryResult,
  type ForwardOptions,
  type OutboundRelayEvent,
} from "./webhook.ts";

/** Synthetic grouped event produced by the per-target coalescer. */
export const RELAY_BATCH_TYPE = "relay.batch";

/**
 * The only `data` keys a Claude routine ever sees. Each value must be a scalar ID, enum or flag (or,
 * for affectedEventTypes, a list of them). Free text such as PR comments, commit messages, titles,
 * user messages or transcripts is never forwarded: the routine re-reads anything it needs through
 * its own tools, so a prompt-injection string in T3 or GitHub cannot ride into the fire text.
 */
export const SAFE_DATA_KEYS = [
  "projectId",
  "threadId",
  "parentThreadId",
  "workflowRunId",
  "workflow",
  "outcome",
  "prNumber",
  "prUrl",
  "headSha",
  "missionSha",
  "publishMode",
  "itemId",
  "compareUrl",
  "publishedSha",
  "mergeSha",
  "qaRounds",
  "qaCapped",
  "followUpCount",
  "phase",
  "reason",
  "affectedEventTypes",
] as const;

/**
 * IDs, enums, ISO timestamps and URLs only: no whitespace, quotes, brackets or angle brackets, so
 * no sentence (and no instruction) can pass through even inside an allowed key.
 */
const SAFE_TOKEN_RE = /^[A-Za-z0-9_.:\-\/#%+=@]{1,512}$/;
const MAX_LIST_ITEMS = 50;

type SafeScalar = string | number | boolean;

function safeScalar(value: unknown): SafeScalar | undefined {
  if (typeof value === "boolean") return value;
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (typeof value === "string" && SAFE_TOKEN_RE.test(value)) return value;
  return undefined;
}

function safeValue(value: unknown): SafeScalar | SafeScalar[] | undefined {
  if (Array.isArray(value)) {
    const out: SafeScalar[] = [];
    for (const item of value.slice(0, MAX_LIST_ITEMS)) {
      const v = safeScalar(item);
      if (v !== undefined) out.push(v);
    }
    return out;
  }
  return safeScalar(value);
}

function sanitizeData(data: unknown): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  if (!data || typeof data !== "object" || Array.isArray(data)) return out;
  const rec = data as Record<string, unknown>;
  for (const key of SAFE_DATA_KEYS) {
    if (!Object.prototype.hasOwnProperty.call(rec, key)) continue;
    // Lists are only meaningful for affectedEventTypes; anything else must be a scalar.
    const v = key === "affectedEventTypes" ? safeValue(rec[key]) : safeScalar(rec[key]);
    if (v !== undefined) out[key] = v;
  }
  return out;
}

export interface SanitizedEvent {
  readonly source: "t3-relay";
  readonly machine?: string;
  readonly eventId?: string;
  readonly type?: string;
  readonly timestamp?: string;
  readonly data?: Record<string, unknown>;
  readonly projectId?: string;
  readonly events?: ReadonlyArray<SanitizedEvent>;
}

function envelope(event: OutboundRelayEvent): Record<string, unknown> {
  const out: Record<string, unknown> = { source: "t3-relay" };
  for (const key of ["machine", "eventId", "type", "timestamp"] as const) {
    const v = safeScalar(event[key]);
    if (v !== undefined) out[key] = v;
  }
  return out;
}

/**
 * Strict IDs-only view of an outbound event (or a relay.batch of them) for a Claude routine.
 * Unknown keys and any non-token value are dropped, never escaped or truncated.
 */
export function sanitizeEventForRoutine(event: OutboundRelayEvent): SanitizedEvent {
  if (event.type === RELAY_BATCH_TYPE) {
    const data = (event.data && typeof event.data === "object" ? event.data : {}) as Record<
      string,
      unknown
    >;
    const out: Record<string, unknown> = envelope(event);
    out.type = RELAY_BATCH_TYPE;
    const projectId = safeScalar(data.projectId);
    if (typeof projectId === "string") out.projectId = projectId;
    const events = Array.isArray(data.events) ? data.events : [];
    out.events = events
      .filter((e): e is OutboundRelayEvent => !!e && typeof e === "object" && (e as OutboundRelayEvent).type !== RELAY_BATCH_TYPE)
      .map((e) => sanitizeEventForRoutine(e));
    return out as unknown as SanitizedEvent;
  }
  return { ...envelope(event), data: sanitizeData(event.data) } as unknown as SanitizedEvent;
}

/** Exact request body for POST /v1/claude_code/routines/<id>/fire. */
export function buildRoutineFireBody(event: OutboundRelayEvent): string {
  return JSON.stringify({ text: JSON.stringify(sanitizeEventForRoutine(event)) });
}

export interface ClaudeRoutineForwarderOptions {
  /** https://api.anthropic.com/v1/claude_code/routines/<id>/fire */
  readonly url: string | undefined;
  /** Routine token from the Keychain. Sent only as the bearer token; never logged. */
  readonly token: string | undefined;
  readonly anthropicVersion?: string;
  readonly anthropicBeta?: string;
  readonly dryRun: boolean;
  readonly maxRetryMs: number;
  readonly requestTimeoutMs: number;
  readonly initialBackoffMs?: number;
  readonly maxBackoffMs?: number;
  readonly logger: RotatingLogger;
  readonly dryRunOutput?: (line: string) => void;
  readonly fetchImpl?: typeof fetch;
  readonly targetName?: string;
}

/** 401 expired/invalid token, 403 forbidden, 410 retired beta header: retrying cannot help. */
const FATAL_AUTH_STATUSES = new Set([401, 403, 410]);

/**
 * EventForwarder that fires a Claude Code routine with an IDs-only payload.
 *  - 2xx: delivered.
 *  - 429: honour Retry-After, else exponential backoff + jitter, until the deadline.
 *  - 401/403/410: fail fast with a loud error (TargetQueue dead-letters it at once).
 *  - other 4xx (not 408/429): fail fast.
 *  - 5xx, 408, network errors and timeouts: retry with backoff until the deadline.
 */
export class ClaudeRoutineForwarder {
  private readonly url: string | undefined;
  private readonly token: string | undefined;
  private readonly anthropicVersion: string;
  private readonly anthropicBeta: string;
  private readonly dryRun: boolean;
  private readonly maxRetryMs: number;
  private readonly requestTimeoutMs: number;
  private readonly initialBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly logger: RotatingLogger;
  private readonly dryRunOutput: (line: string) => void;
  private readonly fetchImpl: typeof fetch;
  private readonly targetName: string | undefined;

  constructor(options: ClaudeRoutineForwarderOptions) {
    this.url = options.url;
    this.token = options.token;
    this.anthropicVersion = options.anthropicVersion ?? DEFAULT_ANTHROPIC_VERSION;
    this.anthropicBeta = options.anthropicBeta ?? DEFAULT_ANTHROPIC_BETA;
    this.dryRun = options.dryRun;
    this.maxRetryMs = options.maxRetryMs;
    this.requestTimeoutMs = options.requestTimeoutMs;
    this.initialBackoffMs = options.initialBackoffMs ?? 1_000;
    this.maxBackoffMs = options.maxBackoffMs ?? 60_000;
    this.logger = options.logger;
    this.dryRunOutput = options.dryRunOutput ?? ((line) => process.stdout.write(`${line}\n`));
    this.fetchImpl = options.fetchImpl ?? fetch;
    this.targetName = options.targetName;
  }

  private logFields(fields: Record<string, unknown>): Record<string, unknown> {
    return { adapter: "claude-routine", ...(this.targetName ? { target: this.targetName } : {}), ...fields };
  }

  async forward(
    event: OutboundRelayEvent,
    signal: AbortSignal,
    options: ForwardOptions = {},
  ): Promise<DeliveryResult> {
    const body = buildRoutineFireBody(event);

    if (this.dryRun) {
      this.dryRunOutput(
        JSON.stringify({
          dryRun: true,
          adapter: "claude-routine",
          ...(this.targetName ? { target: this.targetName } : {}),
          body: JSON.parse(body) as unknown,
        }),
      );
      this.logger.info("dry-run captured routine fire", this.logFields({ eventId: event.eventId, type: event.type }));
      return { delivered: true, attempts: 1, elapsedMs: 0 };
    }

    if (!this.url || !this.token) {
      throw new Error("Routine URL and token are required outside dry-run mode");
    }

    const startedAt = Date.now();
    const deadlineAt = options.deadlineAt ?? startedAt + this.maxRetryMs;
    let attempts = 0;
    let backoffMs = this.initialBackoffMs;
    let lastStatus: number | undefined;
    let lastError: string | undefined;

    while (!signal.aborted) {
      attempts += 1;
      const attemptController = new AbortController();
      const onParentAbort = () => attemptController.abort();
      signal.addEventListener("abort", onParentAbort, { once: true });
      const timeout = setTimeout(() => attemptController.abort(), this.requestTimeoutMs);
      let retryAfterMs: number | null = null;

      try {
        const response = await this.fetchImpl(this.url, {
          method: "POST",
          headers: {
            authorization: `Bearer ${this.token}`,
            "anthropic-beta": this.anthropicBeta,
            "anthropic-version": this.anthropicVersion,
            "content-type": "application/json",
            "user-agent": "t3-relay/0.1.0",
          },
          body,
          signal: attemptController.signal,
        });
        lastStatus = response.status;

        if (response.status >= 200 && response.status < 300) {
          await response.arrayBuffer().catch(() => undefined);
          const elapsedMs = Date.now() - startedAt;
          this.logger.info(
            "fired claude routine",
            this.logFields({ eventId: event.eventId, type: event.type, status: response.status, attempts, elapsedMs }),
          );
          return { delivered: true, attempts, elapsedMs, lastStatus };
        }

        retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"));
        const snippet = (await response.text().catch(() => "")).replace(/\s+/g, " ").slice(0, 200);
        lastError = `HTTP ${response.status}${snippet ? `: ${snippet}` : ""}`;

        if (FATAL_AUTH_STATUSES.has(response.status)) {
          const elapsedMs = Date.now() - startedAt;
          const hint =
            response.status === 401
              ? "routine token expired or invalid: re-issue it and update the Keychain item"
              : response.status === 403
                ? "routine token forbidden for this routine"
                : "routine endpoint or anthropic-beta header retired: update anthropicBeta / url";
          this.logger.error(
            `CLAUDE ROUTINE DELIVERY FAILED (HTTP ${response.status}); not retrying, dead-lettering`,
            this.logFields({ eventId: event.eventId, type: event.type, httpStatus: response.status, attempts, elapsedMs, hint }),
          );
          return { delivered: false, attempts, elapsedMs, lastStatus, lastError };
        }
        if (response.status >= 400 && response.status < 500 && response.status !== 408 && response.status !== 429) {
          const elapsedMs = Date.now() - startedAt;
          this.logger.error(
            "claude routine rejected the request; not retrying",
            this.logFields({ eventId: event.eventId, type: event.type, httpStatus: response.status, attempts, elapsedMs, lastError }),
          );
          return { delivered: false, attempts, elapsedMs, lastStatus, lastError };
        }
        if (response.status === 429) {
          this.logger.warn(
            "claude routine rate limited (HTTP 429)",
            this.logFields({ eventId: event.eventId, type: event.type, retryAfterMs, attempts }),
          );
        }
      } catch (err) {
        lastStatus = undefined;
        lastError =
          attemptController.signal.aborted && !signal.aborted
            ? `request timed out after ${this.requestTimeoutMs}ms`
            : err instanceof Error
              ? err.message
              : String(err);
      } finally {
        clearTimeout(timeout);
        signal.removeEventListener("abort", onParentAbort);
      }

      if (signal.aborted) {
        return { delivered: false, attempts, elapsedMs: Date.now() - startedAt, lastStatus, lastError: "aborted during shutdown" };
      }

      const elapsedMs = Date.now() - startedAt;
      const remainingMs = deadlineAt - Date.now();
      if (remainingMs <= 0) {
        this.logger.error(
          "claude routine delivery exhausted retry window",
          this.logFields({ eventId: event.eventId, type: event.type, attempts, elapsedMs, lastStatus, lastError }),
        );
        return { delivered: false, attempts, elapsedMs, lastStatus, lastError };
      }

      const jitter = 0.8 + Math.random() * 0.4;
      const desiredDelay = retryAfterMs ?? Math.round(backoffMs * jitter);
      const waitMs = Math.min(desiredDelay, remainingMs);
      this.logger.warn(
        "claude routine delivery failed, retrying",
        this.logFields({ eventId: event.eventId, type: event.type, attempts, lastStatus, lastError, retryInMs: waitMs, remainingMs }),
      );
      await sleepAbortable(waitMs, signal);
      backoffMs = Math.min(backoffMs * 2, this.maxBackoffMs);
    }

    return { delivered: false, attempts, elapsedMs: Date.now() - startedAt, lastStatus, lastError: lastError ?? "aborted" };
  }
}
