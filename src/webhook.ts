import * as crypto from "node:crypto";
import type { RotatingLogger } from "./logger.ts";

export interface OutboundRelayEvent {
  readonly source: "t3-relay";
  readonly machine: string;
  readonly eventId: string;
  readonly type: string;
  readonly timestamp: string;
  readonly data: unknown;
}

export interface DeliveryResult {
  readonly delivered: boolean;
  readonly attempts: number;
  readonly elapsedMs: number;
  readonly lastStatus?: number;
  readonly lastError?: string;
}

export interface WebhookForwarderOptions {
  readonly webhookUrl: string | undefined;
  readonly webhookSecret: string | undefined;
  readonly dryRun: boolean;
  readonly maxRetryMs: number;
  readonly requestTimeoutMs: number;
  readonly initialBackoffMs?: number;
  readonly maxBackoffMs?: number;
  readonly logger: RotatingLogger;
  readonly dryRunOutput?: (line: string) => void;
  readonly fetchImpl?: typeof fetch;
  /** Target name, included in log lines (never the URL or secret). */
  readonly targetName?: string;
}

export interface ForwardOptions {
  /**
   * Absolute epoch-ms deadline for retries. Defaults to now + maxRetryMs. Queues pass
   * enqueuedAt + maxRetryMs so a backlog behind a long outage fails fast (one attempt each)
   * instead of waiting a full retry window per event.
   */
  readonly deadlineAt?: number;
}

export function signPayload(rawBody: string, secret: string): string {
  const hex = crypto.createHmac("sha256", secret).update(rawBody, "utf8").digest("hex");
  return `sha256=${hex}`;
}

export function verifySignature(rawBody: string, secret: string, signatureHeader: string): boolean {
  const expected = signPayload(rawBody, secret);
  const a = Buffer.from(expected, "utf8");
  const b = Buffer.from(signatureHeader, "utf8");
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

export function parseRetryAfterMs(header: string | null): number | null {
  if (!header) return null;
  const seconds = Number(header.trim());
  if (Number.isFinite(seconds) && seconds >= 0) {
    return Math.round(seconds * 1000);
  }
  const dateMs = Date.parse(header);
  if (Number.isFinite(dateMs)) {
    return Math.max(0, dateMs - Date.now());
  }
  return null;
}

export async function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

export class WebhookForwarder {
  private readonly webhookUrl: string | undefined;
  private readonly webhookSecret: string | undefined;
  private readonly dryRun: boolean;
  private readonly maxRetryMs: number;
  private readonly requestTimeoutMs: number;
  private readonly initialBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly logger: RotatingLogger;
  private readonly dryRunOutput: (line: string) => void;
  private readonly fetchImpl: typeof fetch;
  private readonly targetName: string | undefined;

  constructor(options: WebhookForwarderOptions) {
    this.webhookUrl = options.webhookUrl;
    this.webhookSecret = options.webhookSecret;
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
    return this.targetName ? { target: this.targetName, ...fields } : fields;
  }

  async forward(
    event: OutboundRelayEvent,
    signal: AbortSignal,
    options: ForwardOptions = {},
  ): Promise<DeliveryResult> {
    const rawBody = JSON.stringify(event);

    if (this.dryRun) {
      const signature = this.webhookSecret
        ? signPayload(rawBody, this.webhookSecret)
        : "sha256=<dry-run-no-secret>";
      this.dryRunOutput(
        JSON.stringify({
          dryRun: true,
          ...(this.targetName ? { target: this.targetName } : {}),
          signature,
          event,
        }),
      );
      this.logger.info(
        "dry-run captured event",
        this.logFields({ eventId: event.eventId, type: event.type, timestamp: event.timestamp }),
      );
      return { delivered: true, attempts: 1, elapsedMs: 0 };
    }

    if (!this.webhookUrl || !this.webhookSecret) {
      throw new Error("Webhook URL and secret are required outside dry-run mode");
    }

    const signature = signPayload(rawBody, this.webhookSecret);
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
        const response = await this.fetchImpl(this.webhookUrl, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "user-agent": "t3-relay/0.1.0",
            authorization: `Bearer ${this.webhookSecret}`,
            "x-relay-signature": signature,
            "x-hub-signature-256": signature,
            "x-relay-event-id": event.eventId,
            "x-relay-event-type": event.type,
          },
          body: rawBody,
          signal: attemptController.signal,
        });

        lastStatus = response.status;
        if (response.status >= 200 && response.status < 300) {
          // Consume response body so keep-alive connections can be reused cleanly.
          await response.arrayBuffer().catch(() => undefined);
          const elapsedMs = Date.now() - startedAt;
          this.logger.info(
            "forwarded event",
            this.logFields({
              eventId: event.eventId,
              type: event.type,
              status: response.status,
              attempts,
              elapsedMs,
            }),
          );
          return { delivered: true, attempts, elapsedMs, lastStatus };
        }

        retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"));
        const snippet = (await response.text().catch(() => "")).slice(0, 300);
        lastError = `HTTP ${response.status}${snippet ? `: ${snippet}` : ""}`;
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
        return {
          delivered: false,
          attempts,
          elapsedMs: Date.now() - startedAt,
          lastStatus,
          lastError: "aborted during shutdown",
        };
      }

      const elapsedMs = Date.now() - startedAt;
      const remainingMs = deadlineAt - Date.now();
      if (remainingMs <= 0) {
        this.logger.error(
          "webhook delivery exhausted retry window",
          this.logFields({ eventId: event.eventId, type: event.type, attempts, elapsedMs, lastStatus, lastError }),
        );
        return { delivered: false, attempts, elapsedMs, lastStatus, lastError };
      }

      const jitter = 0.8 + Math.random() * 0.4;
      const desiredDelay = retryAfterMs ?? Math.round(backoffMs * jitter);
      const waitMs = Math.min(desiredDelay, remainingMs);

      this.logger.warn(
        "webhook delivery failed, retrying",
        this.logFields({
          eventId: event.eventId,
          type: event.type,
          attempts,
          lastStatus,
          lastError,
          retryInMs: waitMs,
          remainingMs,
        }),
      );

      await sleepAbortable(waitMs, signal);
      backoffMs = Math.min(backoffMs * 2, this.maxBackoffMs);
    }

    return {
      delivered: false,
      attempts,
      elapsedMs: Date.now() - startedAt,
      lastStatus,
      lastError: lastError ?? "aborted",
    };
  }
}
