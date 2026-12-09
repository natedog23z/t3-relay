import * as fs from "node:fs";
import * as path from "node:path";
import { Coalescer } from "./coalescer.ts";
import type { RotatingLogger } from "./logger.ts";
import { targetSettings, type ResolvedTarget } from "./routing.ts";
import { appendDeadLetterFile, writeFileAtomic } from "./state.ts";
import type { DeliveryResult, ForwardOptions, OutboundRelayEvent } from "./webhook.ts";

/** Anything that can POST one event with retries (WebhookForwarder in production). */
export interface EventForwarder {
  forward(
    event: OutboundRelayEvent,
    signal: AbortSignal,
    options?: ForwardOptions,
  ): Promise<DeliveryResult>;
}

interface QueuedEvent {
  readonly event: OutboundRelayEvent;
  readonly enqueuedAt: number;
}

interface PersistedTargetState {
  version: 1;
  target: string;
  queue: QueuedEvent[];
  /** Per-target dedup ring: eventIds this target finished (2xx or dead-lettered). */
  done: Array<{ id: string; at: number }>;
  updatedAt: string;
}

const MAX_DONE_IDS = 5_000;

export interface TargetQueueOptions {
  readonly name: string;
  readonly forwarder: EventForwarder;
  readonly stateFile: string;
  readonly deadLetterFile: string;
  readonly maxRetryMs: number;
  readonly logger: RotatingLogger;
  readonly persistEnabled: boolean;
  /** Called after each successful (2xx) delivery; never for dead-lettered events. */
  readonly onDelivered?: (event: OutboundRelayEvent) => void;
}

/**
 * Durable FIFO delivery queue for ONE webhook target, with its own retry/backoff loop,
 * dead-letter file and dedup ring. Events are persisted on enqueue, so the shared ingest cursor
 * can advance as soon as every target has the event on disk; a slow or down target only grows
 * its own backlog.
 */
export class TargetQueue {
  readonly name: string;
  private readonly forwarder: EventForwarder;
  private readonly stateFile: string;
  readonly deadLetterFile: string;
  private readonly maxRetryMs: number;
  private readonly logger: RotatingLogger;
  private readonly persistEnabled: boolean;
  private readonly onDelivered: ((event: OutboundRelayEvent) => void) | undefined;

  private queue: QueuedEvent[] = [];
  private queuedIds = new Set<string>();
  private doneOrder: Array<{ id: string; at: number }> = [];
  private doneSet = new Set<string>();

  private wake: (() => void) | null = null;
  private idleWaiters: Array<() => void> = [];
  private loopPromise: Promise<void> | null = null;
  private busy = false;

  constructor(options: TargetQueueOptions) {
    this.name = options.name;
    this.forwarder = options.forwarder;
    this.stateFile = options.stateFile;
    this.deadLetterFile = options.deadLetterFile;
    this.maxRetryMs = options.maxRetryMs;
    this.logger = options.logger;
    this.persistEnabled = options.persistEnabled;
    this.onDelivered = options.onDelivered;
    this.load();
  }

  get pending(): number {
    return this.queue.length;
  }

  hasDone(eventId: string): boolean {
    return this.doneSet.has(eventId);
  }

  isQueued(eventId: string): boolean {
    return this.queuedIds.has(eventId);
  }

  /**
   * Records eventIds as finished without delivering them (members of a coalesced relay.batch),
   * so a replay of any member is deduped like any delivered event.
   */
  markDone(eventIds: ReadonlyArray<string>): void {
    let changed = false;
    for (const id of eventIds) {
      if (this.doneSet.has(id) || this.queuedIds.has(id)) continue;
      this.doneSet.add(id);
      this.doneOrder.push({ id, at: Date.now() });
      changed = true;
    }
    if (!changed) return;
    this.trimDone();
    this.save();
  }

  private load(): void {
    if (!fs.existsSync(this.stateFile)) return;
    const raw = fs.readFileSync(this.stateFile, "utf8").trim();
    if (!raw) return;
    const parsed = JSON.parse(raw) as Partial<PersistedTargetState>;
    if (Array.isArray(parsed.done)) {
      for (const d of parsed.done) {
        if (d && typeof d.id === "string" && !this.doneSet.has(d.id)) {
          this.doneSet.add(d.id);
          this.doneOrder.push({ id: d.id, at: typeof d.at === "number" ? d.at : Date.now() });
        }
      }
      this.trimDone();
    }
    if (Array.isArray(parsed.queue)) {
      for (const q of parsed.queue) {
        const id = q?.event?.eventId;
        if (typeof id !== "string" || this.queuedIds.has(id) || this.doneSet.has(id)) continue;
        this.queue.push({ event: q.event, enqueuedAt: Number(q.enqueuedAt) || Date.now() });
        this.queuedIds.add(id);
      }
    }
  }

  private save(): void {
    if (!this.persistEnabled) return;
    const payload: PersistedTargetState = {
      version: 1,
      target: this.name,
      queue: this.queue,
      done: this.doneOrder,
      updatedAt: new Date().toISOString(),
    };
    writeFileAtomic(this.stateFile, `${JSON.stringify(payload)}\n`);
  }

  private trimDone(): void {
    while (this.doneOrder.length > MAX_DONE_IDS) {
      const oldest = this.doneOrder.shift();
      if (oldest) this.doneSet.delete(oldest.id);
    }
  }

  /**
   * Durably appends an event. Returns false (no-op) when this target already has it queued or
   * finished, which gives per-target dedup by eventId across restarts.
   */
  enqueue(event: OutboundRelayEvent): boolean {
    if (this.queuedIds.has(event.eventId) || this.doneSet.has(event.eventId)) return false;
    this.queue.push({ event, enqueuedAt: Date.now() });
    this.queuedIds.add(event.eventId);
    this.save();
    this.wake?.();
    return true;
  }

  start(signal: AbortSignal): void {
    if (this.loopPromise) return;
    this.loopPromise = this.run(signal);
  }

  async stopped(): Promise<void> {
    await this.loopPromise;
  }

  /** Resolves once the queue is empty and nothing is in flight (test/diagnostic helper). */
  waitForIdle(): Promise<void> {
    if (this.queue.length === 0 && !this.busy) return Promise.resolve();
    return new Promise((resolve) => this.idleWaiters.push(resolve));
  }

  private notifyIdle(): void {
    if (this.queue.length !== 0 || this.busy) return;
    const waiters = this.idleWaiters;
    this.idleWaiters = [];
    for (const w of waiters) w();
  }

  private async run(signal: AbortSignal): Promise<void> {
    if (this.queue.length > 0) {
      this.logger.info("resuming target delivery backlog", {
        target: this.name,
        pending: this.queue.length,
      });
    }
    while (!signal.aborted) {
      const head = this.queue[0];
      if (!head) {
        this.notifyIdle();
        await new Promise<void>((resolve) => {
          const onAbort = () => resolve();
          this.wake = () => {
            signal.removeEventListener("abort", onAbort);
            resolve();
          };
          signal.addEventListener("abort", onAbort, { once: true });
        });
        this.wake = null;
        continue;
      }

      this.busy = true;
      let result: DeliveryResult;
      try {
        result = await this.forwarder.forward(head.event, signal, {
          deadlineAt: head.enqueuedAt + this.maxRetryMs,
        });
      } catch (err) {
        result = {
          delivered: false,
          attempts: 1,
          elapsedMs: 0,
          lastError: err instanceof Error ? err.message : String(err),
        };
      } finally {
        this.busy = false;
      }

      // Shutdown mid-delivery: leave the event at the head of the persisted queue for restart.
      if (!result.delivered && signal.aborted) break;

      if (!result.delivered) {
        // Retry window exhausted: never drop silently.
        if (this.persistEnabled) {
          appendDeadLetterFile(this.deadLetterFile, {
            failedAt: new Date().toISOString(),
            reason: result.lastError ?? "delivery failed after max retry window",
            attempts: result.attempts,
            elapsedMs: result.elapsedMs,
            target: this.name,
            payload: head.event,
          });
        }
        this.logger.error("event written to dead-letter file after retry exhaustion", {
          target: this.name,
          eventId: head.event.eventId,
          type: head.event.type,
          deadLetterFile: this.deadLetterFile,
          attempts: result.attempts,
          elapsedMs: result.elapsedMs,
          lastError: result.lastError,
        });
      }

      if (result.delivered && this.onDelivered) {
        try {
          this.onDelivered(head.event);
        } catch (err) {
          this.logger.warn("delivery listener failed", {
            target: this.name,
            eventId: head.event.eventId,
            error: err instanceof Error ? err.message : String(err),
          });
        }
      }

      this.queue.shift();
      this.queuedIds.delete(head.event.eventId);
      if (!this.doneSet.has(head.event.eventId)) {
        this.doneSet.add(head.event.eventId);
        this.doneOrder.push({ id: head.event.eventId, at: Date.now() });
        this.trimDone();
      }
      this.save();
    }
    this.notifyIdle();
  }
}

export interface DispatcherOptions {
  readonly stateDir: string;
  readonly maxRetryMs: number;
  readonly logger: RotatingLogger;
  readonly persistEnabled: boolean;
  readonly makeForwarder: (target: ResolvedTarget) => EventForwarder;
  /** Used for the machine field of synthetic relay.batch events. */
  readonly machineName?: string;
}

export interface DispatchOptions {
  /** Coalesce group (resolved projectId). Defaults to data.projectId, else "_global". */
  readonly groupKey?: string | null;
}

/** Events that never wait in a coalesce window. */
const COALESCE_BYPASS_TYPES: ReadonlySet<string> = new Set(["relay.tick"]);

function dataProjectId(data: unknown): string | null {
  if (!data || typeof data !== "object") return null;
  const v = (data as Record<string, unknown>).projectId;
  return typeof v === "string" && v.length > 0 ? v : null;
}

/** Listener for successful deliveries: target name + the delivered event. */
export type DeliveryListener = (target: string, event: OutboundRelayEvent) => void;

/** Owns one TargetQueue per target and fans events out to them. */
export class DeliveryDispatcher {
  private readonly queues = new Map<string, TargetQueue>();
  private readonly coalescers = new Map<string, Coalescer>();
  private readonly controller = new AbortController();
  private readonly listeners: DeliveryListener[] = [];
  private started = false;

  constructor(targets: ReadonlyArray<ResolvedTarget>, options: DispatcherOptions) {
    for (const target of targets) {
      this.queues.set(
        target.name,
        new TargetQueue({
          name: target.name,
          forwarder: options.makeForwarder(target),
          stateFile: path.join(options.stateDir, "targets", `${target.name}.json`),
          deadLetterFile: target.deadLetterFile,
          maxRetryMs: options.maxRetryMs,
          logger: options.logger,
          persistEnabled: options.persistEnabled,
          onDelivered: (event) => {
            for (const listener of this.listeners) listener(target.name, event);
          },
        }),
      );
      const { coalesceMs } = targetSettings(target);
      if (coalesceMs > 0) {
        this.coalescers.set(
          target.name,
          new Coalescer({
            target: target.name,
            windowMs: coalesceMs,
            sink: this.queues.get(target.name)!,
            stateFile: path.join(options.stateDir, "targets", `${target.name}.coalesce.json`),
            persistEnabled: options.persistEnabled,
            logger: options.logger,
            machineName: options.machineName,
          }),
        );
      }
    }
  }

  /** Coalescer for a target with coalesceMs > 0 (diagnostics/tests). */
  coalescer(name: string): Coalescer | undefined {
    return this.coalescers.get(name);
  }

  /** Registers a listener called after every successful (2xx) delivery to any target. */
  onDelivered(listener: DeliveryListener): void {
    this.listeners.push(listener);
  }

  get targetNames(): ReadonlyArray<string> {
    return Array.from(this.queues.keys());
  }

  queue(name: string): TargetQueue | undefined {
    return this.queues.get(name);
  }

  /**
   * Durably enqueues `event` on each named target (or, for a target with coalesceMs > 0, into
   * its persisted group window). Throws (so the caller does NOT advance its cursor) if a name is
   * unknown or persisting fails.
   */
  dispatch(
    event: OutboundRelayEvent,
    targetNames: ReadonlyArray<string>,
    options: DispatchOptions = {},
  ): string[] {
    const accepted: string[] = [];
    for (const name of targetNames) {
      const q = this.queues.get(name);
      if (!q) throw new Error(`Unknown delivery target: ${name}`);
      const coalescer = this.coalescers.get(name);
      if (coalescer && !COALESCE_BYPASS_TYPES.has(event.type)) {
        const groupKey = options.groupKey !== undefined ? options.groupKey : dataProjectId(event.data);
        if (coalescer.add(event, groupKey)) accepted.push(name);
      } else if (q.enqueue(event)) {
        accepted.push(name);
      }
    }
    return accepted;
  }

  start(): void {
    if (this.started) return;
    this.started = true;
    for (const q of this.queues.values()) q.start(this.controller.signal);
  }

  async stop(): Promise<void> {
    // Open group windows go onto the durable queues first, so shutdown never drops them.
    for (const c of this.coalescers.values()) c.flushAll();
    this.controller.abort();
    await Promise.allSettled(Array.from(this.queues.values()).map((q) => q.stopped()));
  }

  async waitForIdle(): Promise<void> {
    await Promise.all(Array.from(this.coalescers.values()).map((c) => c.waitForIdle()));
    await Promise.all(Array.from(this.queues.values()).map((q) => q.waitForIdle()));
  }
}
