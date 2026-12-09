import * as crypto from "node:crypto";
import * as fs from "node:fs";
import { RELAY_BATCH_TYPE } from "./claudeRoutine.ts";
import type { RotatingLogger } from "./logger.ts";
import { writeFileAtomic } from "./state.ts";
import type { OutboundRelayEvent } from "./webhook.ts";

export const GLOBAL_GROUP = "_global";

/** The slice of TargetQueue the coalescer needs. */
export interface CoalescerSink {
  hasDone(eventId: string): boolean;
  isQueued(eventId: string): boolean;
  enqueue(event: OutboundRelayEvent): boolean;
  /** Marks batch members finished so a replay of one of them is deduped. */
  markDone(eventIds: ReadonlyArray<string>): void;
}

interface Group {
  readonly key: string;
  readonly events: OutboundRelayEvent[];
  readonly openedAt: number;
  timer: ReturnType<typeof setTimeout> | null;
}

interface PersistedCoalescerState {
  version: 1;
  target: string;
  groups: Array<{ key: string; openedAt: number; events: OutboundRelayEvent[] }>;
}

export interface CoalescerOptions {
  readonly target: string;
  readonly windowMs: number;
  readonly sink: CoalescerSink;
  readonly stateFile: string;
  readonly persistEnabled: boolean;
  readonly logger: RotatingLogger;
  readonly machineName?: string;
  readonly now?: () => number;
}

/**
 * Per-target group window: events for one (target, projectId) arriving within `windowMs` of the
 * first become ONE queued delivery. A lone event passes through unchanged; 2+ become a synthetic
 * `relay.batch` whose eventId is derived from its members (idempotent across a crash + replay).
 * The window is fixed from the first event (not sliding), so a busy project cannot starve itself.
 * Buffered events are persisted to `stateFile` so a crash mid-window loses nothing: they are
 * flushed straight onto the queue on the next start. `flushAll()` (stop) does the same.
 */
export class Coalescer {
  readonly target: string;
  private readonly windowMs: number;
  private readonly sink: CoalescerSink;
  private readonly stateFile: string;
  private readonly persistEnabled: boolean;
  private readonly logger: RotatingLogger;
  private readonly machineName: string;
  private readonly now: () => number;
  private readonly groups = new Map<string, Group>();
  private idleWaiters: Array<() => void> = [];

  constructor(options: CoalescerOptions) {
    this.target = options.target;
    this.windowMs = options.windowMs;
    this.sink = options.sink;
    this.stateFile = options.stateFile;
    this.persistEnabled = options.persistEnabled;
    this.logger = options.logger;
    this.machineName = options.machineName ?? "unknown";
    this.now = options.now ?? Date.now;
    this.recover();
  }

  get pendingEvents(): number {
    let n = 0;
    for (const g of this.groups.values()) n += g.events.length;
    return n;
  }

  private isBuffered(eventId: string): boolean {
    for (const g of this.groups.values()) if (g.events.some((e) => e.eventId === eventId)) return true;
    return false;
  }

  /** Buffers `event` under `groupKey`. Returns false when already queued, done or buffered. */
  add(event: OutboundRelayEvent, groupKey: string | null): boolean {
    if (this.sink.hasDone(event.eventId) || this.sink.isQueued(event.eventId) || this.isBuffered(event.eventId)) {
      return false;
    }
    const key = groupKey && groupKey.length > 0 ? groupKey : GLOBAL_GROUP;
    let group = this.groups.get(key);
    if (!group) {
      group = { key, events: [], openedAt: this.now(), timer: null };
      this.groups.set(key, group);
      const g = group;
      g.timer = setTimeout(() => {
        g.timer = null;
        this.flushGroup(key);
      }, this.windowMs);
    }
    group.events.push(event);
    this.save();
    return true;
  }

  /** Flushes every open group onto the queue now (shutdown). */
  flushAll(): void {
    for (const key of Array.from(this.groups.keys())) this.flushGroup(key);
  }

  /** Resolves once no group is buffered (all windows fired or flushed). */
  waitForIdle(): Promise<void> {
    if (this.groups.size === 0) return Promise.resolve();
    return new Promise((resolve) => this.idleWaiters.push(resolve));
  }

  private flushGroup(key: string): void {
    const group = this.groups.get(key);
    if (!group) return;
    if (group.timer) clearTimeout(group.timer);
    this.groups.delete(key);

    if (group.events.length === 1) {
      this.sink.enqueue(group.events[0]!);
    } else if (group.events.length > 1) {
      const batch = this.makeBatch(key, group.events);
      this.sink.enqueue(batch);
      this.sink.markDone(group.events.map((e) => e.eventId));
      this.logger.info("coalesced events into one delivery", {
        target: this.target,
        projectId: key,
        eventId: batch.eventId,
        count: group.events.length,
        memberEventIds: group.events.map((e) => e.eventId),
      });
    }
    // Queue has the events on disk before the buffer forgets them.
    this.save();

    if (this.groups.size === 0) {
      const waiters = this.idleWaiters;
      this.idleWaiters = [];
      for (const w of waiters) w();
    }
  }

  private makeBatch(key: string, events: ReadonlyArray<OutboundRelayEvent>): OutboundRelayEvent {
    const digest = crypto
      .createHash("sha256")
      .update(`${this.target}|${key}|${events.map((e) => e.eventId).join(",")}`)
      .digest("hex")
      .slice(0, 24);
    return {
      source: "t3-relay",
      machine: events[0]?.machine ?? this.machineName,
      eventId: `batch_${digest}`,
      type: RELAY_BATCH_TYPE,
      timestamp: new Date(this.now()).toISOString(),
      data: { projectId: key === GLOBAL_GROUP ? null : key, events: [...events] },
    };
  }

  private save(): void {
    if (!this.persistEnabled) return;
    if (this.groups.size === 0) {
      if (fs.existsSync(this.stateFile)) fs.rmSync(this.stateFile, { force: true });
      return;
    }
    const payload: PersistedCoalescerState = {
      version: 1,
      target: this.target,
      groups: Array.from(this.groups.values()).map((g) => ({ key: g.key, openedAt: g.openedAt, events: g.events })),
    };
    writeFileAtomic(this.stateFile, `${JSON.stringify(payload)}\n`);
  }

  /** Events buffered when the process died go straight onto the queue (window already lapsed). */
  private recover(): void {
    if (!this.persistEnabled || !fs.existsSync(this.stateFile)) return;
    let parsed: Partial<PersistedCoalescerState>;
    try {
      parsed = JSON.parse(fs.readFileSync(this.stateFile, "utf8")) as Partial<PersistedCoalescerState>;
    } catch (err) {
      this.logger.error("coalescer state unreadable; leaving file in place for inspection", {
        target: this.target,
        stateFile: this.stateFile,
        error: err instanceof Error ? err.message : String(err),
      });
      return;
    }
    for (const g of Array.isArray(parsed.groups) ? parsed.groups : []) {
      if (!g || typeof g.key !== "string" || !Array.isArray(g.events)) continue;
      const events = g.events.filter(
        (e) => e && typeof e.eventId === "string" && !this.sink.hasDone(e.eventId) && !this.sink.isQueued(e.eventId),
      );
      this.groups.set(g.key, { key: g.key, events, openedAt: Number(g.openedAt) || this.now(), timer: null });
    }
    const recovered = this.pendingEvents;
    this.flushAll();
    if (recovered > 0) {
      this.logger.info("recovered coalescer buffer from previous run", { target: this.target, events: recovered });
    }
  }
}
