import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";

export interface PersistedState {
  version: 1;
  cursors: Record<string, string | null>;
  /**
   * Ingest dedup ring: eventIds already accepted into every target's durable delivery queue
   * (before per-project routing existed this meant "delivered to the single webhook").
   */
  recentEventIds: Array<{ id: string; at: number }>;
  /** threadId -> last known projectId, used to route events whose data.projectId is null. */
  threadProjects?: Record<string, string>;
  /**
   * target name -> last successful delivery of a forwarded (non-relay.*) event, plus the
   * projectIds seen in those deliveries. Drives relay.tick; persisted so the window survives a
   * restart.
   */
  targetActivity?: Record<string, PersistedTargetActivity>;
  updatedAt: string;
}

export interface PersistedTargetActivity {
  /** Epoch ms of the last successful delivery of a forwarded event to this target. */
  lastDeliveredAt: number;
  /** projectId -> epoch ms it was last seen in a successful delivery to this target. */
  projects: Record<string, number>;
}

export interface TargetActivity {
  readonly lastDeliveredAt: number;
  readonly projects: ReadonlyMap<string, number>;
}

export interface DeadLetterRecord {
  readonly failedAt: string;
  readonly reason: string;
  readonly attempts: number;
  readonly elapsedMs: number;
  readonly target?: string;
  readonly payload: unknown;
}

const MAX_RECENT_EVENT_IDS = 5_000;
const MAX_THREAD_PROJECTS = 5_000;
const MAX_PROJECTS_PER_TARGET = 500;

/** Atomically replaces `file` with `content` (tmp file + rename), mode 0600. */
export function writeFileAtomic(file: string, content: string): void {
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true });
  const tmpPath = path.join(
    dir,
    `.${path.basename(file)}.${process.pid}.${crypto.randomBytes(6).toString("hex")}.tmp`,
  );
  fs.writeFileSync(tmpPath, content, { encoding: "utf8", mode: 0o600 });
  fs.renameSync(tmpPath, file);
}

export function appendDeadLetterFile(file: string, record: DeadLetterRecord): void {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.appendFileSync(file, `${JSON.stringify(record)}\n`, { encoding: "utf8", mode: 0o600 });
}

/**
 * Crash-safe state store persisted atomically to disk.
 * Tracks per-event-type MCP cursors, a bounded set of recently ingested eventIds (so
 * deduplication survives restarts), the threadId -> projectId routing cache and per-target
 * relay.tick activity (last forwarded-event delivery and projectIds seen).
 * Per-target delivery state lives in TargetQueue files (see delivery.ts).
 */
export class StateStore {
  private readonly stateFile: string;
  private readonly deadLetterFile: string;
  readonly persistEnabled: boolean;
  private cursors: Record<string, string | null> = {};
  private recentOrder: Array<{ id: string; at: number }> = [];
  private recentSet = new Set<string>();
  private inFlight = new Set<string>();
  private threadProjects = new Map<string, string>();
  private targetActivity = new Map<string, { lastDeliveredAt: number; projects: Map<string, number> }>();

  constructor(options: {
    readonly stateFile: string;
    readonly deadLetterFile: string;
    readonly persistEnabled?: boolean;
  }) {
    this.stateFile = options.stateFile;
    this.deadLetterFile = options.deadLetterFile;
    this.persistEnabled = options.persistEnabled ?? true;
    this.load();
  }

  get stateDir(): string {
    return path.dirname(this.stateFile);
  }

  private load(): void {
    if (!fs.existsSync(this.stateFile)) return;
    const raw = fs.readFileSync(this.stateFile, "utf8").trim();
    if (!raw) return;

    const parsed = JSON.parse(raw) as Partial<PersistedState>;
    if (parsed.cursors && typeof parsed.cursors === "object") {
      for (const [k, v] of Object.entries(parsed.cursors)) {
        if (typeof v === "string" || v === null) {
          this.cursors[k] = v;
        }
      }
    }
    if (Array.isArray(parsed.recentEventIds)) {
      for (const entry of parsed.recentEventIds) {
        if (entry && typeof entry.id === "string" && !this.recentSet.has(entry.id)) {
          this.recentSet.add(entry.id);
          this.recentOrder.push({
            id: entry.id,
            at: typeof entry.at === "number" ? entry.at : Date.now(),
          });
        }
      }
      this.trimRecent();
    }
    if (parsed.threadProjects && typeof parsed.threadProjects === "object") {
      for (const [threadId, projectId] of Object.entries(parsed.threadProjects)) {
        if (typeof projectId === "string") this.threadProjects.set(threadId, projectId);
      }
    }
    if (parsed.targetActivity && typeof parsed.targetActivity === "object") {
      for (const [target, entry] of Object.entries(parsed.targetActivity)) {
        if (!entry || typeof entry.lastDeliveredAt !== "number") continue;
        const projects = new Map<string, number>();
        if (entry.projects && typeof entry.projects === "object") {
          for (const [projectId, at] of Object.entries(entry.projects)) {
            if (typeof at === "number") projects.set(projectId, at);
          }
        }
        this.targetActivity.set(target, { lastDeliveredAt: entry.lastDeliveredAt, projects });
      }
    }
  }

  getCursor(eventType: string): string | null {
    return this.cursors[eventType] ?? null;
  }

  getAllCursors(): Record<string, string | null> {
    return { ...this.cursors };
  }

  hasDelivered(eventId: string): boolean {
    return this.recentSet.has(eventId);
  }

  /**
   * Attempts to claim an eventId for ingest. Returns false if already ingested or in flight.
   */
  beginDelivery(eventId: string): boolean {
    if (this.recentSet.has(eventId) || this.inFlight.has(eventId)) {
      return false;
    }
    this.inFlight.add(eventId);
    return true;
  }

  abortDelivery(eventId: string): void {
    this.inFlight.delete(eventId);
  }

  /**
   * Marks an event ingested (durably queued for all its targets) and advances the cursor for
   * its eventType atomically on disk.
   */
  recordDelivered(eventType: string, eventId: string, cursor?: string | null): void {
    this.inFlight.delete(eventId);
    if (!this.recentSet.has(eventId)) {
      this.recentSet.add(eventId);
      this.recentOrder.push({ id: eventId, at: Date.now() });
      this.trimRecent();
    }
    if (cursor !== undefined) {
      this.cursors[eventType] = cursor;
    }
    this.save();
  }

  /**
   * Updates the cursor for an event type (e.g. on initial active, heartbeat, or empty poll)
   * without recording an eventId. Only writes to disk when the value changes.
   */
  setCursor(eventType: string, cursor: string | null): void {
    if (this.cursors[eventType] === cursor) return;
    this.cursors[eventType] = cursor;
    this.save();
  }

  getThreadProject(threadId: string): string | null {
    return this.threadProjects.get(threadId) ?? null;
  }

  /**
   * Remembers threadId -> projectId (LRU-bounded). Persisted on the next save, which always
   * happens right after ingest via recordDelivered.
   */
  rememberThreadProject(threadId: string, projectId: string): void {
    if (this.threadProjects.get(threadId) === projectId) {
      // Refresh recency.
      this.threadProjects.delete(threadId);
      this.threadProjects.set(threadId, projectId);
      return;
    }
    this.threadProjects.delete(threadId);
    this.threadProjects.set(threadId, projectId);
    while (this.threadProjects.size > MAX_THREAD_PROJECTS) {
      const oldest = this.threadProjects.keys().next().value;
      if (oldest === undefined) break;
      this.threadProjects.delete(oldest);
    }
  }

  /**
   * Records a successful delivery of a forwarded event to `target` at `at` (epoch ms), with the
   * event's projectId when known. Persisted immediately so the relay.tick window survives a
   * restart. Callers must not record relay.* events or failed deliveries.
   */
  recordTargetActivity(target: string, projectId: string | null, at: number): void {
    let entry = this.targetActivity.get(target);
    if (!entry) {
      entry = { lastDeliveredAt: at, projects: new Map() };
      this.targetActivity.set(target, entry);
    }
    entry.lastDeliveredAt = Math.max(entry.lastDeliveredAt, at);
    if (projectId) {
      entry.projects.delete(projectId);
      entry.projects.set(projectId, at);
      while (entry.projects.size > MAX_PROJECTS_PER_TARGET) {
        const oldest = entry.projects.keys().next().value;
        if (oldest === undefined) break;
        entry.projects.delete(oldest);
      }
    }
    this.save();
  }

  getTargetActivity(target: string): TargetActivity | null {
    const entry = this.targetActivity.get(target);
    if (!entry) return null;
    return { lastDeliveredAt: entry.lastDeliveredAt, projects: new Map(entry.projects) };
  }

  /** Drops activity older than `cutoff` (epoch ms). Saves only when something changed. */
  pruneTargetActivity(cutoff: number): void {
    let changed = false;
    for (const [target, entry] of this.targetActivity) {
      if (entry.lastDeliveredAt < cutoff) {
        this.targetActivity.delete(target);
        changed = true;
        continue;
      }
      for (const [projectId, at] of entry.projects) {
        if (at < cutoff) {
          entry.projects.delete(projectId);
          changed = true;
        }
      }
    }
    if (changed) this.save();
  }

  appendDeadLetter(record: DeadLetterRecord): void {
    if (!this.persistEnabled) return;
    appendDeadLetterFile(this.deadLetterFile, record);
  }

  private trimRecent(): void {
    while (this.recentOrder.length > MAX_RECENT_EVENT_IDS) {
      const oldest = this.recentOrder.shift();
      if (oldest) {
        this.recentSet.delete(oldest.id);
      }
    }
  }

  private save(): void {
    if (!this.persistEnabled) return;
    const payload: PersistedState = {
      version: 1,
      cursors: this.cursors,
      recentEventIds: this.recentOrder,
      threadProjects: Object.fromEntries(this.threadProjects),
      targetActivity: Object.fromEntries(
        Array.from(this.targetActivity, ([target, entry]) => [
          target,
          { lastDeliveredAt: entry.lastDeliveredAt, projects: Object.fromEntries(entry.projects) },
        ]),
      ),
      updatedAt: new Date().toISOString(),
    };
    writeFileAtomic(this.stateFile, `${JSON.stringify(payload, null, 2)}\n`);
  }
}
