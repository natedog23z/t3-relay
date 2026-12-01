import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";

export interface PersistedState {
  version: 1;
  cursors: Record<string, string | null>;
  recentEventIds: Array<{ id: string; at: number }>;
  updatedAt: string;
}

export interface DeadLetterRecord {
  readonly failedAt: string;
  readonly reason: string;
  readonly attempts: number;
  readonly elapsedMs: number;
  readonly payload: unknown;
}

const MAX_RECENT_EVENT_IDS = 5_000;

/**
 * Crash-safe state store persisted atomically to disk.
 * Tracks per-event-type MCP cursors and a bounded set of recently delivered eventIds
 * so deduplication survives restarts.
 */
export class StateStore {
  private readonly stateFile: string;
  private readonly deadLetterFile: string;
  private readonly persistEnabled: boolean;
  private cursors: Record<string, string | null> = {};
  private recentOrder: Array<{ id: string; at: number }> = [];
  private recentSet = new Set<string>();
  private inFlight = new Set<string>();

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
   * Attempts to claim an eventId for delivery. Returns false if already delivered or in flight.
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
   * Marks an event delivered and advances the cursor for its eventType atomically on disk.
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

  appendDeadLetter(record: DeadLetterRecord): void {
    if (!this.persistEnabled) return;
    fs.mkdirSync(path.dirname(this.deadLetterFile), { recursive: true });
    fs.appendFileSync(this.deadLetterFile, `${JSON.stringify(record)}\n`, {
      encoding: "utf8",
      mode: 0o600,
    });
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
    const dir = path.dirname(this.stateFile);
    fs.mkdirSync(dir, { recursive: true });

    const payload: PersistedState = {
      version: 1,
      cursors: this.cursors,
      recentEventIds: this.recentOrder,
      updatedAt: new Date().toISOString(),
    };
    const tmpPath = path.join(
      dir,
      `.${path.basename(this.stateFile)}.${process.pid}.${crypto.randomBytes(6).toString("hex")}.tmp`,
    );
    fs.writeFileSync(tmpPath, `${JSON.stringify(payload, null, 2)}\n`, {
      encoding: "utf8",
      mode: 0o600,
    });
    fs.renameSync(tmpPath, this.stateFile);
  }
}
