import { Database } from "bun:sqlite";
import type { OutboundRelayEvent } from "./webhook.ts";

const REPO_RE = /^[\w-]{1,39}\/[\w.-]{1,100}$/;
const SHA_RE = /^[a-f0-9]{40}$/;
// role/used/reserved/reason/evidence/live. Older snapshots use the qa role.
const NATIVE_RE =
  /^(plan|code|hill|review|browser-qa|qa|publish|idle)\/\d{1,6}\/\d{1,6}\/(none|cleanup|blocked|wake|retry|failed)\/[01]\/\d$/;
const ACTIVE_PHASES: ReadonlySet<unknown> = new Set([
  "deciding",
  "running",
  "final-qa",
  "publishing",
  "awaiting-ci",
  "paused",
  "blocked",
  "cleanup-pending",
]);
const TERMINAL_PHASES: ReadonlySet<unknown> = new Set([
  "complete",
  "landed",
  "merged",
  "ready-for-owner",
  "qa-p0-blocker",
  "incomplete",
  "stopped-with-progress",
  "cancelled",
]);

const matches = (re: RegExp) => (v: unknown) => typeof v === "string" && re.test(v);
const intBetween = (min: number, max: number) => (v: unknown) =>
  Number.isSafeInteger(v) && (v as number) >= min && (v as number) <= max;

// Optional public metadata. An invalid value is omitted without dropping the event.
const OPTIONAL_FIELDS: Readonly<Record<string, (v: unknown, repo: string) => boolean>> = {
  missionSha: matches(SHA_RE),
  publishMode: matches(/^(candidate|trunk|pr-safe|pr-auto)$/),
  itemId: matches(/^[A-Za-z0-9._-]{1,64}$/),
  prNumber: intBetween(1, Number.MAX_SAFE_INTEGER),
  prUrl: (v, repo) =>
    typeof v === "string" &&
    /^https:\/\/github\.com\/[\w-]{1,39}\/[\w.-]{1,100}\/pull\/\d+$/.test(v) &&
    v.startsWith(`https://github.com/${repo}/pull/`),
  compareUrl: (v, repo) =>
    typeof v === "string" &&
    /^https:\/\/github\.com\/[\w-]{1,39}\/[\w.-]{1,100}\/compare\/[a-f0-9]{40}\.\.\.[a-f0-9]{40}$/.test(v) &&
    v.startsWith(`https://github.com/${repo}/compare/`),
  publishedSha: matches(SHA_RE),
  mergeSha: matches(SHA_RE),
  qaRounds: intBetween(0, 3),
  qaCapped: (v) => typeof v === "boolean",
  followUpCount: intBetween(0, 200),
};

// Read only the public projection and suppression index, never the private card or evidence.
function read<T>(path: string, fn: (db: Database) => T): T {
  const db = new Database(path, { readonly: true });
  try {
    db.exec("PRAGMA busy_timeout=2000");
    return fn(db);
  } finally {
    db.close();
  }
}
export function nativeThread(path: string, data: unknown): boolean {
  if (!data || typeof data !== "object") return false;
  const d = data as Record<string, unknown>;
  const ids = [d.threadId, d.parentThreadId].filter(
    (v): v is string => typeof v === "string",
  );
  return (
    ids.length > 0 &&
    read(path, (db) =>
      ids.some(
        (id) => !!db.query("SELECT 1 FROM native_threads WHERE id=?").get(id),
      ),
    )
  );
}
export function nativeEvents(
  path: string,
  machine: string,
): OutboundRelayEvent[] {
  return read(path, (db) => {
    const events: OutboundRelayEvent[] = [];
    for (const row of db
      .query<{ payload: string; updated: number }, []>(
        "SELECT payload, updated FROM native_events",
      )
      .all()) {
      let d;
      try {
        d = JSON.parse(row.payload);
      } catch {
        continue;
      }
      if (
        !d ||
        typeof d.repo !== "string" ||
        !REPO_RE.test(d.repo) ||
        typeof d.missionId !== "string" ||
        !/^[a-z][a-z0-9-]{0,39}$/.test(d.missionId) ||
        typeof d.projectId !== "string" ||
        !/^(?:mcp:)?[\w.-]{1,150}$/.test(d.projectId) ||
        typeof d.native !== "string" ||
        !NATIVE_RE.test(d.native) ||
        !["running", "paused", "completed", "stopped", "cancelled"].includes(
          d.workflowStatus,
        ) ||
        !(ACTIVE_PHASES.has(d.missionPhase) || TERMINAL_PHASES.has(d.missionPhase))
      )
        continue;
      const {
        missionId,
        projectId,
        repo,
        native,
        missionPhase,
        workflowStatus,
        missionRevision,
        missionWave,
        missionMaxWaves,
        vmCreatesLeft,
        vmMinutesLeft,
        steeringRevision,
      } = d;
      if (
        ![
          missionRevision,
          missionWave,
          missionMaxWaves,
          vmCreatesLeft,
          vmMinutesLeft,
          steeringRevision,
        ].every((v) => Number.isSafeInteger(v) && v >= 0)
      )
        continue;
      const terminal = TERMINAL_PHASES.has(missionPhase);
      const workflowRunId = "native-" + missionId;
      events.push({
        source: "t3-relay",
        machine,
        eventId: workflowRunId + ":" + missionRevision,
        type: terminal ? "workflow.run_ended" : "workflow.state_synced",
        timestamp: new Date(row.updated).toISOString(),
        data: {
          workflow: "run-mission",
          workflowRunId,
          missionId,
          projectId,
          repo,
          native,
          missionPhase,
          workflowStatus,
          missionRevision,
          missionWave,
          missionMaxWaves,
          vmCreatesLeft,
          vmMinutesLeft,
          steeringRevision,
          outcome: terminal ? missionPhase : undefined,
          ...Object.fromEntries(
            Object.entries(OPTIONAL_FIELDS)
              .filter(([key, valid]) => valid(d[key], repo))
              .map(([key]) => [key, d[key]]),
          ),
        },
      });
    }
    return events;
  });
}
