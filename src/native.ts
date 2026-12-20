import { Database } from "bun:sqlite";
import type { OutboundRelayEvent } from "./webhook.ts";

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
        d.repo !== "natedog23z/game-lab" ||
        typeof d.missionId !== "string" ||
        !/^[a-z][a-z0-9-]{0,39}$/.test(d.missionId) ||
        typeof d.projectId !== "string" ||
        !/^(?:mcp:)?[\w.-]{1,150}$/.test(d.projectId) ||
        typeof d.native !== "string" ||
        !/^(plan|code|hill|qa|idle)\/\d{1,6}\/\d{1,6}\/(none|cleanup|blocked|wake|retry|failed)\/[01]\/\d$/.test(
          d.native,
        ) ||
        !["running", "paused", "completed", "stopped", "cancelled"].includes(
          d.workflowStatus,
        ) ||
        ![
          "deciding",
          "running",
          "final-qa",
          "paused",
          "blocked",
          "cleanup-pending",
          "incomplete",
          "stopped-with-progress",
          "cancelled",
          "complete",
        ].includes(d.missionPhase)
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
      const terminal = ["complete", "cancelled", "incomplete", "stopped-with-progress"].includes(
        missionPhase,
      );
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
          missionSha:
            typeof d.missionSha === "string" &&
            /^[a-f0-9]{40}$/.test(d.missionSha)
              ? d.missionSha
              : undefined,
        },
      });
    }
    return events;
  });
}
