import { Database } from "bun:sqlite";
import { test, expect } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { nativeEvents, nativeThread } from "../src/native.ts";

test("native revisions have stable identity, explicit routing and no private payload", () => {
  const dir = mkdtempSync(join(tmpdir(), "native-"));
  const path = join(dir, "db");
  const db = new Database(path, { create: true });
  try {
    db.exec(
      "CREATE TABLE native_events(payload TEXT,updated INTEGER); CREATE TABLE native_threads(id TEXT); INSERT INTO native_threads VALUES('parent')",
    );
    const d = {
      missionId: "orbit",
      repo: "natedog23z/game-lab",
      projectId: "mcp:game-lab",
      native: "hill/4/10/retry/1/1",
      missionPhase: "running",
      workflowStatus: "running",
      missionRevision: 2,
      missionWave: 1,
      missionMaxWaves: 4,
      vmCreatesLeft: 1,
      vmMinutesLeft: 20,
      steeringRevision: 0,
      proof: "private",
    };
    for (const row of [
      d,
      { ...d, native: "private" },
      { ...d, missionId: "saved", missionPhase: "stopped-with-progress", workflowStatus: "stopped", missionSha: "a".repeat(40) },
      {
        ...d,
        missionRevision: 3,
        missionPhase: "complete",
        workflowStatus: "completed",
      },
    ])
      db.query("INSERT INTO native_events VALUES (?,1)").run(
        JSON.stringify(row),
      );
    expect(nativeThread(path, { parentThreadId: "parent" })).toBe(true);
    expect(nativeThread(path, { threadId: "other" })).toBe(false);
    const events = nativeEvents(path, "mini");
    expect(events).toHaveLength(3);
    expect(events).toEqual(nativeEvents(path, "mini"));
    expect(events[1]).toMatchObject({
      type: "workflow.run_ended",
      data: { outcome: "stopped-with-progress", workflowStatus: "stopped", missionSha: "a".repeat(40) },
    });
    expect(events[2]).toMatchObject({
      type: "workflow.run_ended",
      data: {
        projectId: "mcp:game-lab",
        workflowRunId: "native-orbit",
        outcome: "complete",
      },
    });
    expect(JSON.stringify(events)).not.toContain("private");
  } finally {
    db.close();
    rmSync(dir, { recursive: true });
  }
});
