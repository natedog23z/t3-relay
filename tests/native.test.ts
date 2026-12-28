import { Database } from "bun:sqlite";
import { test, expect } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { SanitizedEvent } from "../src/claudeRoutine.ts";
import { loadConfig } from "../src/config.ts";
import { DeliveryDispatcher } from "../src/delivery.ts";
import { createTargetForwarder } from "../src/forwarders.ts";
import { RotatingLogger } from "../src/logger.ts";
import { McpEventsClient } from "../src/mcpClient.ts";
import { nativeEvents, nativeThread } from "../src/native.ts";
import { T3Relay } from "../src/relay.ts";
import type { ResolvedTarget } from "../src/routing.ts";
import { StateStore } from "../src/state.ts";
import type { OutboundRelayEvent } from "../src/webhook.ts";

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

const SHA_A = "a".repeat(40);
const SHA_B = "b".repeat(40);
const base = {
  missionId: "orbit",
  repo: "acme/store.front",
  projectId: "mcp:project-alpha",
  native: "code/1/5/none/0/1",
  missionPhase: "running",
  workflowStatus: "running",
  missionRevision: 1,
  missionWave: 1,
  missionMaxWaves: 3,
  vmCreatesLeft: 0,
  vmMinutesLeft: 4,
  steeringRevision: 0,
};
const metadata = {
  publishMode: "pr-safe",
  itemId: "Slice_2.b-1",
  prNumber: 42,
  prUrl: "https://github.com/acme/store.front/pull/42",
  compareUrl: `https://github.com/acme/store.front/compare/${SHA_A}...${SHA_B}`,
  publishedSha: SHA_A,
  mergeSha: SHA_B,
  qaRounds: 3,
  qaCapped: true,
  followUpCount: 2,
};

/** A temporary Mission database using the kit's schema (one row per Mission). */
function missionDb() {
  const dir = mkdtempSync(join(tmpdir(), "native-"));
  const path = join(dir, "missions.db");
  const db = new Database(path, { create: true });
  db.exec(
    "CREATE TABLE native_events(id TEXT PRIMARY KEY, payload TEXT NOT NULL, updated INTEGER NOT NULL); CREATE TABLE native_threads(id TEXT PRIMARY KEY)",
  );
  return {
    dir,
    path,
    put: (row: Record<string, unknown>, id = String(row.missionId)) =>
      db.query("INSERT OR REPLACE INTO native_events VALUES (?,?,1)").run(id, JSON.stringify(row)),
    addThread: (id: string) => db.query("INSERT INTO native_threads VALUES (?)").run(id),
    close: () => {
      db.close();
      rmSync(dir, { recursive: true });
    },
  };
}

/** The event data for one stored row, or undefined when the row is dropped. */
function project(row: Record<string, unknown>) {
  const db = missionDb();
  try {
    db.put(row, "row");
    const [event] = nativeEvents(db.path, "mini");
    return event && { type: event.type, data: event.data as Record<string, unknown> };
  } finally {
    db.close();
  }
}

test("accepts any owner/repo and drops malformed ones", () => {
  for (const repo of ["natedog23z/game-lab", "acme/store.front", "a-b_c/d", `${"o".repeat(39)}/${"r".repeat(100)}`])
    expect(project({ ...base, repo })?.data.repo).toBe(repo);
  for (const repo of [
    undefined, null, 7, ["acme/app"], "", "acme", "acme/", "/app", "acme/app/extra", "acme/app\n", "acme/my app",
    "ac.me/app", "https://github.com/acme/app", `${"o".repeat(40)}/r`, `o/${"r".repeat(101)}`,
  ])
    expect(project({ ...base, repo })).toBeUndefined();
});

test("accepts every current role plus the older qa role", () => {
  for (const role of ["plan", "code", "hill", "review", "browser-qa", "qa", "publish", "idle"])
    expect(project({ ...base, native: `${role}/1/5/none/1/2` })?.data.native).toBe(`${role}/1/5/none/1/2`);
  for (const native of ["browser/1/5/none/0/1", "xreview/1/5/none/0/1", "publish/1/5/free text/0/1", "review/1/5/none/0/1\n"])
    expect(project({ ...base, native })).toBeUndefined();
});

test("maps active phases to progress and terminal phases to run_ended", () => {
  for (const missionPhase of [
    "deciding", "running", "final-qa", "publishing", "awaiting-ci", "paused", "blocked", "cleanup-pending",
  ]) {
    const event = project({ ...base, missionPhase });
    expect(event).toMatchObject({ type: "workflow.state_synced", data: { missionPhase } });
    expect(event?.data.outcome).toBeUndefined();
  }
  for (const missionPhase of [
    "complete", "landed", "merged", "ready-for-owner", "qa-p0-blocker", "incomplete", "stopped-with-progress", "cancelled",
  ])
    expect(project({ ...base, missionPhase, workflowStatus: "completed" })).toMatchObject({
      type: "workflow.run_ended",
      data: { workflow: "run-mission", workflowRunId: "native-orbit", missionPhase, outcome: missionPhase },
    });
  for (const missionPhase of ["shipped", "constructor", "", null, ["landed"]])
    expect(project({ ...base, missionPhase })).toBeUndefined();
});

test("passes valid metadata and adds no keys for older payloads", () => {
  expect(project({ ...base, ...metadata })?.data).toMatchObject(metadata);
  for (const publishMode of ["candidate", "trunk", "pr-safe", "pr-auto"])
    expect(project({ ...base, publishMode })?.data.publishMode).toBe(publishMode);
  // Zero and false are values, not absence.
  expect(project({ ...base, qaRounds: 0, qaCapped: false, followUpCount: 0 })?.data).toMatchObject({
    qaRounds: 0, qaCapped: false, followUpCount: 0,
  });
  const old = project({ ...base, repo: "natedog23z/game-lab", native: "qa/4/10/none/1/0", missionPhase: "complete" })!;
  for (const key of [...Object.keys(metadata), "missionSha"]) expect(old.data).not.toHaveProperty(key);
});

test("omits invalid metadata without dropping the event or its valid fields", () => {
  const invalid: Record<string, unknown[]> = {
    publishMode: ["yolo", "pr-safe ", "PR-SAFE", ["trunk"], null],
    itemId: ["", "two words", "slice/2", "slice\n", "x".repeat(65), 7, { id: "slice" }],
    prNumber: [0, -1, 1.5, "42", 2 ** 53, null],
    prUrl: [
      "http://github.com/acme/app/pull/1", "https://github.com.evil.test/acme/app/pull/1", "https://evil.test/acme/app/pull/1",
      "https://github.com/acme/app/pull/1?token=x", "https://github.com/acme/app/pull/1#merge now", "https://github.com/acme/app/pull/1\n",
      "//github.com/acme/app/pull/1", "javascript:alert(1)", ["https://github.com/acme/app/pull/1"],
    ],
    compareUrl: [
      `https://github.com/acme/app/compare/main...${SHA_B}`, `https://github.com/acme/app/compare/${SHA_A}..${SHA_B}`,
      `https://github.com/acme/app/compare/${SHA_A}...${SHA_B}?x=1`,
    ],
    publishedSha: ["a".repeat(39), "a".repeat(41), "A".repeat(40), "g".repeat(40), `${SHA_A}\n`, [SHA_A]],
    mergeSha: ["HEAD", "B".repeat(40), null],
    missionSha: ["none", "A".repeat(40)],
    qaRounds: [-1, 4, 1.5, "3", true],
    qaCapped: ["true", 1, null],
    followUpCount: [-1, 201, 2.5, "2"],
  };
  for (const [key, values] of Object.entries(invalid))
    for (const value of values) {
      const { [key]: _, ...valid } = { ...metadata, missionSha: SHA_A } as Record<string, unknown>;
      const event = project({ ...base, ...valid, [key]: value });
      expect(event?.data).toMatchObject(valid);
      expect(event?.data).not.toHaveProperty(key);
    }
  const text = JSON.stringify(project({ ...base, ...metadata, followUpIssues: ["leak"], title: "leak", token: "leak" }));
  expect(text).not.toContain("leak");
});

/** A relay with real adapters, one enriched Board and one routine using the workflow filter. */
async function withRelay(
  run: (ctx: {
    db: ReturnType<typeof missionDb>;
    board: OutboundRelayEvent[];
    routine: SanitizedEvent[];
    emit: (type: string, data: Record<string, unknown>) => Promise<void>;
    sync: () => Promise<void>;
  }) => Promise<void>,
) {
  const db = missionDb();
  const envFile = join(db.dir, "empty.env");
  writeFileSync(envFile, "");
  const config = loadConfig({ envFile, env: {}, stateFile: join(db.dir, "state.json") });
  const state = new StateStore({ stateFile: config.stateFile, deadLetterFile: config.deadLetterFile, persistEnabled: false });
  const logger = new RotatingLogger({ alsoConsole: false });
  const target = { secret: "test", deadLetterFile: join(db.dir, "dead.ndjson") };
  const targets: ResolvedTarget[] = [
    { ...target, name: "t3-board", url: "https://board.example/hook", enrich: true },
    { ...target, name: "manager", url: "https://routine.example/fire", adapter: "claude-routine", filter: "workflow", coalesceMs: 0 },
  ];
  const board: OutboundRelayEvent[] = [];
  const routine: SanitizedEvent[] = [];
  const fetchImpl = (async (url: string | URL | Request, init?: RequestInit) => {
    const body = JSON.parse(String(init?.body));
    if (String(url).startsWith("https://board.example")) board.push(body);
    else routine.push(JSON.parse(body.text));
    return new Response("", { status: 200 });
  }) as unknown as typeof fetch;
  const dispatcher = new DeliveryDispatcher(targets, {
    stateDir: state.stateDir, logger, maxRetryMs: 100, persistEnabled: false,
    makeForwarder: (t) => createTargetForwarder(t, { ...config, dryRun: false }, logger, { fetchImpl }),
  });
  const names = targets.map((t) => t.name);
  const relay = new T3Relay({
    config, state, logger, dispatcher, client: new McpEventsClient({ url: config.t3McpUrl }),
    routing: { targets, routes: new Map([["mcp:project-alpha", names]]), defaultTargets: names },
    workflowReader: { async listRuns() { return []; }, async readRun() { return null; } },
  });
  const previous = process.env.T3_NATIVE_MISSION_DB;
  process.env.T3_NATIVE_MISSION_DB = db.path;
  dispatcher.start();
  let id = 0;
  try {
    await run({
      db, board, routine,
      emit: async (type, data) => {
        await relay["processOccurrence"](type, {
          eventId: `e${++id}`, timestamp: new Date(0).toISOString(), name: type, data,
        }, new AbortController().signal);
        await dispatcher.waitForIdle();
      },
      sync: async () => {
        await relay.syncWorkflows();
        await dispatcher.waitForIdle();
      },
    });
  } finally {
    await dispatcher.stop();
    if (previous === undefined) delete process.env.T3_NATIVE_MISSION_DB;
    else process.env.T3_NATIVE_MISSION_DB = previous;
    db.close();
  }
}

test("terminal Missions reach the Board and the workflow-filtered routine with metadata", () =>
  withRelay(async ({ db, board, routine, sync }) => {
    db.put({ ...base, missionPhase: "awaiting-ci", native: "publish/1/5/none/1/0" });
    await sync();
    expect(board).toHaveLength(1);
    expect(routine).toHaveLength(0);

    db.put({
      ...base, ...metadata, missionSha: SHA_A, missionRevision: 2, missionPhase: "ready-for-owner", workflowStatus: "completed",
      title: "private brief", followUpIssues: ["private issue"],
    });
    await sync();
    await sync();
    expect(board).toHaveLength(2);
    expect(board[1]).toMatchObject({
      type: "workflow.run_ended",
      data: { ...metadata, missionSha: SHA_A, repo: "acme/store.front", outcome: "ready-for-owner" },
    });
    expect(routine).toHaveLength(1);
    expect(routine[0]).toMatchObject({ type: "workflow.run_ended", eventId: "native-orbit:2" });
    expect(routine[0]!.data).toEqual({
      projectId: "mcp:project-alpha", workflowRunId: "native-orbit", workflow: "run-mission",
      outcome: "ready-for-owner", missionSha: SHA_A, ...metadata,
    });

    // Cross-repo PR/compare URLs are omitted instead of forwarded.
    db.put({
      ...base, missionRevision: 3, missionPhase: "landed", workflowStatus: "completed",
      prUrl: "https://github.com/other/repo/pull/99",
      compareUrl: `https://github.com/other/repo/compare/${SHA_A}...${SHA_B}`,
    });
    await sync();
    expect(board[2]!.data).not.toHaveProperty("prUrl");
    expect(board[2]!.data).not.toHaveProperty("compareUrl");

    // An unmapped project never falls back to the default targets.
    db.put({ ...base, missionId: "elsewhere", projectId: "mcp:project-beta", missionPhase: "landed" });
    await sync();
    expect(board).toHaveLength(3);
    expect(routine).toHaveLength(2);
    expect(JSON.stringify([board, routine])).not.toContain("private");
  }));

test("pr.watch_wake from a Mission thread wakes the mapped routine while other thread events stay quiet", () =>
  withRelay(async ({ db, board, routine, emit }) => {
    db.addThread("parent");
    db.addThread("stray");
    const { prNumber, prUrl } = metadata;
    await emit("thread.run_settled", { threadId: "parent", projectId: "mcp:project-alpha", title: "private" });
    await emit("thread.needs_input", { threadId: "child", parentThreadId: "parent", projectId: "mcp:project-alpha" });
    expect(board).toHaveLength(0);
    expect(routine).toHaveLength(0);

    // The project comes from the settled event above when the wake does not name one.
    await emit("pr.watch_wake", { threadId: "parent", prNumber, prUrl, comment: "private comment" });
    expect(board).toHaveLength(0);
    expect(routine).toHaveLength(1);
    expect(routine[0]).toMatchObject({ type: "pr.watch_wake" });
    expect(routine[0]!.data).toEqual({ threadId: "parent", prNumber, prUrl });

    await emit("pr.watch_wake", { threadId: "stray", projectId: "mcp:project-beta", prNumber });
    expect(routine).toHaveLength(1);

    // Ordinary threads keep their existing delivery to both targets.
    await emit("pr.watch_wake", { threadId: "ordinary", projectId: "mcp:project-alpha", prNumber });
    expect(board).toHaveLength(1);
    expect(routine).toHaveLength(2);
  }));
