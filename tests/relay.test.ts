import { Database } from "bun:sqlite";
import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { loadConfig, parseDotEnv } from "../src/config.ts";
import { testRelay } from "./testRelay.ts";
import { RotatingLogger } from "../src/logger.ts";
import { McpEventsClient } from "../src/mcpClient.ts";
import { MockT3McpServer, waitFor } from "./helpers.ts";
import { DeliveryDispatcher } from "../src/delivery.ts";
import { buildSubscriptionArguments, T3Relay } from "../src/relay.ts";
import { buildRoutingTable, type ResolvedTarget } from "../src/routing.ts";
import { StateStore } from "../src/state.ts";
import { signPayload, verifySignature, WebhookForwarder, type OutboundRelayEvent } from "../src/webhook.ts";

// Keep tests independent of any real ~/.config/t3-relay/routes.json on this machine.
const NO_ROUTES_FILE = path.join(os.tmpdir(), "t3-relay-test-no-routes", "routes.json");
// Never fall back to the repo .env (real secrets) inside tests.
const EMPTY_ENV_FILE = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "t3-relay-test-env-")), "empty.env");
fs.writeFileSync(EMPTY_ENV_FILE, "");

const tempDirs: string[] = [];
function makeTempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "t3-relay-test-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("config & signing", () => {
  it("parses .env files cleanly", () => {
    const parsed = parseDotEnv(`
      # comment
      T3_MCP_URL=http://127.0.0.1:3773/mcp
      export T3_MCP_TOKEN="super-secret-value"
      EVENT_TYPES='thread.run_settled,thread.needs_input'
    `);
    expect(parsed.T3_MCP_URL).toBe("http://127.0.0.1:3773/mcp");
    expect(parsed.T3_MCP_TOKEN).toBe("super-secret-value");
    expect(parsed.EVENT_TYPES).toBe("thread.run_settled,thread.needs_input");
  });

  it("enforces https webhook unless ALLOW_INSECURE_WEBHOOK=true", () => {
    const routes = {
      targets: [{ name: "test", url: "http://127.0.0.1:9999/hook", keychainService: "test" }],
      routes: {},
      default: ["test"],
    };
    const config = loadConfig({ envFile: EMPTY_ENV_FILE, env: {} });
    const options = { routes, secretResolver: () => "test" };
    expect(() => buildRoutingTable(config, options)).toThrow(/https:/);
    expect(buildRoutingTable({ ...config, allowInsecureWebhook: true }, options).targets[0]?.url)
      .toBe(routes.targets[0]!.url);
  });

  it("signs and verifies raw body with HMAC-SHA256", () => {
    const body = JSON.stringify({ source: "t3-relay", eventId: "evt_1" });
    const sig = signPayload(body, "my-secret");
    expect(sig.startsWith("sha256=")).toBe(true);
    expect(verifySignature(body, "my-secret", sig)).toBe(true);
    expect(verifySignature(body, "wrong-secret", sig)).toBe(false);
    expect(verifySignature(`${body} `, "my-secret", sig)).toBe(false);
  });

  it("builds includeSubagentChildren=true subscription args", () => {
    expect(
      buildSubscriptionArguments({
        name: "thread.run_settled",
        delivery: ["push", "poll"],
        inputSchema: { type: "object", properties: { includeSubagentChildren: { type: "boolean" } } },
      }),
    ).toEqual({ includeSubagentChildren: true });

    expect(
      buildSubscriptionArguments(
        {
          name: "thread.run_settled",
          delivery: ["push", "poll"],
          inputSchema: { type: "object", properties: { includeSubagentChildren: { type: "boolean" } } },
        },
        new Set(["thread.run_settled"]),
      ),
    ).toEqual({ includeSubagentChildren: false });

    expect(
      buildSubscriptionArguments({
        name: "custom.event",
        delivery: ["push"],
        inputSchema: { type: "object", properties: { channelId: { type: "string" } } },
      }),
    ).toEqual({});
  });
});

describe("rotating logger", () => {
  it("rotates log files when exceeding maxBytes", () => {
    const dir = makeTempDir();
    const logFile = path.join(dir, "t3-relay.log");
    const logger = new RotatingLogger({
      logFile,
      maxBytes: 200,
      maxFiles: 3,
      alsoConsole: false,
    });

    for (let i = 0; i < 20; i++) {
      logger.info(`log line ${i} padding to force rotation cleanly`, {
        token: "should-be-redacted",
      });
    }

    expect(fs.existsSync(logFile)).toBe(true);
    expect(fs.existsSync(`${logFile}.1`)).toBe(true);
    const content = fs.readFileSync(logFile, "utf8");
    expect(content).toContain("[REDACTED]");
    expect(content).not.toContain("should-be-redacted");
  });
});

describe("end-to-end relay behavior with mock SEP-3415 server", () => {
  it("streams live events, signs payloads, persists cursors, and resumes missed events after restart", async () => {
    const dir = makeTempDir();
    const stateFile = path.join(dir, "state.json");
    const deadLetterFile = path.join(dir, "dead-letter.ndjson");
    const secret = "test-webhook-secret-xyz";

    const mcp = new MockT3McpServer();
    const mcpUrl = await mcp.listen();

    const received: Array<{ event: OutboundRelayEvent; sigValid: boolean; hubSigValid: boolean }> = [];
    const webhookServer = http.createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        const raw = Buffer.concat(chunks).toString("utf8");
        const sig = String(req.headers["x-relay-signature"] ?? "");
        const hubSig = String(req.headers["x-hub-signature-256"] ?? "");
        received.push({
          event: JSON.parse(raw) as OutboundRelayEvent,
          sigValid: verifySignature(raw, secret, sig),
          hubSigValid: hubSig === sig && verifySignature(raw, secret, hubSig),
        });
        res.writeHead(200);
        res.end("ok");
      });
    });
    await new Promise<void>((resolve) => webhookServer.listen(0, "127.0.0.1", resolve));
    const whAddr = webhookServer.address();
    if (!whAddr || typeof whAddr === "string") throw new Error("Failed to bind webhook");
    const webhookUrl = `http://127.0.0.1:${whAddr.port}/hook`;

    const makeRelay = () => {
      const logger = new RotatingLogger({ alsoConsole: false });
      const config = loadConfig({
        envFile: EMPTY_ENV_FILE,
        env: {
          T3_MCP_URL: mcpUrl,
          ROUTES_FILE: NO_ROUTES_FILE,
          T3_MCP_TOKEN: mcp.token,
          ALLOW_INSECURE_WEBHOOK: "true",
          HEARTBEAT_MS: "2000",
          POLL_INTERVAL_MS: "300",
          GAP_COALESCE_MS: "50",
        },
        stateFile,
      });
      const state = new StateStore({ stateFile, deadLetterFile, persistEnabled: true });
      const client = new McpEventsClient({ url: mcpUrl, token: mcp.token });
      const forwarder = new WebhookForwarder({
        webhookUrl,
        webhookSecret: secret,
        dryRun: false,
        maxRetryMs: 10_000,
        requestTimeoutMs: 2_000,
        initialBackoffMs: 50,
        logger,
      });
      return testRelay({ config, client, state, logger }, forwarder);
    };

    try {
      const relay1 = makeRelay();
      relay1.start();

      // Wait until both event types have opened streams. Default config: run_settled is
      // parent-only, needs_input still includes subagent children.
      await waitFor(() => (mcp.streamRequests.length >= 2 ? true : undefined));
      for (const r of mcp.streamRequests) {
        expect(r.args.includeSubagentChildren).toBe(r.name !== "thread.run_settled");
      }

      // Publish live events
      mcp.publish("thread.run_settled", { threadId: "t1", outcome: "completed" });
      mcp.publish("thread.needs_input", { threadId: "t1", kind: "question" });

      await waitFor(() => (received.length >= 2 ? true : undefined));
      expect(received.every((r) => r.sigValid && r.hubSigValid)).toBe(true);
      expect(received.map((r) => r.event.type).sort()).toEqual([
        "thread.needs_input",
        "thread.run_settled",
      ]);
      expect(received[0]!.event.source).toBe("t3-relay");
      expect(received[0]!.event.machine).toBe("mac-mini");

      // Stop relay1, emit an event while offline, then restart relay2 and verify cursor resume!
      await relay1.stop();
      const missed = mcp.publish("thread.run_settled", {
        threadId: "t2-offline",
        outcome: "completed",
      });

      const relay2 = makeRelay();
      relay2.start();

      const replayed = await waitFor(() =>
        received.find((r) => r.event.eventId === missed.eventId),
      );
      expect(replayed.sigValid).toBe(true);
      expect((replayed.event.data as Record<string, unknown>).threadId).toBe("t2-offline");

      // Verify deduplication: re-emitting the same eventId must NOT deliver twice
      const countBeforeDupe = received.length;
      mcp.publish("thread.run_settled", { threadId: "t2-offline" }, missed.eventId);
      await Bun.sleep(200);
      expect(received.length).toBe(countBeforeDupe);

      await relay2.stop();
    } finally {
      await mcp.close();
      webhookServer.closeAllConnections();
      await new Promise<void>((resolve) => webhookServer.close(() => resolve()));
    }
  });

  it("falls back to events/poll when events/stream is unsupported and emits relay.gap on truncation", async () => {
    const dir = makeTempDir();
    const stateFile = path.join(dir, "state.json");
    const deadLetterFile = path.join(dir, "dead-letter.ndjson");
    const secret = "poll-secret";

    // Pre-seed a stale cursor from a previous server epoch so T3 reports truncated=true!
    fs.writeFileSync(
      stateFile,
      JSON.stringify({
        version: 1,
        cursors: { "thread.run_settled": "oldEpoch.99" },
        recentEventIds: [],
        updatedAt: new Date().toISOString(),
      }),
    );

    const mcp = new MockT3McpServer({
      eventTypes: ["thread.run_settled"],
      rejectStreamWithUnsupported: true,
    });
    const mcpUrl = await mcp.listen();
    mcp.publish("thread.run_settled", { threadId: "t-poll-1", outcome: "completed" });

    const received: OutboundRelayEvent[] = [];
    const webhookServer = http.createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        received.push(JSON.parse(Buffer.concat(chunks).toString("utf8")) as OutboundRelayEvent);
        res.writeHead(200);
        res.end("ok");
      });
    });
    await new Promise<void>((resolve) => webhookServer.listen(0, "127.0.0.1", resolve));
    const whAddr = webhookServer.address();
    if (!whAddr || typeof whAddr === "string") throw new Error("Failed to bind webhook");
    const webhookUrl = `http://127.0.0.1:${whAddr.port}/hook`;

    const logger = new RotatingLogger({ alsoConsole: false });
    const config = loadConfig({
      envFile: EMPTY_ENV_FILE,
      env: {
        T3_MCP_URL: mcpUrl,
        ROUTES_FILE: NO_ROUTES_FILE,
        T3_MCP_TOKEN: mcp.token,
        ALLOW_INSECURE_WEBHOOK: "true",
        POLL_INTERVAL_MS: "250",
        GAP_COALESCE_MS: "50",
      },
      stateFile,
    });
    const state = new StateStore({ stateFile, deadLetterFile, persistEnabled: true });
    const client = new McpEventsClient({ url: mcpUrl, token: mcp.token });
    const forwarder = new WebhookForwarder({
      webhookUrl,
      webhookSecret: secret,
      dryRun: false,
      maxRetryMs: 5_000,
      requestTimeoutMs: 2_000,
      initialBackoffMs: 50,
      logger,
    });
    const relay = testRelay({ config, client, state, logger }, forwarder);

    try {
      relay.start();
      await waitFor(() =>
        received.some((e) => e.type === "relay.gap") &&
        received.some((e) => e.type === "thread.run_settled")
          ? true
          : undefined,
      );

      expect(mcp.pollRequests.length).toBeGreaterThanOrEqual(1);
      const gap = received.find((e) => e.type === "relay.gap")!;
      expect((gap.data as Record<string, unknown>).reason).toBe("truncated");
      expect((gap.data as Record<string, unknown>).affectedEventTypes).toEqual([
        "thread.run_settled",
      ]);
      await relay.stop();
    } finally {
      await mcp.close();
      webhookServer.closeAllConnections();
      await new Promise<void>((resolve) => webhookServer.close(() => resolve()));
    }
  });

  it("retries non-2xx webhook failures with backoff and writes dead-letter when exhausted", async () => {
    const dir = makeTempDir();
    const stateFile = path.join(dir, "state.json");
    const deadLetterFile = path.join(dir, "dead-letter.ndjson");
    const logger = new RotatingLogger({ alsoConsole: false });

    let attempts = 0;
    const server = http.createServer((_req, res) => {
      attempts += 1;
      if (attempts < 3) {
        res.writeHead(503);
        res.end("temporarily unavailable");
      } else {
        res.writeHead(200);
        res.end("ok");
      }
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    if (!addr || typeof addr === "string") throw new Error("bind failed");
    const url = `http://127.0.0.1:${addr.port}/hook`;

    try {
      const forwarder = new WebhookForwarder({
        webhookUrl: url,
        webhookSecret: "sec",
        dryRun: false,
        maxRetryMs: 5_000,
        requestTimeoutMs: 1_000,
        initialBackoffMs: 30,
        maxBackoffMs: 60,
        logger,
      });

      const res = await forwarder.forward(
        {
          source: "t3-relay",
          machine: "mac-mini",
          eventId: "evt_retry_1",
          type: "thread.run_settled",
          timestamp: new Date().toISOString(),
          data: { ok: true },
        },
        new AbortController().signal,
      );
      expect(res.delivered).toBe(true);
      expect(res.attempts).toBe(3);

      // Now test dead-letter when always returning 500
      const failServer = http.createServer((_req, res) => {
        res.writeHead(500);
        res.end("boom");
      });
      await new Promise<void>((resolve) => failServer.listen(0, "127.0.0.1", resolve));
      const failAddr = failServer.address();
      if (!failAddr || typeof failAddr === "string") throw new Error("bind failed");

      const failForwarder = new WebhookForwarder({
        webhookUrl: `http://127.0.0.1:${failAddr.port}/hook`,
        webhookSecret: "sec",
        dryRun: false,
        maxRetryMs: 120,
        requestTimeoutMs: 1_000,
        initialBackoffMs: 30,
        maxBackoffMs: 50,
        logger,
      });

      const failRes = await failForwarder.forward(
        {
          source: "t3-relay",
          machine: "mac-mini",
          eventId: "evt_fail_1",
          type: "thread.run_settled",
          timestamp: new Date().toISOString(),
          data: { fail: true },
        },
        new AbortController().signal,
      );
      expect(failRes.delivered).toBe(false);
      expect(failRes.attempts).toBeGreaterThanOrEqual(2);

      const state = new StateStore({ stateFile, deadLetterFile, persistEnabled: true });
      state.appendDeadLetter({
        failedAt: new Date().toISOString(),
        reason: failRes.lastError ?? "failed",
        attempts: failRes.attempts,
        elapsedMs: failRes.elapsedMs,
        payload: { eventId: "evt_fail_1" },
      });
      expect(fs.readFileSync(deadLetterFile, "utf8")).toContain("evt_fail_1");

      await new Promise<void>((resolve) => failServer.close(() => resolve()));
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("prints events in --dry-run mode without making HTTP POST requests", async () => {
    const dir = makeTempDir();
    const stateFile = path.join(dir, "state.json");
    const deadLetterFile = path.join(dir, "dead-letter.ndjson");
    const mcp = new MockT3McpServer({ eventTypes: ["thread.run_settled"] });
    const mcpUrl = await mcp.listen();

    const printed: string[] = [];
    const logger = new RotatingLogger({ alsoConsole: false });
    const config = loadConfig({
      envFile: EMPTY_ENV_FILE,
      env: {
        T3_MCP_URL: mcpUrl,
        ROUTES_FILE: NO_ROUTES_FILE,
        T3_MCP_TOKEN: mcp.token,
      },
      dryRun: true,
      stateFile,
    });
    const state = new StateStore({ stateFile, deadLetterFile, persistEnabled: true });
    const client = new McpEventsClient({ url: mcpUrl, token: mcp.token });
    const forwarder = new WebhookForwarder({
      webhookUrl: undefined,
      webhookSecret: undefined,
      dryRun: true,
      maxRetryMs: 5_000,
      requestTimeoutMs: 1_000,
      logger,
      dryRunOutput: (line) => printed.push(line),
    });
    const relay = testRelay({ config, client, state, logger }, forwarder);

    try {
      relay.start();
      await waitFor(() => (mcp.streamRequests.length >= 1 ? true : undefined));
      mcp.publish("thread.run_settled", { threadId: "dry-run-t1", outcome: "completed" });
      await waitFor(() => (printed.length >= 1 ? true : undefined));

      const parsed = JSON.parse(printed[0]!) as { dryRun: boolean; event: OutboundRelayEvent };
      expect(parsed.dryRun).toBe(true);
      expect(parsed.event.type).toBe("thread.run_settled");
      expect((parsed.event.data as Record<string, unknown>).threadId).toBe("dry-run-t1");
      await relay.stop();
    } finally {
      await mcp.close();
    }
  });
});

it("resumes old state and discards obsolete target activity on save", () => {
  const dir = makeTempDir();
  const stateFile = path.join(dir, "state.json");
  fs.writeFileSync(stateFile, JSON.stringify({
    version: 1, cursors: { event: "c1" }, recentEventIds: [{ id: "e1", at: 1 }],
    threadProjects: { thread: "p1" }, targetActivity: { old: { lastDeliveredAt: 1, projects: { p1: 1 } } },
  }));
  const state = new StateStore({ stateFile, deadLetterFile: path.join(dir, "dead.ndjson") });
  expect(state.getCursor("event")).toBe("c1");
  expect(state.beginDelivery("e1")).toBe(false);
  expect(state.getThreadProject("thread")).toBe("p1");
  state.recordDelivered("event", "e2", "c2");
  expect(JSON.parse(fs.readFileSync(stateFile, "utf8"))).not.toHaveProperty("targetActivity");
});

it("isolates Mission events before fan-out and deduplicates the terminal parent wake by run", async () => {
  const config = loadConfig({ envFile: EMPTY_ENV_FILE, env: {}, stateFile: path.join(makeTempDir(), "state.json") });
  const state = new StateStore({ stateFile: config.stateFile, deadLetterFile: config.deadLetterFile, persistEnabled: false });
  const logger = new RotatingLogger({ alsoConsole: false });
  const base = { url: undefined, secret: undefined, deadLetterFile: config.deadLetterFile };
  const targets: ResolvedTarget[] = [
    { ...base, name: "board", enrich: true },
    { ...base, name: "claude", adapter: "claude-routine", filter: "none", coalesceMs: 0 },
  ];
  const board: OutboundRelayEvent[] = [];
  const claude: OutboundRelayEvent[] = [];
  const dispatcher = new DeliveryDispatcher(targets, {
    stateDir: state.stateDir, logger, maxRetryMs: 100, persistEnabled: false,
    makeForwarder: (t) => ({
      async forward(e) {
        (t.name === "board" ? board : claude).push(e);
        return { delivered: true, attempts: 1, elapsedMs: 0 };
      },
    }),
  });
  const relay = new T3Relay({
    config, state, logger, dispatcher, client: new McpEventsClient({ url: config.t3McpUrl }),
    routing: { targets, routes: new Map([["p", ["board", "claude"]], ["mcp:game-lab", ["board", "claude"]]]), defaultTargets: ["board", "claude"] },
    workflowReader: {
      async listRuns() { return []; },
      async readRun(runId) {
        if (runId === "unknown") throw new Error("offline");
        const workflow = runId === "child" ? "mission-wave" : "run-mission";
        return { run: { runId, workflow, tags: [runId === "tagged" ? "project:p" : "project:unknown"], status: "completed", title: "private", result: { outcome: "blocked", report: "private" } }, steps: [] };
      },
    },
  });
  let id = 0;
  const emit = (name: string, data: Record<string, unknown>) => relay["processOccurrence"](name, {
    eventId: "e" + ++id, timestamp: new Date().toISOString(), name, data,
  }, new AbortController().signal);
  dispatcher.start();
  try {
    const parent = { workflowRunId: "parent", workflow: "run-mission", title: "private" };
    await emit("thread.run_settled", { workflowRunId: "parent", projectId: "p", title: "private" });
    await emit("workflow.needs_input", parent);
    await emit("workflow.run_paused", parent);
    await emit("workflow.run_ended", { projectId: "p", workflowRunId: "child", secret: "private" });
    await expect(emit("workflow.run_ended", { projectId: "p", workflowRunId: "unknown", secret: "private" })).rejects.toThrow("retrying");
    await emit("workflow.run_ended", { projectId: "p", workflow: "mission-control" });
    await emit("workflow.run_ended", { projectId: "p", workflow: "mission-reconcile" });
    await emit("workflow.run_ended", parent);
    await emit("workflow.run_ended", { workflowRunId: "parent" });
    await dispatcher.waitForIdle();
    expect(board.map((e) => e.type)).toEqual(["workflow.needs_input", "workflow.run_paused", "workflow.run_ended"]);
    expect(claude).toHaveLength(1);
    expect(claude[0]).toMatchObject({ type: "workflow.run_ended", data: {
      workflow: "run-mission", workflowRunId: "parent", projectId: "p", outcome: "blocked",
    } });
    expect(JSON.stringify([board, claude])).not.toContain("private");
    await emit("workflow.run_ended", { workflow: "run-mission", workflowRunId: "unmapped" });
    await emit("workflow.run_ended", { workflow: "run-mission", workflowRunId: "tagged" });
    await emit("workflow.run_ended", { workflow: "run-swarm", projectId: "p" });
    await dispatcher.waitForIdle();
    expect(JSON.stringify(board)).not.toContain("unmapped");
    expect(claude).toHaveLength(3);
    expect(claude[1]?.data).toMatchObject({ workflowRunId: "tagged", projectId: "p" });
    expect(claude[2]?.data).toMatchObject({ workflow: "run-swarm" });

    const previous = process.env.T3_NATIVE_MISSION_DB;
    const file = path.join(makeTempDir(), "native.db");
    const db = new Database(file, { create: true });
    try {
      process.env.T3_NATIVE_MISSION_DB = file;
      db.exec("CREATE TABLE native_events(payload TEXT,updated INTEGER); CREATE TABLE native_threads(id TEXT); INSERT INTO native_threads VALUES('parent')");
      const record = { missionId: "orbit", repo: "natedog23z/game-lab", projectId: "mcp:game-lab", native: "code/1/5/none/0/1",
        missionRevision: 1, missionPhase: "running", workflowStatus: "running", missionWave: 1, missionMaxWaves: 3,
        vmCreatesLeft: 0, vmMinutesLeft: 4, steeringRevision: 0 };
      const insert = db.query("INSERT INTO native_events VALUES (?,1)");
      insert.run(JSON.stringify(record));
      insert.run(JSON.stringify({ ...record, missionId: "unmapped", projectId: "other" }));
      const count = board.length;
      await emit("thread.run_settled", { threadId: "parent", projectId: "mcp:game-lab", title: "private" });
      await relay.syncWorkflows();
      await dispatcher.waitForIdle();
      expect(board).toHaveLength(count + 1);
      expect(claude).toHaveLength(3);
      insert.run(JSON.stringify({ ...record, missionRevision: 2, missionPhase: "complete", workflowStatus: "completed" }));
      await relay.syncWorkflows();
      await relay.syncWorkflows();
      await dispatcher.waitForIdle();
      expect(board).toHaveLength(count + 2);
      expect(claude).toHaveLength(4);
      expect(claude.at(-1)?.data).toMatchObject({ workflowRunId: "native-orbit", projectId: "mcp:game-lab" });
    } finally {
      db.close();
      if (previous === undefined) delete process.env.T3_NATIVE_MISSION_DB;
      else process.env.T3_NATIVE_MISSION_DB = previous;
    }
  } finally {
    await dispatcher.stop();
  }
});
