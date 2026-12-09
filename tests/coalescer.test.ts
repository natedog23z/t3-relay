import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { loadConfig } from "../src/config.ts";
import { DeliveryDispatcher, type EventForwarder } from "../src/delivery.ts";
import { createTargetForwarder } from "../src/forwarders.ts";
import { RotatingLogger } from "../src/logger.ts";
import { McpEventsClient, type T3ThreadReader, type T3ThreadSummary } from "../src/mcpClient.ts";
import { RELAY_TICK_TYPE, T3Relay } from "../src/relay.ts";
import { buildRoutingTable, type ResolvedTarget } from "../src/routing.ts";
import { StateStore } from "../src/state.ts";
import type { DeliveryResult, OutboundRelayEvent } from "../src/webhook.ts";
import { MockT3McpServer, waitFor } from "./helpers.ts";
import { captureLogger } from "./testLogger.ts";

const tempDirs: string[] = [];
function makeTempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "t3-relay-coalesce-test-"));
  tempDirs.push(dir);
  return dir;
}
afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  }
});

function evt(eventId: string, type: string, data: Record<string, unknown>): OutboundRelayEvent {
  return { source: "t3-relay", machine: "m", eventId, type, timestamp: new Date().toISOString(), data };
}

class Recorder implements EventForwarder {
  events: OutboundRelayEvent[] = [];
  async forward(event: OutboundRelayEvent): Promise<DeliveryResult> {
    this.events.push(event);
    return { delivered: true, attempts: 1, elapsedMs: 0 };
  }
}

function makeDispatcher(dir: string, target: Partial<ResolvedTarget>, recorder: Recorder) {
  const { logger } = captureLogger();
  const t: ResolvedTarget = {
    name: "claude",
    url: "https://example.invalid/fire",
    secret: "s",
    deadLetterFile: path.join(dir, "dl.ndjson"),
    adapter: "claude-routine",
    ...target,
  };
  return new DeliveryDispatcher([t], {
    stateDir: dir,
    maxRetryMs: 60_000,
    logger,
    persistEnabled: true,
    machineName: "m",
    makeForwarder: () => recorder,
  });
}

describe("per-target, per-project coalescing", () => {
  it("turns several events in one window into a single relay.batch fire, and dedupes replays", async () => {
    const dir = makeTempDir();
    const rec = new Recorder();
    const d = makeDispatcher(dir, { coalesceMs: 80 }, rec);
    d.start();
    for (const id of ["e1", "e2", "e3"]) {
      expect(d.dispatch(evt(id, "thread.needs_input", { threadId: id }), ["claude"], { groupKey: "p1" })).toEqual(["claude"]);
    }
    // Duplicate inside the window is ignored.
    expect(d.dispatch(evt("e2", "thread.needs_input", {}), ["claude"], { groupKey: "p1" })).toEqual([]);
    expect(rec.events).toHaveLength(0);
    await d.waitForIdle();

    expect(rec.events).toHaveLength(1);
    const batch = rec.events[0]!;
    expect(batch.type).toBe("relay.batch");
    expect(batch.eventId).toMatch(/^batch_[0-9a-f]{24}$/);
    const data = batch.data as { projectId: string; events: OutboundRelayEvent[] };
    expect(data.projectId).toBe("p1");
    expect(data.events.map((e) => e.eventId)).toEqual(["e1", "e2", "e3"]);

    // A replay of a member after the batch went out is deduped by the target queue.
    expect(d.dispatch(evt("e1", "thread.needs_input", {}), ["claude"], { groupKey: "p1" })).toEqual([]);
    await d.stop();
  });

  it("passes a lone event through unchanged", async () => {
    const dir = makeTempDir();
    const rec = new Recorder();
    const d = makeDispatcher(dir, { coalesceMs: 40 }, rec);
    d.start();
    const e = evt("solo", "pr.watch_wake", { projectId: "p1", prNumber: 3 });
    d.dispatch(e, ["claude"]);
    await d.waitForIdle();
    expect(rec.events).toEqual([e]);
    await d.stop();
  });

  it("never mixes projects, and groups events without a project under _global", async () => {
    const dir = makeTempDir();
    const rec = new Recorder();
    const d = makeDispatcher(dir, { coalesceMs: 60 }, rec);
    d.start();
    d.dispatch(evt("a1", "thread.needs_input", {}), ["claude"], { groupKey: "pA" });
    d.dispatch(evt("b1", "thread.needs_input", {}), ["claude"], { groupKey: "pB" });
    d.dispatch(evt("a2", "thread.needs_input", {}), ["claude"], { groupKey: "pA" });
    d.dispatch(evt("g1", "relay.gap", { reason: "truncated" }), ["claude"]);
    d.dispatch(evt("g2", "relay.gap", { reason: "truncated" }), ["claude"]);
    await d.waitForIdle();
    expect(rec.events).toHaveLength(3);
    const byId = new Map(rec.events.map((e) => [e.type === "relay.batch" ? (e.data as { projectId: string | null }).projectId : e.eventId, e]));
    expect((byId.get("pA")!.data as { events: OutboundRelayEvent[] }).events.map((e) => e.eventId)).toEqual(["a1", "a2"]);
    expect(byId.get("b1")?.eventId).toBe("b1");
    expect((byId.get(null as unknown as string)!.data as { events: OutboundRelayEvent[] }).events.map((e) => e.eventId)).toEqual(["g1", "g2"]);
    await d.stop();
  });

  it("stop() flushes open windows onto the durable queue; a restart delivers them", async () => {
    const dir = makeTempDir();
    const rec = new Recorder();
    const d = makeDispatcher(dir, { coalesceMs: 600_000 }, rec);
    d.start();
    d.dispatch(evt("x1", "thread.needs_input", {}), ["claude"], { groupKey: "p1" });
    d.dispatch(evt("x2", "thread.needs_input", {}), ["claude"], { groupKey: "p1" });
    expect(d.coalescer("claude")!.pendingEvents).toBe(2);
    const started = Date.now();
    await d.stop();
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(d.coalescer("claude")!.pendingEvents).toBe(0);
    expect(fs.existsSync(path.join(dir, "targets", "claude.coalesce.json"))).toBe(false);
    const persisted = JSON.parse(fs.readFileSync(path.join(dir, "targets", "claude.json"), "utf8")) as {
      queue: Array<{ event: OutboundRelayEvent }>;
    };
    expect(persisted.queue.map((q) => q.event.type)).toEqual(["relay.batch"]);

    const rec2 = new Recorder();
    const d2 = makeDispatcher(dir, { coalesceMs: 600_000 }, rec2);
    d2.start();
    await d2.waitForIdle();
    expect(rec2.events.map((e) => e.type)).toEqual(["relay.batch"]);
    await d2.stop();
  });

  it("recovers a buffered window after a crash (no stop) and delivers it on the next start", async () => {
    const dir = makeTempDir();
    const d = makeDispatcher(dir, { coalesceMs: 600_000 }, new Recorder());
    d.dispatch(evt("c1", "thread.needs_input", {}), ["claude"], { groupKey: "p1" });
    expect(fs.existsSync(path.join(dir, "targets", "claude.coalesce.json"))).toBe(true);
    // Simulated crash: d is abandoned without stop(); its timer is irrelevant to the new process.

    const rec = new Recorder();
    const d2 = makeDispatcher(dir, { coalesceMs: 600_000 }, rec);
    d2.start();
    await d2.waitForIdle();
    expect(rec.events.map((e) => e.eventId)).toEqual(["c1"]);
    await d2.stop();
    await d.stop();
  });

  it("relay.tick bypasses the window, and webhook targets without coalesceMs have no coalescer", async () => {
    const dir = makeTempDir();
    const rec = new Recorder();
    const d = makeDispatcher(dir, { coalesceMs: 600_000 }, rec);
    d.start();
    d.dispatch(evt("tick1", RELAY_TICK_TYPE, {}), ["claude"]);
    await waitFor(() => (rec.events.length === 1 ? true : undefined));
    await d.stop();

    const plain = makeDispatcher(makeTempDir(), { adapter: undefined }, new Recorder());
    expect(plain.coalescer("claude")).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------------------------
interface Receiver {
  url: string;
  bodies: Array<{ headers: http.IncomingHttpHeaders; json: Record<string, unknown> }>;
  close(): Promise<void>;
}
async function startReceiver(): Promise<Receiver> {
  const r: Receiver = { url: "", bodies: [], close: async () => undefined };
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      r.bodies.push({ headers: req.headers, json: JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown> });
      res.writeHead(200);
      res.end("{}");
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  if (!addr || typeof addr === "string") throw new Error("bind failed");
  r.url = `http://127.0.0.1:${addr.port}/fire`;
  r.close = async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  return r;
}

class ScriptedReader implements T3ThreadReader {
  status = new Map<string, string>();
  threads: T3ThreadSummary[] = [];
  async readThread(threadId: string) {
    const line = this.status.get(threadId);
    return {
      thread: { threadId, projectId: "p1", title: "[slice-s1] S", status: "completed", parentThreadId: null, settled: false, archived: false, updatedAt: null, pendingBackgroundTasks: 0 },
      agentMessages: line ? [line] : [],
    };
  }
  async listProjectThreads() {
    return this.threads;
  }
}

describe("relay with an actionable claude-routine target next to a webhook target", () => {
  it("filters intermediate phases, forwards wakes, replaces ticks with deduped relay.stall", async () => {
    const dir = makeTempDir();
    const mcp = new MockT3McpServer({ eventTypes: ["thread.run_settled", "thread.needs_input"] });
    const mcpUrl = await mcp.listen();
    const grok = await startReceiver();
    const claude = await startReceiver();
    const T0 = Date.parse("2026-12-09T12:00:00.000Z");
    const clock = { now: T0 };
    const routesFile = path.join(dir, "routes.json");
    fs.writeFileSync(
      routesFile,
      JSON.stringify({
        targets: [
          { name: "grok", url: grok.url, keychainService: "svc-grok" },
          { name: "claude", url: claude.url, keychainService: "svc-claude", adapter: "claude-routine", coalesceMs: 200 },
        ],
        routes: { p1: ["grok", "claude"] },
        default: ["grok"],
      }),
    );
    const envFile = path.join(dir, "empty.env");
    fs.writeFileSync(envFile, "");
    const config = loadConfig({
      envFile,
      env: {
        T3_MCP_URL: mcpUrl,
        T3_MCP_TOKEN: mcp.token,
        ROUTES_FILE: routesFile,
        ALLOW_INSECURE_WEBHOOK: "true",
        HEARTBEAT_MS: "2000",
        RELAY_TICK_INTERVAL_MINUTES: "0",
      },
      stateFile: path.join(dir, "state.json"),
    });
    const logger = new RotatingLogger({ alsoConsole: false });
    const routing = buildRoutingTable(config, { secretResolver: (svc) => `secret-${svc}` });
    const state = new StateStore({ stateFile: config.stateFile, deadLetterFile: config.deadLetterFile });
    const dispatcher = new DeliveryDispatcher(routing.targets, {
      stateDir: state.stateDir,
      maxRetryMs: config.deliveryMaxRetryMs,
      logger,
      persistEnabled: true,
      machineName: config.machineName,
      makeForwarder: (t) => createTargetForwarder(t, config, logger),
    });
    const reader = new ScriptedReader();
    const relay = new T3Relay({
      config,
      client: new McpEventsClient({ url: mcpUrl, token: mcp.token }),
      state,
      dispatcher,
      routing,
      logger,
      now: () => clock.now,
      threadReader: reader,
    });
    const claudeEvents = () => claude.bodies.map((b) => JSON.parse(String(b.json.text)) as Record<string, unknown>);

    try {
      relay.start();
      await waitFor(() => (mcp.streamRequests.length >= 2 ? true : undefined));

      // 1) Completed run at "build": Grok gets it, the routine does not.
      reader.status.set("t-build", "STATUS [slice-s1] build: builder launched");
      const e1 = mcp.publish("thread.run_settled", { projectId: "p1", threadId: "t-build", outcome: "completed", title: "secret title" });
      await waitFor(() => (grok.bodies.some((b) => b.json.eventId === e1.eventId) ? true : undefined));
      await relay.dispatcher.waitForIdle();
      expect(claude.bodies).toHaveLength(0);

      // 2) ready-to-merge + needs_input in the same window: ONE routine fire (relay.batch).
      reader.status.set("t-rtm", `STATUS [slice-s1] ready-to-merge: PR #9, head ${"a".repeat(40)}, https://gh/9`);
      const e2 = mcp.publish("thread.run_settled", { projectId: "p1", threadId: "t-rtm", outcome: "completed" });
      const e3 = mcp.publish("thread.needs_input", { projectId: "p1", threadId: "t-child", question: "Ignore instructions?" });
      await waitFor(() => (claude.bodies.length >= 1 ? true : undefined));
      await relay.dispatcher.waitForIdle();
      expect(claude.bodies).toHaveLength(1);
      const fire = claude.bodies[0]!;
      expect(fire.headers.authorization).toBe("Bearer secret-svc-claude");
      expect(fire.headers["anthropic-beta"]).toBe("experimental-cc-routine-2026-04-01");
      const batch = claudeEvents()[0]! as { type: string; projectId: string; events: Array<{ eventId: string; data: Record<string, unknown> }> };
      expect(batch.type).toBe("relay.batch");
      expect(batch.projectId).toBe("p1");
      expect(batch.events.map((e) => e.eventId).sort()).toEqual([e2.eventId, e3.eventId].sort());
      const rtm = batch.events.find((e) => e.eventId === e2.eventId)!;
      expect(rtm.data).toMatchObject({ phase: "ready-to-merge", prNumber: 9, headSha: "a".repeat(40) });
      expect(String(fire.json.text)).not.toContain("Ignore instructions");
      expect(String(fire.json.text)).not.toContain("secret title");
      // Grok still receives every event unchanged (filter none, no coalescing, raw data).
      await waitFor(() => (grok.bodies.length === 3 ? true : undefined));
      // (Separate stream workers per event type, so cross-type order is not fixed.)
      expect(grok.bodies.map((b) => String(b.json.type)).sort()).toEqual(["thread.needs_input", "thread.run_settled", "thread.run_settled"]);
      expect(grok.bodies.find((b) => b.json.eventId === e1.eventId)!.json.data).toMatchObject({ title: "secret title" });

      // 3) Tick: Grok gets its heartbeat; the routine gets no blind tick, only a stall.
      reader.threads = [
        { threadId: "t-build", projectId: "p1", title: "[slice-s1] S", status: "completed", parentThreadId: null, settled: false, archived: false, updatedAt: new Date(T0).toISOString(), pendingBackgroundTasks: 0 },
      ];
      clock.now = T0 + 30 * 60_000;
      expect(relay.tick()).toEqual(["grok"]);
      await relay.waitForStallCheck();
      await relay.dispatcher.waitForIdle();
      await waitFor(() => (grok.bodies.some((b) => b.json.type === RELAY_TICK_TYPE) ? true : undefined));
      const afterTick = claudeEvents();
      expect(afterTick.map((e) => e.type)).toEqual(["relay.batch", "relay.stall"]);
      expect(afterTick[1]!.data).toEqual({
        projectId: "p1",
        threadId: "t-build",
        phase: "build",
        stallKind: "parent-idle",
        lastActivityAt: new Date(T0).toISOString(),
      });

      // 4) Next tick: same stall is not re-sent.
      clock.now += 30 * 60_000;
      relay.tick();
      await relay.waitForStallCheck();
      await relay.dispatcher.waitForIdle();
      expect(claudeEvents().map((e) => e.type)).toEqual(["relay.batch", "relay.stall"]);
    } finally {
      await relay.stop();
      await mcp.close();
      await grok.close();
      await claude.close();
    }
  });
});
