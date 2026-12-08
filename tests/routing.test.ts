import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { loadConfig, type RelayConfig } from "../src/config.ts";
import { DeliveryDispatcher, type EventForwarder } from "../src/delivery.ts";
import { RotatingLogger } from "../src/logger.ts";
import { McpEventsClient } from "../src/mcpClient.ts";
import { T3Relay } from "../src/relay.ts";
import {
  buildRoutingTable,
  LEGACY_TARGET_NAME,
  parseRoutesFile,
  Router,
  type RoutesFile,
  type RoutingTable,
} from "../src/routing.ts";
import { StateStore } from "../src/state.ts";
import {
  verifySignature,
  WebhookForwarder,
  type DeliveryResult,
  type OutboundRelayEvent,
} from "../src/webhook.ts";
import { MockT3McpServer, waitFor } from "./helpers.ts";

const tempDirs: string[] = [];
function makeTempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "t3-relay-routing-test-"));
  tempDirs.push(dir);
  return dir;
}
afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  }
});

const quietLogger = () => new RotatingLogger({ alsoConsole: false });

/** An empty env file so tests never fall back to the repo's real .env (which holds secrets). */
function emptyEnvFile(dir: string): string {
  const file = path.join(dir, "empty.env");
  fs.writeFileSync(file, "");
  return file;
}

function evt(type: string, data: Record<string, unknown>, eventId?: string): OutboundRelayEvent {
  return {
    source: "t3-relay",
    machine: "mac-mini",
    eventId: eventId ?? `evt_${Math.random().toString(36).slice(2)}`,
    type,
    timestamp: new Date().toISOString(),
    data,
  };
}

const ROUTES: RoutesFile = {
  targets: [
    { name: "chief", url: "https://chief.example/hook", keychainService: "t3-relay-chief" },
    { name: "app", url: "https://app.example/hook", keychainService: "t3-relay-app" },
  ],
  routes: { "proj-app": ["app"], "proj-dual": ["chief", "app"] },
  default: ["chief"],
};

function tableFor(routes: RoutesFile): RoutingTable {
  return {
    source: "routes.json",
    targets: routes.targets.map((t) => ({
      name: t.name,
      url: t.url,
      secret: "unused",
      deadLetterFile: "/dev/null",
    })),
    routes: new Map(Object.entries(routes.routes)),
    defaultTargets: [...routes.default],
  };
}

interface Receiver {
  url: string;
  received: Array<{ event: OutboundRelayEvent; sigValid: boolean; auth: string }>;
  status: number;
  close(): Promise<void>;
}

async function startReceiver(secret: string): Promise<Receiver> {
  const r: Receiver = {
    url: "",
    received: [],
    status: 200,
    close: async () => undefined,
  };
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      if (r.status < 200 || r.status >= 300) {
        res.writeHead(r.status);
        res.end("unavailable");
        return;
      }
      const raw = Buffer.concat(chunks).toString("utf8");
      r.received.push({
        event: JSON.parse(raw) as OutboundRelayEvent,
        sigValid: verifySignature(raw, secret, String(req.headers["x-hub-signature-256"] ?? "")),
        auth: String(req.headers.authorization ?? ""),
      });
      res.writeHead(200);
      res.end("ok");
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  if (!addr || typeof addr === "string") throw new Error("bind failed");
  r.url = `http://127.0.0.1:${addr.port}/hook`;
  r.close = async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  return r;
}

describe("Router", () => {
  const makeRouter = () => {
    const dir = makeTempDir();
    const state = new StateStore({
      stateFile: path.join(dir, "state.json"),
      deadLetterFile: path.join(dir, "dead-letter.ndjson"),
    });
    return { router: new Router(tableFor(ROUTES), state), state, dir };
  };

  it("routes by data.projectId, including dual delivery", () => {
    const { router } = makeRouter();
    expect(router.route(evt("thread.run_settled", { projectId: "proj-app", threadId: "t1" }))).toEqual({
      targets: ["app"],
      projectId: "proj-app",
      reason: "project",
    });
    expect(router.route(evt("thread.run_settled", { projectId: "proj-dual" })).targets).toEqual([
      "chief",
      "app",
    ]);
  });

  it("falls back to the threadId / parentThreadId -> projectId cache when projectId is null", () => {
    const { router, state, dir } = makeRouter();
    // Learn t-parent -> proj-app from an event that carries projectId.
    router.route(evt("thread.run_settled", { projectId: "proj-app", threadId: "t-parent" }));

    const child = router.route(
      evt("thread.needs_input", { projectId: null, threadId: "t-child", parentThreadId: "t-parent" }),
    );
    expect(child).toEqual({ targets: ["app"], projectId: "proj-app", reason: "thread-cache" });

    // The child itself is now cached, so a later event with only threadId routes too.
    const later = router.route(evt("thread.run_settled", { projectId: null, threadId: "t-child" }));
    expect(later.targets).toEqual(["app"]);

    // The cache persists with state.
    state.recordDelivered("thread.run_settled", "evt_x", "c.1");
    const reloaded = new StateStore({
      stateFile: path.join(dir, "state.json"),
      deadLetterFile: path.join(dir, "dead-letter.ndjson"),
    });
    expect(reloaded.getThreadProject("t-child")).toBe("proj-app");
    expect(reloaded.getThreadProject("t-parent")).toBe("proj-app");
  });

  it("uses the default targets when the project cannot be resolved or has no route", () => {
    const { router } = makeRouter();
    expect(router.route(evt("thread.run_settled", { projectId: null, threadId: "t-unknown" }))).toEqual(
      { targets: ["chief"], projectId: null, reason: "default" },
    );
    expect(router.route(evt("pr.watch_wake", {})).targets).toEqual(["chief"]);
    expect(router.route(evt("thread.run_settled", { projectId: "proj-unrouted" }))).toEqual({
      targets: ["chief"],
      projectId: "proj-unrouted",
      reason: "default",
    });
  });

  it("fans relay.gap and other relay-level events out to every target", () => {
    const { router } = makeRouter();
    expect(router.route(evt("relay.gap", { reason: "truncated", projectId: "proj-app" }))).toEqual({
      targets: ["chief", "app"],
      projectId: null,
      reason: "relay-level",
    });
    expect(router.route(evt("relay.something_else", {})).targets).toEqual(["chief", "app"]);
  });
});

describe("routes.json loading", () => {
  const baseEnv = (dir: string, extra: Record<string, string> = {}) => ({
    T3_MCP_URL: "http://127.0.0.1:3773/mcp",
    ROUTES_FILE: path.join(dir, "routes.json"),
    STATE_FILE: path.join(dir, "state.json"),
    ...extra,
  });

  it("without routes.json behaves as before: one default target 'jake' from .env", () => {
    const dir = makeTempDir();
    const config = loadConfig({
      envFile: emptyEnvFile(dir),
      env: baseEnv(dir, {
        GROKBOT_WEBHOOK_URL: "https://grok.example/hook",
        GROKBOT_WEBHOOK_SECRET: "env-secret",
      }),
    });
    expect(config.hasRoutesFile).toBe(false);
    const table = buildRoutingTable(config, {
      secretResolver: () => {
        throw new Error("Keychain must not be consulted in legacy mode");
      },
    });
    expect(table.source).toBe("env");
    expect(table.defaultTargets).toEqual([LEGACY_TARGET_NAME]);
    expect(table.targets).toEqual([
      {
        name: LEGACY_TARGET_NAME,
        url: "https://grok.example/hook",
        secret: "env-secret",
        deadLetterFile: config.deadLetterFile,
      },
    ]);

    // And .env is still required in that mode.
    expect(() => loadConfig({ envFile: emptyEnvFile(dir), env: baseEnv(dir) })).toThrow(/GROKBOT_WEBHOOK_URL is required/);
  });

  it("with routes.json, reads secrets from the Keychain resolver and does not need .env webhook vars", () => {
    const dir = makeTempDir();
    fs.writeFileSync(path.join(dir, "routes.json"), JSON.stringify(ROUTES));
    const config = loadConfig({ envFile: emptyEnvFile(dir), env: baseEnv(dir) });
    expect(config.hasRoutesFile).toBe(true);

    const asked: string[] = [];
    const table = buildRoutingTable(config, {
      secretResolver: (service) => {
        asked.push(service);
        return `secret-for-${service}`;
      },
    });
    expect(asked).toEqual(["t3-relay-chief", "t3-relay-app"]);
    expect(table.source).toBe("routes.json");
    expect(table.targets.map((t) => [t.name, t.secret, path.basename(t.deadLetterFile)])).toEqual([
      ["chief", "secret-for-t3-relay-chief", "dead-letter.chief.ndjson"],
      ["app", "secret-for-t3-relay-app", "dead-letter.app.ndjson"],
    ]);
    expect(table.routes.get("proj-dual")).toEqual(["chief", "app"]);
  });

  it("fails startup naming the target (never the secret) when a Keychain secret is missing", () => {
    const dir = makeTempDir();
    fs.writeFileSync(path.join(dir, "routes.json"), JSON.stringify(ROUTES));
    const config = loadConfig({ envFile: emptyEnvFile(dir), env: baseEnv(dir) });
    expect(() =>
      buildRoutingTable(config, {
        secretResolver: (s) => (s === "t3-relay-chief" ? "present-secret" : undefined),
      }),
    ).toThrow(/app \(keychain service t3-relay-app\)/);
    try {
      buildRoutingTable(config, { secretResolver: (s) => (s === "t3-relay-chief" ? "present-secret" : undefined) });
    } catch (err) {
      expect(String(err)).not.toContain("present-secret");
    }
  });

  it("rejects secrets, unknown target names and an empty default in routes.json", () => {
    expect(() =>
      parseRoutesFile({
        targets: [{ name: "a", url: "https://a.example", keychainService: "s", secret: "x" }],
        default: ["a"],
      }),
    ).toThrow(/secrets belong in the Keychain/);
    expect(() =>
      parseRoutesFile({
        targets: [{ name: "a", url: "https://a.example", keychainService: "s" }],
        routes: { p: ["b"] },
        default: ["a"],
      }),
    ).toThrow(/unknown target "b"/);
    expect(() =>
      parseRoutesFile({
        targets: [{ name: "a", url: "https://a.example", keychainService: "s" }],
        default: [],
      }),
    ).toThrow(/default must list at least one target/);
  });
});

describe("per-target delivery queues", () => {
  it("isolates retries: a failing target never blocks another, and dead-letters to its own file", async () => {
    const dir = makeTempDir();
    const logger = quietLogger();
    const okDelivered: string[] = [];
    const downAttempts: string[] = [];

    const okForwarder: EventForwarder = {
      forward: async (e) => {
        okDelivered.push(e.eventId);
        return { delivered: true, attempts: 1, elapsedMs: 0 };
      },
    };
    let downHealthy = false;
    const downForwarder: EventForwarder = {
      forward: async (e, signal, opts): Promise<DeliveryResult> => {
        downAttempts.push(e.eventId);
        if (downHealthy) return { delivered: true, attempts: 1, elapsedMs: 0 };
        // Simulate a slow, failing target: hang until the deadline or shutdown.
        const wait = Math.max(0, (opts?.deadlineAt ?? Date.now()) - Date.now());
        await new Promise<void>((resolve) => {
          const t = setTimeout(resolve, wait);
          signal.addEventListener("abort", () => {
            clearTimeout(t);
            resolve();
          });
        });
        return { delivered: false, attempts: 3, elapsedMs: wait, lastError: "HTTP 503" };
      },
    };

    const targets = ["ok", "down"].map((name) => ({
      name,
      url: `https://${name}.example`,
      secret: "s",
      deadLetterFile: path.join(dir, `dead-letter.${name}.ndjson`),
    }));
    const dispatcher = new DeliveryDispatcher(targets, {
      stateDir: dir,
      maxRetryMs: 400,
      logger,
      persistEnabled: true,
      makeForwarder: (t) => (t.name === "ok" ? okForwarder : downForwarder),
    });
    dispatcher.start();

    const events = [evt("a", {}, "e1"), evt("a", {}, "e2"), evt("a", {}, "e3")];
    for (const e of events) dispatcher.dispatch(e, ["ok", "down"]);

    // "ok" gets everything right away while "down" is stuck on its first event.
    await waitFor(() => (okDelivered.length === 3 ? true : undefined), 1_000);
    expect(okDelivered).toEqual(["e1", "e2", "e3"]);
    expect(downAttempts).toEqual(["e1"]);
    expect(dispatcher.queue("down")!.pending).toBe(3);
    const persisted = JSON.parse(fs.readFileSync(path.join(dir, "targets", "down.json"), "utf8"));
    expect(persisted.queue.map((q: { event: OutboundRelayEvent }) => q.event.eventId)).toEqual([
      "e1",
      "e2",
      "e3",
    ]);

    // Per-target dedup: re-dispatching an event a target already finished is a no-op for it.
    expect(dispatcher.dispatch(events[0]!, ["ok", "down"])).toEqual([]);

    // Once the retry window passes, "down" dead-letters to its own file only.
    await dispatcher.waitForIdle();
    const dl = fs
      .readFileSync(path.join(dir, "dead-letter.down.ndjson"), "utf8")
      .trim()
      .split("\n")
      .map((l) => JSON.parse(l));
    expect(dl.map((r) => [r.target, r.payload.eventId])).toEqual([
      ["down", "e1"],
      ["down", "e2"],
      ["down", "e3"],
    ]);
    expect(fs.existsSync(path.join(dir, "dead-letter.ok.ndjson"))).toBe(false);

    // Recovered target delivers new events normally.
    downHealthy = true;
    dispatcher.dispatch(evt("a", {}, "e4"), ["down"]);
    await dispatcher.waitForIdle();
    expect(downAttempts.at(-1)).toBe("e4");
    await dispatcher.stop();
  });

  it("keeps undelivered events queued across a restart (at-least-once)", async () => {
    const dir = makeTempDir();
    const logger = quietLogger();
    const target = { name: "t", url: "https://t.example", secret: "s", deadLetterFile: path.join(dir, "dl.ndjson") };
    const hanging: EventForwarder = {
      forward: (_e, signal) =>
        new Promise((resolve) =>
          signal.addEventListener("abort", () =>
            resolve({ delivered: false, attempts: 1, elapsedMs: 0, lastError: "aborted" }),
          ),
        ),
    };
    const d1 = new DeliveryDispatcher([target], {
      stateDir: dir,
      maxRetryMs: 60_000,
      logger,
      persistEnabled: true,
      makeForwarder: () => hanging,
    });
    d1.start();
    d1.dispatch(evt("a", {}, "r1"), ["t"]);
    d1.dispatch(evt("a", {}, "r2"), ["t"]);
    await Bun.sleep(20);
    await d1.stop();

    const seen: string[] = [];
    const d2 = new DeliveryDispatcher([target], {
      stateDir: dir,
      maxRetryMs: 60_000,
      logger,
      persistEnabled: true,
      makeForwarder: () => ({
        forward: async (e) => {
          seen.push(e.eventId);
          return { delivered: true, attempts: 1, elapsedMs: 0 };
        },
      }),
    });
    d2.start();
    await d2.waitForIdle();
    expect(seen).toEqual(["r1", "r2"]);
    await d2.stop();
    expect(fs.existsSync(path.join(dir, "dl.ndjson"))).toBe(false);
  });
});

describe("end-to-end routing through T3Relay", () => {
  async function runRelay(opts: {
    routes: RoutesFile;
    receivers: Record<string, Receiver>;
    secrets: Record<string, string>;
    mcp: MockT3McpServer;
    mcpUrl: string;
    dir: string;
    maxRetryMs?: number;
  }) {
    const stateFile = path.join(opts.dir, "state.json");
    const routesFile = path.join(opts.dir, "routes.json");
    const routes: RoutesFile = {
      ...opts.routes,
      targets: opts.routes.targets.map((t) => ({ ...t, url: opts.receivers[t.name]!.url })),
    };
    fs.writeFileSync(routesFile, JSON.stringify(routes));
    const logger = quietLogger();
    const config: RelayConfig = loadConfig({
      envFile: emptyEnvFile(opts.dir),
      env: {
        T3_MCP_URL: opts.mcpUrl,
        T3_MCP_TOKEN: opts.mcp.token,
        ROUTES_FILE: routesFile,
        ALLOW_INSECURE_WEBHOOK: "true",
        HEARTBEAT_MS: "2000",
        POLL_INTERVAL_MS: "250",
        GAP_COALESCE_MS: "50",
      },
      stateFile,
    });
    const routing = buildRoutingTable(config, {
      secretResolver: (service) => opts.secrets[service],
    });
    const state = new StateStore({ stateFile, deadLetterFile: config.deadLetterFile });
    const dispatcher = new DeliveryDispatcher(routing.targets, {
      stateDir: state.stateDir,
      maxRetryMs: opts.maxRetryMs ?? 10_000,
      logger,
      persistEnabled: true,
      makeForwarder: (t) =>
        new WebhookForwarder({
          webhookUrl: t.url,
          webhookSecret: t.secret,
          dryRun: false,
          maxRetryMs: opts.maxRetryMs ?? 10_000,
          requestTimeoutMs: 1_000,
          initialBackoffMs: 30,
          maxBackoffMs: 60,
          logger,
          targetName: t.name,
        }),
    });
    const relay = new T3Relay({
      config,
      client: new McpEventsClient({ url: opts.mcpUrl, token: opts.mcp.token }),
      state,
      dispatcher,
      routing,
      logger,
    });
    relay.start();
    return { relay, state, dispatcher };
  }

  it("routes by projectId and parent thread, defaults the rest, and fans relay.gap to every target", async () => {
    const dir = makeTempDir();
    const secrets = { "svc-chief": "chief-secret", "svc-app": "app-secret" };
    const chief = await startReceiver("chief-secret");
    const app = await startReceiver("app-secret");

    // Stale cursor from an old epoch -> T3 reports truncated -> relay.gap.
    fs.writeFileSync(
      path.join(dir, "state.json"),
      JSON.stringify({ version: 1, cursors: { "thread.run_settled": "old.9" }, recentEventIds: [] }),
    );
    const mcp = new MockT3McpServer({
      eventTypes: ["thread.run_settled"],
      rejectStreamWithUnsupported: true,
    });
    const mcpUrl = await mcp.listen();
    mcp.publish("thread.run_settled", { projectId: "proj-app", threadId: "t-parent" }, "e-app");
    mcp.publish(
      "thread.run_settled",
      { projectId: null, threadId: "t-child", parentThreadId: "t-parent" },
      "e-child",
    );
    mcp.publish("thread.run_settled", { projectId: null, threadId: "t-orphan" }, "e-orphan");
    mcp.publish("thread.run_settled", { projectId: "proj-dual", threadId: "t-d" }, "e-dual");

    const { relay } = await runRelay({
      routes: {
        targets: [
          { name: "chief", url: "", keychainService: "svc-chief" },
          { name: "app", url: "", keychainService: "svc-app" },
        ],
        routes: { "proj-app": ["app"], "proj-dual": ["chief", "app"] },
        default: ["chief"],
      },
      receivers: { chief, app },
      secrets,
      mcp,
      mcpUrl,
      dir,
    });

    try {
      const ids = (r: Receiver) => r.received.map((x) => x.event.eventId).filter((id) => id.startsWith("e-"));
      await waitFor(() =>
        ids(app).length >= 3 &&
        ids(chief).length >= 2 &&
        app.received.some((x) => x.event.type === "relay.gap") &&
        chief.received.some((x) => x.event.type === "relay.gap")
          ? true
          : undefined,
      );
      expect(ids(app).sort()).toEqual(["e-app", "e-child", "e-dual"]);
      expect(ids(chief).sort()).toEqual(["e-dual", "e-orphan"]);
      // Each target is signed with its own Keychain secret.
      expect(app.received.every((x) => x.sigValid && x.auth === "Bearer app-secret")).toBe(true);
      expect(chief.received.every((x) => x.sigValid && x.auth === "Bearer chief-secret")).toBe(true);
    } finally {
      await relay.stop();
      await mcp.close();
      await chief.close();
      await app.close();
    }
  });

  it("advances the shared cursor while one target is down, then delivers its backlog on recovery", async () => {
    const dir = makeTempDir();
    const chief = await startReceiver("chief-secret");
    const app = await startReceiver("app-secret");
    app.status = 503; // UP Manager is down

    const mcp = new MockT3McpServer({ eventTypes: ["thread.run_settled"] });
    const mcpUrl = await mcp.listen();
    const { relay, state, dispatcher } = await runRelay({
      routes: {
        targets: [
          { name: "chief", url: "", keychainService: "svc-chief" },
          { name: "app", url: "", keychainService: "svc-app" },
        ],
        routes: { "proj-cutover": ["chief", "app"] },
        default: ["chief"],
      },
      receivers: { chief, app },
      secrets: { "svc-chief": "chief-secret", "svc-app": "app-secret" },
      mcp,
      mcpUrl,
      dir,
    });

    try {
      await waitFor(() => (mcp.streamRequests.length >= 1 ? true : undefined));
      const published = [1, 2, 3].map((i) =>
        mcp.publish("thread.run_settled", { projectId: "proj-cutover", threadId: `t${i}` }, `c-${i}`),
      );

      await waitFor(() => (chief.received.length >= 3 ? true : undefined));
      expect(chief.received.map((r) => r.event.eventId)).toEqual(["c-1", "c-2", "c-3"]);
      // Shared ingest cursor moved past all three even though "app" has delivered nothing.
      await waitFor(() => (state.getCursor("thread.run_settled") === `e1.${published.length}` ? true : undefined));
      expect(app.received.length).toBe(0);
      expect(dispatcher.queue("app")!.pending).toBe(3);

      app.status = 200;
      await waitFor(() => (app.received.length >= 3 ? true : undefined));
      expect(app.received.map((r) => r.event.eventId)).toEqual(["c-1", "c-2", "c-3"]);
      expect(chief.received.length).toBe(3);
    } finally {
      await relay.stop();
      await mcp.close();
      await chief.close();
      await app.close();
    }
  });
});
