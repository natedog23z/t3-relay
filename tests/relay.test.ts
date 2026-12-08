import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { loadConfig, parseDotEnv, type RelayConfig } from "../src/config.ts";
import { DeliveryDispatcher } from "../src/delivery.ts";
import { RotatingLogger } from "../src/logger.ts";
import { McpEventsClient } from "../src/mcpClient.ts";
import { MockT3McpServer, waitFor } from "./helpers.ts";
import { buildSubscriptionArguments, RELAY_TICK_TYPE, T3Relay } from "../src/relay.ts";
import { buildRoutingTable, type RoutesFile } from "../src/routing.ts";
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
      export GROKBOT_WEBHOOK_SECRET="super-secret-value"
      EVENT_TYPES='thread.run_settled,thread.needs_input'
    `);
    expect(parsed.T3_MCP_URL).toBe("http://127.0.0.1:3773/mcp");
    expect(parsed.GROKBOT_WEBHOOK_SECRET).toBe("super-secret-value");
    expect(parsed.EVENT_TYPES).toBe("thread.run_settled,thread.needs_input");
  });

  it("enforces https webhook unless ALLOW_INSECURE_WEBHOOK=true", () => {
    expect(() =>
      loadConfig({
        envFile: EMPTY_ENV_FILE,
        env: {
          T3_MCP_URL: "http://127.0.0.1:3773/mcp",
          ROUTES_FILE: NO_ROUTES_FILE,
          GROKBOT_WEBHOOK_URL: "http://example.com/hook",
          GROKBOT_WEBHOOK_SECRET: "secret",
        },
      }),
    ).toThrow(/https:\/\//);

    const allowed = loadConfig({
      envFile: EMPTY_ENV_FILE,
      env: {
        T3_MCP_URL: "http://127.0.0.1:3773/mcp",
        ROUTES_FILE: NO_ROUTES_FILE,
        GROKBOT_WEBHOOK_URL: "http://127.0.0.1:9999/hook",
        GROKBOT_WEBHOOK_SECRET: "secret",
        ALLOW_INSECURE_WEBHOOK: "true",
      },
    });
    expect(allowed.webhookUrl).toBe("http://127.0.0.1:9999/hook");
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
          GROKBOT_WEBHOOK_URL: webhookUrl,
          GROKBOT_WEBHOOK_SECRET: secret,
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
      return new T3Relay({ config, client, state, forwarder, logger });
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
        GROKBOT_WEBHOOK_URL: webhookUrl,
        GROKBOT_WEBHOOK_SECRET: secret,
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
    const relay = new T3Relay({ config, client, state, forwarder, logger });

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
    const relay = new T3Relay({ config, client, state, forwarder, logger });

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

// ---------------------------------------------------------------------------------------------
// relay.tick: synthetic heartbeat to targets with recent forwarded-event activity.
// Everything goes through the real T3Relay -> DeliveryDispatcher -> WebhookForwarder path into
// isolated local test webhooks (127.0.0.1, per-test secrets). The clock is faked via deps.now.
// ---------------------------------------------------------------------------------------------

interface TickReceiver {
  url: string;
  status: number;
  requests: Array<{ raw: string; headers: http.IncomingHttpHeaders; event: OutboundRelayEvent }>;
  close(): Promise<void>;
}

async function startTickReceiver(): Promise<TickReceiver> {
  const r: TickReceiver = { url: "", status: 200, requests: [], close: async () => undefined };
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
      r.requests.push({ raw, headers: req.headers, event: JSON.parse(raw) as OutboundRelayEvent });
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

const TICK_SECRETS: Record<string, string> = {
  "svc-alpha": "alpha-test-secret",
  "svc-beta": "beta-test-secret",
  "svc-idle": "idle-test-secret",
};
const TICK_T0 = Date.parse("2026-01-01T00:00:00.000Z");
const HOUR = 3_600_000;

describe("relay.tick", () => {
  interface Harness {
    dir: string;
    mcp: MockT3McpServer;
    receivers: Record<"alpha" | "beta" | "idle", TickReceiver>;
    clock: { now: number };
    makeRelay(overrides?: Partial<RelayConfig>, env?: Record<string, string>): T3Relay;
    ticks(name: "alpha" | "beta" | "idle"): OutboundRelayEvent[];
    close(): Promise<void>;
  }

  async function startHarness(): Promise<Harness> {
    const dir = makeTempDir();
    const mcp = new MockT3McpServer({ eventTypes: ["thread.run_settled"] });
    const mcpUrl = await mcp.listen();
    const receivers = {
      alpha: await startTickReceiver(),
      beta: await startTickReceiver(),
      idle: await startTickReceiver(),
    };
    const routes: RoutesFile = {
      targets: (["alpha", "beta", "idle"] as const).map((name) => ({
        name,
        url: receivers[name].url,
        keychainService: `svc-${name}`,
      })),
      routes: { "proj-a1": ["alpha"], "proj-a2": ["alpha"], "proj-b": ["beta"] },
      default: ["alpha"],
    };
    const routesFile = path.join(dir, "routes.json");
    fs.writeFileSync(routesFile, JSON.stringify(routes));
    const envFile = path.join(dir, "empty.env");
    fs.writeFileSync(envFile, "");
    const stateFile = path.join(dir, "state.json");
    const clock = { now: TICK_T0 };
    const relays: T3Relay[] = [];

    const makeRelay = (overrides: Partial<RelayConfig> = {}, env: Record<string, string> = {}) => {
      const logger = new RotatingLogger({ alsoConsole: false });
      const config: RelayConfig = {
        ...loadConfig({
          envFile,
          env: {
            T3_MCP_URL: mcpUrl,
            T3_MCP_TOKEN: mcp.token,
            ROUTES_FILE: routesFile,
            ALLOW_INSECURE_WEBHOOK: "true",
            HEARTBEAT_MS: "2000",
            POLL_INTERVAL_MS: "250",
            ...env,
          },
          stateFile,
        }),
        ...overrides,
      };
      const routing = buildRoutingTable(config, { secretResolver: (svc) => TICK_SECRETS[svc] });
      const state = new StateStore({ stateFile, deadLetterFile: config.deadLetterFile });
      const dispatcher = new DeliveryDispatcher(routing.targets, {
        stateDir: state.stateDir,
        maxRetryMs: config.deliveryMaxRetryMs,
        logger,
        persistEnabled: true,
        makeForwarder: (t) =>
          new WebhookForwarder({
            webhookUrl: t.url,
            webhookSecret: t.secret,
            dryRun: false,
            maxRetryMs: config.deliveryMaxRetryMs,
            requestTimeoutMs: 1_000,
            initialBackoffMs: 30,
            maxBackoffMs: 60,
            logger,
            targetName: t.name,
          }),
      });
      const relay = new T3Relay({
        config,
        client: new McpEventsClient({ url: mcpUrl, token: mcp.token }),
        state,
        dispatcher,
        routing,
        logger,
        now: () => clock.now,
      });
      relays.push(relay);
      return relay;
    };

    return {
      dir,
      mcp,
      receivers,
      clock,
      makeRelay,
      ticks: (name) =>
        receivers[name].requests.map((r) => r.event).filter((e) => e.type === RELAY_TICK_TYPE),
      close: async () => {
        for (const relay of relays) await relay.stop();
        await mcp.close();
        for (const r of Object.values(receivers)) await r.close();
      },
    };
  }

  /** Starts a relay, waits for its stream, publishes events and waits until each is delivered. */
  async function deliver(
    h: Harness,
    relay: T3Relay,
    events: Array<{ projectId: string; to: "alpha" | "beta" }>,
  ): Promise<void> {
    await waitFor(() => (h.mcp.streamRequests.length >= 1 ? true : undefined));
    for (const e of events) {
      const published = h.mcp.publish("thread.run_settled", {
        projectId: e.projectId,
        threadId: `t-${e.projectId}`,
      });
      await waitFor(() =>
        h.receivers[e.to].requests.some((r) => r.event.eventId === published.eventId)
          ? true
          : undefined,
      );
    }
    await relay.dispatcher.waitForIdle();
  }

  it("parses RELAY_TICK_INTERVAL_MINUTES / RELAY_TICK_ACTIVE_WINDOW_HOURS with 30 min / 6 h defaults", () => {
    const base = {
      T3_MCP_URL: "http://127.0.0.1:3773/mcp",
      ROUTES_FILE: NO_ROUTES_FILE,
      GROKBOT_WEBHOOK_URL: "https://example.com/hook",
      GROKBOT_WEBHOOK_SECRET: "secret",
    };
    const defaults = loadConfig({ envFile: EMPTY_ENV_FILE, env: base });
    expect(defaults.tickIntervalMs).toBe(30 * 60_000);
    expect(defaults.tickActiveWindowMs).toBe(6 * HOUR);

    const custom = loadConfig({
      envFile: EMPTY_ENV_FILE,
      env: { ...base, RELAY_TICK_INTERVAL_MINUTES: "0", RELAY_TICK_ACTIVE_WINDOW_HOURS: "12" },
    });
    expect(custom.tickIntervalMs).toBe(0);
    expect(custom.tickActiveWindowMs).toBe(12 * HOUR);

    for (const [key, value] of [
      ["RELAY_TICK_INTERVAL_MINUTES", "-1"],
      ["RELAY_TICK_INTERVAL_MINUTES", "1.5"],
      ["RELAY_TICK_INTERVAL_MINUTES", "soon"],
      ["RELAY_TICK_ACTIVE_WINDOW_HOURS", "0"],
    ] as const) {
      expect(() => loadConfig({ envFile: EMPTY_ENV_FILE, env: { ...base, [key]: value } })).toThrow(
        new RegExp(key),
      );
    }
  });

  it("delivers one relay.tick to an active target listing its project IDs, and none to idle targets (no fan-out)", async () => {
    const h = await startHarness();
    try {
      const relay = h.makeRelay();
      relay.start();
      await deliver(h, relay, [
        { projectId: "proj-a1", to: "alpha" },
        { projectId: "proj-a2", to: "alpha" },
        { projectId: "proj-a1", to: "alpha" },
      ]);

      h.clock.now = TICK_T0 + 30 * 60_000;
      expect(relay.tick()).toEqual(["alpha"]);
      await waitFor(() => (h.ticks("alpha").length === 1 ? true : undefined));
      await relay.dispatcher.waitForIdle();

      const tick = h.ticks("alpha")[0]!;
      expect(tick.source).toBe("t3-relay");
      expect(tick.machine).toBe("mac-mini");
      expect(tick.type).toBe("relay.tick");
      expect(tick.timestamp).toBe(new Date(TICK_T0 + 30 * 60_000).toISOString());
      expect(Object.keys(tick).sort()).toEqual(
        ["data", "eventId", "machine", "source", "timestamp", "type"].sort(),
      );
      expect(tick.data).toEqual({
        target: "alpha",
        projectIds: ["proj-a1", "proj-a2"],
        lastActivityAt: new Date(TICK_T0).toISOString(),
        activeWindowHours: 6,
        intervalMinutes: 30,
      });

      // Idle targets get nothing: unlike relay.gap, a tick is never fanned out to every target.
      expect(h.receivers.beta.requests).toEqual([]);
      expect(h.receivers.idle.requests).toEqual([]);
    } finally {
      await h.close();
    }
  });

  it("signs a tick and a normal event with the same header names and HMAC scheme, each over its own raw body", async () => {
    const h = await startHarness();
    try {
      const relay = h.makeRelay();
      relay.start();
      await deliver(h, relay, [{ projectId: "proj-a1", to: "alpha" }]);
      relay.tick();
      await waitFor(() => (h.ticks("alpha").length === 1 ? true : undefined));

      const normal = h.receivers.alpha.requests.find((r) => r.event.type === "thread.run_settled")!;
      const tick = h.receivers.alpha.requests.find((r) => r.event.type === RELAY_TICK_TYPE)!;
      const secret = TICK_SECRETS["svc-alpha"]!;
      for (const req of [normal, tick]) {
        const sig = String(req.headers["x-hub-signature-256"]);
        expect(verifySignature(req.raw, secret, sig)).toBe(true);
        expect(req.headers["x-relay-signature"]).toBe(sig);
        expect(sig).toBe(signPayload(req.raw, secret));
        expect(req.headers.authorization).toBe(`Bearer ${secret}`);
        expect(req.headers["x-relay-event-id"]).toBe(req.event.eventId);
        expect(req.headers["x-relay-event-type"]).toBe(req.event.type);
        expect(req.headers["content-type"]).toBe("application/json");
      }
      // A signature is bound to its own body: the tick's does not verify the normal event.
      expect(
        verifySignature(normal.raw, secret, String(tick.headers["x-hub-signature-256"])),
      ).toBe(false);
      const headerNames = (r: typeof normal) =>
        Object.keys(r.headers)
          .filter((k) => k.startsWith("x-") || k === "authorization" || k === "content-type")
          .sort();
      expect(headerNames(tick)).toEqual(headerNames(normal));
    } finally {
      await h.close();
    }
  });

  it("sends ticks on the RELAY_TICK_INTERVAL timer, and clears the timer on stop", async () => {
    const h = await startHarness();
    try {
      const relay = h.makeRelay({ tickIntervalMs: 100 });
      relay.start();
      expect(relay.tickTimerActive).toBe(true);
      await deliver(h, relay, [{ projectId: "proj-a1", to: "alpha" }]);
      await waitFor(() => (h.ticks("alpha").length >= 2 ? true : undefined));
      await relay.stop();
      expect(relay.tickTimerActive).toBe(false);
      const count = h.ticks("alpha").length;
      await Bun.sleep(300);
      expect(h.ticks("alpha").length).toBe(count);
      expect(h.ticks("idle")).toEqual([]);
    } finally {
      await h.close();
    }
  });

  it("sends no ticks when RELAY_TICK_INTERVAL_MINUTES=0", async () => {
    const h = await startHarness();
    try {
      const relay = h.makeRelay({}, { RELAY_TICK_INTERVAL_MINUTES: "0" });
      relay.start();
      expect(relay.tickTimerActive).toBe(false);
      await deliver(h, relay, [{ projectId: "proj-a1", to: "alpha" }]);
      await Bun.sleep(300);
      expect(h.ticks("alpha")).toEqual([]);
    } finally {
      await h.close();
    }
  });

  it("a failed (dead-lettered) delivery does not make a target active", async () => {
    const h = await startHarness();
    try {
      h.receivers.beta.status = 500;
      const relay = h.makeRelay({ deliveryMaxRetryMs: 1_000 });
      relay.start();
      await waitFor(() => (h.mcp.streamRequests.length >= 1 ? true : undefined));
      h.mcp.publish("thread.run_settled", { projectId: "proj-b", threadId: "t-b" });
      const deadLetter = path.join(h.dir, "dead-letter.beta.ndjson");
      await waitFor(() => (fs.existsSync(deadLetter) ? true : undefined), 5_000);
      await relay.dispatcher.waitForIdle();

      h.receivers.beta.status = 200;
      expect(relay.tick()).toEqual([]);
      await Bun.sleep(150);
      expect(h.ticks("beta")).toEqual([]);
    } finally {
      await h.close();
    }
  });

  it("keeps the activity window across a restart (state reload)", async () => {
    const h = await startHarness();
    try {
      const relay1 = h.makeRelay();
      relay1.start();
      await deliver(h, relay1, [{ projectId: "proj-b", to: "beta" }]);
      await relay1.stop();

      const persisted = JSON.parse(fs.readFileSync(path.join(h.dir, "state.json"), "utf8"));
      expect(persisted.targetActivity.beta).toEqual({
        lastDeliveredAt: TICK_T0,
        projects: { "proj-b": TICK_T0 },
      });

      h.clock.now = TICK_T0 + 5 * HOUR;
      const relay2 = h.makeRelay();
      relay2.start();
      expect(relay2.tick()).toEqual(["beta"]);
      await waitFor(() => (h.ticks("beta").length === 1 ? true : undefined));
      expect((h.ticks("beta")[0]!.data as { projectIds: string[] }).projectIds).toEqual(["proj-b"]);

      h.clock.now = TICK_T0 + 6 * HOUR + 60_000;
      expect(relay2.tick()).toEqual([]);
    } finally {
      await h.close();
    }
  });

  it("ticks alone do not extend the window: a target kept alive only by ticks goes idle", async () => {
    const h = await startHarness();
    try {
      const relay = h.makeRelay();
      relay.start();
      await deliver(h, relay, [{ projectId: "proj-a1", to: "alpha" }]);

      // Every 30 minutes for 6 hours: each tick is delivered (2xx) but must not count as activity.
      let delivered = 0;
      for (let t = 30; t <= 6 * 60; t += 30) {
        h.clock.now = TICK_T0 + t * 60_000;
        expect(relay.tick()).toEqual(["alpha"]);
        delivered += 1;
        await waitFor(() => (h.ticks("alpha").length === delivered ? true : undefined));
        await relay.dispatcher.waitForIdle();
      }

      h.clock.now = TICK_T0 + 6 * HOUR + 30 * 60_000;
      expect(relay.tick()).toEqual([]);
      await Bun.sleep(100);
      expect(h.ticks("alpha").length).toBe(delivered);

      // A new forwarded event reactivates the target, with only the projects seen in the window.
      await deliver(h, relay, [{ projectId: "proj-a2", to: "alpha" }]);
      expect(relay.tick()).toEqual(["alpha"]);
      await waitFor(() => (h.ticks("alpha").length === delivered + 1 ? true : undefined));
      expect((h.ticks("alpha").at(-1)!.data as { projectIds: string[] }).projectIds).toEqual([
        "proj-a2",
      ]);
    } finally {
      await h.close();
    }
  });
});
