import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { loadConfig, parseDotEnv } from "../src/config.ts";
import { RotatingLogger } from "../src/logger.ts";
import { McpEventsClient, MCP_PROTOCOL_VERSION } from "../src/mcpClient.ts";
import { buildSubscriptionArguments, T3Relay } from "../src/relay.ts";
import { StateStore } from "../src/state.ts";
import { signPayload, verifySignature, WebhookForwarder, type OutboundRelayEvent } from "../src/webhook.ts";

interface StoredEvent {
  readonly seq: number;
  readonly eventId: string;
  readonly name: string;
  readonly timestamp: string;
  readonly data: Record<string, unknown>;
}

interface MockMcpServerOptions {
  readonly token?: string;
  readonly eventTypes?: ReadonlyArray<string>;
  readonly rejectStreamWithUnsupported?: boolean;
  readonly heartbeatMs?: number;
}

class MockT3McpServer {
  readonly server: http.Server;
  readonly token: string;
  readonly eventTypes: string[];
  rejectStreamWithUnsupported: boolean;
  heartbeatMs: number;
  epoch = "e1";
  seq = 0;
  buffer: StoredEvent[] = [];
  streamRequests: Array<{ name: string; args: Record<string, unknown>; cursor: string | null }> = [];
  pollRequests: Array<{ name: string; args: Record<string, unknown>; cursor: string | null }> = [];
  private liveClients = new Set<{
    name: string;
    subId: number | string;
    res: http.ServerResponse;
    heartbeatTimer: ReturnType<typeof setInterval>;
  }>();

  constructor(options: MockMcpServerOptions = {}) {
    this.token = options.token ?? "test-mcp-token";
    this.eventTypes = [...(options.eventTypes ?? ["thread.run_settled", "thread.needs_input"])];
    this.rejectStreamWithUnsupported = options.rejectStreamWithUnsupported ?? false;
    this.heartbeatMs = options.heartbeatMs ?? 5_000;
    this.server = http.createServer((req, res) => this.handleRequest(req, res));
  }

  async listen(): Promise<string> {
    await new Promise<void>((resolve) => this.server.listen(0, "127.0.0.1", resolve));
    const addr = this.server.address();
    if (!addr || typeof addr === "string") throw new Error("Failed to bind mock MCP server");
    return `http://127.0.0.1:${addr.port}/mcp`;
  }

  async close(): Promise<void> {
    for (const c of this.liveClients) {
      clearInterval(c.heartbeatTimer);
      c.res.end();
    }
    this.liveClients.clear();
    this.server.closeAllConnections();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  publish(name: string, data: Record<string, unknown>, eventId?: string): StoredEvent {
    const seq = ++this.seq;
    const evt: StoredEvent = {
      seq,
      eventId: eventId ?? `evt_${name.replace(/\W/g, "_")}_${seq}`,
      name,
      timestamp: new Date().toISOString(),
      data,
    };
    this.buffer.push(evt);
    const cursor = `${this.epoch}.${seq}`;
    for (const client of this.liveClients) {
      if (client.name !== name) continue;
      this.writeSse(client.res, {
        jsonrpc: "2.0",
        method: "notifications/events/event",
        params: {
          eventId: evt.eventId,
          name: evt.name,
          timestamp: evt.timestamp,
          data: evt.data,
          cursor,
          _meta: { "io.modelcontextprotocol/subscriptionId": client.subId },
        },
      });
    }
    return evt;
  }

  private cursorAt(seq: number): string {
    return `${this.epoch}.${seq}`;
  }

  private readAfter(name: string, cursor: string | null): { events: StoredEvent[]; truncated: boolean } {
    if (cursor === null) {
      return { events: [], truncated: false };
    }
    const [ep, rawSeq] = cursor.split(".");
    const seqNum = Number(rawSeq);
    if (ep !== this.epoch || !Number.isInteger(seqNum) || seqNum < 0 || seqNum > this.seq) {
      return {
        events: this.buffer.filter((e) => e.name === name),
        truncated: true,
      };
    }
    return {
      events: this.buffer.filter((e) => e.name === name && e.seq > seqNum),
      truncated: false,
    };
  }

  private writeSse(res: http.ServerResponse, payload: unknown): void {
    res.write(`data: ${JSON.stringify(payload)}\n\n`);
  }

  private handleRequest(req: http.IncomingMessage, res: http.ServerResponse): void {
    if (req.headers.authorization !== `Bearer ${this.token}`) {
      res.writeHead(401, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "invalid_mcp_credential" }));
      return;
    }

    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
        id: number;
        method: string;
        params?: Record<string, unknown>;
      };
      const method = req.headers["mcp-method"];
      const protocolVersion = req.headers["mcp-protocol-version"];
      const mcpName = req.headers["mcp-name"];

      if (protocolVersion !== MCP_PROTOCOL_VERSION || method !== body.method) {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            jsonrpc: "2.0",
            id: body.id,
            error: { code: -32020, message: "Missing or mismatched MCP headers" },
          }),
        );
        return;
      }

      if (body.method === "server/discover") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            jsonrpc: "2.0",
            id: body.id,
            result: {
              _meta: { "io.modelcontextprotocol/serverInfo": { name: "T3 Code", version: "0.1.13-mock" } },
              resultType: "complete",
              supportedVersions: ["2025-06-18", "2026-07-28"],
              capabilities: {
                extensions: { "io.modelcontextprotocol/events": {} },
              },
            },
          }),
        );
        return;
      }

      if (body.method === "events/list") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            jsonrpc: "2.0",
            id: body.id,
            result: {
              resultType: "complete",
              events: this.eventTypes.map((name) => ({
                name,
                description: `Mock ${name}`,
                delivery: ["poll", "push", "webhook"],
                inputSchema: {
                  type: "object",
                  properties: {
                    projectIds: { type: "array" },
                    threadIds: { type: "array" },
                    includeSubagentChildren: { type: "boolean" },
                  },
                },
                payloadSchema: { type: "object" },
              })),
            },
          }),
        );
        return;
      }

      const params = body.params ?? {};
      const name = String(params.name ?? "");
      if (mcpName !== name) {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            jsonrpc: "2.0",
            id: body.id,
            error: { code: -32020, message: "Mcp-Name header must match params.name" },
          }),
        );
        return;
      }

      const cursor = typeof params.cursor === "string" ? params.cursor : null;
      const args = (params.arguments ?? {}) as Record<string, unknown>;

      if (body.method === "events/poll") {
        this.pollRequests.push({ name, args, cursor });
        const { events, truncated } = this.readAfter(name, cursor);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            jsonrpc: "2.0",
            id: body.id,
            result: {
              resultType: "complete",
              events: events.map((e) => ({
                eventId: e.eventId,
                name: e.name,
                timestamp: e.timestamp,
                data: e.data,
              })),
              cursor: this.cursorAt(this.seq),
              truncated,
              hasMore: false,
              nextPollMs: 15_000,
            },
          }),
        );
        return;
      }

      if (body.method === "events/stream") {
        this.streamRequests.push({ name, args, cursor });
        if (this.rejectStreamWithUnsupported) {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(
            JSON.stringify({
              jsonrpc: "2.0",
              id: body.id,
              error: { code: -32025, message: "Unsupported delivery mode: push" },
            }),
          );
          return;
        }

        res.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
          connection: "keep-alive",
        });
        res.flushHeaders();

        const { events, truncated } = this.readAfter(name, cursor);
        const startCursor = this.cursorAt(this.seq);
        this.writeSse(res, {
          jsonrpc: "2.0",
          method: "notifications/events/active",
          params: {
            cursor: startCursor,
            truncated,
            heartbeatMs: this.heartbeatMs,
            _meta: { "io.modelcontextprotocol/subscriptionId": body.id },
          },
        });

        for (const e of events) {
          this.writeSse(res, {
            jsonrpc: "2.0",
            method: "notifications/events/event",
            params: {
              eventId: e.eventId,
              name: e.name,
              timestamp: e.timestamp,
              data: e.data,
              cursor: this.cursorAt(e.seq),
              _meta: { "io.modelcontextprotocol/subscriptionId": body.id },
            },
          });
        }

        const heartbeatTimer = setInterval(() => {
          this.writeSse(res, {
            jsonrpc: "2.0",
            method: "notifications/events/heartbeat",
            params: {
              cursor: this.cursorAt(this.seq),
              _meta: { "io.modelcontextprotocol/subscriptionId": body.id },
            },
          });
        }, this.heartbeatMs);

        const entry = { name, subId: body.id, res, heartbeatTimer };
        this.liveClients.add(entry);
        res.on("close", () => {
          clearInterval(heartbeatTimer);
          this.liveClients.delete(entry);
        });
        return;
      }

      res.writeHead(404, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          jsonrpc: "2.0",
          id: body.id,
          error: { code: -32601, message: `Method not found: ${body.method}` },
        }),
      );
    });
  }
}

async function waitFor<T>(predicate: () => T | undefined, timeoutMs = 5_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = predicate();
    if (val !== undefined) return val;
    await Bun.sleep(25);
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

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
        env: {
          T3_MCP_URL: "http://127.0.0.1:3773/mcp",
          GROKBOT_WEBHOOK_URL: "http://example.com/hook",
          GROKBOT_WEBHOOK_SECRET: "secret",
        },
      }),
    ).toThrow(/https:\/\//);

    const allowed = loadConfig({
      env: {
        T3_MCP_URL: "http://127.0.0.1:3773/mcp",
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
        env: {
          T3_MCP_URL: mcpUrl,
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

      // Wait until both event types have opened streams with includeSubagentChildren: true
      await waitFor(() => (mcp.streamRequests.length >= 2 ? true : undefined));
      expect(mcp.streamRequests.every((r) => r.args.includeSubagentChildren === true)).toBe(true);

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
      env: {
        T3_MCP_URL: mcpUrl,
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
      env: {
        T3_MCP_URL: mcpUrl,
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
