import * as http from "node:http";
import { MCP_PROTOCOL_VERSION } from "../src/mcpClient.ts";

export interface StoredEvent {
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

export class MockT3McpServer {
  readonly server: http.Server;
  readonly token: string;
  readonly eventTypes: string[];
  rejectStreamWithUnsupported: boolean;
  heartbeatMs: number;
  epoch = "e1";
  seq = 0;
  buffer: StoredEvent[] = [];
  /** Optional MCP tools/call handler (read-only thread tools); absent = -32601 like before. */
  toolHandler: ((name: string, args: Record<string, unknown>) => unknown) | null = null;
  toolCalls: Array<{ name: string; args: Record<string, unknown> }> = [];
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

      if (body.method === "tools/call" && this.toolHandler) {
        const name = String(body.params?.name ?? "");
        const args = (body.params?.arguments ?? {}) as Record<string, unknown>;
        this.toolCalls.push({ name, args });
        let result: Record<string, unknown>;
        try {
          result = { content: [{ type: "text", text: JSON.stringify(this.toolHandler(name, args)) }] };
        } catch (err) {
          result = { isError: true, content: [{ type: "text", text: err instanceof Error ? err.message : String(err) }] };
        }
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result }));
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

export async function waitFor<T>(predicate: () => T | undefined, timeoutMs = 5_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = predicate();
    if (val !== undefined) return val;
    await Bun.sleep(25);
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

