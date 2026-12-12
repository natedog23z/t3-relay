export const MCP_PROTOCOL_VERSION = "2026-07-28";
export const MCP_EVENTS_EXTENSION = "io.modelcontextprotocol/events";

export interface McpEventTypeDescriptor {
  readonly name: string;
  readonly description?: string;
  readonly delivery: ReadonlyArray<"poll" | "push" | "webhook" | string>;
  readonly inputSchema?: {
    readonly type?: string;
    readonly properties?: Record<string, unknown>;
    readonly required?: ReadonlyArray<string>;
  };
  readonly payloadSchema?: Record<string, unknown>;
}

export interface McpEventOccurrence {
  readonly eventId: string;
  readonly name: string;
  readonly timestamp: string;
  readonly data: unknown;
  readonly cursor?: string | null;
}

export interface McpDiscoverResult {
  readonly serverName?: string;
  readonly serverVersion?: string;
  readonly supportedVersions: ReadonlyArray<string>;
  readonly supportsEventsExtension: boolean;
  readonly eventsListChanged: boolean;
}

export interface McpPollResult {
  readonly events: ReadonlyArray<McpEventOccurrence>;
  readonly cursor: string | null;
  readonly truncated: boolean;
  readonly hasMore: boolean;
  readonly nextPollMs?: number;
}

export type McpStreamFrame =
  | {
      readonly kind: "active";
      readonly cursor: string | null;
      readonly truncated: boolean;
      readonly heartbeatMs: number;
    }
  | {
      readonly kind: "event";
      readonly event: McpEventOccurrence;
    }
  | {
      readonly kind: "heartbeat";
      readonly cursor: string | null;
    }
  | {
      readonly kind: "error";
      readonly error: { readonly code?: number; readonly message?: string; readonly data?: unknown };
    }
  | {
      readonly kind: "terminated";
      readonly error: { readonly code?: number; readonly message?: string; readonly data?: unknown };
    }
  | {
      readonly kind: "complete";
    };

export class McpRpcError extends Error {
  readonly httpStatus?: number;
  readonly rpcCode?: number;
  readonly rpcData?: unknown;

  constructor(
    message: string,
    options: { readonly httpStatus?: number; readonly rpcCode?: number; readonly rpcData?: unknown } = {},
  ) {
    super(message);
    this.name = "McpRpcError";
    this.httpStatus = options.httpStatus;
    this.rpcCode = options.rpcCode;
    this.rpcData = options.rpcData;
  }

  get isMethodNotFound(): boolean {
    return this.rpcCode === -32601;
  }

  get isNotFound(): boolean {
    return this.rpcCode === -32023;
  }

  get isForbidden(): boolean {
    return this.rpcCode === -32024 || this.httpStatus === 401 || this.httpStatus === 403;
  }

  get isUnsupported(): boolean {
    return this.rpcCode === -32025 || this.rpcCode === -32026;
  }
}

export interface McpClientOptions {
  readonly url: string;
  readonly token?: string;
  readonly clientName?: string;
  readonly clientVersion?: string;
  readonly requestTimeoutMs?: number;
  readonly fetchImpl?: typeof fetch;
}

interface JsonRpcEnvelope {
  readonly jsonrpc?: string;
  readonly id?: number | string | null;
  readonly method?: string;
  readonly params?: Record<string, unknown>;
  readonly result?: Record<string, unknown>;
  readonly error?: { readonly code?: number; readonly message?: string; readonly data?: unknown };
}

export class McpEventsClient {
  private readonly url: string;
  private readonly token: string | undefined;
  private readonly clientName: string;
  private readonly clientVersion: string;
  private readonly requestTimeoutMs: number;
  private readonly fetchImpl: typeof fetch;
  private nextId = 1;

  constructor(options: McpClientOptions) {
    this.url = options.url;
    this.token = options.token;
    this.clientName = options.clientName ?? "t3-relay";
    this.clientVersion = options.clientVersion ?? "0.1.0";
    this.requestTimeoutMs = options.requestTimeoutMs ?? 15_000;
    this.fetchImpl = options.fetchImpl ?? fetch;
  }

  private buildHeaders(method: string, eventName?: string): Record<string, string> {
    const headers: Record<string, string> = {
      accept: "application/json, text/event-stream",
      "content-type": "application/json",
      "mcp-protocol-version": MCP_PROTOCOL_VERSION,
      "mcp-method": method,
    };
    if (eventName) {
      headers["mcp-name"] = eventName;
    }
    if (this.token) {
      headers.authorization = `Bearer ${this.token}`;
    }
    return headers;
  }

  private buildRequestBody(method: string, params: Record<string, unknown>, id: number): string {
    return JSON.stringify({
      jsonrpc: "2.0",
      id,
      method,
      params: {
        ...params,
        _meta: {
          "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
          "io.modelcontextprotocol/clientCapabilities": {
            extensions: {
              [MCP_EVENTS_EXTENSION]: {},
            },
          },
          "io.modelcontextprotocol/clientInfo": {
            name: this.clientName,
            version: this.clientVersion,
          },
        },
      },
    });
  }

  private async rpcCall(
    method: string,
    params: Record<string, unknown>,
    options: {
      readonly eventName?: string;
      readonly signal?: AbortSignal;
      readonly timeoutMs?: number;
    } = {},
  ): Promise<Record<string, unknown>> {
    const id = this.nextId++;
    const controller = new AbortController();
    const onParentAbort = () => controller.abort();
    options.signal?.addEventListener("abort", onParentAbort, { once: true });
    const timeout = setTimeout(() => controller.abort(), options.timeoutMs ?? this.requestTimeoutMs);

    try {
      const response = await this.fetchImpl(this.url, {
        method: "POST",
        headers: this.buildHeaders(method, options.eventName),
        body: this.buildRequestBody(method, params, id),
        signal: controller.signal,
      });

      const contentType = response.headers.get("content-type") ?? "";
      const text = await response.text();
      let parsed: JsonRpcEnvelope | undefined;
      if (text.trim().length > 0 && contentType.includes("json")) {
        try {
          parsed = JSON.parse(text) as JsonRpcEnvelope;
        } catch {
          parsed = undefined;
        }
      } else if (text.trim().startsWith("{")) {
        try {
          parsed = JSON.parse(text) as JsonRpcEnvelope;
        } catch {
          parsed = undefined;
        }
      }

      if (parsed?.error) {
        throw new McpRpcError(parsed.error.message ?? `MCP error on ${method}`, {
          httpStatus: response.status,
          rpcCode: parsed.error.code,
          rpcData: parsed.error.data,
        });
      }

      if (!response.ok) {
        const message =
          (parsed as Record<string, unknown> | undefined)?.message ??
          (parsed as Record<string, unknown> | undefined)?.error ??
          text.slice(0, 300) ??
          `HTTP ${response.status}`;
        throw new McpRpcError(`MCP ${method} failed (HTTP ${response.status}): ${String(message)}`, {
          httpStatus: response.status,
        });
      }

      if (!parsed || typeof parsed.result !== "object" || parsed.result === null) {
        throw new McpRpcError(`MCP ${method} returned invalid JSON-RPC result`, {
          httpStatus: response.status,
        });
      }

      return parsed.result;
    } finally {
      clearTimeout(timeout);
      options.signal?.removeEventListener("abort", onParentAbort);
    }
  }

  /**
   * Read-only MCP `tools/call` (used for t3_thread_read / t3_thread_list with the relay's
   * orchestration:read token). Returns the tool's structured result: `structuredContent` when
   * present, else the first text content block parsed as JSON. Throws on tool errors.
   */
  async callTool(
    name: string,
    args: Record<string, unknown>,
    options: { readonly signal?: AbortSignal; readonly timeoutMs?: number } = {},
  ): Promise<unknown> {
    const result = await this.rpcCall(
      "tools/call",
      { name, arguments: args },
      { eventName: name, signal: options.signal, timeoutMs: options.timeoutMs },
    );
    return parseToolResult(name, result);
  }

  async discover(signal?: AbortSignal): Promise<McpDiscoverResult> {
    const result = await this.rpcCall("server/discover", {}, { signal });
    const meta = (result._meta ?? {}) as Record<string, unknown>;
    const serverInfo = (meta["io.modelcontextprotocol/serverInfo"] ?? {}) as Record<string, unknown>;
    const capabilities = (result.capabilities ?? {}) as Record<string, unknown>;
    const extensions = (capabilities.extensions ?? {}) as Record<string, unknown>;
    const eventsExt = (extensions[MCP_EVENTS_EXTENSION] ?? capabilities.events) as
      | Record<string, unknown>
      | undefined;

    return {
      serverName: typeof serverInfo.name === "string" ? serverInfo.name : undefined,
      serverVersion: typeof serverInfo.version === "string" ? serverInfo.version : undefined,
      supportedVersions: Array.isArray(result.supportedVersions)
        ? result.supportedVersions.filter((v): v is string => typeof v === "string")
        : [],
      supportsEventsExtension: eventsExt !== undefined && typeof eventsExt === "object",
      eventsListChanged: eventsExt?.listChanged === true,
    };
  }

  async listEvents(signal?: AbortSignal): Promise<ReadonlyArray<McpEventTypeDescriptor>> {
    const all: McpEventTypeDescriptor[] = [];
    let cursor: string | undefined;
    const seenCursors = new Set<string>();

    for (let page = 0; page < 50; page++) {
      const params: Record<string, unknown> = cursor ? { cursor } : {};
      const result = await this.rpcCall("events/list", params, { signal });
      const rawEvents = Array.isArray(result.events) ? result.events : [];
      for (const item of rawEvents) {
        if (item && typeof item === "object" && typeof (item as Record<string, unknown>).name === "string") {
          const rec = item as Record<string, unknown>;
          all.push({
            name: rec.name as string,
            description: typeof rec.description === "string" ? rec.description : undefined,
            delivery: Array.isArray(rec.delivery)
              ? rec.delivery.filter((d): d is string => typeof d === "string")
              : ["poll", "push"],
            inputSchema:
              rec.inputSchema && typeof rec.inputSchema === "object"
                ? (rec.inputSchema as McpEventTypeDescriptor["inputSchema"])
                : undefined,
            payloadSchema:
              rec.payloadSchema && typeof rec.payloadSchema === "object"
                ? (rec.payloadSchema as Record<string, unknown>)
                : undefined,
          });
        }
      }

      const nextCursor = typeof result.nextCursor === "string" ? result.nextCursor : undefined;
      if (!nextCursor || seenCursors.has(nextCursor)) break;
      seenCursors.add(nextCursor);
      cursor = nextCursor;
    }

    return all;
  }

  async pollEvents(
    options: {
      readonly name: string;
      readonly arguments: Record<string, unknown>;
      readonly cursor: string | null;
      readonly maxEvents?: number;
      readonly maxAgeMs?: number;
    },
    signal?: AbortSignal,
  ): Promise<McpPollResult> {
    const params: Record<string, unknown> = {
      name: options.name,
      arguments: options.arguments,
      cursor: options.cursor,
    };
    if (options.maxEvents !== undefined) params.maxEvents = options.maxEvents;
    if (options.maxAgeMs !== undefined) params.maxAgeMs = options.maxAgeMs;

    const result = await this.rpcCall("events/poll", params, {
      eventName: options.name,
      signal,
    });

    const events: McpEventOccurrence[] = [];
    if (Array.isArray(result.events)) {
      for (const raw of result.events) {
        const occ = parseOccurrence(raw, options.name);
        if (occ) events.push(occ);
      }
    }

    return {
      events,
      cursor: typeof result.cursor === "string" ? result.cursor : null,
      truncated: result.truncated === true,
      hasMore: result.hasMore === true,
      nextPollMs: typeof result.nextPollMs === "number" ? result.nextPollMs : undefined,
    };
  }

  async *streamEvents(
    options: {
      readonly name: string;
      readonly arguments: Record<string, unknown>;
      readonly cursor: string | null;
      readonly heartbeatMs?: number;
      readonly maxAgeMs?: number;
    },
    signal: AbortSignal,
  ): AsyncGenerator<McpStreamFrame, void, void> {
    const id = this.nextId++;
    const params: Record<string, unknown> = {
      name: options.name,
      arguments: options.arguments,
      cursor: options.cursor,
    };
    if (options.heartbeatMs !== undefined) params.heartbeatMs = options.heartbeatMs;
    if (options.maxAgeMs !== undefined) params.maxAgeMs = options.maxAgeMs;

    const response = await this.fetchImpl(this.url, {
      method: "POST",
      headers: this.buildHeaders("events/stream", options.name),
      body: this.buildRequestBody("events/stream", params, id),
      signal,
    });

    const contentType = (response.headers.get("content-type") ?? "").toLowerCase();

    // Non-SSE or error responses return JSON-RPC errors directly.
    if (!response.ok || !contentType.includes("text/event-stream")) {
      const text = await response.text().catch(() => "");
      let parsed: JsonRpcEnvelope | undefined;
      try {
        parsed = text.trim() ? (JSON.parse(text) as JsonRpcEnvelope) : undefined;
      } catch {
        parsed = undefined;
      }
      if (parsed?.error) {
        throw new McpRpcError(parsed.error.message ?? `MCP events/stream error for ${options.name}`, {
          httpStatus: response.status,
          rpcCode: parsed.error.code,
          rpcData: parsed.error.data,
        });
      }
      throw new McpRpcError(
        `MCP events/stream returned unexpected response (HTTP ${response.status}, content-type=${contentType || "none"}): ${text.slice(0, 300)}`,
        { httpStatus: response.status },
      );
    }

    if (!response.body) {
      throw new McpRpcError("MCP events/stream returned empty body", { httpStatus: response.status });
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder("utf-8");
    let buffer = "";

    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        // Normalize CRLF -> LF for SSE boundary splitting.
        if (buffer.includes("\r")) {
          buffer = buffer.replace(/\r\n/g, "\n").replace(/\r/g, "\n");
        }

        let sepIndex = buffer.indexOf("\n\n");
        while (sepIndex !== -1) {
          const rawEvent = buffer.slice(0, sepIndex);
          buffer = buffer.slice(sepIndex + 2);
          const frame = parseSseBlock(rawEvent, options.name);
          if (frame) {
            yield frame;
            if (frame.kind === "complete" || frame.kind === "terminated") {
              return;
            }
          }
          sepIndex = buffer.indexOf("\n\n");
        }
      }

      // Flush remaining buffered bytes after stream closes.
      buffer += decoder.decode();
      if (buffer.trim().length > 0) {
        const frame = parseSseBlock(buffer.replace(/\r\n/g, "\n"), options.name);
        if (frame) yield frame;
      }
    } finally {
      reader.cancel().catch(() => undefined);
    }
  }
}

function parseOccurrence(raw: unknown, fallbackName: string): McpEventOccurrence | null {
  if (!raw || typeof raw !== "object") return null;
  const rec = raw as Record<string, unknown>;
  if (typeof rec.eventId !== "string" || typeof rec.timestamp !== "string") return null;
  return {
    eventId: rec.eventId,
    name: typeof rec.name === "string" ? rec.name : fallbackName,
    timestamp: rec.timestamp,
    data: rec.data,
    cursor:
      typeof rec.cursor === "string"
        ? rec.cursor
        : rec.cursor === null
          ? null
          : undefined,
  };
}

function parseSseBlock(block: string, fallbackEventName: string): McpStreamFrame | null {
  const dataLines: string[] = [];
  for (const line of block.split("\n")) {
    if (line.startsWith(":") || line.trim().length === 0) continue;
    if (line.startsWith("data:")) {
      const rest = line.slice(5);
      dataLines.push(rest.startsWith(" ") ? rest.slice(1) : rest);
    }
  }
  if (dataLines.length === 0) return null;

  const dataStr = dataLines.join("\n").trim();
  if (!dataStr) return null;

  const msg = JSON.parse(dataStr) as JsonRpcEnvelope;

  if (msg.error) {
    throw new McpRpcError(msg.error.message ?? "MCP stream JSON-RPC error", {
      rpcCode: msg.error.code,
      rpcData: msg.error.data,
    });
  }

  if (msg.result !== undefined && msg.id !== undefined) {
    return { kind: "complete" };
  }

  const params = (msg.params ?? {}) as Record<string, unknown>;
  switch (msg.method) {
    case "notifications/events/active":
      return {
        kind: "active",
        cursor: typeof params.cursor === "string" ? params.cursor : null,
        truncated: params.truncated === true,
        heartbeatMs: typeof params.heartbeatMs === "number" && params.heartbeatMs > 0 ? params.heartbeatMs : 30_000,
      };
    case "notifications/events/event": {
      const occ = parseOccurrence(params, fallbackEventName);
      if (!occ) return null;
      return { kind: "event", event: occ };
    }
    case "notifications/events/heartbeat":
      return {
        kind: "heartbeat",
        cursor: typeof params.cursor === "string" ? params.cursor : null,
      };
    case "notifications/events/error":
      return {
        kind: "error",
        error:
          params.error && typeof params.error === "object"
            ? (params.error as { code?: number; message?: string; data?: unknown })
            : { message: "unknown event error" },
      };
    case "notifications/events/terminated":
      return {
        kind: "terminated",
        error:
          params.error && typeof params.error === "object"
            ? (params.error as { code?: number; message?: string; data?: unknown })
            : { message: "stream terminated" },
      };
    default:
      return null;
  }
}

function parseToolResult(name: string, result: Record<string, unknown>): unknown {
  const content = Array.isArray(result.content) ? result.content : [];
  const firstText = content.find(
    (c): c is { type: string; text: string } =>
      !!c && typeof c === "object" && (c as Record<string, unknown>).type === "text" &&
      typeof (c as Record<string, unknown>).text === "string",
  )?.text;
  if (result.isError === true) {
    throw new McpRpcError(`MCP tool ${name} returned an error: ${(firstText ?? "").slice(0, 200)}`);
  }
  if (result.structuredContent && typeof result.structuredContent === "object") {
    return result.structuredContent;
  }
  if (firstText === undefined) {
    throw new McpRpcError(`MCP tool ${name} returned no content`);
  }
  try {
    return JSON.parse(firstText) as unknown;
  } catch {
    throw new McpRpcError(`MCP tool ${name} returned non-JSON content`);
  }
}

/** Minimal, safely parsed view of a T3 thread (from t3_thread_list / t3_thread_read). */
export interface T3ThreadSummary {
  readonly threadId: string;
  readonly projectId: string | null;
  readonly title: string;
  readonly status: string;
  readonly parentThreadId: string | null;
  readonly settled: boolean;
  readonly archived: boolean;
  /** ISO timestamp of the thread's last update. */
  readonly updatedAt: string | null;
  /** Subagent / background tasks the thread is still waiting on. */
  readonly pendingBackgroundTasks: number;
  readonly providerInstanceId?: string | null;
  readonly model?: string | null;
}

export interface T3ThreadRead {
  readonly thread: T3ThreadSummary;
  /** Agent (assistant) message texts, newest first. */
  readonly agentMessages: ReadonlyArray<string>;
}

/** Read-only thread access used by the phase filter and stall check (injectable for tests). */
export interface T3ThreadReader {
  readThread(threadId: string, signal?: AbortSignal, environmentId?: string): Promise<T3ThreadRead>;
  listProjectThreads(projectId: string, signal?: AbortSignal): Promise<ReadonlyArray<T3ThreadSummary>>;
}

function str(rec: Record<string, unknown>, key: string): string | null {
  const v = rec[key];
  return typeof v === "string" && v.length > 0 ? v : null;
}

export function parseThreadSummary(raw: unknown): T3ThreadSummary | null {
  if (!raw || typeof raw !== "object") return null;
  const rec = raw as Record<string, unknown>;
  const threadId = str(rec, "threadId");
  if (!threadId) return null;
  const providerInstanceId = str(rec, "providerInstanceId");
  const model = str(rec, "model");
  return {
    threadId,
    projectId: str(rec, "projectId"),
    title: str(rec, "title") ?? "",
    status: str(rec, "status") ?? "unknown",
    parentThreadId: str(rec, "parentThreadId"),
    settled: rec.settled === true,
    archived: rec.archived === true,
    updatedAt: str(rec, "updatedAt"),
    pendingBackgroundTasks: Array.isArray(rec.pendingBackgroundTasks) ? rec.pendingBackgroundTasks.length : 0,
    ...(providerInstanceId ? { providerInstanceId } : {}),
    ...(model ? { model } : {}),
  };
}

/** T3ThreadReader over the relay's MCP client (t3_thread_read / t3_thread_list). */
export class McpThreadReader implements T3ThreadReader {
  constructor(
    private readonly client: Pick<McpEventsClient, "callTool">,
    private readonly timeoutMs = 5_000,
  ) {}

  async readThread(threadId: string, signal?: AbortSignal, environmentId?: string): Promise<T3ThreadRead> {
    const raw = await this.client.callTool(
      "t3_thread_read",
      { threadId, ...(environmentId ? { environmentId } : {}), view: "messages", limit: 50, maxCharsPerItem: 20_000 },
      { signal, timeoutMs: this.timeoutMs },
    );
    const rec = (raw && typeof raw === "object" ? raw : {}) as Record<string, unknown>;
    const thread = parseThreadSummary(rec.thread);
    if (!thread) throw new Error("t3_thread_read returned no thread");
    const items = Array.isArray(rec.items) ? rec.items : [];
    const agentMessages = items
      .filter((i): i is Record<string, unknown> => !!i && typeof i === "object")
      .filter((i) => i.type === "assistant_message" && typeof i.text === "string")
      .sort((a, b) => (Number(b.position) || 0) - (Number(a.position) || 0))
      .map((i) => i.text as string);
    return { thread, agentMessages };
  }

  async listProjectThreads(projectId: string, signal?: AbortSignal): Promise<ReadonlyArray<T3ThreadSummary>> {
    const raw = await this.client.callTool(
      "t3_thread_list",
      { projectId, includeSubagents: true, settled: false, limit: 50 },
      { signal, timeoutMs: this.timeoutMs },
    );
    const rec = (raw && typeof raw === "object" ? raw : {}) as Record<string, unknown>;
    if (!Array.isArray(rec.threads)) throw new Error("t3_thread_list returned no threads array");
    return rec.threads.map(parseThreadSummary).filter((t): t is T3ThreadSummary => t !== null);
  }
}
