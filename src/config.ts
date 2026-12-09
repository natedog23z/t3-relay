import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

export interface RelayConfig {
  readonly t3McpUrl: string;
  readonly t3McpToken: string | undefined;
  readonly webhookUrl: string | undefined;
  readonly webhookSecret: string | undefined;
  readonly allowInsecureWebhook: boolean;
  readonly eventTypesAllowlist: ReadonlySet<string> | null;
  /** Event types subscribed without subagent children (default: thread.run_settled). */
  readonly parentOnlyEventTypes: ReadonlySet<string>;
  readonly machineName: string;
  readonly pollIntervalMs: number;
  readonly heartbeatMs: number;
  readonly discoveryIntervalMs: number;
  readonly maxReconnectBackoffMs: number;
  readonly deliveryMaxRetryMs: number;
  readonly deliveryRequestTimeoutMs: number;
  readonly gapCoalesceMs: number;
  /** relay.tick period in ms (RELAY_TICK_INTERVAL_MINUTES); 0 disables ticks. */
  readonly tickIntervalMs: number;
  /** A target is active when it had a forwarded event delivered within this window (ms). */
  readonly tickActiveWindowMs: number;
  /** Actionable targets: a tagged parent idle this long with no running child is a relay.stall. */
  readonly stallThresholdMs: number;
  /** Timeout for read-only T3 thread reads (phase filter / stall check). */
  readonly threadReadTimeoutMs: number;
  readonly stateFile: string;
  readonly deadLetterFile: string;
  /** Per-project routing file (no secrets). When absent, .env provides one default target. */
  readonly routesFile: string;
  readonly hasRoutesFile: boolean;
  readonly logFile: string | undefined;
  readonly logMaxBytes: number;
  readonly logMaxFiles: number;
  readonly dryRun: boolean;
  readonly persistStateInDryRun: boolean;
}

export interface LoadConfigOptions {
  readonly envFile?: string;
  readonly env?: Record<string, string | undefined>;
  readonly dryRun?: boolean;
  readonly stateFile?: string;
  readonly logFile?: string;
  readonly routesFile?: string;
  readonly persistStateInDryRun?: boolean;
}

export function expandHome(filePath: string): string {
  if (filePath === "~") return os.homedir();
  if (filePath.startsWith("~/")) {
    return path.join(os.homedir(), filePath.slice(2));
  }
  return filePath;
}

/**
 * Minimal zero-dependency .env parser supporting comments, optional `export `,
 * single/double quotes, and basic escape sequences in double-quoted values.
 */
export function parseDotEnv(content: string): Record<string, string> {
  const result: Record<string, string> = {};
  for (const rawLine of content.split(/\r?\n/)) {
    const trimmed = rawLine.trim();
    if (trimmed.length === 0 || trimmed.startsWith("#")) continue;

    const line = trimmed.startsWith("export ") ? trimmed.slice(7).trim() : trimmed;
    const eqIndex = line.indexOf("=");
    if (eqIndex <= 0) continue;

    const key = line.slice(0, eqIndex).trim();
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) continue;

    let value = line.slice(eqIndex + 1).trim();
    if (
      (value.startsWith('"') && value.endsWith('"') && value.length >= 2) ||
      (value.startsWith("'") && value.endsWith("'") && value.length >= 2)
    ) {
      const quote = value[0];
      value = value.slice(1, -1);
      if (quote === '"') {
        value = value
          .replace(/\\n/g, "\n")
          .replace(/\\r/g, "\r")
          .replace(/\\t/g, "\t")
          .replace(/\\"/g, '"')
          .replace(/\\\\/g, "\\");
      }
    } else {
      const hashIndex = value.indexOf(" #");
      if (hashIndex !== -1) {
        value = value.slice(0, hashIndex).trim();
      }
    }
    result[key] = value;
  }
  return result;
}

function readPositiveInt(
  raw: string | undefined,
  fallback: number,
  name: string,
  min = 1,
): number {
  if (raw === undefined || raw.trim() === "") return fallback;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || !Number.isInteger(parsed) || parsed < min) {
    throw new Error(`Invalid integer for ${name}: ${raw}`);
  }
  return parsed;
}

function readBoolean(raw: string | undefined, fallback: boolean): boolean {
  if (raw === undefined || raw.trim() === "") return fallback;
  const normalized = raw.trim().toLowerCase();
  if (normalized === "1" || normalized === "true" || normalized === "yes") return true;
  if (normalized === "0" || normalized === "false" || normalized === "no") return false;
  return fallback;
}

export function loadConfig(options: LoadConfigOptions = {}): RelayConfig {
  const fileValues: Record<string, string> = {};
  const envFilePath = options.envFile
    ? path.resolve(expandHome(options.envFile))
    : path.resolve(process.cwd(), ".env");

  if (fs.existsSync(envFilePath)) {
    const content = fs.readFileSync(envFilePath, "utf8");
    Object.assign(fileValues, parseDotEnv(content));
  } else if (options.envFile) {
    throw new Error(`Specified env file not found: ${envFilePath}`);
  }

  const baseEnv = options.env ?? process.env;
  const get = (key: string): string | undefined => {
    const fromEnv = baseEnv[key];
    if (fromEnv !== undefined && fromEnv !== "") return fromEnv;
    const fromFile = fileValues[key];
    if (fromFile !== undefined && fromFile !== "") return fromFile;
    return undefined;
  };

  const dryRun = options.dryRun ?? false;
  const t3McpUrl = get("T3_MCP_URL") ?? "http://127.0.0.1:3773/mcp";
  const t3McpToken = get("T3_MCP_TOKEN");
  const webhookUrl = get("GROKBOT_WEBHOOK_URL");
  const webhookSecret = get("GROKBOT_WEBHOOK_SECRET");
  const allowInsecureWebhook = readBoolean(get("ALLOW_INSECURE_WEBHOOK"), false);

  try {
    new URL(t3McpUrl);
  } catch {
    throw new Error(`Invalid T3_MCP_URL: ${t3McpUrl}`);
  }

  const routesFile = path.resolve(
    expandHome(options.routesFile ?? get("ROUTES_FILE") ?? "~/.config/t3-relay/routes.json"),
  );
  const hasRoutesFile = fs.existsSync(routesFile);

  // Legacy single-target mode: .env must supply the webhook (routes.json targets are validated
  // in routing.ts, with secrets from the Keychain).
  if (!dryRun && !hasRoutesFile) {
    if (!webhookUrl) {
      throw new Error("GROKBOT_WEBHOOK_URL is required (unless running with --dry-run)");
    }
    let parsedWebhook: URL;
    try {
      parsedWebhook = new URL(webhookUrl);
    } catch {
      throw new Error(`Invalid GROKBOT_WEBHOOK_URL: ${webhookUrl}`);
    }
    if (parsedWebhook.protocol !== "https:" && !allowInsecureWebhook) {
      throw new Error(
        `GROKBOT_WEBHOOK_URL must use https:// (set ALLOW_INSECURE_WEBHOOK=true only for local tests): ${webhookUrl}`,
      );
    }
    if (!webhookSecret) {
      throw new Error("GROKBOT_WEBHOOK_SECRET is required (unless running with --dry-run)");
    }
  }

  const rawEventTypes = get("EVENT_TYPES");
  const eventTypesAllowlist =
    rawEventTypes !== undefined
      ? new Set(
          rawEventTypes
            .split(",")
            .map((s) => s.trim())
            .filter((s) => s.length > 0),
        )
      : null;

  // PARENT_ONLY_EVENT_TYPES: comma list; unset = "thread.run_settled"; set to empty to include
  // subagent children for every type (the old behaviour).
  const rawParentOnly = get("PARENT_ONLY_EVENT_TYPES");
  const parentOnlyEventTypes = new Set(
    (rawParentOnly ?? "thread.run_settled")
      .split(",")
      .map((s) => s.trim())
      .filter((s) => s.length > 0),
  );

  const stateFile = path.resolve(
    expandHome(options.stateFile ?? get("STATE_FILE") ?? "~/.local/state/t3-relay/state.json"),
  );
  const deadLetterFile = path.resolve(
    expandHome(
      get("DEAD_LETTER_FILE") ?? path.join(path.dirname(stateFile), "dead-letter.ndjson"),
    ),
  );
  const rawLogFile = options.logFile ?? get("LOG_FILE");
  const logFile = rawLogFile ? path.resolve(expandHome(rawLogFile)) : undefined;

  return {
    t3McpUrl,
    t3McpToken,
    webhookUrl,
    webhookSecret,
    allowInsecureWebhook,
    eventTypesAllowlist:
      eventTypesAllowlist && eventTypesAllowlist.size > 0 ? eventTypesAllowlist : null,
    parentOnlyEventTypes,
    machineName: get("MACHINE_NAME") ?? "mac-mini",
    pollIntervalMs: readPositiveInt(get("POLL_INTERVAL_MS"), 15_000, "POLL_INTERVAL_MS", 250),
    heartbeatMs: readPositiveInt(get("HEARTBEAT_MS"), 15_000, "HEARTBEAT_MS", 1_000),
    discoveryIntervalMs: readPositiveInt(
      get("DISCOVERY_INTERVAL_MS"),
      300_000,
      "DISCOVERY_INTERVAL_MS",
      1_000,
    ),
    maxReconnectBackoffMs: readPositiveInt(
      get("MAX_RECONNECT_BACKOFF_MS"),
      60_000,
      "MAX_RECONNECT_BACKOFF_MS",
      1_000,
    ),
    deliveryMaxRetryMs: readPositiveInt(
      get("DELIVERY_MAX_RETRY_MS"),
      600_000,
      "DELIVERY_MAX_RETRY_MS",
      1_000,
    ),
    deliveryRequestTimeoutMs: readPositiveInt(
      get("DELIVERY_REQUEST_TIMEOUT_MS"),
      15_000,
      "DELIVERY_REQUEST_TIMEOUT_MS",
      500,
    ),
    gapCoalesceMs: readPositiveInt(get("GAP_COALESCE_MS"), 1_500, "GAP_COALESCE_MS", 0),
    tickIntervalMs:
      readPositiveInt(
        get("RELAY_TICK_INTERVAL_MINUTES"),
        30,
        "RELAY_TICK_INTERVAL_MINUTES",
        0,
      ) * 60_000,
    tickActiveWindowMs:
      readPositiveInt(
        get("RELAY_TICK_ACTIVE_WINDOW_HOURS"),
        6,
        "RELAY_TICK_ACTIVE_WINDOW_HOURS",
        1,
      ) * 3_600_000,
    stallThresholdMs:
      readPositiveInt(get("STALL_THRESHOLD_MINUTES"), 10, "STALL_THRESHOLD_MINUTES", 1) * 60_000,
    threadReadTimeoutMs: readPositiveInt(
      get("THREAD_READ_TIMEOUT_MS"),
      5_000,
      "THREAD_READ_TIMEOUT_MS",
      250,
    ),
    stateFile,
    deadLetterFile,
    routesFile,
    hasRoutesFile,
    logFile,
    logMaxBytes: readPositiveInt(get("LOG_MAX_BYTES"), 10 * 1024 * 1024, "LOG_MAX_BYTES", 1024),
    logMaxFiles: readPositiveInt(get("LOG_MAX_FILES"), 5, "LOG_MAX_FILES", 1),
    dryRun,
    persistStateInDryRun: options.persistStateInDryRun ?? true,
  };
}
