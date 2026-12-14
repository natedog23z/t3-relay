import * as fs from "node:fs";
import * as path from "node:path";

export type LogLevel = "debug" | "info" | "warn" | "error";

export interface LoggerOptions {
  readonly logFile?: string;
  readonly maxBytes?: number;
  readonly maxFiles?: number;
  readonly alsoConsole?: boolean;
  readonly minLevel?: LogLevel;
}

const LEVEL_RANK: Record<LogLevel, number> = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
};

const REDACTED_KEYS = new Set([
  "authorization",
  "token",
  "secret",
  "t3_mcp_token",
  "webhookSecret",
  "t3McpToken",
]);

function sanitize(value: unknown): unknown {
  if (value === null || value === undefined || typeof value !== "object") {
    return value;
  }
  if (value instanceof Error) {
    return { name: value.name, message: value.message };
  }
  if (Array.isArray(value)) {
    return value.map(sanitize);
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    out[k] = k.toLowerCase().endsWith("_secret") || REDACTED_KEYS.has(k.toLowerCase()) || REDACTED_KEYS.has(k) ? "[REDACTED]" : sanitize(v);
  }
  return out;
}

/**
 * Structured logger with built-in size-based file rotation (no sudo/newsyslog required).
 */
export class RotatingLogger {
  private readonly logFile: string | undefined;
  private readonly maxBytes: number;
  private readonly maxFiles: number;
  private readonly alsoConsole: boolean;
  private readonly minLevel: number;

  constructor(options: LoggerOptions = {}) {
    this.logFile = options.logFile;
    this.maxBytes = options.maxBytes ?? 10 * 1024 * 1024;
    this.maxFiles = options.maxFiles ?? 5;
    this.alsoConsole = options.alsoConsole ?? options.logFile === undefined;
    this.minLevel = LEVEL_RANK[options.minLevel ?? "info"];

    if (this.logFile) {
      fs.mkdirSync(path.dirname(this.logFile), { recursive: true });
    }
  }

  debug(msg: string, fields?: Record<string, unknown>): void {
    this.write("debug", msg, fields);
  }

  info(msg: string, fields?: Record<string, unknown>): void {
    this.write("info", msg, fields);
  }

  warn(msg: string, fields?: Record<string, unknown>): void {
    this.write("warn", msg, fields);
  }

  error(msg: string, fields?: Record<string, unknown>): void {
    this.write("error", msg, fields);
  }

  private write(level: LogLevel, msg: string, fields?: Record<string, unknown>): void {
    if (LEVEL_RANK[level] < this.minLevel) return;

    const entry = {
      ts: new Date().toISOString(),
      level,
      msg,
      ...(fields ? (sanitize(fields) as Record<string, unknown>) : {}),
    };
    const line = `${JSON.stringify(entry)}\n`;

    if (this.alsoConsole) {
      const target = level === "error" || level === "warn" ? process.stderr : process.stderr;
      target.write(line);
    }

    if (this.logFile) {
      this.appendWithRotation(line);
    }
  }

  private appendWithRotation(line: string): void {
    if (!this.logFile) return;
    try {
      const lineBytes = Buffer.byteLength(line, "utf8");
      if (fs.existsSync(this.logFile)) {
        const stats = fs.statSync(this.logFile);
        if (stats.size + lineBytes > this.maxBytes) {
          this.rotate();
        }
      }
      fs.appendFileSync(this.logFile, line, { encoding: "utf8", mode: 0o600 });
    } catch (err) {
      process.stderr.write(
        `[t3-relay] Failed to write log file ${this.logFile}: ${err instanceof Error ? err.message : String(err)}\n`,
      );
    }
  }

  private rotate(): void {
    if (!this.logFile) return;
    const oldest = `${this.logFile}.${this.maxFiles}`;
    if (fs.existsSync(oldest)) {
      fs.unlinkSync(oldest);
    }
    for (let i = this.maxFiles - 1; i >= 1; i--) {
      const src = `${this.logFile}.${i}`;
      const dst = `${this.logFile}.${i + 1}`;
      if (fs.existsSync(src)) {
        fs.renameSync(src, dst);
      }
    }
    if (fs.existsSync(this.logFile)) {
      fs.renameSync(this.logFile, `${this.logFile}.1`);
    }
  }
}
