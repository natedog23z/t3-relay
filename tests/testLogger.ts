import type { RotatingLogger } from "../src/logger.ts";

export interface LogEntry {
  readonly level: "debug" | "info" | "warn" | "error";
  readonly msg: string;
  readonly fields?: Record<string, unknown>;
}

/** In-memory logger with the RotatingLogger surface, for asserting what was (not) logged. */
export function captureLogger(): { logger: RotatingLogger; entries: LogEntry[]; text(): string } {
  const entries: LogEntry[] = [];
  const at =
    (level: LogEntry["level"]) =>
    (msg: string, fields?: Record<string, unknown>): void => {
      entries.push({ level, msg, fields });
    };
  const logger = {
    debug: at("debug"),
    info: at("info"),
    warn: at("warn"),
    error: at("error"),
  } as unknown as RotatingLogger;
  return { logger, entries, text: () => JSON.stringify(entries) };
}
