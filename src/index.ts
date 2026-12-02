#!/usr/bin/env bun
import { loadConfig } from "./config.ts";
import { RotatingLogger, type LogLevel } from "./logger.ts";
import { McpEventsClient } from "./mcpClient.ts";
import { DeliveryDispatcher } from "./delivery.ts";
import { T3Relay } from "./relay.ts";
import { buildRoutingTable } from "./routing.ts";
import { StateStore } from "./state.ts";
import { WebhookForwarder } from "./webhook.ts";

interface CliArgs {
  dryRun: boolean;
  noState: boolean;
  debug: boolean;
  help: boolean;
  envFile?: string;
  stateFile?: string;
  logFile?: string;
}

function parseArgs(argv: ReadonlyArray<string>): CliArgs {
  const out: CliArgs = {
    dryRun: false,
    noState: false,
    debug: false,
    help: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--dry-run") {
      out.dryRun = true;
    } else if (arg === "--no-state") {
      out.noState = true;
    } else if (arg === "--debug") {
      out.debug = true;
    } else if (arg === "-h" || arg === "--help") {
      out.help = true;
    } else if (arg === "--env-file" && argv[i + 1]) {
      out.envFile = argv[++i];
    } else if (arg?.startsWith("--env-file=")) {
      out.envFile = arg.slice("--env-file=".length);
    } else if (arg === "--state-file" && argv[i + 1]) {
      out.stateFile = argv[++i];
    } else if (arg?.startsWith("--state-file=")) {
      out.stateFile = arg.slice("--state-file=".length);
    } else if (arg === "--log-file" && argv[i + 1]) {
      out.logFile = argv[++i];
    } else if (arg?.startsWith("--log-file=")) {
      out.logFile = arg.slice("--log-file=".length);
    } else {
      throw new Error(`Unknown CLI argument: ${arg}`);
    }
  }
  return out;
}

function printHelp(): void {
  process.stdout.write(`t3-relay — Forward T3 Code MCP Events (SEP-3415) to a Grok Bot webhook

Usage:
  bun run src/index.ts [options]

Options:
  --dry-run             Print captured events as JSON instead of POSTing to webhook
  --no-state            Do not persist cursor/dedupe state to disk
  --env-file <path>     Path to .env file (default: ./.env)
  --state-file <path>   Override STATE_FILE path
  --log-file <path>     Override LOG_FILE path (enables rotating file logging)
  --debug               Enable debug logging
  -h, --help            Show this help message
`);
}

async function main(): Promise<void> {
  const cli = parseArgs(process.argv.slice(2));
  if (cli.help) {
    printHelp();
    return;
  }

  const config = loadConfig({
    envFile: cli.envFile,
    dryRun: cli.dryRun,
    stateFile: cli.stateFile,
    logFile: cli.logFile,
    persistStateInDryRun: !cli.noState,
  });

  const minLevel: LogLevel = cli.debug ? "debug" : "info";
  const logger = new RotatingLogger({
    logFile: config.logFile,
    maxBytes: config.logMaxBytes,
    maxFiles: config.logMaxFiles,
    alsoConsole: cli.dryRun || !config.logFile,
    minLevel,
  });

  const state = new StateStore({
    stateFile: config.stateFile,
    deadLetterFile: config.deadLetterFile,
    persistEnabled: !cli.noState && (!config.dryRun || config.persistStateInDryRun),
  });

  const client = new McpEventsClient({
    url: config.t3McpUrl,
    token: config.t3McpToken,
  });

  // Secrets are read from the Keychain here (routes.json mode) and never logged.
  const routing = buildRoutingTable(config);
  logger.info("delivery targets configured", {
    source: routing.source,
    routesFile: routing.source === "routes.json" ? config.routesFile : undefined,
    targets: routing.targets.map((t) => t.name),
    routedProjects: routing.routes.size,
    defaultTargets: routing.defaultTargets,
  });

  const dispatcher = new DeliveryDispatcher(routing.targets, {
    stateDir: state.stateDir,
    maxRetryMs: config.deliveryMaxRetryMs,
    logger,
    persistEnabled: state.persistEnabled,
    makeForwarder: (target) =>
      new WebhookForwarder({
        webhookUrl: target.url,
        webhookSecret: target.secret,
        dryRun: config.dryRun,
        maxRetryMs: config.deliveryMaxRetryMs,
        requestTimeoutMs: config.deliveryRequestTimeoutMs,
        logger,
        targetName: target.name,
      }),
  });

  const relay = new T3Relay({
    config,
    client,
    state,
    dispatcher,
    routing,
    logger,
  });

  let shuttingDown = false;
  const shutdown = (sig: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info("received shutdown signal", { signal: sig });
    void relay.stop().finally(() => {
      process.exit(0);
    });
  };

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));

  relay.start();
  await relay.waitUntilStopped();
}

main().catch((err) => {
  process.stderr.write(`[t3-relay] fatal: ${err instanceof Error ? err.message : String(err)}\n`);
  process.exit(1);
});
