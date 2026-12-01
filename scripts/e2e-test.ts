#!/usr/bin/env bun
/**
 * End-to-end verification script against the real local T3 Code server.
 *
 * 1. Starts a local HTTP receiver on 127.0.0.1:<ephemeral> that verifies HMAC-SHA256 signatures.
 * 2. Launches t3-relay pointing at T3_MCP_URL (from .env) and the local test receiver.
 * 3. Triggers a real trivial T3 thread (`t3 thread start`) to produce a live `thread.run_settled` event.
 * 4. Verifies end-to-end delivery and signature.
 * 5. With `--test-cursor-resume`, stops t3-relay, triggers a second thread while stopped,
 *    restarts t3-relay with the same cursor state file, and verifies the missed event is replayed.
 */
import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { loadConfig } from "../src/config.ts";
import { RotatingLogger } from "../src/logger.ts";
import { McpEventsClient } from "../src/mcpClient.ts";
import { T3Relay } from "../src/relay.ts";
import { StateStore } from "../src/state.ts";
import { verifySignature, WebhookForwarder, type OutboundRelayEvent } from "../src/webhook.ts";

interface ReceivedDelivery {
  readonly receivedAt: string;
  readonly signatureValid: boolean;
  readonly event: OutboundRelayEvent;
}

const testCursorResume = process.argv.includes("--test-cursor-resume");

function getArgValue(flag: string): string | undefined {
  const idx = process.argv.indexOf(flag);
  if (idx !== -1 && process.argv[idx + 1]) return process.argv[idx + 1];
  const prefix = `${flag}=`;
  const found = process.argv.find((a) => a.startsWith(prefix));
  return found ? found.slice(prefix.length) : undefined;
}

async function resolveProjectTarget(mcpUrl: string, token?: string): Promise<string> {
  const explicit = getArgValue("--project") ?? process.env.E2E_PROJECT;
  if (explicit) return explicit;

  // Query t3_project_list over MCP to pick cwd's project or the "No project" scratch workspace.
  try {
    const res = await fetch(mcpUrl, {
      method: "POST",
      headers: {
        accept: "application/json, text/event-stream",
        "content-type": "application/json",
        "mcp-protocol-version": "2026-07-28",
        "mcp-method": "tools/call",
        "mcp-name": "t3_project_list",
        ...(token ? { authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: {
          name: "t3_project_list",
          arguments: {},
          _meta: {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {},
            "io.modelcontextprotocol/clientInfo": { name: "t3-relay-e2e", version: "0.1.0" },
          },
        },
      }),
    });
    const body = (await res.json()) as {
      result?: { structuredContent?: { projects?: Array<{ id: string; workspaceRoot?: string; title?: string }> } };
    };
    const projects = body.result?.structuredContent?.projects ?? [];
    const cwdMatch = projects.find((p) => p.workspaceRoot === process.cwd());
    if (cwdMatch) return cwdMatch.id;
    const scratch = projects.find((p) => p.workspaceRoot?.endsWith("/.t3/scratch") || p.title === "No project");
    if (scratch) return scratch.id;
    if (projects[0]) return projects[0].id;
  } catch {
    // Fall back to ~/.t3/scratch
  }
  return path.join(os.homedir(), ".t3", "scratch");
}

async function triggerTrivialThread(project: string, prompt: string): Promise<string | undefined> {
  const args = ["t3", "thread", "start", project, prompt, "--title", "t3-relay e2e test", "--wait", "--json"];
  const provider = getArgValue("--provider") ?? process.env.E2E_PROVIDER;
  const model = getArgValue("--model") ?? process.env.E2E_MODEL;
  if (provider && model) {
    args.push("--provider", provider, "--model", model);
  }
  const proc = Bun.spawn(args, {
    stdout: "pipe",
    stderr: "pipe",
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  if (exitCode !== 0 && exitCode !== 2) {
    throw new Error(`t3 thread start failed (exit ${exitCode}): ${stderr || stdout}`);
  }
  try {
    const parsed = JSON.parse(stdout) as Record<string, unknown>;
    return typeof parsed.threadId === "string"
      ? parsed.threadId
      : typeof parsed.id === "string"
        ? parsed.id
        : undefined;
  } catch {
    return undefined;
  }
}

async function waitFor<T>(
  predicate: () => T | undefined,
  timeoutMs: number,
  description: string,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = predicate();
    if (value !== undefined) return value;
    await Bun.sleep(200);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for: ${description}`);
}

async function main(): Promise<void> {
  const baseConfig = loadConfig({ dryRun: true });
  const testSecret = crypto.randomBytes(24).toString("hex");
  const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "t3-relay-e2e-"));
  const stateFile = path.join(tempDir, "state.json");
  const deadLetterFile = path.join(tempDir, "dead-letter.ndjson");

  const received: ReceivedDelivery[] = [];
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const rawBody = Buffer.concat(chunks).toString("utf8");
      const sig = String(req.headers["x-relay-signature"] ?? "");
      const hubSig = String(req.headers["x-hub-signature-256"] ?? "");
      const signatureValid =
        verifySignature(rawBody, testSecret, sig) &&
        hubSig === sig &&
        verifySignature(rawBody, testSecret, hubSig);
      const event = JSON.parse(rawBody) as OutboundRelayEvent;
      received.push({
        receivedAt: new Date().toISOString(),
        signatureValid,
        event,
      });
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true }));
    });
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") {
    throw new Error("Failed to bind local test webhook receiver");
  }
  const webhookUrl = `http://127.0.0.1:${address.port}/webhook`;
  console.log(`[e2e] Test webhook receiver listening on ${webhookUrl}`);

  const makeRelay = () => {
    const logger = new RotatingLogger({ alsoConsole: true, minLevel: "info" });
    const config = {
      ...baseConfig,
      webhookUrl,
      webhookSecret: testSecret,
      allowInsecureWebhook: true,
      dryRun: false,
      stateFile,
      deadLetterFile,
      gapCoalesceMs: 200,
    };
    const state = new StateStore({ stateFile, deadLetterFile, persistEnabled: true });
    const client = new McpEventsClient({ url: config.t3McpUrl, token: config.t3McpToken });
    const forwarder = new WebhookForwarder({
      webhookUrl,
      webhookSecret: testSecret,
      dryRun: false,
      maxRetryMs: 30_000,
      requestTimeoutMs: 5_000,
      logger,
    });
    return { relay: new T3Relay({ config, client, state, forwarder, logger }), state };
  };

  try {
    // Quick preflight check
    const probe = new McpEventsClient({ url: baseConfig.t3McpUrl, token: baseConfig.t3McpToken });
    const discovered = await probe.discover();
    console.log(
      `[e2e] Connected to ${discovered.serverName ?? "T3"} v${discovered.serverVersion ?? "unknown"} (eventsExtension=${discovered.supportsEventsExtension})`,
    );
    const eventTypes = await probe.listEvents();
    console.log(`[e2e] Discovered ${eventTypes.length} event types: ${eventTypes.map((e) => e.name).join(", ")}`);

    const project = await resolveProjectTarget(baseConfig.t3McpUrl, baseConfig.t3McpToken);
    console.log(`[e2e] Using T3 project target: ${project}`);

    // Phase 1: live thread.run_settled
    const first = makeRelay();
    first.relay.start();
    await waitFor(
      () => (first.relay.activeEventTypes.includes("thread.run_settled") ? true : undefined),
      10_000,
      "thread.run_settled subscription active",
    );
    // Give the stream a moment to receive notifications/events/active
    await Bun.sleep(1_000);

    console.log("[e2e] Phase 1: triggering trivial T3 thread for live thread.run_settled...");
    const threadId1 = await triggerTrivialThread(project, "Reply with only the single word: pong");
    console.log(`[e2e] Phase 1 thread finished (threadId=${threadId1 ?? "unknown"})`);

    const match1 = await waitFor(
      () =>
        received.find(
          (r) =>
            r.event.type === "thread.run_settled" &&
            (!threadId1 || (r.event.data as Record<string, unknown>)?.threadId === threadId1),
        ),
      30_000,
      "signed thread.run_settled delivery",
    );

    if (!match1.signatureValid) {
      throw new Error("HMAC-SHA256 signature verification failed on phase 1 delivery!");
    }
    console.log("[e2e] Phase 1 PASS — received valid signed thread.run_settled:", JSON.stringify(match1.event));

    if (testCursorResume) {
      console.log("[e2e] Phase 2: stopping relay to test cursor resume across downtime...");
      await first.relay.stop();
      console.log("[e2e] Persisted state before downtime:", fs.readFileSync(stateFile, "utf8").trim());

      const beforeCount = received.length;
      const threadId2 = await triggerTrivialThread(project, "Reply with only the single word: resumed");
      console.log(`[e2e] Phase 2 thread finished while relay was STOPPED (threadId=${threadId2 ?? "unknown"})`);

      console.log("[e2e] Restarting relay with the same state file...");
      const second = makeRelay();
      second.relay.start();

      const match2 = await waitFor(
        () =>
          received
            .slice(beforeCount)
            .find(
              (r) =>
                r.event.type === "thread.run_settled" &&
                (!threadId2 || (r.event.data as Record<string, unknown>)?.threadId === threadId2),
            ),
        30_000,
        "missed thread.run_settled replayed after restart",
      );

      if (!match2.signatureValid) {
        throw new Error("HMAC-SHA256 signature verification failed on phase 2 delivery!");
      }
      console.log("[e2e] Phase 2 PASS — missed event replayed after restart:", JSON.stringify(match2.event));
      await second.relay.stop();
    } else {
      await first.relay.stop();
    }
  } finally {
    server.closeAllConnections();
    server.close();
    fs.rmSync(tempDir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error("[e2e] FAILED:", err instanceof Error ? err.message : String(err));
  process.exit(1);
});
