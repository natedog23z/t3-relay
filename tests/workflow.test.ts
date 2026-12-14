import { describe, expect, it } from "bun:test";
import { sanitizeEventForRoutine } from "../src/claudeRoutine.ts";
import { McpEventsClient, McpThreadReader } from "../src/mcpClient.ts";
import { Router, parseRoutesFile, shouldForwardWorkflow } from "../src/routing.ts";
import type { OutboundRelayEvent } from "../src/webhook.ts";
import { MockT3McpServer } from "./helpers.ts";

function evt(type: string, data: Record<string, unknown>): OutboundRelayEvent {
  return { source: "t3-relay", machine: "m", eventId: `e_${type}`, type, timestamp: "2026-12-09T12:00:00.000Z", data };
}

describe("McpThreadReader over MCP tools/call", () => {
  it("reads agent messages newest first via the relay token", async () => {
    const mcp = new MockT3McpServer();
    const url = await mcp.listen();
    try {
      mcp.toolHandler = (name, args) => {
        if (name === "t3_thread_read") {
          return {
            thread: { threadId: args.threadId, projectId: "p1", title: "[epic-z] E", status: "waiting", updatedAt: "2026-12-09T11:00:00Z" },
            items: [
              { position: 3, type: "assistant_message", text: "old" },
              { position: 9, type: "user_message", text: "user" },
              { position: 7, type: "assistant_message", text: "new" },
            ],
          };
        }
        throw new Error("unknown tool");
      };
      const reader = new McpThreadReader(new McpEventsClient({ url, token: mcp.token }), 1_000);
      const read = await reader.readThread("t-1");
      expect(read.thread.title).toBe("[epic-z] E");
      expect(read.agentMessages).toEqual(["new", "old"]);
      mcp.toolHandler = () => {
        throw new Error("boom");
      };
      await expect(reader.readThread("t-1")).rejects.toThrow(/returned an error/);
    } finally {
      await mcp.close();
    }
  });
});

describe("workflow step filtering and workflowRunId routing", () => {
  it("in workflow mode forwards workflow transitions + pr.watch_wake, drops thread settles and completed save-queue", () => {
    expect(shouldForwardWorkflow(evt("workflow.run_ended", { workflowRunId: "w1", workflow: "run-epic", outcome: "completed" }))).toBe(true);
    expect(shouldForwardWorkflow(evt("workflow.run_paused", { workflowRunId: "w1", workflow: "run-epic" }))).toBe(true);
    expect(shouldForwardWorkflow(evt("workflow.needs_input", { workflowRunId: "w1", workflow: "run-epic" }))).toBe(true);
    expect(shouldForwardWorkflow(evt("pr.watch_wake", { prNumber: 18 }))).toBe(true);
    expect(shouldForwardWorkflow(evt("relay.gap", { reason: "truncated" }))).toBe(true);

    // Routine save-queue completion is quiet; stopped/cancelled save-queue still alerts.
    expect(shouldForwardWorkflow(evt("workflow.run_ended", { workflowRunId: "sq1", workflow: "save-queue", outcome: "completed" }))).toBe(false);
    expect(shouldForwardWorkflow(evt("workflow.run_ended", { workflowRunId: "sq2", workflow: "save-queue", outcome: "stopped" }))).toBe(true);

    // Standalone thread settles and needs_input are dropped in workflow mode.
    expect(shouldForwardWorkflow(evt("thread.run_settled", { threadId: "t1", outcome: "completed" }))).toBe(false);
    expect(shouldForwardWorkflow(evt("thread.needs_input", { threadId: "t1" }))).toBe(false);
  });

  it("Router routes workflow.run_paused / workflow.run_ended via learned workflowRunId -> projectId", () => {
    const cache = new Map<string, string>();
    const state = {
      getThreadProject: (k: string) => cache.get(k) ?? null,
      rememberThreadProject: (k: string, p: string) => {
        cache.set(k, p);
      },
    };
    const parsed = parseRoutesFile({
      targets: [
        { name: "board", url: "https://example.com/board", keychainService: "k1" },
        { name: "crab", url: "https://example.com/crab", keychainService: "k2", adapter: "claude-routine", filter: "workflow" },
      ],
      routes: { "proj-crab": ["crab"] },
      default: ["board"],
    });
    const router = new Router(
      {
        targets: parsed.targets.map((t) => ({ ...t, secret: "s", deadLetterFile: "/tmp/dl" })),
        routes: new Map(Object.entries(parsed.routes)),
        defaultTargets: parsed.default,
      },
      state,
    );

    // Step 1: internal agent step carries both projectId and workflowRunId.
    const d1 = router.route(evt("thread.run_settled", { projectId: "proj-crab", threadId: "t-plan", workflowRunId: "run-99" }));
    expect(d1.targets).toEqual(["crab"]);

    // Step 2: workflow.run_paused carries workflowRunId with projectId=null -> resolves to proj-crab!
    const pausedEvt = evt("workflow.run_paused", { projectId: null, threadId: null, workflowRunId: "run-99", workflow: "run-epic" });
    const d2 = router.route(pausedEvt);
    expect(d2.projectId).toBe("proj-crab");
    expect(d2.targets).toEqual(["crab"]);

    // Sanitizer keeps workflowRunId and workflow in the IDs-only routine payload.
    const sanitized = sanitizeEventForRoutine(pausedEvt);
    expect(sanitized.data).toMatchObject({ workflowRunId: "run-99", workflow: "run-epic" });
  });
});
