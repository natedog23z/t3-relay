import { describe, expect, it } from "bun:test";
import { sanitizeEventForRoutine } from "../src/claudeRoutine.ts";
import { McpEventsClient, McpThreadReader, type T3ThreadReader, type T3ThreadSummary } from "../src/mcpClient.ts";
import { parseLatestStatus, PhaseFilter } from "../src/phaseFilter.ts";
import type { OutboundRelayEvent } from "../src/webhook.ts";
import { MockT3McpServer } from "./helpers.ts";
import { captureLogger } from "./testLogger.ts";

const SHA = "0123456789abcdef0123456789abcdef01234567";
const NOW = Date.parse("2026-12-09T12:00:00.000Z");
const MIN = 60_000;

function evt(type: string, data: Record<string, unknown>): OutboundRelayEvent {
  return { source: "t3-relay", machine: "m", eventId: `e_${type}`, type, timestamp: "2026-12-09T12:00:00.000Z", data };
}

function thread(over: Partial<T3ThreadSummary> & { threadId: string }): T3ThreadSummary {
  return {
    projectId: "p1",
    title: "[slice-a1] Thing",
    status: "completed",
    parentThreadId: null,
    settled: false,
    archived: false,
    updatedAt: new Date(NOW - 30 * MIN).toISOString(),
    pendingBackgroundTasks: 0,
    ...over,
  };
}

class FakeReader implements T3ThreadReader {
  messages = new Map<string, string[]>();
  threads: T3ThreadSummary[] = [];
  readCalls: string[] = [];
  failRead = false;
  failList = false;
  async readThread(threadId: string) {
    this.readCalls.push(threadId);
    if (this.failRead) throw new Error("read timed out");
    return { thread: thread({ threadId }), agentMessages: this.messages.get(threadId) ?? [] };
  }
  async listProjectThreads() {
    if (this.failList) throw new Error("list failed");
    return this.threads;
  }
}

function setup() {
  const reader = new FakeReader();
  const log = captureLogger();
  const clock = { now: NOW };
  const filter = new PhaseFilter({
    reader,
    logger: log.logger,
    stallThresholdMs: 10 * MIN,
    machineName: "m",
    now: () => clock.now,
  });
  return { reader, log, filter, clock };
}

describe("parseLatestStatus", () => {
  it("takes the last STATUS line of the newest agent message that has one", () => {
    expect(
      parseLatestStatus([
        "no status here",
        `STATUS [slice-a1] qa: round 1\nthen STATUS [slice-a1] ready-to-merge: PR #12, head ${SHA}, https://x`,
        "STATUS [slice-a1] build: old",
      ]),
    ).toEqual({ tag: "slice-a1", phase: "ready-to-merge", prNumber: 12, headSha: SHA });
    expect(parseLatestStatus(["nothing"])).toBeNull();
  });
});

describe("PhaseFilter.evaluate (actionable targets)", () => {
  for (const phase of ["setup", "plan", "plan-review", "build", "pr", "qa", "ci", "cleanup"]) {
    it(`drops a completed run whose latest phase is ${phase}`, async () => {
      const { reader, filter, log } = setup();
      reader.messages.set("t1", [`STATUS [slice-a1] ${phase}: working`]);
      const d = await filter.evaluate(evt("thread.run_settled", { threadId: "t1", outcome: "completed" }));
      expect(d.forward).toBe(false);
      expect(d.reason).toContain(phase);
      expect(log.entries.some((e) => e.msg.includes("dropped") && e.fields?.phase === phase)).toBe(true);
    });
  }

  it("forwards ready-to-merge with phase, prNumber and headSha attached", async () => {
    const { reader, filter } = setup();
    reader.messages.set("t1", [`STATUS [slice-a1] ready-to-merge: PR #77, head ${SHA}, https://gh/pr/77, summary`]);
    const d = await filter.evaluate(evt("thread.run_settled", { threadId: "t1", projectId: "p1", outcome: "completed" }));
    expect(d.forward).toBe(true);
    expect(d.event.data).toEqual({ threadId: "t1", projectId: "p1", outcome: "completed", phase: "ready-to-merge", prNumber: 77, headSha: SHA });
    expect(sanitizeEventForRoutine(d.event).data).toMatchObject({ phase: "ready-to-merge", prNumber: 77, headSha: SHA });
  });

  for (const phase of ["blocked", "done"]) {
    it(`forwards a completed run at ${phase}`, async () => {
      const { reader, filter } = setup();
      reader.messages.set("t1", [`STATUS [epic-x] ${phase}: detail`]);
      const d = await filter.evaluate(evt("thread.run_settled", { threadId: "t1", outcome: "completed" }));
      expect(d.forward).toBe(true);
      expect((d.event.data as Record<string, unknown>).phase).toBe(phase);
    });
  }

  it("forwards a completed run with no STATUS line", async () => {
    const { filter } = setup();
    expect((await filter.evaluate(evt("thread.run_settled", { threadId: "t1", outcome: "completed" }))).forward).toBe(true);
  });

  for (const outcome of ["failed", "interrupted"]) {
    it(`forwards outcome ${outcome} without reading the thread`, async () => {
      const { reader, filter } = setup();
      reader.messages.set("t1", ["STATUS [slice-a1] build: x"]);
      const d = await filter.evaluate(evt("thread.run_settled", { threadId: "t1", outcome }));
      expect(d.forward).toBe(true);
      expect(reader.readCalls).toEqual([]);
    });
  }

  for (const type of ["thread.needs_input", "pr.watch_wake", "relay.gap", "workflow.run_paused", "workflow.run_ended"]) {
    it(`always forwards ${type}`, async () => {
      const { reader, filter } = setup();
      expect((await filter.evaluate(evt(type, { threadId: "t1" }))).forward).toBe(true);
      expect(reader.readCalls).toEqual([]);
    });
  }

  it("drops relay.tick and other non-actionable types", async () => {
    const { filter } = setup();
    expect((await filter.evaluate(evt("relay.tick", {}))).forward).toBe(false);
    expect((await filter.evaluate(evt("thread.created", {}))).forward).toBe(false);
  });

  it("fails open (forwards, warns) when the thread read fails", async () => {
    const { reader, filter, log } = setup();
    reader.failRead = true;
    const d = await filter.evaluate(evt("thread.run_settled", { threadId: "t1", outcome: "completed" }));
    expect(d.forward).toBe(true);
    expect(d.reason).toContain("fail-open");
    expect(log.entries.some((e) => e.level === "warn" && e.msg.includes("fail-open"))).toBe(true);
  });

  it("fails open when no reader is configured", async () => {
    const { logger } = captureLogger();
    const filter = new PhaseFilter({ logger, stallThresholdMs: MIN, machineName: "m" });
    expect((await filter.evaluate(evt("thread.run_settled", { threadId: "t1", outcome: "completed" }))).forward).toBe(true);
  });
});

describe("PhaseFilter.findStalls", () => {
  it("emits one IDs-only relay.stall for an idle tagged parent, deduped until new activity", async () => {
    const { reader, filter, clock } = setup();
    reader.threads = [thread({ threadId: "parent" })];
    reader.messages.set("parent", ["STATUS [slice-a1] ci: waiting on checks"]);

    const first = await filter.findStalls("claude", "p1");
    expect(first).toHaveLength(1);
    const stall = first[0]!;
    expect(stall.type).toBe("relay.stall");
    expect(stall.data).toEqual({
      projectId: "p1",
      threadId: "parent",
      phase: "ci",
      stallKind: "parent-idle",
      lastActivityAt: new Date(NOW - 30 * MIN).toISOString(),
    });
    expect(sanitizeEventForRoutine(stall).data).toEqual(stall.data as Record<string, unknown>);

    clock.now += 30 * MIN;
    expect(await filter.findStalls("claude", "p1")).toEqual([]);

    // New activity, then idle again past the threshold -> a fresh stall.
    reader.threads = [thread({ threadId: "parent", updatedAt: new Date(clock.now - 15 * MIN).toISOString() })];
    const again = await filter.findStalls("claude", "p1");
    expect(again).toHaveLength(1);
    expect(again[0]!.eventId).not.toBe(stall.eventId);

    // Another target watching the same project gets its own report.
    expect(await filter.findStalls("other", "p1")).toHaveLength(1);
  });

  it("emits no stall for done, recent, untagged, busy, child-running, background-task or settled parents", async () => {
    const { reader, filter } = setup();
    reader.threads = [
      thread({ threadId: "done" }),
      thread({ threadId: "recent", updatedAt: new Date(NOW - 2 * MIN).toISOString() }),
      thread({ threadId: "untagged", title: "Random chat" }),
      thread({ threadId: "busy", status: "running" }),
      thread({ threadId: "has-child" }),
      thread({ threadId: "child", parentThreadId: "has-child", status: "running", title: "builder" }),
      thread({ threadId: "bg", pendingBackgroundTasks: 1 }),
      thread({ threadId: "settled", settled: true }),
    ];
    reader.messages.set("done", ["STATUS [slice-a1] done: merged"]);
    for (const id of ["recent", "untagged", "busy", "has-child", "bg", "settled"]) {
      reader.messages.set(id, ["STATUS [slice-a1] build: x"]);
    }
    expect(await filter.findStalls("claude", "p1")).toEqual([]);
    // Only the done parent needed a read; the rest were excluded from list data alone.
    expect(reader.readCalls).toEqual(["done"]);
  });

  it("skips (no false stall) when listing or reading fails", async () => {
    const { reader, filter, log } = setup();
    reader.threads = [thread({ threadId: "parent" })];
    reader.failList = true;
    expect(await filter.findStalls("claude", "p1")).toEqual([]);
    reader.failList = false;
    reader.failRead = true;
    expect(await filter.findStalls("claude", "p1")).toEqual([]);
    expect(log.entries.filter((e) => e.level === "warn")).toHaveLength(2);
    // Once reads recover, the stall is reported (the failure did not mark it as seen).
    reader.failRead = false;
    expect(await filter.findStalls("claude", "p1")).toHaveLength(1);
  });
});

describe("McpThreadReader over MCP tools/call", () => {
  it("reads agent messages newest first and lists project threads via the relay token", async () => {
    const mcp = new MockT3McpServer();
    const url = await mcp.listen();
    try {
      mcp.toolHandler = (name, args) => {
        if (name === "t3_thread_read") {
          return {
            thread: { threadId: args.threadId, projectId: "p1", title: "[epic-z] E", status: "waiting", updatedAt: "2026-12-09T11:00:00Z" },
            items: [
              { position: 3, type: "assistant_message", text: "STATUS [epic-z] build: old" },
              { position: 9, type: "user_message", text: "STATUS [epic-z] done: fake from user" },
              { position: 7, type: "assistant_message", text: "STATUS [epic-z] blocked: needs decision" },
            ],
          };
        }
        if (name === "t3_thread_list") {
          return {
            threads: [
              { threadId: "a", projectId: args.projectId, title: "[slice-1] A", status: "idle", pendingBackgroundTasks: [{}] },
              { nope: true },
            ],
          };
        }
        throw new Error("unknown tool");
      };
      const reader = new McpThreadReader(new McpEventsClient({ url, token: mcp.token }), 1_000);
      const read = await reader.readThread("t-1");
      expect(read.thread.title).toBe("[epic-z] E");
      expect(read.agentMessages).toEqual(["STATUS [epic-z] blocked: needs decision", "STATUS [epic-z] build: old"]);
      expect(parseLatestStatus(read.agentMessages)?.phase).toBe("blocked");

      const list = await reader.listProjectThreads("p1");
      expect(list).toHaveLength(1);
      expect(list[0]).toMatchObject({ threadId: "a", projectId: "p1", status: "idle", pendingBackgroundTasks: 1 });
      expect(mcp.toolCalls.map((c) => c.name)).toEqual(["t3_thread_read", "t3_thread_list"]);
      expect(mcp.toolCalls[1]!.args).toMatchObject({ projectId: "p1", includeSubagents: true });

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
  it("drops workflow-owned thread.run_settled in actionable mode without calling reader", async () => {
    let reads = 0;
    const reader: T3ThreadReader = {
      async readThread() {
        reads += 1;
        throw new Error("should not read");
      },
      async listProjectThreads() {
        return [];
      },
    };
    const filter = new PhaseFilter({ reader, logger: captureLogger().logger, stallThresholdMs: 600_000, machineName: "m" });
    const res = await filter.evaluate(
      evt("thread.run_settled", { threadId: "t-wf-1", outcome: "completed", workflowRunId: "wf-run-1" }),
    );
    expect(res.forward).toBe(false);
    expect(res.reason).toContain("workflow step");
    expect(reads).toBe(0);
  });

  it("in workflow mode forwards workflow transitions + pr.watch_wake, drops thread settles and completed save-queue", async () => {
    const filter = new PhaseFilter({ logger: captureLogger().logger, stallThresholdMs: 600_000, machineName: "m" });

    expect((await filter.evaluate(evt("workflow.run_ended", { workflowRunId: "w1", workflow: "run-epic", outcome: "completed" }), undefined, "workflow")).forward).toBe(true);
    expect((await filter.evaluate(evt("workflow.run_paused", { workflowRunId: "w1", workflow: "run-epic" }), undefined, "workflow")).forward).toBe(true);
    expect((await filter.evaluate(evt("workflow.needs_input", { workflowRunId: "w1", workflow: "run-epic" }), undefined, "workflow")).forward).toBe(true);
    expect((await filter.evaluate(evt("pr.watch_wake", { prNumber: 18 }), undefined, "workflow")).forward).toBe(true);
    expect((await filter.evaluate(evt("relay.gap", { reason: "truncated" }), undefined, "workflow")).forward).toBe(true);

    // Routine save-queue completion is quiet; stopped/cancelled save-queue still alerts.
    expect((await filter.evaluate(evt("workflow.run_ended", { workflowRunId: "sq1", workflow: "save-queue", outcome: "completed" }), undefined, "workflow")).forward).toBe(false);
    expect((await filter.evaluate(evt("workflow.run_ended", { workflowRunId: "sq2", workflow: "save-queue", outcome: "stopped" }), undefined, "workflow")).forward).toBe(true);

    // Standalone thread settles and needs_input are dropped in workflow mode.
    expect((await filter.evaluate(evt("thread.run_settled", { threadId: "t1", outcome: "completed" }), undefined, "workflow")).forward).toBe(false);
    expect((await filter.evaluate(evt("thread.needs_input", { threadId: "t1" }), undefined, "workflow")).forward).toBe(false);
  });

  it("Router routes workflow.run_paused / workflow.run_ended via learned workflowRunId -> projectId", async () => {
    const { Router, parseRoutesFile } = await import("../src/routing.ts");
    const { sanitizeEventForRoutine } = await import("../src/claudeRoutine.ts");
    const cache = new Map<string, string>();
    const state = {
      getThreadProject: (k: string) => cache.get(k) ?? null,
      rememberThreadProject: (k: string, p: string) => {
        cache.set(k, p);
      },
    };
    const parsed = parseRoutesFile({
      targets: [
        { name: "jake", url: "https://example.com/jake", keychainService: "k1" },
        { name: "crab", url: "https://example.com/crab", keychainService: "k2", adapter: "claude-routine", filter: "workflow" },
      ],
      routes: { "proj-crab": ["crab"] },
      default: ["jake"],
    });
    const router = new Router(
      {
        source: "routes.json",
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
