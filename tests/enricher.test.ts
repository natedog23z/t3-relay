import { describe, expect, it } from "bun:test";
import { EventEnricher, WORKFLOW_STATE_SYNCED_TYPE, type T3WorkflowRead, type T3WorkflowReader, type T3WorkflowRun } from "../src/enricher.ts";
import { RotatingLogger } from "../src/logger.ts";
import { parseRoutesFile } from "../src/routing.ts";
import type { OutboundRelayEvent } from "../src/webhook.ts";

function quietLogger(): RotatingLogger {
  return new RotatingLogger({ logFile: "/dev/null", maxBytes: 1024, maxFiles: 1 });
}

function makeReader(runs: T3WorkflowRun[], details: Record<string, T3WorkflowRead>): T3WorkflowReader {
  return {
    async listRuns() {
      return runs;
    },
    async readRun(runId: string) {
      return details[runId] ?? null;
    },
  };
}

describe("EventEnricher", () => {
  const activeRun: T3WorkflowRun = {
    runId: "wf_live_1",
    workflow: "run-epic",
    title: "[epic-crab-lb-backend] Global API",
    status: "waiting",
    detail: "agent qa-r2",
    tags: ["epic", "natedog23z/crab-dodger", "crab-lb-backend"],
    startedAt: "2026-12-09T18:54:25.932Z",
    updatedAt: "2026-12-09T19:21:00.000Z",
    endedAt: null,
  };

  const activeDetail: T3WorkflowRead = {
    run: activeRun,
    steps: [
      { name: "plan-v1", kind: "agent", status: "completed", threadId: "workflow:t-plan" },
      { name: "plan-review", kind: "agent", status: "completed", threadId: "workflow:t-rev" },
      { name: "build", kind: "agent", status: "completed", threadId: "workflow:t-build", detail: "Draft PR #22 https://github.com/natedog23z/crab-dodger/pull/22" },
      { name: "qa-r1", kind: "agent", status: "completed", threadId: "workflow:t-qa1" },
      { name: "fix-r1", kind: "agent", status: "completed", threadId: "workflow:t-fix1" },
      { name: "qa-r2", kind: "agent", status: "running", threadId: "workflow:t-qa2" },
    ],
  };

  it("enriches an IDs-only thread.run_settled event with title, matched step, steps snapshot, and PR URL", async () => {
    const enricher = new EventEnricher({
      workflowReader: makeReader([activeRun], { wf_live_1: activeDetail }),
      logger: quietLogger(),
      machineName: "mac-mini",
    });

    const raw: OutboundRelayEvent = {
      source: "t3-relay",
      machine: "mac-mini",
      eventId: "evt_1",
      type: "thread.run_settled",
      timestamp: "2026-12-09T19:20:34.946Z",
      data: {
        projectId: "proj-crab",
        threadId: "workflow:t-fix1",
        workflowRunId: "wf_live_1",
        outcome: "completed",
      },
    };

    const enriched = await enricher.enrich(raw);
    expect(enriched.data).toMatchObject({
      projectId: "proj-crab",
      workflowRunId: "wf_live_1",
      workflow: "run-epic",
      title: "[epic-crab-lb-backend] Global API",
      workflowStatus: "waiting",
      repo: "natedog23z/crab-dodger",
      step: "fix-r1",
      outcome: "completed",
      prUrl: "https://github.com/natedog23z/crab-dodger/pull/22",
      prNumber: 22,
    });
    expect((enriched.data as { steps: unknown[] }).steps).toHaveLength(6);
  });

  it("polls active workflows and emits deterministic workflow.state_synced only on state changes", async () => {
    let detail = activeDetail;
    const reader: T3WorkflowReader = {
      async listRuns() {
        return [
          detail.run,
          { runId: "wf_sq", workflow: "save-queue", title: "Save queue.json", status: "completed", endedAt: "2026-12-09T19:20:00.000Z" },
        ];
      },
      async readRun(id) {
        return id === "wf_live_1" ? detail : null;
      },
    };
    const enricher = new EventEnricher({
      workflowReader: reader,
      logger: quietLogger(),
      machineName: "mac-mini",
      now: () => Date.parse("2026-12-09T19:22:00.000Z"),
    });

    const first = await enricher.pollWorkflowChanges(() => "proj-crab");
    expect(first).toHaveLength(1);
    expect(first[0]!.type).toBe(WORKFLOW_STATE_SYNCED_TYPE);
    expect(first[0]!.eventId).toMatch(/^sync_[0-9a-f]{24}$/);
    expect(first[0]!.data).toMatchObject({
      projectId: "proj-crab",
      step: "qa-r2",
      title: "[epic-crab-lb-backend] Global API",
    });

    // Unchanged poll emits nothing
    const second = await enricher.pollWorkflowChanges(() => "proj-crab");
    expect(second).toHaveLength(0);

    // Step transition to merged emits a new deterministic event
    detail = {
      run: {
        ...activeRun,
        status: "completed",
        result: { outcome: "merged", mergeSha: "3a08ce1f34b3602bd3dfce5ebd9bc4ec3c10bb46", prUrl: "https://github.com/natedog23z/crab-dodger/pull/22", prNumber: 22 },
        endedAt: "2026-12-09T19:22:52.007Z",
        updatedAt: "2026-12-09T19:22:52.007Z",
      },
      steps: activeDetail.steps.map((s) => ({ ...s, status: "completed" })),
    };
    const third = await enricher.pollWorkflowChanges(() => "proj-crab");
    expect(third).toHaveLength(1);
    expect(third[0]!.eventId).not.toBe(first[0]!.eventId);
    expect(third[0]!.data).toMatchObject({
      workflowStatus: "completed",
      outcome: "merged",
      mergeSha: "3a08ce1f34b3602bd3dfce5ebd9bc4ec3c10bb46",
    });
  });

  it("attaches per-step model and local vs boat.dev cloud VM runtime location", async () => {
    const workflowReader: T3WorkflowReader = {
      async listRuns() {
        return [activeRun];
      },
      async readRun() {
        return {
          run: activeRun,
          steps: [
            { name: "plan-v1", kind: "agent", status: "completed", threadId: "workflow:t-plan" },
            {
              name: "build",
              kind: "agent",
              status: "completed",
              threadId: "workflow:t-build",
              result: { sandboxIds: ["bx_up9ak636"] },
            },
            {
              name: "qa-r2",
              kind: "agent",
              status: "running",
              threadId: "workflow:t-qa2",
              environmentId: "env-remote-box",
            },
          ],
        };
      },
      async readEnvironments() {
        return {
          localId: "env-local",
          localLabel: "Mac mini",
          links: new Map([["env-remote-box", "box-node-abc123"]]),
        };
      },
    };
    const models: Record<string, { model: string; provider: string }> = {
      "workflow:t-plan": { model: "gemini-4-neon", provider: "antigravity" },
      "workflow:t-build": { model: "claude-opus-5-5", provider: "claudeAgent" },
      "workflow:t-qa2": { model: "gpt-6.2-sol", provider: "codex" },
    };
    const threadReader = {
      async readThread(threadId: string) {
        const m = models[threadId];
        return {
          thread: {
            threadId,
            projectId: "proj-crab",
            title: threadId,
            status: "completed",
            parentThreadId: null,
            settled: false,
            archived: false,
            updatedAt: null,
            pendingBackgroundTasks: 0,
            model: m?.model ?? null,
            providerInstanceId: m?.provider ?? null,
          },
          agentMessages: [],
        };
      },
      async listProjectThreads() {
        return [];
      },
    };

    const enricher = new EventEnricher({
      workflowReader,
      threadReader,
      logger: quietLogger(),
      machineName: "mac-mini",
    });

    const events = await enricher.pollWorkflowChanges(() => "proj-crab");
    expect(events).toHaveLength(1);
    const data = events[0]!.data as {
      model?: string;
      where?: string;
      whereKind?: string;
      steps?: Array<{ name: string; model?: string; where?: string; whereKind?: string; sandboxId?: string }>;
    };
    expect(data.model).toBe("gpt-6.2-sol");
    expect(data.where).toBe("boat.dev");
    expect(data.whereKind).toBe("cloud");
    expect(data.steps).toEqual([
      expect.objectContaining({ name: "plan-v1", model: "gemini-4-neon", where: "Mac mini", whereKind: "local" }),
      expect.objectContaining({
        name: "build",
        model: "claude-opus-5-5",
        where: "boat.dev",
        whereKind: "cloud",
        sandboxId: "bx_up9ak636",
      }),
      expect.objectContaining({
        name: "qa-r2",
        model: "gpt-6.2-sol",
        where: "boat.dev",
        whereKind: "cloud",
        sandboxId: "box-node-abc123",
      }),
    ]);
  });

  it("rejects enrich: true on claude-routine targets and accepts it on webhook targets", () => {
    const ok = parseRoutesFile({
      targets: [{ name: "board", url: "https://t3-board.vercel.app/api/t3-relay", keychainService: "k", enrich: true }],
      routes: {},
      default: ["board"],
    });
    expect(ok.targets[0]!.enrich).toBe(true);

    expect(() =>
      parseRoutesFile({
        targets: [
          {
            name: "bot",
            url: "https://api.anthropic.com/v1/claude_code/routines/r1/fire",
            keychainService: "k",
            adapter: "claude-routine",
            enrich: true,
          },
        ],
        routes: {},
        default: ["bot"],
      }),
    ).toThrow(/not allowed/);
  });
});
