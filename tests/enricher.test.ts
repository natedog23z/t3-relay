import { describe, expect, it } from "bun:test";
import { EventEnricher, McpWorkflowReader, WORKFLOW_STATE_SYNCED_TYPE, type T3WorkflowRead, type T3WorkflowReader, type T3WorkflowRun } from "../src/enricher.ts";
import { RotatingLogger } from "../src/logger.ts";
import { McpThreadReader } from "../src/mcpClient.ts";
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

  const swarm = { ...activeRun, workflow: "swarm", detail: null };
  const compareUrl = "https://github.com/example/lab/compare/main...swarm/feature";
  const publishedSha = "0123456789abcdef0123456789abcdef01234567";
  const raw: OutboundRelayEvent = {
    source: "t3-relay", machine: "mac-mini", type: "thread.run_settled",
    eventId: "evt_swarm", timestamp: activeRun.updatedAt!, data: { workflowRunId: swarm.runId },
  };

  async function swarmFields(result: unknown, steps: T3WorkflowRead["steps"] = []) {
    const run = { ...swarm, result };
    const enricher = new EventEnricher({
      workflowReader: makeReader([run], { [run.runId]: { run, steps } }),
      logger: quietLogger(), machineName: "mac-mini",
    });
    return (await enricher.enrich(raw)).data as Record<string, unknown>;
  }

  it("preserves run-epic SHAs and text link extraction alongside publication data", async () => {
    const run = { ...activeRun, result: { mergeSha: "123abcd" } };
    const prUrl = "https://github.com/example/lab/pull/14";
    const previewUrl = "https://lab-preview.vercel.app";
    const detail = { run, steps: [
      { name: "build", status: "completed", result: { headSha: "abcdef0" } },
      { name: "report", status: "completed", result: JSON.stringify({
        prUrl: "unverified", previewUrl: "unverified", summary: prUrl + " " + previewUrl, publishedSha, compareUrl,
      }) },
    ] };
    const enricher = new EventEnricher({
      workflowReader: makeReader([run], { [run.runId]: detail }),
      logger: quietLogger(), machineName: "mac-mini",
    });
    expect((await enricher.enrich(raw)).data).toMatchObject({
      headSha: "abcdef0", mergeSha: "123abcd", prUrl, prNumber: 14, previewUrl, publishedSha, compareUrl,
    });
  });

  for (const version of ["v2", "v3"]) {
    it(`reports ${version} progress and validates publication on end and sync without forwarding proof text`, async () => {
      const run = { ...swarm, workflow: "run-swarm", status: "completed", endedAt: new Date().toISOString(),
        result: { outcome: "landed", stagesCompleted: 2, qaPassed: true, publishedSha, candidateSha: publishedSha, qaSha: publishedSha,
          criteriaResults: [{ id: "one", proof: "runtime", status: "pass", action: "run", observed: "ok", evidence: "private evidence" }],
          ...(version === "v2" ? { deferredWork: [], uncoveredCriteria: [], bouncedSlices: [] } : {}) } };
      const steps = [{ name: "snapshot/stage-2-of-2/goals-1", status: "completed" }];
      const make = (input = run) => new EventEnricher({ workflowReader: makeReader([input], { [input.runId]: { run: input, steps } }),
        logger: quietLogger(), machineName: "test" });
      const event = { ...raw, type: "workflow.run_ended" };
      const expected = { goalStage: 2, goalStages: 2, criteriaPassed: 1, criteriaTotal: 1, goalVerified: true };
      const ended = await make().enrich(event);
      expect(ended.data).toMatchObject(expected);
      expect(JSON.stringify(ended.data)).not.toContain("private evidence");
      expect((await make().pollWorkflowChanges(() => null))[0]!.data).toMatchObject(expected);
      for (const key of ["deferredWork", "uncoveredCriteria", "bouncedSlices"]) {
        for (const value of [["pending"], null, "invalid", false, {}]) {
          const invalid = { ...run, result: { ...run.result, [key]: value } };
          expect((await make(invalid).enrich(event)).data).toMatchObject({ goalVerified: false });
        }
      }
    });
  }

  it("syncs publish-only changes, including sync-upstream's publishedLabSha", async () => {
    const run = { ...swarm, workflow: "sync-upstream", result: { publishedLabSha: publishedSha, compareUrl } };
    const enricher = new EventEnricher({
      workflowReader: makeReader([run], { [run.runId]: { run, steps: [] } }),
      logger: quietLogger(), machineName: "mac-mini",
    });
    const poll = () => enricher.pollWorkflowChanges(() => null);
    expect((await poll())[0]!.data).toMatchObject({ publishedSha, compareUrl });
    run.result.publishedLabSha = "abcdef0";
    expect((await poll())[0]!.data).toMatchObject({ publishedSha: "abcdef0" });
    run.result.compareUrl = "https://github.com/example/lab/compare/abcdef0...fedcba9?expand=1";
    expect((await poll())[0]!.data).toMatchObject({ compareUrl: run.result.compareUrl });
    expect(await poll()).toEqual([]);
  });

  it("prefers valid run fields, then structured step outputs, then step text", async () => {
    const step = { name: "publish", status: "completed" };
    const alt = "https://github.com/example/lab/compare/base...feature%2Ftest";
    const steps = [
      { ...step, result: { publishedLabSha: "abcdef0", compareUrl: alt } },
      { ...step, name: "report", said: "Compare " + compareUrl },
    ];
    expect(await swarmFields({ publishedSha, compareUrl }, steps)).toMatchObject({ publishedSha, compareUrl });
    expect(await swarmFields({ publishedSha: "invalid", compareUrl: "bad" }, steps))
      .toMatchObject({ publishedSha: "abcdef0", compareUrl: alt });
    expect(await swarmFields(null, [{ ...step, result: JSON.stringify({ publishedSha, compareUrl }) }]))
      .toMatchObject({ publishedSha, compareUrl });
    for (const blob of [
      { said: "[Compare](" + compareUrl + ")" },
      { detail: "Changes at " + compareUrl + "." },
      { result: { summary: "See " + compareUrl } },
      { result: "Published " + compareUrl },
    ]) {
      expect((await swarmFields(null, [{ ...step, ...blob }])).compareUrl).toBe(compareUrl);
    }
  });

  it("rejects invalid published SHAs and malformed or non-GitHub compare URLs in runs and steps", async () => {
    for (const bad of [
      "http://github.com/example/lab/compare/a...b", "https://github.com.evil.test/x/y/compare/a...b",
      "https://github.com@example.com/x/y/compare/a...b", "https://github.com/example/lab/pull/4",
      "https://github.com/example/compare/a...b", "https://github.com/example/lab/compare/",
      "https://github.com/example/lab/compare/main...", "https://github.com/example/lab/compare/%2e%2e/issues",
      "https://github.com/example/lab/compare/main...%ZZ", "https://evil.test/?next=" + compareUrl,
      compareUrl + " trailing junk", "prefix " + compareUrl, compareUrl + "\\..\\issues",
    ]) {
      const result = { publishedLabSha: "g123456", publishedSha: "a".repeat(41), compareUrl: bad };
      const fields = await swarmFields(result, [{ name: "publish", status: "completed", result }]);
      expect(fields).not.toHaveProperty("publishedSha");
      expect(fields).not.toHaveProperty("compareUrl");
    }
    const fields = await swarmFields(null, [{
      name: "publish", status: "completed", result: { publishedSha: "123456" },
      detail: "See https://evil.test/?next=" + compareUrl + " or https://github.com/a/b/compare/../issues",
    }]);
    expect(fields).not.toHaveProperty("publishedSha");
    expect(fields).not.toHaveProperty("compareUrl");
  });

  it("routes both remote MCP views to Boat and keeps local reads unscoped", async () => {
    const calls: Record<string, unknown>[] = [];
    const client = {
      async callTool(name: string, args: Record<string, unknown>) {
        if (name === "t3_workflow") return { run: swarm, steps: [
          { name: "plan", status: "running", kind: "agent", environmentId: "home", threadId: "t1" },
          { name: "work/character-picker/a1", status: "running", kind: "agent", environmentId: "vm", threadId: "t2" },
        ] };
        if (name === "t3_environment_read") return { environmentId: "home", platform: { machine: "mac-mini" } };
        if (name === "t3_environment_links") return { links: [{ environmentId: "vm", label: "box-worker" }] };
        if (name !== "t3_thread_read") throw new Error("Unexpected tool");
        calls.push(args);
        if (args.view === "activity") return { items: [] };
        return { thread: {
          threadId: args.threadId, model: args.environmentId ? "Claude Sonnet 5.5" : "local-model",
          providerInstanceId: args.environmentId ? "claudeAgent" : "codex",
        } };
      },
    };
    const enricher = new EventEnricher({
      workflowReader: new McpWorkflowReader(client), threadReader: new McpThreadReader(client),
      logger: quietLogger(), machineName: "mac-mini",
    });
    const data = (await enricher.enrich(raw)).data;
    const boat = { model: "Claude Sonnet 5.5", provider: "claudeAgent", where: "boat.dev", whereKind: "cloud" };
    expect(data).toMatchObject({ ...boat, steps: [
      expect.objectContaining({ where: "Mac mini", model: "local-model" }),
      expect.objectContaining({ ...boat, name: "work/character-picker/a1" }),
    ] });
    expect(calls).toHaveLength(4);
    for (const view of ["messages", "activity"]) {
      expect(calls).toContainEqual(expect.objectContaining({ view, threadId: "t2", environmentId: "vm" }));
      expect(calls.find((c) => c.view === view && c.threadId === "t1")).not.toHaveProperty("environmentId");
    }
  });

  it("isolates completed threads by environment and retries missing metadata after linking", async () => {
    const step = { name: "work", kind: "agent", status: "completed", threadId: "same", environmentId: "home" };
    const calls: unknown[] = [];
    const enricher = new EventEnricher({
      workflowReader: {
        ...makeReader([swarm], { [swarm.runId]: { run: swarm, steps: [step] } }),
        async readEnvironments() {
          return { localId: "home", localLabel: "Mac mini", links: new Map([["vm", "box-node"]]) };
        },
      },
      threadReader: new McpThreadReader({
        async callTool(_name, args) {
          calls.push(args.environmentId);
          if (calls.length === 2) throw new Error("still linking");
          if (calls.length === 3) return { thread: { threadId: "same" } };
          return { thread: { threadId: "same", model: args.environmentId ?? "local", providerInstanceId: "provider" } };
        },
      }),
      logger: quietLogger(), machineName: "mac-mini",
    });
    const read = async () => (await enricher.enrich(raw)).data;
    expect(await read()).toMatchObject({ model: "local" });
    step.environmentId = "vm";
    expect(await read()).not.toHaveProperty("model");
    expect(await read()).not.toHaveProperty("model");
    expect(await read()).toMatchObject({ model: "vm" });
    expect(await read()).toMatchObject({ model: "vm" });
    expect(calls).toEqual([undefined, "vm", "vm", "vm"]);
  });

  it("refreshes warm links immediately and bounds repeated misses across polling and event delivery", async () => {
    let now = 0;
    let reads = 0;
    const step = { name: "work/worker/a1", kind: "agent", status: "running", environmentId: "home" };
    const links = new Map<string, string>();
    const enricher = new EventEnricher({
      workflowReader: {
        ...makeReader([swarm], { [swarm.runId]: { run: swarm, steps: [step] } }),
        async readEnvironments() {
          reads++;
          if (reads === 3) throw new Error("links unavailable");
          return { localId: "home", localLabel: "Mac mini", links: new Map(links) };
        },
      },
      logger: quietLogger(), machineName: "mac-mini", now: () => now,
    });
    const poll = async () => (await enricher.pollWorkflowChanges(() => null))[0]?.data;
    expect(await poll()).toMatchObject({ where: "Mac mini" });
    expect(reads).toBe(1);
    links.set("vm", "box-new");
    step.environmentId = "vm";
    now += 100;
    const boat = { where: "boat.dev", whereKind: "cloud", sandboxId: "box-new" };
    expect(await poll()).toMatchObject({ ...boat, steps: [expect.objectContaining(boat)] });
    expect(reads).toBe(2);

    step.environmentId = "parked";
    now += 3100;
    const remote = { where: "remote", whereKind: "remote" };
    const read = async () => (await enricher.enrich(raw)).data;
    const results = await Promise.all([read(), read(), read()]);
    for (const data of results) expect(data).toMatchObject({ ...remote, steps: [expect.objectContaining(remote)] });
    expect(reads).toBe(3);
    now += 2000;
    expect(await poll()).toBeUndefined();
    expect(reads).toBe(3);
    links.set("parked", "box-back");
    now += 1100;
    expect(await read()).toMatchObject({ where: "boat.dev", sandboxId: "box-back" });
    expect(reads).toBe(4);
  });

  it("keeps unlinked workers remote, using Boat hints even without an environment reader", async () => {
    const step = { name: "work/x/a1", kind: "agent", status: "running", environmentId: "unknown" };
    const fields = await swarmFields(null, [
      { ...step, name: "work/y/a1", result: { sandboxId: "bx_abc123" } },
      { ...step, name: "work/z/a1", detail: "Using Boat VM" },
      step,
    ]);
    expect(fields).toMatchObject({ where: "remote", whereKind: "remote", steps: [
      expect.objectContaining({ where: "boat.dev", whereKind: "cloud", sandboxId: "bx_abc123" }),
      expect.objectContaining({ where: "boat.dev", whereKind: "cloud" }),
      expect.objectContaining({ where: "remote", whereKind: "remote" }),
    ] });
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
            model: m?.model ?? null,
            providerInstanceId: m?.provider ?? null,
          },
          agentMessages: [],
        };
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

describe("Mission snapshots", () => {
  const sha = "a".repeat(40);
  const run = {
    runId: "mission-1", workflow: "run-mission", title: "private brief", detail: "private notes",
    status: "running", tags: ["owner/demo", "mission:save-game"],
    result: { secret: "private steering" },
  };
  const marker = (revision: number, phase: string) => ({
    name: `mission/${revision}/${phase}/1/3/4/50/${sha}/1`, status: "completed",
  });

  it("whitelists status from the highest committed revision for raw events and step-only updates", async () => {
    const steps = [
      marker(2, "running"), marker(1, "deciding"), marker(5, "bad phase"), marker(6, "private"),
      { ...marker(4, "complete"), status: "running" },
      { name: "private instructions", status: "completed", threadId: "private" },
    ];
    const children = ["mission-wave", "mission-control", "mission-reconcile"].map((workflow) =>
      ({ ...run, runId: workflow, workflow }));
    const enricher = new EventEnricher({
      workflowReader: makeReader([run, ...children], {
        [run.runId]: { run, steps }, ...Object.fromEntries(children.map((r) => [r.runId, { run: r, steps }])),
      }),
      logger: quietLogger(), machineName: "mac",
    });
    const fields = {
      workflow: "run-mission", workflowRunId: run.runId, workflowStatus: "running",
      projectId: "p1", repo: "owner/demo", missionId: "save-game",
      missionRevision: 2, missionPhase: "running", missionWave: 1, missionMaxWaves: 3,
      vmCreatesLeft: 4, vmMinutesLeft: 50, missionSha: sha, steeringRevision: 1,
    };
    const raw: OutboundRelayEvent = {
      type: "workflow.run_started", eventId: "e1", timestamp: new Date().toISOString(), source: "t3-relay", machine: "mac",
      data: { workflowRunId: run.runId, workflow: run.workflow, projectId: "p1", secret: "private", missionRevision: 5 },
    };
    expect((await enricher.enrich(raw)).data).toEqual(fields);
    const poll = () => enricher.pollWorkflowChanges(() => "p1");
    expect((await poll()).map((e) => e.data)).toEqual([fields]);
    expect(await poll()).toEqual([]);
    steps.push({ ...marker(3, "final-qa"), status: "succeeded" });
    expect((await poll()).map((e) => e.data)).toEqual([{ ...fields, missionRevision: 3, missionPhase: "final-qa" }]);
  });
});
