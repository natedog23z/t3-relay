import { nativeEvents, nativeThread } from "./native.ts";
import * as crypto from "node:crypto";
import type { RelayConfig } from "./config.ts";
import type { RotatingLogger } from "./logger.ts";
import {
  McpEventsClient,
  McpRpcError,
  McpThreadReader,
  type McpEventOccurrence,
  type McpEventTypeDescriptor,
  type T3ThreadReader,
} from "./mcpClient.ts";
import type { DeliveryDispatcher } from "./delivery.ts";
import { EventEnricher, MISSION_INTERNALS, McpWorkflowReader, type T3WorkflowReader } from "./enricher.ts";
import { Router, shouldForwardWorkflow, targetSettings, type RoutingTable } from "./routing.ts";
import type { StateStore } from "./state.ts";
import type { OutboundRelayEvent } from "./webhook.ts";

interface GapDetail {
  readonly eventType: string;
  readonly previousCursor: string | null;
  readonly newCursor: string | null;
}

/**
 * Subscription arguments for one event type. Subagent (child thread) events are included,
 * except for the types in `parentOnlyTypes`: for those, only top-level threads are delivered.
 * By default only thread.run_settled excludes children. Child thread.needs_input events
 * remain available to unfiltered targets.
 */
export function buildSubscriptionArguments(
  descriptor: McpEventTypeDescriptor,
  parentOnlyTypes: ReadonlySet<string> = new Set(),
): Record<string, unknown> {
  const properties = descriptor.inputSchema?.properties;
  if (!properties || Object.prototype.hasOwnProperty.call(properties, "includeSubagentChildren")) {
    return { includeSubagentChildren: !parentOnlyTypes.has(descriptor.name) };
  }
  return {};
}

async function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

function jitteredBackoff(attempt: number, maxMs: number): number {
  const base = Math.min(1_000 * 2 ** Math.min(attempt, 10), maxMs);
  const jitter = 0.8 + Math.random() * 0.4;
  return Math.min(Math.round(base * jitter), maxMs);
}

export interface RelayDependencies {
  readonly config: RelayConfig;
  readonly client: McpEventsClient;
  readonly state: StateStore;
  readonly logger: RotatingLogger;
  /** Multi-target delivery (per-project routing). */
  readonly dispatcher: DeliveryDispatcher;
  readonly routing: RoutingTable;
  readonly threadReader?: T3ThreadReader;
  /** Read-only T3 workflow access for `enrich: true` targets (injectable for tests). */
  readonly workflowReader?: T3WorkflowReader;
  /** Interval (ms) for polling active workflows for `enrich: true` targets. Default 5000. */
  readonly workflowSyncIntervalMs?: number;
}

export class T3Relay {
  private readonly config: RelayConfig;
  private readonly client: McpEventsClient;
  private readonly state: StateStore;
  readonly dispatcher: DeliveryDispatcher;
  private readonly router: Router;
  private readonly logger: RotatingLogger;

  private readonly stopController = new AbortController();
  private readonly workers = new Map<string, { controller: AbortController; promise: Promise<void> }>();
  private discoveryLoopPromise: Promise<void> | null = null;
  private pendingGaps: GapDetail[] = [];
  private gapFlushTimer: ReturnType<typeof setTimeout> | null = null;
  private workflowSyncTimer: ReturnType<typeof setInterval> | null = null;
  private workflowSyncStartupTimer: ReturnType<typeof setTimeout> | null = null;
  private workflowSyncPromise: Promise<unknown> | null = null;
  private readonly workflowSyncIntervalMs: number;
  private started = false;
  private readonly workflowTargets: ReadonlySet<string>;
  private readonly routineTargets: ReadonlySet<string>;
  /** Targets with enrich: true (observability boards receiving workflow/thread metadata & live step sync). */
  private readonly enrichedTargets: ReadonlySet<string>;
  readonly enricher: EventEnricher;

  constructor(deps: RelayDependencies) {
    this.config = deps.config;
    this.client = deps.client;
    this.state = deps.state;
    this.logger = deps.logger;
    const { routing } = deps;
    this.dispatcher = deps.dispatcher;
    this.router = new Router(routing, deps.state);
    this.workflowTargets = new Set(
      routing.targets.filter((t) => targetSettings(t).filter === "workflow").map((t) => t.name),
    );
    this.routineTargets = new Set(
      routing.targets.filter((t) => targetSettings(t).adapter === "claude-routine").map((t) => t.name),
    );
    this.enrichedTargets = new Set(
      routing.targets.filter((t) => targetSettings(t).enrich).map((t) => t.name),
    );
    this.workflowSyncIntervalMs = deps.workflowSyncIntervalMs ?? 5_000;
    const threadReader = deps.threadReader ?? new McpThreadReader(deps.client, deps.config.threadReadTimeoutMs);
    this.enricher = new EventEnricher({
      hasProjectRoute: (id) => Boolean(routing.routes.get(id)?.length),
      workflowReader:
        deps.workflowReader ??
        new McpWorkflowReader(deps.client, Math.min(deps.config.threadReadTimeoutMs, 2_500), deps.config.machineName),
      threadReader,
      logger: deps.logger,
      machineName: deps.config.machineName,
    });
  }

  get activeEventTypes(): ReadonlyArray<string> {
    return Array.from(this.workers.keys());
  }

  start(): void {
    if (this.started) return;
    this.started = true;
    this.logger.info("starting t3-relay", {
      t3McpUrl: this.config.t3McpUrl,
      machine: this.config.machineName,
      dryRun: this.config.dryRun,
      eventTypesAllowlist: this.config.eventTypesAllowlist
        ? Array.from(this.config.eventTypesAllowlist)
        : "all",
      stateFile: this.config.stateFile,
      targets: this.dispatcher.targetNames,
    });
    this.dispatcher.start();
    if (this.enrichedTargets.size > 0 && this.workflowSyncIntervalMs > 0) {
      this.workflowSyncStartupTimer = setTimeout(() => {
        this.workflowSyncStartupTimer = null;
        void this.syncWorkflows();
      }, 1_000);
      this.workflowSyncTimer = setInterval(() => {
        void this.syncWorkflows();
      }, this.workflowSyncIntervalMs);
    }
    this.discoveryLoopPromise = this.runDiscoveryLoop();
  }

  async stop(): Promise<void> {
    if (!this.started) return;
    this.logger.info("stopping t3-relay");
    if (this.gapFlushTimer) {
      clearTimeout(this.gapFlushTimer);
      this.gapFlushTimer = null;
    }
    if (this.workflowSyncStartupTimer) {
      clearTimeout(this.workflowSyncStartupTimer);
      this.workflowSyncStartupTimer = null;
    }
    if (this.workflowSyncTimer) {
      clearInterval(this.workflowSyncTimer);
      this.workflowSyncTimer = null;
    }
    this.stopController.abort();
    for (const worker of this.workers.values()) {
      worker.controller.abort();
    }
    const allPromises: Array<Promise<unknown>> = [
      this.workflowSyncPromise ?? Promise.resolve(),
      this.discoveryLoopPromise ?? Promise.resolve(),
      ...Array.from(this.workers.values()).map((w) => w.promise),
    ];
    await Promise.allSettled(allPromises);
    await this.dispatcher.stop();
    this.workers.clear();
    this.logger.info("t3-relay stopped");
  }

  async waitUntilStopped(): Promise<void> {
    if (this.discoveryLoopPromise) {
      await this.discoveryLoopPromise;
    }
    await Promise.allSettled(Array.from(this.workers.values()).map((w) => w.promise));
  }

  private async runDiscoveryLoop(): Promise<void> {
    let failureAttempt = 0;

    while (!this.stopController.signal.aborted) {
      try {
        const discovered = await this.client.discover(this.stopController.signal);
        if (!discovered.supportsEventsExtension) {
          this.logger.warn(
            "T3 MCP server did not advertise io.modelcontextprotocol/events; attempting events/list anyway",
            {
              serverName: discovered.serverName,
              serverVersion: discovered.serverVersion,
            },
          );
        }

        const eventTypes = await this.client.listEvents(this.stopController.signal);
        failureAttempt = 0;

        const selected = eventTypes.filter(
          (evt) =>
            this.config.eventTypesAllowlist === null ||
            this.config.eventTypesAllowlist.has(evt.name),
        );

        this.reconcileWorkers(selected);

        this.logger.info("event discovery complete", {
          serverVersion: discovered.serverVersion,
          discoveredCount: eventTypes.length,
          subscribedEventTypes: selected.map((e) => e.name),
        });

        await sleepAbortable(this.config.discoveryIntervalMs, this.stopController.signal);
      } catch (err) {
        if (this.stopController.signal.aborted) break;

        const delayMs = jitteredBackoff(failureAttempt++, this.config.maxReconnectBackoffMs);
        if (err instanceof McpRpcError && err.isMethodNotFound) {
          this.logger.error(
            "T3 MCP server does not support events/list (-32601). Upgrade T3 Code to v0.1.13+ to enable MCP Events; retrying with backoff.",
            { retryInMs: delayMs, rpcCode: err.rpcCode, error: err.message },
          );
        } else if (err instanceof McpRpcError && err.isForbidden) {
          this.logger.error(
            "T3 MCP authentication failed. Check T3_MCP_TOKEN in .env (must be an mcp-client bearer token with orchestration:read scope).",
            { retryInMs: delayMs, httpStatus: err.httpStatus, error: err.message },
          );
        } else {
          this.logger.warn("event discovery failed, retrying with backoff", {
            retryInMs: delayMs,
            error: err instanceof Error ? err.message : String(err),
          });
        }

        await sleepAbortable(delayMs, this.stopController.signal);
      }
    }
  }

  private reconcileWorkers(descriptors: ReadonlyArray<McpEventTypeDescriptor>): void {
    const wantedNames = new Set(descriptors.map((d) => d.name));

    // Stop workers for event types that were removed.
    for (const [name, worker] of this.workers.entries()) {
      if (!wantedNames.has(name)) {
        this.logger.info("stopping worker for removed event type", { eventType: name });
        worker.controller.abort();
        this.workers.delete(name);
      }
    }

    // Start workers for newly discovered event types.
    for (const descriptor of descriptors) {
      if (this.workers.has(descriptor.name)) continue;
      const controller = new AbortController();
      const promise = this.runEventWorker(descriptor, controller.signal);
      this.workers.set(descriptor.name, { controller, promise });
    }
  }

  private async runEventWorker(
    descriptor: McpEventTypeDescriptor,
    workerSignal: AbortSignal,
  ): Promise<void> {
    const eventType = descriptor.name;
    const args = buildSubscriptionArguments(descriptor, this.config.parentOnlyEventTypes);
    const supportsPush = descriptor.delivery.includes("push");
    const supportsPoll = descriptor.delivery.includes("poll");

    let mode: "stream" | "poll" = supportsPush ? "stream" : "poll";
    let pushPermanentlyUnsupported = !supportsPush;
    let consecutiveStreamFailures = 0;
    let pollCyclesSinceStreamAttempt = 0;
    let backoffAttempt = 0;

    this.logger.info("starting subscription worker", {
      eventType,
      mode,
      arguments: args,
      resumeCursor: this.state.getCursor(eventType),
    });

    while (!workerSignal.aborted && !this.stopController.signal.aborted) {
      if (mode === "stream") {
        let reachedActive = false;
        const streamController = new AbortController();
        const onStop = () => streamController.abort();
        workerSignal.addEventListener("abort", onStop, { once: true });
        this.stopController.signal.addEventListener("abort", onStop, { once: true });

        let watchdogTimer: ReturnType<typeof setTimeout> | null = null;
        let watchdogTriggered = false;
        const resetWatchdog = (ms: number) => {
          if (watchdogTimer) clearTimeout(watchdogTimer);
          watchdogTimer = setTimeout(() => {
            watchdogTriggered = true;
            this.logger.warn("stream heartbeat watchdog expired, reconnecting", {
              eventType,
              watchdogMs: ms,
            });
            streamController.abort();
          }, ms);
        };

        try {
          const resumeCursor = this.state.getCursor(eventType);
          // Initial connect watchdog: wait up to 3x requested heartbeat for notifications/events/active.
          let watchdogMs = Math.max(this.config.heartbeatMs * 3, 15_000);
          resetWatchdog(watchdogMs);

          for await (const frame of this.client.streamEvents(
            {
              name: eventType,
              arguments: args,
              cursor: resumeCursor,
              heartbeatMs: this.config.heartbeatMs,
            },
            streamController.signal,
          )) {
            if (workerSignal.aborted || this.stopController.signal.aborted) break;
            resetWatchdog(watchdogMs);

            if (frame.kind === "active") {
              reachedActive = true;
              backoffAttempt = 0;
              consecutiveStreamFailures = 0;
              watchdogMs = Math.max(frame.heartbeatMs * 3, 5_000);
              resetWatchdog(watchdogMs);

              this.logger.info("stream active", {
                eventType,
                cursor: frame.cursor,
                truncated: frame.truncated,
                heartbeatMs: frame.heartbeatMs,
              });

              if (frame.truncated) {
                this.recordTruncationGap(eventType, resumeCursor, frame.cursor);
              }
              // Persist initial cursor when starting fresh (null) or resetting after truncation.
              if (frame.cursor !== null && (resumeCursor === null || frame.truncated)) {
                this.state.setCursor(eventType, frame.cursor);
              }
            } else if (frame.kind === "event") {
              // Pause watchdog during potentially long webhook retry delivery so we don't abort healthy backpressure.
              if (watchdogTimer) {
                clearTimeout(watchdogTimer);
                watchdogTimer = null;
              }
              await this.processOccurrence(eventType, frame.event, workerSignal);
              resetWatchdog(watchdogMs);
            } else if (frame.kind === "heartbeat") {
              this.logger.debug("stream heartbeat", { eventType, cursor: frame.cursor });
              if (frame.cursor !== null) {
                this.state.setCursor(eventType, frame.cursor);
              }
            } else if (frame.kind === "error") {
              this.logger.warn("recoverable stream event error", {
                eventType,
                error: frame.error,
              });
            } else if (frame.kind === "terminated") {
              this.logger.warn("stream terminated by server", {
                eventType,
                error: frame.error,
              });
              break;
            } else if (frame.kind === "complete") {
              this.logger.info("stream closed gracefully by server, reconnecting", { eventType });
              break;
            }
          }
        } catch (err) {
          if (workerSignal.aborted || this.stopController.signal.aborted) break;

          if (watchdogTriggered) {
            // Already logged; reconnect with backoff.
          } else if (err instanceof McpRpcError && err.isUnsupported) {
            pushPermanentlyUnsupported = true;
            if (supportsPoll) {
              this.logger.warn("events/stream unsupported by server; switching to events/poll", {
                eventType,
                error: err.message,
              });
              mode = "poll";
              backoffAttempt = 0;
              continue;
            }
          } else {
            consecutiveStreamFailures += 1;
            this.logger.warn("events/stream failed", {
              eventType,
              consecutiveStreamFailures,
              error: err instanceof Error ? err.message : String(err),
            });

            // Fall back to events/poll if streaming fails before becoming active.
            if (!reachedActive && supportsPoll && consecutiveStreamFailures >= 1) {
              this.logger.warn("falling back to events/poll", {
                eventType,
                pollIntervalMs: this.config.pollIntervalMs,
              });
              mode = "poll";
              pollCyclesSinceStreamAttempt = 0;
              continue;
            }
          }
        } finally {
          if (watchdogTimer) clearTimeout(watchdogTimer);
          workerSignal.removeEventListener("abort", onStop);
          this.stopController.signal.removeEventListener("abort", onStop);
        }

        if (workerSignal.aborted || this.stopController.signal.aborted) break;
        const delayMs = jitteredBackoff(backoffAttempt++, this.config.maxReconnectBackoffMs);
        this.logger.info("reconnecting stream after backoff", { eventType, delayMs });
        await sleepAbortable(delayMs, workerSignal);
      } else {
        // Poll fallback mode
        try {
          const resumeCursor = this.state.getCursor(eventType);
          const page = await this.client.pollEvents(
            {
              name: eventType,
              arguments: args,
              cursor: resumeCursor,
              maxEvents: 100,
            },
            workerSignal,
          );
          backoffAttempt = 0;

          if (page.truncated) {
            this.recordTruncationGap(eventType, resumeCursor, page.cursor);
          }

          let allHandled = true;
          for (const occ of page.events) {
            if (workerSignal.aborted || this.stopController.signal.aborted) {
              allHandled = false;
              break;
            }
            const ok = await this.processOccurrence(eventType, occ, workerSignal);
            if (!ok) {
              allHandled = false;
              break;
            }
          }

          if (allHandled && page.cursor !== null) {
            this.state.setCursor(eventType, page.cursor);
          }

          if (page.hasMore && allHandled) {
            continue;
          }

          pollCyclesSinceStreamAttempt += 1;
          if (!pushPermanentlyUnsupported && pollCyclesSinceStreamAttempt >= 4) {
            this.logger.info("retrying events/stream after poll fallback window", { eventType });
            mode = "stream";
            consecutiveStreamFailures = 0;
            pollCyclesSinceStreamAttempt = 0;
            continue;
          }

          await sleepAbortable(this.config.pollIntervalMs, workerSignal);
        } catch (err) {
          if (workerSignal.aborted || this.stopController.signal.aborted) break;
          const delayMs = jitteredBackoff(backoffAttempt++, this.config.maxReconnectBackoffMs);
          this.logger.warn("events/poll failed, backing off", {
            eventType,
            delayMs,
            error: err instanceof Error ? err.message : String(err),
          });
          await sleepAbortable(delayMs, workerSignal);
        }
      }
    }
  }

  /**
   * Ingest: route the occurrence and durably enqueue it on each chosen target's queue, then
   * advance the shared cursor. Delivery (retries, dead-letter) happens per target in
   * DeliveryDispatcher, so a slow target never holds back ingest or other targets, and the
   * on-disk queue preserves at-least-once delivery across restarts.
   * Returns false only when shutting down before the event was queued.
   */
  private async processOccurrence(
    eventType: string,
    occurrence: McpEventOccurrence,
    signal: AbortSignal,
  ): Promise<boolean> {
    if (!this.state.beginDelivery(occurrence.eventId)) {
      this.logger.info("duplicate event skipped", {
        eventType,
        eventId: occurrence.eventId,
      });
      if (occurrence.cursor !== undefined) {
        this.state.setCursor(eventType, occurrence.cursor);
      }
      return true;
    }

    if (signal.aborted || this.stopController.signal.aborted) {
      this.state.abortDelivery(occurrence.eventId);
      return false;
    }

    const outbound: OutboundRelayEvent = {
      source: "t3-relay",
      machine: this.config.machineName,
      eventId: occurrence.eventId,
      type: occurrence.name || eventType,
      timestamp: occurrence.timestamp,
      data: occurrence.data,
    };

    try {
      const file = process.env.T3_NATIVE_MISSION_DB;
      // Route first so suppressed Mission threads still teach the router their project.
      let decision = this.router.route(outbound);
      if (file && nativeThread(file, outbound.data)) {
        // A pr-safe Mission ends before its owner merges, so the PR wake is the only signal that
        // can continue the roadmap. It goes to mapped routines alone, whose forwarder strips text.
        if (outbound.type === "pr.watch_wake" && decision.reason !== "default") {
          const routines = decision.targets.filter((name) => this.routineTargets.has(name));
          if (routines.length > 0) {
            this.dispatcher.dispatch(outbound, routines, { groupKey: decision.projectId });
          }
        }
        this.state.recordDelivered(eventType, occurrence.eventId, occurrence.cursor);
        return true;
      }
      const identity = await this.enricher.classify(outbound, signal);
      const accepted: string[] = [];
      if (identity?.workflow === "run-mission") {
        if (outbound.type.startsWith("workflow.")) {
          // Only a parent end may wake a project routine, even if it opted
          // into unfiltered events. Dedup alternate event IDs using the
          // existing durable per-target queue, keyed by parent run ID.
          const terminal = outbound.type === "workflow.run_ended";
          const data = outbound.data as Record<string, unknown>;
          const event = await this.enricher.enrich({
            ...outbound,
            eventId: terminal ? `mission-end:${data.workflowRunId}` : outbound.eventId,
            data: { workflow: "run-mission", workflowRunId: data.workflowRunId, projectId: decision.projectId },
          }, signal, identity.read);
          if (!decision.projectId) decision = this.router.route(event);
          const targets = decision.reason === "default" ? [] : decision.targets.filter((name) =>
            this.enrichedTargets.has(name) || (terminal && this.routineTargets.has(name)));
          accepted.push(...this.dispatcher.dispatch(event, targets, { groupKey: decision.projectId }));
        }
      } else if (identity && !MISSION_INTERNALS.has(identity.workflow ?? "")) {
        const dispatchOptions = { groupKey: decision.projectId };
        const targets = decision.targets.filter(
          (name) => !this.workflowTargets.has(name) || shouldForwardWorkflow(outbound),
        );
        const plain = targets.filter((name) => !this.enrichedTargets.has(name));
        const enriched = targets.filter((name) => this.enrichedTargets.has(name));
        accepted.push(...this.dispatcher.dispatch(outbound, plain, dispatchOptions));

        if (enriched.length > 0) {
          const enrichedEvent = await this.enricher.enrich(outbound, signal, identity.read);
          accepted.push(...this.dispatcher.dispatch(enrichedEvent, enriched, dispatchOptions));
        }
      }

      this.logger.debug("event routed", {
        eventId: outbound.eventId,
        type: outbound.type,
        projectId: decision.projectId,
        reason: decision.reason,
        targets: decision.targets,
        newlyQueued: accepted,
      });
    } catch (err) {
      // Not queued everywhere: keep the cursor where it is so the event is replayed.
      this.state.abortDelivery(occurrence.eventId);
      throw err;
    }

    this.state.recordDelivered(eventType, occurrence.eventId, occurrence.cursor);
    return true;
  }

  private recordTruncationGap(
    eventType: string,
    previousCursor: string | null,
    newCursor: string | null,
  ): void {
    this.logger.warn("T3 reported truncated cursor; scheduling synthetic relay.gap event", {
      eventType,
      previousCursor,
      newCursor,
    });

    const existingIndex = this.pendingGaps.findIndex((g) => g.eventType === eventType);
    const detail: GapDetail = { eventType, previousCursor, newCursor };
    if (existingIndex !== -1) {
      this.pendingGaps[existingIndex] = detail;
    } else {
      this.pendingGaps.push(detail);
    }

    if (this.config.gapCoalesceMs === 0) {
      this.triggerGapFlush();
      return;
    }

    if (!this.gapFlushTimer) {
      this.gapFlushTimer = setTimeout(() => {
        this.gapFlushTimer = null;
        this.triggerGapFlush();
      }, this.config.gapCoalesceMs);
    }
  }

  private triggerGapFlush(): void {
    const batch = this.pendingGaps;
    if (batch.length === 0) return;
    this.pendingGaps = [];

    const now = new Date();
    const gapEvent: OutboundRelayEvent = {
      source: "t3-relay",
      machine: this.config.machineName,
      eventId: `gap_${now.getTime()}_${crypto.randomBytes(6).toString("hex")}`,
      type: "relay.gap",
      timestamp: now.toISOString(),
      data: {
        reason: "truncated",
        message:
          "T3 Code reported a truncated cursor (buffer overflow or server restart); re-check thread state.",
        affectedEventTypes: batch.map((b) => b.eventType),
        details: batch,
      },
    };

    // relay-level events fan out to EVERY target, each via its own durable queue.
    const decision = this.router.route(gapEvent);
    try {
      this.dispatcher.dispatch(gapEvent, decision.targets);
      this.logger.info("relay.gap queued for all targets", {
        eventId: gapEvent.eventId,
        targets: decision.targets,
      });
    } catch (err) {
      this.state.appendDeadLetter({
        failedAt: new Date().toISOString(),
        reason: `relay.gap could not be queued: ${err instanceof Error ? err.message : String(err)}`,
        attempts: 0,
        elapsedMs: 0,
        payload: gapEvent,
      });
      this.logger.error("relay.gap could not be queued; written to dead-letter file", {
        eventId: gapEvent.eventId,
        error: err instanceof Error ? err.message : String(err),
      });
    }
  }

  /**
   * Polls T3 Code's active workflows every few seconds for `enrich: true` targets so Mission
   * Control reflects step starts/transitions in near-real-time (even during long-running steps).
   */
  private syncNative(): number {
    const file = process.env.T3_NATIVE_MISSION_DB;
    if (!file) return 0;
    let queued = 0;
    try {
      for (const event of nativeEvents(file, this.config.machineName)) {
        const decision = this.router.route(event);
        if (decision.reason !== "project") continue;
        const notify = event.type === "workflow.run_ended" || (event.data as {missionPhase:string}).missionPhase === "blocked";
        const targets = decision.targets.filter(t => this.enrichedTargets.has(t) || (notify && this.routineTargets.has(t)));
        queued += this.dispatcher.dispatch(event, targets, { groupKey: decision.projectId }).length;
      }
    } catch {
      this.logger.warn("native Mission sync unavailable", {});
    }
    return queued;
  }

  async syncWorkflows(): Promise<number> {
    if (this.stopController.signal.aborted || this.enrichedTargets.size === 0) return 0;
    if (this.workflowSyncPromise) return 0;

    const task = (async () => {
      const nativeCount = this.syncNative();
      const events = await this.enricher.pollWorkflowChanges(
        (runId) => this.state.getThreadProject(`wf:${runId}`),
        this.stopController.signal,
      );
      if (this.stopController.signal.aborted || events.length === 0) return nativeCount;

      const targets = Array.from(this.enrichedTargets);
      let queued = nativeCount;
      for (const evt of events) {
        const decision = this.router.route(evt);
        const matched = decision.targets.filter((t) => this.enrichedTargets.has(t));
        const mission = (evt.data as Record<string, unknown>).workflow === "run-mission";
        if (mission && (decision.reason === "default" || !matched.length)) continue;
        const dest = matched.length > 0 ? matched : targets;
        const accepted = this.dispatcher.dispatch(evt, dest, { groupKey: decision.projectId });
        queued += accepted.length;
      }
      if (queued > 0) {
        this.logger.info("workflow state synced for enriched targets", { count: events.length, queued, targets });
      }
      return queued;
    })()
      .catch((err) => {
        if (!this.stopController.signal.aborted) {
          this.logger.warn("workflow sync failed", { error: err instanceof Error ? err.message : String(err) });
        }
        return 0;
      })
      .finally(() => {
        if (this.workflowSyncPromise === task) this.workflowSyncPromise = null;
      });

    this.workflowSyncPromise = task;
    return task;
  }
}
