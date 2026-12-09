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
import { RELAY_BATCH_TYPE } from "./claudeRoutine.ts";
import { DeliveryDispatcher, type EventForwarder } from "./delivery.ts";
import { EventEnricher, McpWorkflowReader, type T3WorkflowReader } from "./enricher.ts";
import { PhaseFilter } from "./phaseFilter.ts";
import { LEGACY_TARGET_NAME, Router, targetSettings, type RoutingTable } from "./routing.ts";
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
 * Default is `thread.run_settled` (see PARENT_ONLY_EVENT_TYPES in config.ts), so routine
 * "child finished" turns (builders, QA, the parent going to sleep for a child) don't wake the bot,
 * while a child's `thread.needs_input` still does.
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
  readonly dispatcher?: DeliveryDispatcher;
  readonly routing?: RoutingTable;
  /** Legacy single-target mode: wrapped into a one-target dispatcher named "jake". */
  readonly forwarder?: EventForwarder;
  /** Clock (epoch ms) for relay.tick activity and windows. Defaults to Date.now; tests fake it. */
  readonly now?: () => number;
  /**
   * Read-only T3 thread access for `filter: "actionable"` targets (phase filter + stall check).
   * Defaults to t3_thread_read / t3_thread_list over `client`.
   */
  readonly threadReader?: T3ThreadReader;
  /** Read-only T3 workflow access for `enrich: true` targets (injectable for tests). */
  readonly workflowReader?: T3WorkflowReader;
  /** Interval (ms) for polling active workflows for `enrich: true` targets. Default 5000. */
  readonly workflowSyncIntervalMs?: number;
}

/** Synthetic heartbeat sent directly to each active target (never fanned out by the Router). */
export const RELAY_TICK_TYPE = "relay.tick";

function stringField(data: unknown, key: string): string | null {
  if (!data || typeof data !== "object") return null;
  const v = (data as Record<string, unknown>)[key];
  return typeof v === "string" && v.length > 0 ? v : null;
}

/** Wraps a single forwarder as the legacy one-target ("jake") routing setup. */
export function singleTargetSetup(
  config: RelayConfig,
  state: StateStore,
  forwarder: EventForwarder,
  logger: RotatingLogger,
): { routing: RoutingTable; dispatcher: DeliveryDispatcher } {
  const routing: RoutingTable = {
    source: "env",
    targets: [
      {
        name: LEGACY_TARGET_NAME,
        url: config.webhookUrl,
        secret: undefined,
        deadLetterFile: config.deadLetterFile,
      },
    ],
    routes: new Map(),
    defaultTargets: [LEGACY_TARGET_NAME],
  };
  const dispatcher = new DeliveryDispatcher(routing.targets, {
    stateDir: state.stateDir,
    maxRetryMs: config.deliveryMaxRetryMs,
    logger,
    persistEnabled: state.persistEnabled,
    machineName: config.machineName,
    makeForwarder: () => forwarder,
  });
  return { routing, dispatcher };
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
  private tickTimer: ReturnType<typeof setInterval> | null = null;
  private workflowSyncTimer: ReturnType<typeof setInterval> | null = null;
  private workflowSyncStartupTimer: ReturnType<typeof setTimeout> | null = null;
  private workflowSyncPromise: Promise<unknown> | null = null;
  private readonly workflowSyncIntervalMs: number;
  private readonly now: () => number;
  private started = false;
  /** Targets with filter "actionable" (phase-filtered; stall checks instead of blind ticks). */
  private readonly actionableTargets: ReadonlySet<string>;
  /** Targets with filter "workflow" (only workflow transitions + PR wakes; no thread settles or ticks). */
  private readonly workflowTargets: ReadonlySet<string>;
  /** Targets with enrich: true (observability boards receiving workflow/thread metadata & live step sync). */
  private readonly enrichedTargets: ReadonlySet<string>;
  readonly phaseFilter: PhaseFilter;
  readonly enricher: EventEnricher;
  private stallCheckPromise: Promise<unknown> | null = null;

  constructor(deps: RelayDependencies) {
    this.config = deps.config;
    this.client = deps.client;
    this.state = deps.state;
    this.logger = deps.logger;
    let routing: RoutingTable;
    if (deps.dispatcher && deps.routing) {
      this.dispatcher = deps.dispatcher;
      routing = deps.routing;
    } else if (deps.forwarder) {
      const setup = singleTargetSetup(deps.config, deps.state, deps.forwarder, deps.logger);
      this.dispatcher = setup.dispatcher;
      routing = setup.routing;
    } else {
      throw new Error("T3Relay requires either dispatcher+routing or forwarder");
    }
    this.router = new Router(routing, deps.state);
    this.actionableTargets = new Set(
      routing.targets.filter((t) => targetSettings(t).filter === "actionable").map((t) => t.name),
    );
    this.workflowTargets = new Set(
      routing.targets.filter((t) => targetSettings(t).filter === "workflow").map((t) => t.name),
    );
    this.enrichedTargets = new Set(
      routing.targets.filter((t) => targetSettings(t).enrich).map((t) => t.name),
    );
    this.workflowSyncIntervalMs = deps.workflowSyncIntervalMs ?? 5_000;
    this.now = deps.now ?? Date.now;
    const threadReader = deps.threadReader ?? new McpThreadReader(deps.client, deps.config.threadReadTimeoutMs);
    this.phaseFilter = new PhaseFilter({
      reader: threadReader,
      logger: deps.logger,
      stallThresholdMs: deps.config.stallThresholdMs,
      machineName: deps.config.machineName,
      now: this.now,
    });
    this.enricher = new EventEnricher({
      workflowReader:
        deps.workflowReader ??
        new McpWorkflowReader(deps.client, Math.min(deps.config.threadReadTimeoutMs, 2_500), deps.config.machineName),
      threadReader,
      logger: deps.logger,
      machineName: deps.config.machineName,
      now: this.now,
    });
    // Activity for relay.tick: only successful deliveries of forwarded T3 events count. relay.*
    // events (relay.tick itself, relay.gap) never do, and failed/dead-lettered deliveries never
    // reach this listener.
    this.dispatcher.onDelivered((target, event) => {
      if (event.type === RELAY_BATCH_TYPE) {
        // A coalesced batch counts as delivery of each forwarded T3 event inside it.
        const members = (event.data as { events?: unknown } | null)?.events;
        for (const member of Array.isArray(members) ? (members as OutboundRelayEvent[]) : []) {
          if (!member || typeof member.type !== "string" || member.type.startsWith("relay.")) continue;
          this.state.recordTargetActivity(target, this.projectIdOf(member.data), this.now());
        }
        return;
      }
      if (event.type.startsWith("relay.")) return;
      this.state.recordTargetActivity(target, this.projectIdOf(event.data), this.now());
    });
  }

  /** True while the relay.tick interval timer is armed (diagnostics/tests). */
  get tickTimerActive(): boolean {
    return this.tickTimer !== null;
  }

  /** Project of a delivered event without touching the routing cache's recency. */
  private projectIdOf(data: unknown): string | null {
    const direct = stringField(data, "projectId");
    if (direct) return direct;
    const threadId = stringField(data, "threadId");
    const parentThreadId = stringField(data, "parentThreadId");
    const workflowRunId = stringField(data, "workflowRunId");
    const parentWorkflowRunId = stringField(data, "parentWorkflowRunId");
    return (
      (threadId ? this.state.getThreadProject(threadId) : null) ??
      (parentThreadId ? this.state.getThreadProject(parentThreadId) : null) ??
      (workflowRunId ? this.state.getThreadProject(`wf:${workflowRunId}`) : null) ??
      (parentWorkflowRunId ? this.state.getThreadProject(`wf:${parentWorkflowRunId}`) : null)
    );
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
    if (this.config.tickIntervalMs > 0) {
      this.tickTimer = setInterval(() => this.tick(), this.config.tickIntervalMs);
    }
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
    if (this.tickTimer) {
      clearInterval(this.tickTimer);
      this.tickTimer = null;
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
      this.stallCheckPromise ?? Promise.resolve(),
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
      const decision = this.router.route(outbound);
      const plain = decision.targets.filter(
        (t) =>
          !this.actionableTargets.has(t) &&
          !this.workflowTargets.has(t) &&
          !this.enrichedTargets.has(t),
      );
      const enriched = decision.targets.filter(
        (t) =>
          this.enrichedTargets.has(t) &&
          !this.actionableTargets.has(t) &&
          !this.workflowTargets.has(t),
      );
      const actionable = decision.targets.filter((t) => this.actionableTargets.has(t));
      const workflowOnly = decision.targets.filter((t) => this.workflowTargets.has(t));
      const dispatchOptions = { groupKey: decision.projectId };
      const accepted = this.dispatcher.dispatch(outbound, plain, dispatchOptions);

      if (enriched.length > 0) {
        const enrichedEvent = await this.enricher.enrich(outbound, signal);
        accepted.push(...this.dispatcher.dispatch(enrichedEvent, enriched, dispatchOptions));
      }

      if (actionable.length > 0) {
        // Actionable targets "see" the project even when the event is filtered out, so the
        // stall check covers projects whose every run so far ended at an intermediate phase.
        if (!outbound.type.startsWith("relay.")) {
          for (const t of actionable) this.state.recordTargetActivity(t, decision.projectId, this.now());
        }
        const verdict = await this.phaseFilter.evaluate(outbound, signal, "actionable");
        if (verdict.forward) {
          accepted.push(...this.dispatcher.dispatch(verdict.event, actionable, dispatchOptions));
        } else {
          this.logger.info("event filtered for actionable targets", {
            eventId: outbound.eventId,
            type: outbound.type,
            projectId: decision.projectId,
            targets: actionable,
            reason: verdict.reason,
          });
        }
      }

      if (workflowOnly.length > 0) {
        const verdict = await this.phaseFilter.evaluate(outbound, signal, "workflow");
        if (verdict.forward) {
          accepted.push(...this.dispatcher.dispatch(verdict.event, workflowOnly, dispatchOptions));
        } else {
          this.logger.info("event filtered for workflow targets", {
            eventId: outbound.eventId,
            type: outbound.type,
            projectId: decision.projectId,
            targets: workflowOnly,
            reason: verdict.reason,
          });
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

  /**
   * Queues one relay.tick on each active target: a target with at least one successful delivery
   * of a forwarded (non-relay.*) event within the active window. Idle targets get nothing. Ticks
   * are addressed to each target directly through its durable queue (same envelope, signing and
   * headers as any event); they bypass the Router, so they never fan out like relay.gap.
   * Runs every RELAY_TICK_INTERVAL_MINUTES; returns the targets a tick was queued for.
   */
  tick(): string[] {
    if (this.stopController.signal.aborted) return [];
    const nowMs = this.now();
    const windowMs = this.config.tickActiveWindowMs;
    const cutoff = nowMs - windowMs;
    this.state.pruneTargetActivity(cutoff);

    const queued: string[] = [];
    const stallTargets: Array<{ target: string; projectIds: string[] }> = [];
    for (const target of this.dispatcher.targetNames) {
      const activity = this.state.getTargetActivity(target);
      if (!activity || activity.lastDeliveredAt < cutoff) continue;

      if (this.workflowTargets.has(target)) {
        // Workflow-only targets receive workflow.run_paused / workflow.run_ended directly: no blind ticks.
        continue;
      }

      if (this.actionableTargets.has(target)) {
        // No blind heartbeat for actionable targets: a local stall check runs instead.
        const projectIds = Array.from(activity.projects)
          .filter(([, at]) => at >= cutoff)
          .map(([projectId]) => projectId)
          .sort();
        if (projectIds.length > 0) stallTargets.push({ target, projectIds });
        continue;
      }

      const projectIds = Array.from(activity.projects)
        .filter(([, at]) => at >= cutoff)
        .map(([projectId]) => projectId)
        .sort();
      const timestamp = new Date(nowMs).toISOString();
      const tickEvent: OutboundRelayEvent = {
        source: "t3-relay",
        machine: this.config.machineName,
        eventId: `tick_${nowMs}_${target}_${crypto.randomBytes(4).toString("hex")}`,
        type: RELAY_TICK_TYPE,
        timestamp,
        data: {
          target,
          projectIds,
          lastActivityAt: new Date(activity.lastDeliveredAt).toISOString(),
          activeWindowHours: windowMs / 3_600_000,
          intervalMinutes: this.config.tickIntervalMs / 60_000,
        },
      };
      try {
        if (this.dispatcher.dispatch(tickEvent, [target]).length > 0) queued.push(target);
      } catch (err) {
        this.logger.error("relay.tick could not be queued", {
          target,
          eventId: tickEvent.eventId,
          error: err instanceof Error ? err.message : String(err),
        });
      }
    }
    this.logger.info("relay.tick", { queuedTargets: queued, stallCheckTargets: stallTargets.map((s) => s.target) });
    if (stallTargets.length > 0 && !this.stallCheckPromise) {
      const run = this.runStallCheck(stallTargets)
        .catch((err) => {
          this.logger.warn("stall check failed", { error: err instanceof Error ? err.message : String(err) });
          return [];
        })
        .finally(() => {
          if (this.stallCheckPromise === run) this.stallCheckPromise = null;
        });
      this.stallCheckPromise = run;
    }
    return queued;
  }

  /** Resolves when the stall check started by the last tick() (if any) finishes. */
  async waitForStallCheck(): Promise<void> {
    await this.stallCheckPromise;
  }

  /**
   * Stall check for actionable targets: reads each active project once, then queues any new
   * IDs-only relay.stall event to each target watching that project. Read errors skip quietly.
   * Returns the eventIds queued.
   */
  async runStallCheck(
    targets: ReadonlyArray<{ readonly target: string; readonly projectIds: ReadonlyArray<string> }>,
  ): Promise<string[]> {
    const queued: string[] = [];
    for (const { target, projectIds } of targets) {
      for (const projectId of projectIds) {
        if (this.stopController.signal.aborted) return queued;
        const stalls = await this.phaseFilter.findStalls(target, projectId, this.stopController.signal);
        for (const stall of stalls) {
          try {
            if (this.dispatcher.dispatch(stall, [target], { groupKey: projectId }).length > 0) {
              queued.push(stall.eventId);
            }
          } catch (err) {
            this.logger.error("relay.stall could not be queued", {
              target,
              eventId: stall.eventId,
              error: err instanceof Error ? err.message : String(err),
            });
          }
        }
      }
    }
    return queued;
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
  async syncWorkflows(): Promise<number> {
    if (this.stopController.signal.aborted || this.enrichedTargets.size === 0) return 0;
    if (this.workflowSyncPromise) return 0;

    const task = (async () => {
      const events = await this.enricher.pollWorkflowChanges(
        (runId) => this.state.getThreadProject(`wf:${runId}`),
        this.stopController.signal,
      );
      if (this.stopController.signal.aborted || events.length === 0) return 0;

      const targets = Array.from(this.enrichedTargets);
      let queued = 0;
      for (const evt of events) {
        const decision = this.router.route(evt);
        const matched = decision.targets.filter((t) => this.enrichedTargets.has(t));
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
