import { execFileSync } from "node:child_process";
import * as fs from "node:fs";
import * as path from "node:path";
import type { RelayConfig } from "./config.ts";
import type { StateStore } from "./state.ts";
import type { OutboundRelayEvent } from "./webhook.ts";

/** Name of the implicit single target used when routes.json is absent (legacy .env mode). */
export const LEGACY_TARGET_NAME = "jake";

const TARGET_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;

export type TargetAdapter = "webhook" | "claude-routine";
export type TargetFilter = "none" | "actionable" | "workflow";

export const TARGET_ADAPTERS: ReadonlyArray<TargetAdapter> = ["webhook", "claude-routine"];
export const TARGET_FILTERS: ReadonlyArray<TargetFilter> = ["none", "actionable", "workflow"];
export const DEFAULT_ANTHROPIC_VERSION = "2023-06-01";
export const DEFAULT_ANTHROPIC_BETA = "experimental-cc-routine-2026-04-01";
/** Default group/coalesce window for claude-routine targets (ms). */
export const DEFAULT_ROUTINE_COALESCE_MS = 20_000;

export interface TargetDefinition {
  readonly name: string;
  readonly url: string;
  readonly keychainService: string;
  /** Delivery adapter. Default "webhook" (signed Grok Bot POST). */
  readonly adapter?: TargetAdapter;
  /** Event filter. Default "actionable" for claude-routine, "none" for webhook. */
  readonly filter?: TargetFilter;
  /** Per-project group window (ms). Default 20000 for claude-routine, 0 for webhook. */
  readonly coalesceMs?: number;
  /** claude-routine only: anthropic-version header (default 2023-06-01). */
  readonly anthropicVersion?: string;
  /** claude-routine only: anthropic-beta header (default experimental-cc-routine-2026-04-01). */
  readonly anthropicBeta?: string;
  /** webhook only: enrich events with live T3 workflow/thread metadata & sync active runs. Default false. */
  readonly enrich?: boolean;
}

/**
 * Shape of ~/.config/t3-relay/routes.json. Holds NO secrets: each target names the macOS
 * Keychain generic-password service its webhook secret is stored under.
 */
export interface RoutesFile {
  readonly targets: ReadonlyArray<TargetDefinition>;
  /** projectId -> target names. Several names = dual delivery (e.g. during cutover). */
  readonly routes: Readonly<Record<string, ReadonlyArray<string>>>;
  /** Targets for events whose projectId cannot be resolved or has no route. */
  readonly default: ReadonlyArray<string>;
}

export interface ResolvedTarget {
  readonly name: string;
  readonly url: string | undefined;
  readonly secret: string | undefined;
  readonly deadLetterFile: string;
  /** Omitted = "webhook" (legacy .env target and older call sites). */
  readonly adapter?: TargetAdapter;
  /** Omitted = default for the adapter (see targetSettings). */
  readonly filter?: TargetFilter;
  readonly coalesceMs?: number;
  readonly anthropicVersion?: string;
  readonly anthropicBeta?: string;
  readonly enrich?: boolean;
}

export interface TargetSettings {
  readonly adapter: TargetAdapter;
  readonly filter: TargetFilter;
  readonly coalesceMs: number;
  readonly anthropicVersion: string;
  readonly anthropicBeta: string;
  readonly enrich?: boolean;
}

/**
 * Effective adapter/filter/coalesce settings for a target, applying the adapter defaults.
 * A target without any of the new fields behaves exactly like a pre-Phase-1 webhook target.
 */
export function targetSettings(
  t: Pick<ResolvedTarget, "adapter" | "filter" | "coalesceMs" | "anthropicVersion" | "anthropicBeta" | "enrich">,
): TargetSettings {
  const adapter: TargetAdapter = t.adapter ?? "webhook";
  const routine = adapter === "claude-routine";
  return {
    adapter,
    filter: t.filter ?? (routine ? "actionable" : "none"),
    coalesceMs: t.coalesceMs ?? (routine ? DEFAULT_ROUTINE_COALESCE_MS : 0),
    anthropicVersion: t.anthropicVersion ?? DEFAULT_ANTHROPIC_VERSION,
    anthropicBeta: t.anthropicBeta ?? DEFAULT_ANTHROPIC_BETA,
    ...(!routine && t.enrich === true ? { enrich: true } : {}),
  };
}

export interface RoutingTable {
  readonly source: "routes.json" | "env";
  readonly targets: ReadonlyArray<ResolvedTarget>;
  readonly routes: ReadonlyMap<string, ReadonlyArray<string>>;
  readonly defaultTargets: ReadonlyArray<string>;
}

export type SecretResolver = (keychainService: string) => string | undefined;

function fail(file: string, msg: string): never {
  throw new Error(`Invalid routes file ${file}: ${msg}`);
}

function readNameList(file: string, raw: unknown, where: string, known: Set<string>): string[] {
  if (!Array.isArray(raw)) fail(file, `${where} must be an array of target names`);
  const out: string[] = [];
  for (const item of raw) {
    if (typeof item !== "string" || !known.has(item)) {
      fail(file, `${where} references unknown target ${JSON.stringify(item)}`);
    }
    if (!out.includes(item)) out.push(item);
  }
  return out;
}

export function parseRoutesFile(raw: unknown, file = "routes.json"): RoutesFile {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) fail(file, "expected a JSON object");
  const obj = raw as Record<string, unknown>;

  if (!Array.isArray(obj.targets) || obj.targets.length === 0) {
    fail(file, "targets must be a non-empty array");
  }
  const targets: TargetDefinition[] = [];
  const names = new Set<string>();
  for (const [i, t] of obj.targets.entries()) {
    if (!t || typeof t !== "object") fail(file, `targets[${i}] must be an object`);
    const { name, url, keychainService, adapter, filter, coalesceMs, anthropicVersion, anthropicBeta, enrich } =
      t as Record<string, unknown>;
    if (typeof name !== "string" || !TARGET_NAME_RE.test(name)) {
      fail(file, `targets[${i}].name must match ${TARGET_NAME_RE}`);
    }
    if (names.has(name)) fail(file, `duplicate target name ${name}`);
    if (typeof url !== "string") fail(file, `targets[${i}].url must be a string`);
    try {
      new URL(url);
    } catch {
      fail(file, `targets[${i}].url is not a valid URL`);
    }
    if (typeof keychainService !== "string" || keychainService.trim() === "") {
      fail(file, `targets[${i}].keychainService must be a non-empty string`);
    }
    for (const forbidden of ["secret", "webhookSecret", "token", "password"]) {
      if (forbidden in (t as object)) {
        fail(file, `targets[${i}] must not contain "${forbidden}"; secrets belong in the Keychain`);
      }
    }
    if (adapter !== undefined && !TARGET_ADAPTERS.includes(adapter as TargetAdapter)) {
      fail(file, `targets[${i}].adapter must be one of ${TARGET_ADAPTERS.join(", ")}`);
    }
    if (filter !== undefined && !TARGET_FILTERS.includes(filter as TargetFilter)) {
      fail(file, `targets[${i}].filter must be one of ${TARGET_FILTERS.join(", ")}`);
    }
    if (
      coalesceMs !== undefined &&
      (typeof coalesceMs !== "number" || !Number.isSafeInteger(coalesceMs) || coalesceMs < 0)
    ) {
      fail(file, `targets[${i}].coalesceMs must be a non-negative integer (ms)`);
    }
    for (const [key, value] of [
      ["anthropicVersion", anthropicVersion],
      ["anthropicBeta", anthropicBeta],
    ] as const) {
      if (value === undefined) continue;
      if (typeof value !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(value)) {
        fail(file, `targets[${i}].${key} must be a non-empty header token`);
      }
      if ((adapter ?? "webhook") !== "claude-routine") {
        fail(file, `targets[${i}].${key} is only valid with adapter "claude-routine"`);
      }
    }
    if (enrich !== undefined) {
      if (typeof enrich !== "boolean") {
        fail(file, `targets[${i}].enrich must be a boolean`);
      }
      if (enrich && (adapter ?? "webhook") === "claude-routine") {
        fail(file, `targets[${i}].enrich is not allowed on adapter "claude-routine"`);
      }
    }
    names.add(name);
    const def: {
      -readonly [K in keyof TargetDefinition]: TargetDefinition[K];
    } = { name, url, keychainService };
    if (adapter !== undefined) def.adapter = adapter as TargetAdapter;
    if (filter !== undefined) def.filter = filter as TargetFilter;
    if (coalesceMs !== undefined) def.coalesceMs = coalesceMs as number;
    if (anthropicVersion !== undefined) def.anthropicVersion = anthropicVersion as string;
    if (anthropicBeta !== undefined) def.anthropicBeta = anthropicBeta as string;
    if (enrich !== undefined) def.enrich = enrich as boolean;
    targets.push(def);
  }

  const routes: Record<string, string[]> = {};
  if (obj.routes !== undefined) {
    if (!obj.routes || typeof obj.routes !== "object" || Array.isArray(obj.routes)) {
      fail(file, "routes must be an object of projectId -> [targetNames]");
    }
    for (const [projectId, list] of Object.entries(obj.routes as Record<string, unknown>)) {
      routes[projectId] = readNameList(file, list, `routes[${JSON.stringify(projectId)}]`, names);
    }
  }

  const defaults = readNameList(file, obj.default ?? [], "default", names);
  if (defaults.length === 0) fail(file, "default must list at least one target");

  return { targets, routes, default: defaults };
}

export function loadRoutesFile(file: string): RoutesFile | null {
  if (!fs.existsSync(file)) return null;
  const text = fs.readFileSync(file, "utf8");
  let raw: unknown;
  try {
    raw = JSON.parse(text);
  } catch (err) {
    throw new Error(
      `Invalid routes file ${file}: not valid JSON (${err instanceof Error ? err.message : String(err)})`,
    );
  }
  return parseRoutesFile(raw, file);
}

/** Reads a generic-password secret from the login Keychain. Never logs or returns it in errors. */
export const keychainSecretResolver: SecretResolver = (service) => {
  try {
    const out = execFileSync("security", ["find-generic-password", "-s", service, "-w"], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
      timeout: 10_000,
    });
    const value = out.replace(/\r?\n$/, "");
    return value.length > 0 ? value : undefined;
  } catch {
    return undefined;
  }
};

export function defaultDeadLetterFileFor(config: RelayConfig, targetName: string): string {
  return path.join(path.dirname(config.deadLetterFile), `dead-letter.${targetName}.ndjson`);
}

/**
 * Builds the routing table. With routes.json present every target's secret is fetched from the
 * Keychain at startup (fatal if missing, outside dry-run). Without it, the relay behaves exactly
 * as before: one default target named "jake" from GROKBOT_WEBHOOK_URL / GROKBOT_WEBHOOK_SECRET.
 */
export function buildRoutingTable(
  config: RelayConfig,
  options: { readonly secretResolver?: SecretResolver; readonly routes?: RoutesFile | null } = {},
): RoutingTable {
  const routesFile =
    options.routes !== undefined ? options.routes : loadRoutesFile(config.routesFile);

  if (!routesFile) {
    return {
      source: "env",
      targets: [
        {
          name: LEGACY_TARGET_NAME,
          url: config.webhookUrl,
          secret: config.webhookSecret,
          deadLetterFile: config.deadLetterFile,
        },
      ],
      routes: new Map(),
      defaultTargets: [LEGACY_TARGET_NAME],
    };
  }

  const resolveSecret = options.secretResolver ?? keychainSecretResolver;
  const targets: ResolvedTarget[] = [];
  const missing: string[] = [];
  for (const def of routesFile.targets) {
    const parsed = new URL(def.url);
    if (!config.dryRun && parsed.protocol !== "https:" && !config.allowInsecureWebhook) {
      throw new Error(
        `Target ${def.name} url must use https:// (set ALLOW_INSECURE_WEBHOOK=true only for local tests)`,
      );
    }
    const secret = config.dryRun ? undefined : resolveSecret(def.keychainService);
    if (!secret && !config.dryRun) missing.push(`${def.name} (keychain service ${def.keychainService})`);
    targets.push({
      name: def.name,
      url: def.url,
      secret,
      deadLetterFile: defaultDeadLetterFileFor(config, def.name),
      ...targetSettings(def),
    });
  }
  if (missing.length > 0) {
    throw new Error(
      `Missing Keychain secret for target(s): ${missing.join(", ")}. ` +
        "Add with: security add-generic-password -U -a t3-relay -s <service> -w",
    );
  }

  return {
    source: "routes.json",
    targets,
    routes: new Map(Object.entries(routesFile.routes)),
    defaultTargets: [...routesFile.default],
  };
}

export type RouteReason = "relay-level" | "project" | "thread-cache" | "default";

export interface RouteDecision {
  readonly targets: ReadonlyArray<string>;
  readonly projectId: string | null;
  readonly reason: RouteReason;
}

function stringField(data: unknown, key: string): string | null {
  if (!data || typeof data !== "object") return null;
  const v = (data as Record<string, unknown>)[key];
  return typeof v === "string" && v.length > 0 ? v : null;
}

/**
 * Chooses targets for an event:
 *  1. relay.* events (e.g. relay.gap) -> every target.
 *  2. data.projectId, else the cached project of data.threadId, else of data.parentThreadId.
 *  3. routes[projectId] when present, otherwise the default targets.
 * Learns threadId/parentThreadId -> projectId as events flow, persisted in the StateStore.
 */
export class Router {
  constructor(
    private readonly table: RoutingTable,
    private readonly state: Pick<StateStore, "getThreadProject" | "rememberThreadProject">,
  ) {}

  get allTargets(): ReadonlyArray<string> {
    return this.table.targets.map((t) => t.name);
  }

  resolveProjectId(data: unknown): { projectId: string | null; fromCache: boolean } {
    const threadId = stringField(data, "threadId");
    const parentThreadId = stringField(data, "parentThreadId");
    const workflowRunId = stringField(data, "workflowRunId");
    const parentWorkflowRunId = stringField(data, "parentWorkflowRunId");
    const direct = stringField(data, "projectId");

    if (direct) {
      if (threadId) this.state.rememberThreadProject(threadId, direct);
      if (parentThreadId) this.state.rememberThreadProject(parentThreadId, direct);
      if (workflowRunId) this.state.rememberThreadProject(`wf:${workflowRunId}`, direct);
      if (parentWorkflowRunId) this.state.rememberThreadProject(`wf:${parentWorkflowRunId}`, direct);
      return { projectId: direct, fromCache: false };
    }

    const cached =
      (threadId ? this.state.getThreadProject(threadId) : null) ??
      (parentThreadId ? this.state.getThreadProject(parentThreadId) : null) ??
      (workflowRunId ? this.state.getThreadProject(`wf:${workflowRunId}`) : null) ??
      (parentWorkflowRunId ? this.state.getThreadProject(`wf:${parentWorkflowRunId}`) : null);
    if (cached) {
      if (threadId) this.state.rememberThreadProject(threadId, cached);
      if (workflowRunId) this.state.rememberThreadProject(`wf:${workflowRunId}`, cached);
    }
    return { projectId: cached, fromCache: cached !== null };
  }

  route(event: OutboundRelayEvent): RouteDecision {
    if (event.type.startsWith("relay.")) {
      return { targets: this.allTargets, projectId: null, reason: "relay-level" };
    }
    const { projectId, fromCache } = this.resolveProjectId(event.data);
    if (projectId !== null) {
      const routed = this.table.routes.get(projectId);
      if (routed && routed.length > 0) {
        return { targets: routed, projectId, reason: fromCache ? "thread-cache" : "project" };
      }
    }
    return { targets: this.table.defaultTargets, projectId, reason: "default" };
  }
}
