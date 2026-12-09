import { ClaudeRoutineForwarder } from "./claudeRoutine.ts";
import type { RelayConfig } from "./config.ts";
import type { EventForwarder } from "./delivery.ts";
import type { RotatingLogger } from "./logger.ts";
import { targetSettings, type ResolvedTarget } from "./routing.ts";
import { WebhookForwarder } from "./webhook.ts";

/** Picks the forwarder for a target by its adapter (default: signed webhook). */
export function createTargetForwarder(
  target: ResolvedTarget,
  config: Pick<RelayConfig, "dryRun" | "deliveryMaxRetryMs" | "deliveryRequestTimeoutMs">,
  logger: RotatingLogger,
  overrides: { readonly fetchImpl?: typeof fetch; readonly initialBackoffMs?: number; readonly maxBackoffMs?: number } = {},
): EventForwarder {
  const settings = targetSettings(target);
  if (settings.adapter === "claude-routine") {
    return new ClaudeRoutineForwarder({
      url: target.url,
      token: target.secret,
      anthropicVersion: settings.anthropicVersion,
      anthropicBeta: settings.anthropicBeta,
      dryRun: config.dryRun,
      maxRetryMs: config.deliveryMaxRetryMs,
      requestTimeoutMs: config.deliveryRequestTimeoutMs,
      logger,
      targetName: target.name,
      ...overrides,
    });
  }
  return new WebhookForwarder({
    webhookUrl: target.url,
    webhookSecret: target.secret,
    dryRun: config.dryRun,
    maxRetryMs: config.deliveryMaxRetryMs,
    requestTimeoutMs: config.deliveryRequestTimeoutMs,
    logger,
    targetName: target.name,
    ...overrides,
  });
}
