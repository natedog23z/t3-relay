import { DeliveryDispatcher, type EventForwarder } from "../src/delivery.ts";
import { T3Relay, type RelayDependencies } from "../src/relay.ts";
import type { RoutingTable } from "../src/routing.ts";

/** Route exclusively to the test receiver, without reading user routes or Keychain. */
export function testRelay(
  deps: Pick<RelayDependencies, "config" | "client" | "state" | "logger">,
  forwarder: EventForwarder,
): T3Relay {
  const { config, state, logger } = deps;
  const routing: RoutingTable = {
    targets: [{ name: "test", url: undefined, secret: undefined, deadLetterFile: config.deadLetterFile }],
    routes: new Map(),
    defaultTargets: ["test"],
  };
  const dispatcher = new DeliveryDispatcher(routing.targets, {
    stateDir: state.stateDir,
    maxRetryMs: config.deliveryMaxRetryMs,
    logger,
    persistEnabled: state.persistEnabled,
    makeForwarder: () => forwarder,
  });
  return new T3Relay({ ...deps, routing, dispatcher });
}
