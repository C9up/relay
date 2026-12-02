/**
 * @c9up/relay — Realtime SSE SDK for the Ream framework.
 *
 * Adonis-Transmit-style API: `authorize` channels, `broadcast` events,
 * `on` lifecycle hooks. The SSE routes `/__relay/events`,
 * `/__relay/subscribe` and `/__relay/unsubscribe` exist once the application
 * calls `relay.registerRoutes()` from a preload; the provider declares none.
 *
 * @implements MISS-20
 */

import "./augmentations.js";

import type { RelayConfig } from "./Relay.js";

/**
 * Author-time config helper for `config/relay.ts` — AdonisJS `defineConfig`
 * parity (Transmit ships the same). Identity at runtime; the generic preserves
 * literal types for inference.
 */
export function defineConfig<T extends RelayConfig>(config: T): T {
	return config;
}

export * as errors from "./errors.js";
export {
	type ConnectedHubClient,
	type DispatchResult,
	Hub,
	type HubAuth,
	type HubContext,
	type HubDenial,
	type HubGuardOptions,
} from "./Hub.js";
export {
	RedisRelayTransport,
	type RelayPubSubClient,
	type RelayPubSubResolver,
} from "./RedisRelayTransport.js";
export {
	type ChannelAuthorizer,
	PING_CHANNEL,
	Relay,
	type RelayAuth,
	type RelayConfig,
	type RelayContext,
	type RelayLifecycleEvents,
	type RelayRouteBuilder,
	type RelayRouteCustomizer,
	type RelaySseStream,
	type RelayTransport,
	type SubscribeFailure,
	type SubscribeResult,
	type SubscribeSuccess,
} from "./Relay.js";
export { default as RelayProvider } from "./RelayProvider.js";
export {
	type NegotiateResponse,
	SignalRAdapter,
	type SignalRMessageType,
} from "./SignalRAdapter.js";
export {
	type HubHttpContext,
	type HubRouteOptions,
	type HubRouter,
	type HubSocket,
	type HubSseStream,
	type MountedHub,
	registerHubRoutes,
	splitFrames,
} from "./SignalRTransport.js";
export { type RelayTransportFactory, transports } from "./transports.js";
