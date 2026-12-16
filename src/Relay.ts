/**
 * Relay — realtime SSE SDK for the Ream framework. Shape mirrors
 * `@adonisjs/transmit`: app code is limited to ONE provider entry + a
 * handful of `authorize` / `broadcast` calls. `relay.registerRoutes()`,
 * called from a preload, mounts three routes on the host router (the
 * provider declares none itself):
 *
 *     GET  /__relay/events      (the first frame carries the connection's uid)
 *     POST /__relay/subscribe   { uid, channel }
 *     POST /__relay/unsubscribe { uid, channel }
 *
 * The GET endpoint opens an SSE stream via `ctx.response.sse()` (built
 * on top of the HyperServer NAPI streaming primitives — see
 * `packages/ream/src/http/SseStream.ts`). The two POST endpoints
 * manage channel subscriptions for a previously-connected client.
 *
 * Usage:
 *
 *     // start/realtime.ts
 *     import relay from '@c9up/relay/services/main'
 *
 *     relay.authorize<{ id: string }>('users/:id/notifications', (ctx, { id }) => {
 *       return ctx.auth?.user?.id === id
 *     })
 *
 *     // controllers
 *     import relay from '@c9up/relay/services/main'
 *
 *     relay.broadcast(`users/${userId}/notifications`, { type: 'post.published' })
 */

import { randomUUID } from "node:crypto";
import {
	E_RELAY_HUB_PATH_TAKEN,
	E_RELAY_INVALID_CHANNEL_PATTERN,
	E_RELAY_INVALID_PING_INTERVAL,
	E_RELAY_TRANSPORT_NOT_STARTED,
	E_RELAY_TRANSPORT_SUPERSEDED,
	E_RELAY_TRANSPORT_UNRELEASED,
} from "./errors.js";
import { type Hub, type HubFanOut, userIdKey } from "./Hub.js";
import type { SignalRAdapter } from "./SignalRAdapter.js";

/**
 * Event name the keep-alive goes out under. Prefixed so it cannot collide with
 * an application channel, and named for this package rather than borrowed from
 * Transmit's `$$transmit/ping`.
 */
export const PING_CHANNEL = "$$relay/ping";

/**
 * Event names the stream itself sends on. A channel is written as the SSE
 * `event:` line of its frames, so a subscription to one of these would hand
 * the client a protocol frame under a name it trusts.
 */
const RESERVED_CHANNELS: ReadonlySet<string> = new Set([
	"connected",
	"error",
	PING_CHANNEL,
]);

/**
 * What makes `name` unusable as a channel, or null. Refused, never escaped: a
 * channel is the SSE `event:` line, where a CR or LF starts a new field, and it
 * reaches stderr in warnings, where it would forge a log line. Escaping would
 * deliver the frames under a name the client never subscribed to.
 */
function channelNameProblem(name: string): string | null {
	for (let index = 0; index < name.length; index++) {
		const code = name.charCodeAt(index);
		if (code < 0x20 || code === 0x7f) return "it holds a control character";
	}
	if (RESERVED_CHANNELS.has(name)) {
		return `'${name}' is an event name of the protocol itself`;
	}
	return null;
}

/** Slim shape of the per-client SSE transport. Matches `SseStream`. */
export interface RelaySseStream {
	id: string;
	isOpen(): boolean;
	send(event: string, data: unknown, eventId?: string): Promise<boolean>;
	onClose(cb: () => void): void;
	end(): Promise<void>;
}

/** Auth state forwarded to authorize callbacks. */
export interface RelayAuth {
	isAuthenticated: boolean;
	/**
	 * A number or a bigint id (an auto-increment primary key) is the same user
	 * as its decimal text: relay compares ids that way.
	 */
	user?: { id: string | number | bigint; [key: string]: unknown };
	roles?: string[];
	permissions?: string[];
}

/**
 * What an authorizer is handed: the context of the subscribe request. The
 * provider passes the whole `HttpContext`, as Transmit hands its authorizers
 * the HttpContext — so `ctx.bouncer`, the tenant, anything a middleware set is
 * there at run time. The two an authorizer reaches for are typed here.
 */
export interface RelayContext {
	auth?: RelayAuth;
	/**
	 * The request's session, when the session middleware runs on the relay
	 * routes. `fresh` is true for a session the request did not come in with —
	 * a new random id on every request until a cookie pins it.
	 */
	session?: { readonly sessionId: string; readonly fresh: boolean };
	/**
	 * The request, for the client address an anonymous connection is counted
	 * under (`maxClientsPerOwner`). Ream's `request.ip()` honours the trusted
	 * proxy setting.
	 */
	request?: { ip?(): string };
	/** The request's authorizer — Warden's Bouncer, when it is set up. */
	bouncer?: {
		allows(ability: string, ...args: unknown[]): Promise<boolean>;
		denies(ability: string, ...args: unknown[]): Promise<boolean>;
	};
}

export type ChannelAuthorizer<TParams = Record<string, string>> = (
	ctx: RelayContext,
	params: TParams,
) => Promise<boolean> | boolean;

/**
 * Duck-typed message bus used to synchronize broadcasts across multiple
 * app instances (horizontal scaling). Mirrors Adonis Transmit's injected
 * `@boringnode/bus` `Transport`, but kept structural so relay never has to
 * import a concrete driver: objects exposing `publish`/`subscribe` work —
 * `@c9up/pulsar`, a Redis/NATS bus, or an in-memory fake in tests.
 *
 * Each broadcast is published on `transportChannel`; every instance
 * (including the originator) is subscribed and re-emits the payload to its
 * OWN local SSE clients. The re-emit is local-only — it never re-publishes,
 * so messages don't loop between instances.
 */
export interface RelayTransport {
	publish(channel: string, message: unknown): void | Promise<void>;
	subscribe(
		channel: string,
		handler: (message: unknown) => void,
	): void | Promise<void>;
	/**
	 * Stop listening. The HANDLER is what identifies a subscription: a bus
	 * shared with the rest of the application stacks them — `@c9up/quasar`
	 * keeps a `Set` per channel, matching upstream — so "drop everything on
	 * this channel" is both too much and not enough. Too much, because it can
	 * take down a subscription this relay does not own; not enough, because a
	 * superseded start attempt cannot otherwise remove its own handler and
	 * leaves it delivering alongside the live one.
	 *
	 * Omitting it means "every handler this relay registered on the channel",
	 * which is what a shutdown with nothing in flight wants.
	 */
	unsubscribe?(
		channel: string,
		handler?: (message: unknown) => void,
	): void | Promise<void>;
	disconnect?(): void | Promise<void>;
}

/** A bus, or something that answers one when the relay is built. */
export type RelayTransportSource = RelayTransport | (() => RelayTransport);

/** Upstream's transport block: the driver, and the channel it publishes on. */
export interface RelayTransportConfig {
	driver: RelayTransportSource;
	/**
	 * Name it after the application when several share one Redis server:
	 * pub/sub ignores the connection's key prefix and database number, so the
	 * default channel is shared by all of them. Same default as upstream.
	 */
	channel?: string;
}

export interface RelayConfig {
	/**
	 * Allow subscription to channels that have no authorizer registered.
	 * Default `false`.
	 *
	 * NAMED DEVIATION from Adonis Transmit, which allows them: its
	 * `verifyAccess` answers `true` the moment no secured definition matches
	 * the channel, so a channel nobody thought to authorize is world-readable.
	 * Default-deny is the opposite bet — a channel you forgot to cover refuses
	 * subscribers instead of serving them — and the flag is here for anyone who
	 * wants upstream's behavior back.
	 */
	allowUnauthorizedChannels?: boolean;
	/**
	 * Maximum concurrent SSE clients. Default 10 000 — bumps the soft
	 * cap before degraded behavior (new connects 503'd).
	 */
	maxClients?: number;
	/**
	 * Concurrent SSE clients one owner may hold: an authenticated user, or the
	 * client address (`request.ip()`) of an anonymous connection. Default 20;
	 * `false` for none. The global `maxClients` protects the process — this is
	 * what stops one client from taking all of it, and locking everybody else
	 * out with a few thousand streams on one HTTP/2 socket.
	 *
	 * Behind a proxy, configure the trusted proxies so `request.ip()` is the
	 * client's address and not the proxy's: otherwise every anonymous visitor
	 * shares one owner.
	 */
	maxClientsPerOwner?: number | false;
	/**
	 * Per-client channel subscription cap. Default 100. A bound is
	 * essential because client-supplied channel names land in the
	 * `channelIndex`; an unbounded cap would let one socket pin memory.
	 */
	maxChannelsPerClient?: number;
	/**
	 * Message bus for multi-instance broadcast sync. When set, every
	 * `broadcast(...)` is mirrored onto the bus and re-delivered to the SSE
	 * clients of every other instance. `null` — or absent — is single-instance:
	 * a broadcast reaches the clients of the instance that made it, and no
	 * further.
	 *
	 * The shape is upstream's, `{ driver, channel? }`:
	 *
	 *   transport: { driver: transports.redis({ connection: 'main' }) }
	 *   transport: { driver: …, channel: 'relay::broadcast' }
	 *   transport: null
	 *
	 * `driver` takes a transport or a factory answering one, which is what the
	 * `transports.*` helpers return, so a config file can name a bus it has no
	 * way of building yet.
	 *
	 * A transport passed on its own — `transport: transports.redis(…)` — is the
	 * form this config had before it matched upstream's, and still works; the
	 * channel then comes from `transportChannel` beside it.
	 *
	 * NAMED DEVIATION: upstream requires the key and accepts `null` for "no
	 * bus". Here it is optional, because a relay with no bus is the ordinary
	 * single-instance case and making every config write `transport: null`
	 * buys nothing.
	 */
	transport?: RelayTransportSource | RelayTransportConfig | null;
	/**
	 * Bus channel the broadcasts are published on, when `transport` is given in
	 * the flat form. Default `relay::broadcast`. Upstream spells this
	 * `transport.channel`, which is also accepted — and wins when both are set,
	 * since it is the one attached to the transport it configures. Applications
	 * sharing one Redis server each need their own: see
	 * {@link RelayTransportConfig.channel}.
	 */
	transportChannel?: string;
	/**
	 * Time between keep-alive frames sent to every connected client — a
	 * number of milliseconds or a duration (`'30s'`, `'1m'`) — or `false` for
	 * none. Default `false` — Transmit's `pingInterval`, same shape and same
	 * default.
	 *
	 * An SSE connection that carries no traffic is indistinguishable from a
	 * hung one to everything between the client and the process: nginx closes
	 * an idle upstream at 60 s by default, and most load balancers and mobile
	 * networks are less patient still. The client reconnects, so the symptom
	 * is not silence but a connection that drops and reopens forever, losing
	 * whatever was published in between. A periodic frame is what stops that.
	 */
	pingInterval?: number | string | false;
}

/** Cross-instance broadcast envelope carried over `RelayTransport`. */
interface RelayTransportMessage {
	type: "broadcast";
	channel: string;
	payload: unknown;
	/** Uids that must not receive it — `broadcastExcept`, as Transmit carries it. */
	exceptUids?: string | string[];
	/**
	 * The relay that published it. The bus delivers a publication to every
	 * subscriber, the publisher included, and that relay has already delivered
	 * it to its own clients — so it ignores its own (the `busId` of
	 * `@boringnode/bus`).
	 */
	origin?: string;
}

/**
 * A subscription change relayed to the instance holding the stream.
 *
 * Behind a balancer, the POST that subscribes a stream reaches any instance,
 * usually not the one holding it. The instance it lands on authorizes it with
 * the request it has, then publishes this; the instance that holds `uid`
 * applies it — Transmit's `TransportMessageType.Subscribe` / `Unsubscribe`.
 *
 * `user` and `session` are the REQUESTER's identity, as the receiving instance
 * read it off the request: only the holder knows who opened the stream, so the
 * ownership check upstream does not have runs there, against them.
 *
 * NAMED DEVIATION: it travels on the broadcast channel, told apart by its
 * `type`, rather than on a second `<channel>::subscriptions` channel as
 * Transmit's does. One subscription is what `startTransport()` / `shutdown()`
 * own and release through their generation guard; a second one would double
 * every failure path there. The channel is internal — these envelopes carry
 * relay's `origin` and identity fields and are not Transmit's on the wire
 * anyway — and an older relay on the same bus ignores them (its guard only
 * accepts `broadcast`).
 */
interface RelaySubscriptionMessage {
	type: "subscribe" | "unsubscribe";
	uid: string;
	channel: string;
	user?: string;
	session?: string;
	origin?: string;
}

/**
 * A hub's group send or broadcast, relayed to the other instances.
 *
 * A hub keeps its groups per instance — a member is a connection, and a
 * connection lives where it was opened — so the instance that made the send
 * delivers to its own members and publishes this; every other instance
 * delivers it to the members it holds. ASP.NET Core SignalR's Redis backplane
 * does the same with its own channels.
 *
 * NAMED DEVIATION from Transmit, which has no hubs: it travels on the
 * broadcast channel, told apart by its `type`, for the reason the
 * subscription messages do (one subscription for `startTransport()` and
 * `shutdown()` to own). An older relay on the same bus ignores it.
 */
interface RelayHubMessage extends HubFanOut {
	type: "hub";
	/** The path the hub is mounted at, the same on every instance. */
	hub: string;
	origin?: string;
}

/** What a hub needs to answer for its sends to cross instances. */
interface FanOutHub {
	attachFanOut(publish: (message: HubFanOut) => void): void;
	receiveFanOut(message: HubFanOut): void;
}

function isFanOutHub(hub: object): hub is FanOutHub {
	return (
		"attachFanOut" in hub &&
		typeof hub.attachFanOut === "function" &&
		"receiveFanOut" in hub &&
		typeof hub.receiveFanOut === "function"
	);
}

/**
 * What each lifecycle listener receives. `context` is the request's, as
 * Transmit's hooks carry it: the connect request's for `connect` and
 * `disconnect` (a disconnect has no request of its own), the subscribe or
 * unsubscribe request's for those — so a listener can tell who it was.
 */
export interface RelayLifecycleEvents {
	connect: { uid: string; context: RelayContext };
	disconnect: { uid: string; context: RelayContext };
	subscribe: { uid: string; channel: string; context: RelayContext };
	unsubscribe: { uid: string; channel: string; context: RelayContext };
	broadcast: { channel: string; payload: unknown };
}

type LifecycleEventName = keyof RelayLifecycleEvents;
type LifecycleListener<E extends LifecycleEventName> = (
	evt: RelayLifecycleEvents[E],
) => void;

/**
 * One listener set per event, every one present. Indexed by a generic event
 * name, this mapped type reads back as `Set<LifecycleListener<E>>` itself, so
 * registering and emitting need no assertion; an optional entry is what used
 * to force one.
 */
type ListenerTable = {
	[E in LifecycleEventName]: Set<LifecycleListener<E>>;
};

const LIFECYCLE_EVENTS = [
	"connect",
	"disconnect",
	"subscribe",
	"unsubscribe",
	"broadcast",
] as const satisfies readonly LifecycleEventName[];

function emptyListenerTable(): ListenerTable {
	return {
		connect: new Set(),
		disconnect: new Set(),
		subscribe: new Set(),
		unsubscribe: new Set(),
		broadcast: new Set(),
	};
}

/**
 * Slim, duck-typed contract for the route-builder object the host
 * router hands back from `router.get(path, …)` / `router.post(…)`.
 * Matches the surface of `@c9up/ream`'s `Route` class — `middleware`,
 * `use`, `guard`, `role`, `permission` — without forcing the relay
 * package to import `@c9up/ream`.
 *
 * Apps consume this through `relay.registerRoutes((route) => { … })`
 * to attach auth middleware on the SSE endpoints it mounts:
 *
 *   relay.registerRoutes((route) => {
 *     route.middleware('auth')
 *   })
 *
 * Mirrors AdonisJS's `transmit.registerRoutes((route) => route.middleware('auth'))`.
 */
export interface RelayRouteBuilder {
	middleware(...names: string[]): RelayRouteBuilder;
	use(...mw: unknown[]): RelayRouteBuilder;
	guard(...guards: string[]): RelayRouteBuilder;
	role(...roles: string[]): RelayRouteBuilder;
	permission(...permissions: string[]): RelayRouteBuilder;
}

export type RelayRouteCustomizer = (route: RelayRouteBuilder) => void;

/**
 * How the relay reaches the host router.
 *
 * Installed by `RelayProvider` once the router exists, so a declaration made in
 * a preload — `registerRoutes()`, `hub()` — becomes a mounted route at the
 * moment it is written rather than in a later phase.
 */
export interface RelayRouteMounter {
	mountEndpoints(relay: Relay): void;
	mountHub(
		relay: Relay,
		mounted: { path: string; hub: unknown; adapter?: unknown },
	): void;
}

/**
 * What a mounted hub's transport exposes to the relay's lifecycle, so a
 * shutdown ends its streams too.
 */
export interface HubTransportLifecycle {
	close(): Promise<void>;
	reopen(): void;
}

interface RegisteredClient {
	uid: string;
	sse: RelaySseStream;
	channels: Set<string>;
	auth?: RelayAuth;
	/** The established session the stream was opened in, if any. */
	session?: string;
	/** What the connection counts against for `maxClientsPerOwner`, if anything. */
	owner?: string;
	/** The connect request's context, handed to the `disconnect` listeners. */
	context: RelayContext;
}

/**
 * Relay — single shared instance per app (use the
 * `@c9up/relay/services/main` re-export). Holds the active SSE clients,
 * channel subscriptions, and authorizer callbacks.
 */
export class Relay {
	#clients = new Map<string, RegisteredClient>();
	/** Marks this relay's publications, so it can skip its own on the bus. */
	readonly #instanceId = randomUUID();
	/** channel → set of uids subscribed to it (O(1) broadcast). */
	#channelIndex = new Map<string, Set<string>>();
	/** Pattern → its authorizer, in registration order (the match order). */
	#authorizers = new Map<string, RegisteredAuthorizer>();
	#listeners: ListenerTable = emptyListenerTable();
	#routeCustomizer?: RelayRouteCustomizer;
	/**
	 * How a declaration reaches the router, installed by `RelayProvider` in
	 * `boot()`.
	 *
	 * Declaring and mounting used to be two moments: the app recorded a
	 * customizer and its hubs in a preload, and the provider built the routes
	 * afterwards, in `ready()` — which runs AFTER the socket is listening. A
	 * request arriving in that window got a 404 from a route the application had
	 * already asked for. Mounting where the app declares closes the window,
	 * and it is what upstream's Transmit does: `registerRoutes()` builds the
	 * routes itself.
	 */
	#mounter?: RelayRouteMounter;
	/** Whether the application asked for the SSE endpoints at all. */
	#routesRequested = false;
	/** Hubs mounted with {@link hub}, keyed by path. */
	readonly #hubs = new Map<
		string,
		{ path: string; hub: Hub; adapter?: SignalRAdapter }
	>();
	readonly #config: Required<
		Pick<
			RelayConfig,
			"allowUnauthorizedChannels" | "maxClients" | "maxChannelsPerClient"
		>
	>;
	readonly #transport?: RelayTransport;
	readonly #transportChannel: string;
	/** The bus subscription, once `startTransport()` has begun it. */
	#transportReady: Promise<void> = Promise.resolve();
	/** Guards `startTransport` against being run twice. */
	#transportStarted = false;
	/** Whether a start was ever attempted — a failed one still has an answer. */
	#transportAttempted = false;
	/**
	 * Which start attempt owns the transport, incremented by every start and
	 * every stop.
	 *
	 * A subscribe is asynchronous, and a shutdown or a restart can land while
	 * one is still in flight. Without a generation, the attempt that came back
	 * late mutated whatever state it found: a stale failure cleared a NEWER
	 * attempt's ping timer and marked the relay stopped while its subscription
	 * was live, and a stale success left a handler on the bus that the shutdown
	 * had already looked for and not found. An attempt only touches shared
	 * state while it is still the generation that owns it.
	 */
	#transportGeneration = 0;
	/** The handler the live generation registered, so it can be named again. */
	#transportHandler: ((message: unknown) => void) | undefined;
	/**
	 * A shutdown still releasing the bus.
	 *
	 * A start waits for it. `shutdown()` checks the generation before it awaits
	 * `disconnect()`, so a restart that lands during that await passes a check
	 * that has already happened — and the old shutdown goes on to close the
	 * connection the new generation has just subscribed on. Relay then reports
	 * itself started, with a live handler, on a transport nobody can reach.
	 */
	#teardown: Promise<void> | undefined;
	/**
	 * A subscription this relay could not take off the bus.
	 *
	 * Held as a RETRYABLE attempt rather than a settled promise: a rejection
	 * memoised once would refuse every start for the life of the process, and
	 * the bus recovering is exactly the case that has to work. A start clears
	 * it or refuses.
	 */
	#unreleased: (() => Promise<void>) | undefined;
	/** Keep-alive period, held until the transport actually starts. */
	readonly #pingInterval: number | false | undefined;
	/**
	 * Set by `shutdown()`: new connections are refused until the next start.
	 * Transmit's stream manager latches the same way (`#isClosed`).
	 */
	#closed = false;
	/** Open connections per owner key, for `maxClientsPerOwner`. */
	readonly #perOwner = new Map<string, number>();
	readonly #maxClientsPerOwner: number | false;
	/** Hub transports mounted against this relay, closed with it. */
	readonly #hubTransports = new Set<HubTransportLifecycle>();
	/** Whether the endpoints are on the router — mounting twice duplicates them. */
	#routesMounted = false;
	#pingTimer?: ReturnType<typeof setInterval>;

	constructor(config?: RelayConfig) {
		this.#config = {
			allowUnauthorizedChannels: config?.allowUnauthorizedChannels ?? false,
			maxClients: config?.maxClients ?? 10_000,
			maxChannelsPerClient: config?.maxChannelsPerClient ?? 100,
		};
		this.#maxClientsPerOwner = config?.maxClientsPerOwner ?? 20;
		const resolved = resolveTransport(config?.transport);
		this.#transport = resolved.transport;
		const channel =
			resolved.channel ?? config?.transportChannel ?? "relay::broadcast";
		this.#transportChannel = channel;
		// Multi-instance sync: subscribe to the bus and re-deliver every remote
		// broadcast to THIS instance's local SSE clients. Local-only re-emit —
		// no re-publish — so a message published by instance A reaches B, C … but
		// never bounces back onto the bus. Mirrors Transmit's `#broadcastLocally`
		// off the transport subscription.
		// `subscribe` may answer synchronously or with a promise, and it is
		// called INSIDE the async function rather than before it:
		// `Promise.resolve(x())` runs `x()` first, so a transport that threw
		// synchronously — a bad URL, a client built without a connection —
		// escaped the constructor entirely and never reached the catch below.
		//
		// The channel is read from the local rather than the field, because a
		// deferred body cannot promise the compiler the field is assigned yet.
		// NOT started here. Constructing a Relay opens no socket and starts no
		// timer: `register`, `boot` and `start` all run during an inspection
		// (`ream inspect`, a codegen pass, a route listing), and `shutdown` does
		// not — so anything opened in the constructor was a Redis connection and
		// a ping interval left behind by a command that only meant to look.
		//
		// `RelayProvider.ready()` calls {@link startTransport}, which is the
		// phase upstream reserves for sockets and background work, and the one
		// an inspection never reaches.
		this.#pingInterval = toMilliseconds(config?.pingInterval);
	}

	/**
	 * Open the bus subscription and start the keep-alive.
	 *
	 * Everything with an effect outside this process lives here rather than in
	 * the constructor, because the constructor runs during an inspection and
	 * `shutdown()` does not. Idempotent: a second call is a no-op, so a host
	 * that readies twice does not stack a second subscription or a second timer.
	 *
	 * @returns once this instance is listening — or rejects if it never managed
	 *   to, which is a split-brain the caller can still refuse to boot on.
	 */
	async startTransport(): Promise<void> {
		// A start after a shutdown takes connections again.
		if (this.#closed) {
			this.#closed = false;
			for (const transport of this.#hubTransports) transport.reopen();
		}
		if (this.#transportStarted) return this.#transportReady;
		this.#transportStarted = true;
		this.#transportAttempted = true;
		// This attempt's claim on the transport. Anything below that outlives a
		// shutdown or a restart checks it before touching shared state.
		const generation = ++this.#transportGeneration;

		const ping = this.#pingInterval;
		if (typeof ping === "number" && ping > 0) {
			this.#pingTimer = setInterval(() => {
				this.#ping();
			}, ping);
			// Unreffed: a keep-alive is for the connections that exist, not a
			// reason for the process to stay up once nothing else is running.
			this.#pingTimer.unref();
		}

		const channel = this.#transportChannel;
		// This generation's own handler, kept so it can be named again — to
		// undo it when this attempt turns out to have been superseded, and to
		// remove exactly it at shutdown. The bus stacks handlers, so anything
		// coarser either leaves one behind or takes down someone else's.
		const handler = (message: unknown): void => {
			if (
				isRelayTransportMessage(message) &&
				message.origin !== this.#instanceId
			) {
				this.#redeliver(message);
			} else if (
				isRelaySubscriptionMessage(message) &&
				message.origin !== this.#instanceId
			) {
				this.#applyRelayedSubscription(message);
			} else if (
				isRelayHubMessage(message) &&
				message.origin !== this.#instanceId
			) {
				this.#redeliverToHub(message);
			}
		};
		const teardown = this.#teardown;
		// A subscribe that fails is how an instance stops hearing the others: it
		// keeps serving its own clients and quietly misses every message
		// published elsewhere. Awaited by the provider, so that reaches the boot.
		this.#transportReady = (async () => {
			// A shutdown still releasing the bus finishes FIRST. Subscribing
			// underneath one left the old handler beside the new: every message
			// delivered twice, and only the newer nameable at the next
			// shutdown. Its failure is not read here — it records an obligation
			// below, which is what a start has to clear.
			if (teardown !== undefined) await teardown.catch(() => {});

			// A subscription nobody managed to take off the bus. RETRIED here,
			// because the bus recovering is the case that has to work; the
			// start refuses while it is still there, since a relay that cannot
			// release its previous subscription cannot know what is listening.
			const unreleased = this.#unreleased;
			if (unreleased !== undefined) {
				try {
					await unreleased();
					if (this.#unreleased === unreleased) this.#unreleased = undefined;
				} catch (error) {
					this.#stopTransport({ keepOutcome: true });
					throw new E_RELAY_TRANSPORT_UNRELEASED(
						[error instanceof Error ? error.message : String(error)],
						{ cause: error },
					);
				}
			}
			if (this.#transportGeneration !== generation) {
				throw new E_RELAY_TRANSPORT_SUPERSEDED(["before it could subscribe."]);
			}
			try {
				await this.#transport?.subscribe(channel, handler);
			} catch (error) {
				// UNDO the start, but KEEP the rejection. Marking it started
				// before the subscribe made a failure permanent: every later
				// call handed back the same rejected promise without ever trying
				// again, and the ping timer stayed running for a bus this
				// instance was not on.
				//
				// `#transportReady` is deliberately left rejected — a caller
				// asking whether this instance is ready must be told what went
				// wrong, not that nothing was attempted.
				//
				// Only while this attempt still owns the transport. A failure
				// reported after a shutdown and a restart used to clear the NEW
				// attempt's ping timer and mark the relay stopped while its
				// subscription was live — so the next start subscribed a second
				// time and every broadcast arrived twice.
				if (this.#transportGeneration === generation) {
					// The subscribe may have HALF succeeded: a client can
					// register the callback and then fail, and the transport's
					// own undo can fail too. Leave the obligation behind, so
					// the next start has to clear it before subscribing beside
					// something that may still be listening. A transport that
					// already undid it finds nothing to remove, and the
					// obligation clears on the first retry.
					this.#unreleased = async () => {
						await this.#transport?.unsubscribe?.(channel, handler);
					};
					this.#stopTransport({ keepOutcome: true });
				}
				throw error;
			}
			if (this.#transportGeneration !== generation) {
				// Superseded while the subscribe was in flight. The subscription
				// is real — it just belongs to a generation nobody is tracking
				// any more, and the shutdown that superseded it looked for a
				// handler before this one existed. Taking it back down is this
				// attempt's job, and it can, because it removes ITS OWN handler
				// by name: a newer generation's subscription is untouched.
				await this.#transport?.unsubscribe?.(channel, handler);
				throw new E_RELAY_TRANSPORT_SUPERSEDED([
					"by a shutdown before the subscription completed. The subscription it opened has been taken back down.",
				]);
			}
			this.#transportHandler = handler;
		})();
		this.#transportReady.catch(() => {});
		return this.#transportReady;
	}

	/**
	 * Stop the keep-alive and let the transport be started again.
	 *
	 * @param keepOutcome Leave `#transportReady` as it is. Used after a failed
	 *   subscribe, where the rejection is the answer a caller needs; a shutdown
	 *   clears it, because the next start is a fresh question.
	 */
	#stopTransport(options: { keepOutcome?: boolean } = {}): void {
		if (this.#pingTimer) {
			clearInterval(this.#pingTimer);
			this.#pingTimer = undefined;
		}
		this.#transportStarted = false;
		this.#transportAttempted = options.keepOutcome === true;
		if (options.keepOutcome !== true) this.#transportReady = Promise.resolve();
		// Anything still in flight is now stale, and says so by comparing.
		this.#transportGeneration += 1;
	}

	/**
	 * One frame to every connected client, whatever they subscribed to. The
	 * point is bytes on the wire, so it goes to the client and not through the
	 * channel index — a client that has subscribed to nothing yet is exactly
	 * the one an idle-timeout would cut.
	 */
	#ping(): void {
		for (const [uid, client] of this.#clients) {
			if (!client.sse.isOpen()) {
				this.#dropClient(uid);
				continue;
			}
			this.#write(uid, client.sse, PING_CHANNEL, {}, `keep-alive to ${uid}`);
		}
	}

	// ─── Channel authorization ────────────────────────────────

	/**
	 * Take over what was registered on an earlier instance.
	 *
	 * `services/main` hands out a Proxy that builds a default `Relay` on first
	 * access, so an application with no provider still has a usable surface.
	 * When the provider then binds its own — configured one — the default is
	 * left holding whatever had already been registered on it: an `authorize()`
	 * from a preload went to an object nothing served from, and the channel
	 * answered `E_RELAY_CHANNEL_NO_AUTHORIZER` at request time. Silently, because
	 * both calls read as `relay.authorize(...)` at the call site.
	 *
	 * Registrations move; connections do not. Nothing has connected before the
	 * provider boots, and a live client belongs to the socket it opened on.
	 *
	 * @internal Called by `setRelay` when the instance is replaced.
	 */
	adoptRegistrationsFrom(previous: Relay): void {
		for (const [pattern, registered] of previous.#authorizers) {
			// An authorizer this instance already declared wins: it was
			// registered against the served instance on purpose.
			if (!this.#authorizers.has(pattern)) {
				this.#authorizers.set(pattern, registered);
			}
		}
		if (previous.#routesRequested) this.#routesRequested = true;
		if (this.#routeCustomizer === undefined) {
			this.#routeCustomizer = previous.#routeCustomizer;
		}
		for (const [path, mounted] of previous.#hubs) {
			if (!this.#hubs.has(path)) this.#hubs.set(path, mounted);
		}
		for (const event of LIFECYCLE_EVENTS) {
			this.#adoptListeners(event, previous.#listeners);
		}
	}

	/**
	 * Register an authorization callback for a channel pattern, in Transmit's
	 * grammar: static segments, `:param`, `:param.suffix`, trailing optional
	 * `:param?`, and a trailing `*` after any prefix (its match is handed over
	 * as `'*'`):
	 *
	 *   authorize('users/:id/notifications', (ctx, { id }) => ...)
	 *   authorize('orgs/:org/*', (ctx, { org }) => ...)
	 *   authorize('posts/:id?', (ctx, { id }) => ...)
	 *
	 * An exact registration wins over a pattern; patterns are tried in
	 * registration order. Throws on a pattern that could never match.
	 */
	authorize<TParams extends Record<string, string> = Record<string, string>>(
		pattern: string,
		callback: ChannelAuthorizer<TParams>,
	): void {
		const segments = parseChannelPattern(pattern);
		this.#authorizers.set(pattern, {
			// The params handed over are the ones THIS pattern yields, which is
			// what `TParams` describes; the method slot takes the callback as is.
			authorize: callback,
			segments,
			isStatic: segments.every((segment) => segment.kind === "static"),
		});
	}

	// ─── SSE routes ───────────────────────────────────────────

	/**
	 * Mount the three SSE routes (`GET /__relay/events`,
	 * `POST /__relay/subscribe`, `POST /__relay/unsubscribe`). They do not
	 * exist until this is called; call it from a preload. The optional
	 * customizer typically attaches an auth middleware so `ctx.auth` is
	 * populated by the time `relay.subscribe(...)` calls back into the
	 * authorizer.
	 *
	 *   relay.registerRoutes((route) => {
	 *     route.middleware('auth')
	 *   })
	 *
	 * The callback runs once per route, against the host router's
	 * route-builder object. The routes are mounted once: a later call
	 * cannot rebuild them, and warns if it passes a customizer.
	 *
	 * Equivalent of AdonisJS Transmit's
	 * `transmit.registerRoutes((route) => route.middleware(['auth']))`.
	 */
	registerRoutes(customizer?: RelayRouteCustomizer): void {
		if (customizer !== undefined) this.#routeCustomizer = customizer;
		this.#routesRequested = true;
		// Mount ONCE. Mounting is not idempotent on the router — a second call
		// adds the three endpoints again, which is a duplicate route or a
		// collision depending on the host, and it cannot change the ones
		// already built anyway.
		//
		// A repeated call is therefore a no-op on the routes. It still records a
		// customizer, because the shape upstream documents is "call it from a
		// preload"; two preloads reaching it is a wiring accident, not a reason
		// to break the boot. What it CANNOT do is retro-apply that customizer,
		// so say so rather than let the caller assume it worked.
		if (this.#routesMounted) {
			if (customizer !== undefined) {
				console.warn(
					"[relay] registerRoutes() was called again with a customizer, but the routes are already mounted and cannot be rebuilt. Call it once, from the preload where you declare your channels.",
				);
			}
			return;
		}
		// A host with no router (relay used outside Ream) records the request
		// and nothing else; `useMounter` replays it when one arrives.
		if (this.#mounter === undefined) return;
		this.#routesMounted = true;
		this.#mounter.mountEndpoints(this);
	}

	/**
	 * Mount a {@link Hub} at `path`, reachable over SignalR's Server-Sent
	 * Events transport.
	 *
	 *   relay.hub("/hubs/chat", new ChatHub())
	 *
	 * Call it from a preload (`start/services.ts`), like {@link registerRoutes}.
	 * A declaration made there mounts its route AT THAT MOMENT — the provider
	 * installed the mounter in `boot()`, well before — so it does not matter
	 * that preloads run after the providers have started.
	 *
	 * Mounting the same path twice throws rather than replacing the first hub —
	 * a route silently shadowed is how half an application stops answering with
	 * nothing in the log.
	 */
	hub(path: string, hub: Hub, adapter?: SignalRAdapter): void {
		if (this.#hubs.has(path)) {
			throw new E_RELAY_HUB_PATH_TAKEN([path]);
		}
		this.#hubs.set(path, { path, hub, adapter });
		if (isFanOutHub(hub)) {
			hub.attachFanOut((message) => {
				this.#publishHubToBus(path, message);
			});
		}
		this.#mounter?.mountHub(this, { path, hub, adapter });
	}

	/**
	 * @internal Give the relay a way to mount what it is told about, installed
	 * by the provider once the host router exists.
	 *
	 * Mounts whatever was declared BEFORE it arrived: an app is free to call
	 * `relay.hub(...)` at module scope, which runs while the provider is still
	 * booting.
	 */
	useMounter(mounter: RelayRouteMounter): void {
		this.#mounter = mounter;
		// Replay a request made before the mounter existed — but only once, for
		// the same reason  guards itself.
		if (this.#routesRequested && !this.#routesMounted) {
			this.#routesMounted = true;
			mounter.mountEndpoints(this);
		}
		for (const mounted of this.#hubs.values()) mounter.mountHub(this, mounted);
	}

	/**
	 * @internal Tie a mounted hub's transport to this relay's lifecycle: a
	 * shutdown ends its streams, the next start reopens it.
	 */
	attachHubTransport(transport: HubTransportLifecycle): void {
		this.#hubTransports.add(transport);
	}

	/** @internal Whether the application ever asked for the SSE endpoints. */
	hasRegisteredRoutes(): boolean {
		return this.#routesRequested;
	}

	/**
	 * @internal The channel patterns an authorizer was declared for.
	 *
	 * Sibling of {@link mountedHubs}: both answer "what has the application
	 * declared that presumes the endpoints exist". A channel authorizer is the
	 * shape simple use takes — `authorize()` then `broadcast()`, no hub — and
	 * looking only at hubs missed it entirely.
	 */
	authorizedChannels(): string[] {
		return [...this.#authorizers.keys()];
	}

	/** @internal The hubs recorded so far. */
	mountedHubs(): Array<{
		path: string;
		hub: Hub;
		adapter?: SignalRAdapter;
	}> {
		return [...this.#hubs.values()];
	}

	/**
	 * @internal Apply the stored customizer to a freshly-built route.
	 * Called by `RelayProvider` for each of the three SSE endpoints.
	 */
	applyRouteCustomization(route: RelayRouteBuilder): void {
		this.#routeCustomizer?.(route);
	}

	// ─── Broadcasting ─────────────────────────────────────────

	/**
	 * Send a payload to every SSE client subscribed to `channel`.
	 * Returns the number of clients reached. Dead writers (client gone)
	 * are reaped during the iteration.
	 *
	 * With a `transport` configured, the payload is also mirrored onto the
	 * bus so the SSE clients of every OTHER instance receive it too.
	 */
	broadcast(channel: string, payload: unknown): number {
		// `undefined` is not a value JSON can carry: it survives in-process,
		// disappears through `JSON.stringify` on the way to the SSE frame, and
		// comes back from the bus as a missing key on the other instances. Which
		// of those a listener sees would depend on where it happened to run.
		// Transmit substitutes null here for the same reason.
		const carried = payload === undefined ? null : payload;
		// Encoded first, so a payload JSON cannot carry throws here, at the
		// caller, before anything reaches a client or the bus.
		const reached = this.#deliver(channel, encodePayload(carried));
		this.#publishToBus(channel, carried);
		this.#emit("broadcast", { channel, payload: carried });
		return reached;
	}

	/**
	 * Broadcast to every subscriber of `channel` EXCEPT the given uid(s).
	 * Returns the number of LOCAL clients reached. Mirrors Adonis Transmit's
	 * `broadcastExcept` — used to skip the socket that originated an action
	 * (e.g. optimistic-UI echo suppression). Like Transmit, it is mirrored
	 * onto the bus with the excluded uids, so the subscribers of the other
	 * instances receive it and the exclusion holds wherever the uid lives.
	 */
	broadcastExcept(
		channel: string,
		payload: unknown,
		senderUid: string | string[],
	): number {
		const reached = this.#deliver(channel, encodePayload(payload), senderUid);
		// `null` on the bus for an absent payload: a JSON bus drops the key, and
		// the other instances would then refuse the message as malformed.
		this.#publishToBus(
			channel,
			payload === undefined ? null : payload,
			senderUid,
		);
		return reached;
	}

	/**
	 * Fan an encoded payload out to the local SSE clients subscribed to
	 * `channel`, skipping any uid in `exclude`. Reaps dead writers during the
	 * walk. Shared by `broadcast` / `broadcastExcept` and the transport re-emit.
	 *
	 * `data` is the payload's JSON text (see {@link encodePayload}), handed to
	 * the stream as a string so it is written as it is.
	 */
	#deliver(channel: string, data: string, exclude?: string | string[]): number {
		const subscribers = this.#channelIndex.get(channel);
		if (!subscribers || subscribers.size === 0) return 0;
		const excluded =
			exclude === undefined
				? null
				: Array.isArray(exclude)
					? new Set(exclude)
					: exclude;
		let reached = 0;
		const dead: string[] = [];
		for (const uid of subscribers) {
			if (
				excluded !== null &&
				(typeof excluded === "string" ? excluded === uid : excluded.has(uid))
			) {
				continue;
			}
			const client = this.#clients.get(uid);
			if (!client) {
				// Subscribed but no longer a client: the index outlived the
				// client it points at. `#dropClient` cannot clear this one — it
				// reads the channels off the client, and there is none — so the
				// entry is removed here or never.
				this.#indexRemove(channel, uid);
				continue;
			}
			if (!client.sse.isOpen()) {
				dead.push(uid);
				continue;
			}
			// Fire-and-forget, so a slow client cannot hold the broadcast up;
			// a stream that refuses the frame is ended (see #write).
			this.#write(
				uid,
				client.sse,
				channel,
				data,
				`delivery to ${uid} on '${channel}'`,
			);
			reached++;
		}
		for (const uid of dead) this.#dropClient(uid);
		return reached;
	}

	/** A broadcast another instance published, delivered to this one's clients. */
	#redeliver(message: RelayTransportMessage): void {
		let data: string;
		try {
			data = encodePayload(message.payload);
		} catch (error) {
			this.#warn(`a bus message on '${message.channel}' was dropped`, error);
			return;
		}
		this.#deliver(message.channel, data, message.exceptUids);
	}

	/** A hub send another instance made, delivered to this one's members. */
	#redeliverToHub(message: RelayHubMessage): void {
		const mounted = this.#hubs.get(message.hub);
		if (mounted === undefined || !isFanOutHub(mounted.hub)) return;
		mounted.hub.receiveFanOut({
			target: message.target,
			event: message.event,
			data: message.data,
		});
	}

	/** Hand a hub's group send or broadcast to the other instances. */
	#publishHubToBus(hub: string, fanOut: HubFanOut): void {
		if (!this.#transport) return;
		const message: RelayHubMessage = {
			type: "hub",
			hub,
			target: fanOut.target,
			event: fanOut.event,
			data: fanOut.data,
			origin: this.#instanceId,
		};
		const transport = this.#transport;
		void (async () =>
			transport.publish(this.#transportChannel, message))().catch(
			(error: unknown) => {
				this.#warn(
					`publishing a send of hub '${hub}' to the bus failed — clients on other instances will not see it`,
					error,
				);
			},
		);
	}

	#publishToBus(
		channel: string,
		payload: unknown,
		exceptUids?: string | string[],
	): void {
		if (!this.#transport) return;
		const message: RelayTransportMessage = {
			type: "broadcast",
			channel,
			payload,
			...(exceptUids === undefined ? {} : { exceptUids }),
			origin: this.#instanceId,
		};
		// A publish that fails means the other instances never hear this
		// broadcast — the same split-brain a failed subscribe causes, and worth
		// the same line on stderr rather than an unhandled rejection.
		const transport = this.#transport;
		void (async () =>
			transport.publish(this.#transportChannel, message))().catch(
			(error: unknown) => {
				this.#warn(
					`publishing '${channel}' to the bus failed — other instances will not see it`,
					error,
				);
			},
		);
	}

	/** One place for the "it kept going, but you should know" line. */
	/**
	 * Hand one frame to a client's stream without waiting for it, and drop the
	 * client when the stream does not take it.
	 *
	 * Not awaited, but not unhandled either: unhandled, a rejected write took
	 * the process down on a default Node, one dead socket ending every other
	 * client's stream.
	 *
	 * `send` resolving false is the other refusal. ream's stream keeps at most
	 * 256 frames for a client that does not read, then answers false and
	 * discards the frame; a client kept after that is still subscribed and
	 * misses events with nothing to tell it so. Its stream is ended instead,
	 * so the EventSource reconnects and the application can resync. Deliberate
	 * deviation from Transmit, whose stream buffers in memory without bound
	 * and so never drops: a bounded buffer is ream's, and ending the stream is
	 * what makes the loss visible. A false from a stream that has closed is the
	 * client leaving, dropped as such with no warning.
	 */
	#write(
		uid: string,
		sse: RelaySseStream,
		event: string,
		data: unknown,
		what: string,
	): void {
		sse.send(event, data).then(
			(taken) => {
				if (taken || this.#clients.get(uid)?.sse !== sse) return;
				if (sse.isOpen()) {
					this.#warn(
						what,
						"the stream refused the frame (its buffer is full); ending it so the client reconnects",
					);
				}
				this.#dropClient(uid);
			},
			(error: unknown) => {
				this.#warn(`${what} failed`, error);
				this.#dropClient(uid);
			},
		);
	}

	#warn(what: string, error: unknown): void {
		process.stderr.write(
			`[relay] ${what}: ${error instanceof Error ? error.message : String(error)}\n`,
		);
	}

	// ─── Lifecycle hooks ──────────────────────────────────────

	/**
	 * Register a lifecycle listener. Returns a detacher that removes it —
	 * mirrors Adonis Transmit's `on` (built on Emittery, whose `on` returns
	 * an unsubscribe function).
	 */
	on<E extends LifecycleEventName>(
		event: E,
		listener: LifecycleListener<E>,
	): () => void {
		const set = this.#listeners[event];
		set.add(listener);
		return () => {
			set.delete(listener);
		};
	}

	// ─── Connection / subscription (called by the SSE routes) ─────

	/**
	 * Register a freshly-opened SSE stream. Called by the
	 * `GET /__relay/events` route handler that `registerRoutes()` mounts.
	 *
	 * SECURITY: the uid is issued by the server — a fresh `randomUUID()` for
	 * every connection — and never chosen by the client, who learns it from
	 * the initial `connected` frame and echoes it in `subscribe` /
	 * `unsubscribe`. Who OWNS the connection is recorded beside it: the
	 * authenticated user, if any, and every later subscribe must come from the
	 * same user (`#assertOwnership`). A uid per connection rather than per
	 * user is what lets two tabs of one account stay open side by side; using
	 * the user id as the uid made each new tab evict the previous one.
	 *
	 * Returns `'ok'` with the issued uid, `'capped'` when the client cap is
	 * reached, `'owner-capped'` when this owner's is (the handler answers both
	 * with an error frame), or `'closed'` after a shutdown (the handler ends
	 * the stream).
	 */
	connect(
		sse: RelaySseStream,
		ctx: RelayContext,
	):
		| { outcome: "ok"; uid: string }
		| { outcome: "capped" }
		| { outcome: "owner-capped" }
		| { outcome: "closed" } {
		if (this.#closed) return { outcome: "closed" };
		const owner = this.#maxClientsPerOwner === false ? undefined : ownerOf(ctx);
		if (
			owner !== undefined &&
			this.#maxClientsPerOwner !== false &&
			(this.#perOwner.get(owner) ?? 0) >= this.#maxClientsPerOwner
		) {
			return { outcome: "owner-capped" };
		}
		if (this.#clients.size >= this.#config.maxClients) {
			return { outcome: "capped" };
		}
		const uid = randomUUID();
		if (owner !== undefined) {
			this.#perOwner.set(owner, (this.#perOwner.get(owner) ?? 0) + 1);
		}
		this.#clients.set(uid, {
			uid,
			sse,
			channels: new Set(),
			auth: ctx.auth,
			session: sessionOf(ctx),
			owner,
			context: ctx,
		});
		// A uid is never reused, so whatever this stream reports later — a
		// close, a failed write — can only concern this connection.
		sse.onClose(() => {
			this.#dropClient(uid);
		});
		// Initial frame: confirms the connection to the JS client. Adonis
		// Transmit ships `{ uid }` too. The client uses this uid for the
		// subscribe/unsubscribe round trips.
		// A `connected` frame that never arrives leaves the client without the
		// uid it needs to subscribe or unsubscribe — it is connected to nothing
		// it can use, so it is dropped rather than kept as a silent tenant of
		// the client map. Unhandled, this rejection also ended the process.
		this.#write(
			uid,
			sse,
			"connected",
			{ uid },
			`the connected frame for ${uid}`,
		);
		this.#emit("connect", { uid, context: ctx });
		return { outcome: "ok", uid };
	}

	/**
	 * Handle a subscribe request. Returns an outcome the provider
	 * routes translate into HTTP status codes (204 OK / 400 / 403 / 429).
	 */
	async subscribe(
		uid: unknown,
		channel: unknown,
		ctx: RelayContext,
	): Promise<SubscribeResult> {
		// Both arrive straight off a JSON request body, so neither is a string
		// because the signature says so. A channel that was an object reached
		// the pattern matcher and threw `channel.split is not a function` out of
		// the route — a 500, and a stack trace, for a body anyone can post.
		if (!isNonEmptyString(uid) || !isNonEmptyString(channel)) {
			return { ok: false, status: 400, code: "E_RELAY_BAD_REQUEST" };
		}
		if (channel.length > 256) {
			return { ok: false, status: 400, code: "E_RELAY_CHANNEL_TOO_LONG" };
		}
		if (channelNameProblem(channel) !== null) {
			return { ok: false, status: 400, code: "E_RELAY_BAD_REQUEST" };
		}
		const client = this.#clients.get(uid);
		if (!client) {
			// Another instance may hold the stream: behind a balancer the POST
			// lands anywhere. Authorized HERE, with the request this instance
			// has, then relayed — Transmit's `subscribe` with a transport.
			if (this.#transport === undefined) {
				return { ok: false, status: 400, code: "E_RELAY_NOT_CONNECTED" };
			}
			const refused = await this.#authorizeChannel(channel, ctx);
			if (refused !== null) return refused;
			return this.#relaySubscription("subscribe", uid, channel, ctx);
		}
		// Ownership: reject subscribe attempts from a request whose auth
		// identity doesn't match the identity recorded at connect-time.
		// Without this check, any party who learns a uid (logs, sibling
		// session, leaked SSE init frame) can subscribe on that uid's
		// behalf. `#assertOwnership` returns null when the request is
		// allowed to act on the client.
		const ownership = this.#assertOwnership(client, ctx);
		if (ownership !== null) return ownership;
		// Idempotent: re-subscribing to a channel the client already holds is
		// a no-op success, not a quota error. SSE / WebSocket clients
		// naturally replay subscribe on reconnect; charging that replay
		// against `maxChannelsPerClient` would 429 the legitimate path.
		if (client.channels.has(channel)) {
			return { ok: true };
		}
		if (client.channels.size >= this.#config.maxChannelsPerClient) {
			return { ok: false, status: 429, code: "E_RELAY_MAX_CHANNELS" };
		}
		const refused = await this.#authorizeChannel(channel, ctx);
		if (refused !== null) return refused;
		// An authorizer may await — a database lookup is the usual one — and the
		// socket can close in that window. Writing the subscription then put the
		// uid back into the channel index for a client that no longer exists,
		// and nothing could take it out again: `#dropClient` walks the client's
		// own channel set, and that client is gone. The entry stayed for the
		// life of the process, counted by `channelSubscribers`, returned by
		// `getSubscribersFor`, and walked on every broadcast. Worse on a
		// reconnect: the uid is stable for an authenticated client, so the
		// ghost attached the old subscription to the NEW connection, which had
		// never asked for that channel and was never checked for it.
		if (this.#clients.get(uid) !== client) {
			return { ok: false, status: 400, code: "E_RELAY_NOT_CONNECTED" };
		}
		// Checked again after the await: the check above ran before it, and
		// concurrent subscriptions all passed it while their authorizers were
		// pending — a cap of one let three through.
		if (client.channels.has(channel)) return { ok: true };
		if (client.channels.size >= this.#config.maxChannelsPerClient) {
			return { ok: false, status: 429, code: "E_RELAY_MAX_CHANNELS" };
		}
		client.channels.add(channel);
		this.#indexAdd(channel, uid);
		this.#emit("subscribe", { uid, channel, context: ctx });
		return { ok: true };
	}

	/**
	 * Drop a single channel from a client's subscription set.
	 *
	 * Returns `'ok'` on success (including no-op when channel wasn't
	 * subscribed — keeps the wire idempotent), `'forbidden'` when the
	 * requester doesn't own the uid.
	 *
	 * With a bus, a uid this instance does not hold is relayed to the one that
	 * does, which checks ownership before applying it; the answer is then
	 * `'ok'` once the bus has the message, as Transmit's — `'forbidden'` when
	 * the requester's user id cannot be keyed, since no holder could match it.
	 */
	async unsubscribe(
		uid: unknown,
		channel: unknown,
		ctx: RelayContext,
	): Promise<"ok" | "forbidden"> {
		// Same untrusted body as `subscribe`. Nothing here would throw on a
		// non-string, but a `Set.delete` that silently misses is how a client
		// believes it has stopped listening while the frames keep arriving.
		if (!isNonEmptyString(uid) || !isNonEmptyString(channel)) return "ok";
		const client = this.#clients.get(uid);
		if (!client) {
			// A malformed channel cannot be held by anyone: nothing to relay.
			if (
				this.#transport !== undefined &&
				channel.length <= 256 &&
				channelNameProblem(channel) === null
			) {
				const relayed = await this.#relaySubscription(
					"unsubscribe",
					uid,
					channel,
					ctx,
				);
				if (!relayed.ok && relayed.code === "E_RELAY_NOT_OWNER") {
					return "forbidden";
				}
			}
			return "ok";
		}
		// Same ownership check as subscribe — without it, any party who
		// knows a uid can silently terminate that client's channel
		// subscriptions, denying service.
		const ownership = this.#assertOwnership(client, ctx);
		if (ownership !== null) return "forbidden";
		if (!client.channels.delete(channel)) return "ok";
		this.#indexRemove(channel, uid);
		this.#emit("unsubscribe", { uid, channel, context: ctx });
		return "ok";
	}

	// ─── Stats ────────────────────────────────────────────────

	/**
	 * The SSE clients connected to THIS instance. With a bus, the others hold
	 * their own and are not counted — as Transmit's own counts.
	 */
	clientCount(): number {
		return this.#clients.size;
	}

	/** The subscribers of `channel` on THIS instance; see {@link clientCount}. */
	channelSubscribers(channel: string): number {
		return this.#channelIndex.get(channel)?.size ?? 0;
	}

	/**
	 * List the uids subscribed to `channel` on THIS instance — Transmit's
	 * `getSubscribersFor`, which is per instance too. Returns a fresh array
	 * snapshot.
	 */
	getSubscribersFor(channel: string): string[] {
		const set = this.#channelIndex.get(channel);
		return set ? Array.from(set) : [];
	}

	/**
	 * Resolves once this instance is listening to the bus, rejects if it never
	 * managed to.
	 *
	 * Await it where a failure can still change the outcome — the provider's
	 * `ready()`. An instance that cannot subscribe is not a degraded instance,
	 * it is one that will never see another's broadcasts.
	 */
	async whenTransportReady(): Promise<void> {
		// Answering "ready" before anything started is the one answer that must
		// not be given: it is what a provider awaits to decide whether the
		// instance may serve, and a relay with a bus it never joined is exactly
		// the split-brain this exists to catch.
		if (
			this.#transport !== undefined &&
			!this.#transportStarted &&
			!this.#transportAttempted
		) {
			throw new E_RELAY_TRANSPORT_NOT_STARTED();
		}
		await this.#transportReady;
	}

	/** @internal Whether the bus has been started — for the provider's guard. */
	hasStartedTransport(): boolean {
		return this.#transportStarted;
	}

	// ─── Shutdown ─────────────────────────────────────────────

	/**
	 * Stop: clear the keep-alive, end every open stream — the relay's and the
	 * mounted hubs' — and refuse new ones until the next `startTransport()`,
	 * then unsubscribe from and disconnect the bus. Transmit's `shutdown` in
	 * that order: clear the interval, `closeAllStreams()`, disconnect the bus.
	 * Call from the provider's graceful-shutdown hook. Idempotent — both bus
	 * methods are optional on the duck-typed transport.
	 */
	async shutdown(): Promise<void> {
		// Cleared first, and unconditionally: upstream clears its ping interval
		// before touching the bus, and a relay with no transport still has a
		// timer to stop. This also puts the transport back in a startable state,
		// so an application that stops and starts again in one process — a hot
		// reload, a test — actually re-subscribes instead of silently sitting
		// off the bus.
		// A start still in flight is NOT awaited here: `#stopTransport` moves the
		// generation on, which is how that attempt learns to take its own
		// subscription back down when it lands. Waiting for it instead would
		// make a graceful shutdown hang on exactly the unreachable bus that
		// makes shutting down urgent.
		//
		// The live handler is read BEFORE that, because `#stopTransport` is
		// what makes the relay restartable and a restart replaces it.
		const handler = this.#transportHandler;
		this.#stopTransport();
		// The streams end whether or not there is a bus. Left open, a client
		// kept a connection to an instance that had stopped serving it, and
		// one arriving afterwards was still accepted.
		this.#closed = true;
		for (const uid of [...this.#clients.keys()]) this.#dropClient(uid);
		// Started now, awaited last: the bus teardown below has to be in place
		// before this call first yields, so a start that lands meanwhile finds
		// it and waits for it.
		const closingHubs = Promise.all(
			[...this.#hubTransports].map((hub) => hub.close().catch(() => {})),
		);
		const transport = this.#transport;
		if (!transport) {
			await closingHubs;
			return;
		}
		const generation = this.#transportGeneration;

		const teardown = (async (): Promise<void> => {
			try {
				// ONLY the handler this relay has live, and only when it has one. A
				// start still in flight owns its handler and takes it back down
				// itself, by name — so there is nothing here to remove, and
				// asking for "every handler on this channel" would silence
				// another Relay sharing the same bus, which is the shape a test
				// harness and a multi-tenant host both take.
				if (handler !== undefined) {
					const channel = this.#transportChannel;
					try {
						await transport.unsubscribe?.(channel, handler);
					} catch (error) {
						// Recorded as an obligation a later start must clear.
						// Without it the relay came back up beside a listener
						// it had failed to remove.
						this.#unreleased = async () => {
							await transport.unsubscribe?.(channel, handler);
						};
						throw error;
					}
					// Forgotten only once the bus has accepted it. Cleared
					// first, a refusal left a live handler nothing could name
					// again — and the next shutdown, seeing none, removed
					// nothing at all.
					this.#transportHandler = undefined;
				}
			} finally {
				// Disconnected WHATEVER unsubscribe did. Left in the happy path,
				// a rejecting unsubscribe skipped it and leaked the connection
				// this relay owns.
				//
				// Unless something started again in the meantime: closing the
				// connection under a newer generation is the same mistake in the
				// other direction.
				if (this.#transportGeneration === generation) {
					await transport.disconnect?.();
				}
			}
		})();
		this.#teardown = teardown;
		try {
			await teardown;
		} finally {
			await closingHubs;
		}
		// KEPT on failure, deliberately: a start has to see that the bus was
		// not released. A later shutdown installs its own, which is how the
		// state clears once the connection recovers.
		if (this.#teardown === teardown) this.#teardown = undefined;
	}

	// ─── Internals ────────────────────────────────────────────

	/**
	 * Verify that the current request is allowed to manipulate `client`'s
	 * subscriptions. Returns `null` when allowed, or a `SubscribeResult`
	 * rejection (subscribe uses it directly; unsubscribe maps non-null to
	 * `'forbidden'`). The request must carry the identity the stream was
	 * opened with — the same user AND the same established session — in both
	 * directions:
	 *
	 *   - a stream opened as user X, or in session S, takes requests from X,
	 *     in S, only;
	 *   - a stream opened anonymously, or with no session, takes requests
	 *     carrying neither. Its server-issued uid is its credential, and a
	 *     request with credentials naming it would have the authorizer
	 *     approve, with THOSE credentials, frames that land on a stream someone
	 *     else may hold — the request a forged `connected` frame or a
	 *     cross-site POST makes. A client that logs in, or is handed a session
	 *     cookie, reconnects to get a stream bound to it.
	 *
	 * Transmit has no such check — its uid is chosen by the client — so this
	 * is relay's own hardening, and it has to hold in both directions to hold
	 * at all.
	 */
	#assertOwnership(
		client: { auth?: RelayAuth; session?: string },
		ctx: RelayContext,
	): SubscribeResult | null {
		const owner = userIdOf(client.auth);
		if (
			owner === null ||
			owner !== userIdOf(ctx.auth) ||
			client.session !== sessionOf(ctx)
		) {
			return { ok: false, status: 403, code: "E_RELAY_NOT_OWNER" };
		}
		return null;
	}

	/**
	 * Run the channel's authorizer with the request's context. `null` when the
	 * request may subscribe, the refusal otherwise.
	 */
	async #authorizeChannel(
		channel: string,
		ctx: RelayContext,
	): Promise<SubscribeFailure | null> {
		const match = this.#findAuthorizer(channel);
		if (match) {
			let allowed: boolean;
			try {
				allowed = await match.authorize(ctx, match.params);
			} catch {
				return { ok: false, status: 403, code: "E_RELAY_CHANNEL_FORBIDDEN" };
			}
			if (!allowed) {
				return { ok: false, status: 403, code: "E_RELAY_CHANNEL_FORBIDDEN" };
			}
		} else if (!this.#config.allowUnauthorizedChannels) {
			return { ok: false, status: 403, code: "E_RELAY_CHANNEL_NO_AUTHORIZER" };
		}
		return null;
	}

	/**
	 * Hand a subscription change to the instance holding `uid`, and wait until
	 * the bus has it — so a client that waits for the response before its next
	 * request gets its changes applied in order, whichever instance each lands
	 * on (Transmit's `#relaySubscription`).
	 *
	 * Answers `ok` without knowing whether any instance holds the stream, as
	 * upstream does: the holder's refusals (not the owner, channel cap) are
	 * applied there and not reported back.
	 */
	async #relaySubscription(
		type: "subscribe" | "unsubscribe",
		uid: string,
		channel: string,
		ctx: RelayContext,
	): Promise<SubscribeResult> {
		const transport = this.#transport;
		if (transport === undefined) {
			return { ok: false, status: 400, code: "E_RELAY_NOT_CONNECTED" };
		}
		const user = userIdOf(ctx.auth);
		// No holder could match it: refused here rather than acknowledged and
		// then dropped there. The answer the holder's own check gives.
		if (user === null) {
			return { ok: false, status: 403, code: "E_RELAY_NOT_OWNER" };
		}
		const session = sessionOf(ctx);
		const message: RelaySubscriptionMessage = {
			type,
			uid,
			channel,
			...(user === undefined ? {} : { user }),
			...(session === undefined ? {} : { session }),
			origin: this.#instanceId,
		};
		try {
			await transport.publish(this.#transportChannel, message);
		} catch (error) {
			this.#warn(`relaying a ${type} on '${channel}' to the bus failed`, error);
			return { ok: false, status: 503, code: "E_RELAY_BUS_UNAVAILABLE" };
		}
		return { ok: true };
	}

	/**
	 * Apply a subscription change another instance authorized, if this instance
	 * holds the stream.
	 *
	 * NAMED DEVIATION (safety): Transmit applies it with no further check. The
	 * holder is the only instance that knows who opened the stream, so it runs
	 * the ownership check here — against the requester's identity the receiving
	 * instance put in the message — and the per-client channel cap, which only
	 * it can count. A refused change is dropped silently: the requester's
	 * response is already gone, and a log line per refusal would let anyone
	 * who learns a uid write to this instance's stderr at will.
	 *
	 * The `subscribe` / `unsubscribe` events fire HERE, once applied, with the
	 * stream's own (connect) context — not on the receiving instance as
	 * upstream does, because a refusal on the holder would otherwise have been
	 * reported as a subscription.
	 */
	#applyRelayedSubscription(message: RelaySubscriptionMessage): void {
		const client = this.#clients.get(message.uid);
		if (client === undefined) return;
		const owner = userIdOf(client.auth);
		if (
			owner === null ||
			owner !== message.user ||
			client.session !== message.session
		) {
			return;
		}
		const { uid, channel } = message;
		if (message.type === "unsubscribe") {
			if (!client.channels.delete(channel)) return;
			this.#indexRemove(channel, uid);
			this.#emit("unsubscribe", { uid, channel, context: client.context });
			return;
		}
		if (client.channels.has(channel)) return;
		if (client.channels.size >= this.#config.maxChannelsPerClient) return;
		client.channels.add(channel);
		this.#indexAdd(channel, uid);
		this.#emit("subscribe", { uid, channel, context: client.context });
	}

	#dropClient(uid: string): void {
		const client = this.#clients.get(uid);
		if (!client) return;
		for (const channel of client.channels) {
			this.#indexRemove(channel, uid);
		}
		this.#clients.delete(uid);
		if (client.owner !== undefined) {
			const left = (this.#perOwner.get(client.owner) ?? 1) - 1;
			if (left > 0) this.#perOwner.set(client.owner, left);
			else this.#perOwner.delete(client.owner);
		}
		// Close the underlying stream: once it is out of #clients, broadcast()'s
		// dead-writer sweep can never reach it, and a failed writer would stay
		// open. Already-closed streams (the onClose path) no-op via isOpen().
		if (client.sse.isOpen()) {
			void client.sse.end().catch(() => {});
		}
		this.#emit("disconnect", { uid, context: client.context });
	}

	#indexAdd(channel: string, uid: string): void {
		let set = this.#channelIndex.get(channel);
		if (!set) {
			set = new Set();
			this.#channelIndex.set(channel, set);
		}
		set.add(uid);
	}

	#indexRemove(channel: string, uid: string): void {
		const set = this.#channelIndex.get(channel);
		if (!set) return;
		set.delete(uid);
		if (set.size === 0) this.#channelIndex.delete(channel);
	}

	/**
	 * The authorizer covering `channel`, together with the params ITS pattern
	 * yields — resolved in one walk, the way Transmit's
	 * `getSecuredChannelDefinition` hands back the matched definition and its
	 * params together.
	 *
	 * Two walks were two answers. Finding the callback preferred an exact
	 * registration over a pattern, while the params were taken from the first
	 * pattern that happened to match: with `users/:id` and `users/me` both
	 * registered, `users/me` ran the exact callback and handed it `{id: 'me'}`
	 * — params from a pattern it was not written for.
	 */
	#findAuthorizer(channel: string):
		| {
				authorize: ChannelAuthorizer<Record<string, string>>;
				params: Record<string, string>;
		  }
		| undefined {
		// An exact registration wins over a pattern — but only a STATIC one: a
		// channel literally spelled `users/:id` goes to the pattern with its
		// params, not to its authorizer with none.
		const exact = this.#authorizers.get(channel);
		if (exact?.isStatic === true) {
			return { authorize: exact.authorize, params: {} };
		}
		for (const { authorize, segments } of this.#authorizers.values()) {
			const params = matchChannel(segments, channel);
			if (params) return { authorize, params };
		}
		return undefined;
	}

	/** Add `from`'s listeners for `event` to this instance's. */
	#adoptListeners<E extends LifecycleEventName>(
		event: E,
		from: ListenerTable,
	): void {
		const into = this.#listeners[event];
		for (const listener of from[event]) into.add(listener);
	}

	#emit<E extends LifecycleEventName>(
		event: E,
		evt: RelayLifecycleEvents[E],
	): void {
		const listeners = this.#listeners[event];
		for (const cb of listeners) {
			try {
				const result: unknown = cb(evt);
				// An async listener's failure is a rejection, not a throw: left
				// unhandled, one observer could end the process.
				if (result instanceof Promise) {
					result.catch((error: unknown) => {
						this.#warn(`a '${event}' listener failed`, error);
					});
				}
			} catch (error) {
				// Listener errors are isolated.
				this.#warn(`a '${event}' listener failed`, error);
			}
		}
	}
}

export interface SubscribeSuccess {
	ok: true;
}
export interface SubscribeFailure {
	ok: false;
	status: number;
	code: string;
}
export type SubscribeResult = SubscribeSuccess | SubscribeFailure;

/**
 * Read the `transport` key in either form it accepts.
 *
 * `{ driver, channel? }` is upstream's, and the channel it carries belongs to
 * the transport it sits beside — so it wins over a `transportChannel` written
 * next to it, which is the older flat spelling of the same thing.
 */
function resolveTransport(
	value: RelayTransportSource | RelayTransportConfig | null | undefined,
): { transport?: RelayTransport; channel?: string } {
	if (value === null || value === undefined) return {};
	if (isTransportConfig(value)) {
		return { transport: build(value.driver), channel: value.channel };
	}
	return { transport: build(value) };
}

/** The block form, told apart by the one key only it has. */
function isTransportConfig(
	value: RelayTransportSource | RelayTransportConfig,
): value is RelayTransportConfig {
	return typeof value === "object" && "driver" in value;
}

/** A transport, or the call that answers one. */
function build(source: RelayTransportSource): RelayTransport {
	return typeof source === "function" ? source() : source;
}

const DURATION_UNITS_MS: Record<string, number> = {
	ms: 1,
	millisecond: 1,
	milliseconds: 1,
	s: 1000,
	sec: 1000,
	secs: 1000,
	second: 1000,
	seconds: 1000,
	m: 60_000,
	min: 60_000,
	mins: 60_000,
	minute: 60_000,
	minutes: 60_000,
	h: 3_600_000,
	hr: 3_600_000,
	hour: 3_600_000,
	hours: 3_600_000,
};

/**
 * A ping interval in milliseconds. A number is milliseconds; a string is a
 * duration (`'30s'`), or milliseconds when it has no unit — what Transmit
 * accepts. Anything else is refused at construction rather than silently
 * turning the keep-alive off.
 */
function toMilliseconds(
	value: number | string | false | undefined,
): number | false | undefined {
	if (typeof value !== "string") return value;
	const match = /^\s*(\d+(?:\.\d+)?)\s*([a-z]*)\s*$/i.exec(value);
	const factor = DURATION_UNITS_MS[(match?.[2] ?? "").toLowerCase() || "ms"];
	if (match === null || factor === undefined) {
		throw new E_RELAY_INVALID_PING_INTERVAL([value]);
	}
	return Number(match[1]) * factor;
}

/**
 * A payload as the JSON text the client parses.
 *
 * Always encoded here, strings included. The stream writes a string as it is,
 * and the event-stream parser ends a line at a lone CR as well as at LF: a
 * string payload carrying `\r\r` ended its own event and forged the next one,
 * `connected` included. Encoded, a string becomes a JSON string literal in
 * which every line terminator is escaped, and the client can tell `'{"a":1}'`
 * from `{ a: 1 }`. Transmit encodes for the same reason (`dataToString`).
 *
 * Throws on what JSON cannot carry (a cycle, a BigInt).
 */
function encodePayload(payload: unknown): string {
	// `undefined`, a function or a symbol encode to nothing at all; the client
	// would receive an empty data line it cannot parse.
	return JSON.stringify(payload) ?? "null";
}

/**
 * The user an auth slice identifies, as the hubs key it (`userIdKey`): a
 * number or a bigint id as its decimal text, so the id compares equal on every
 * request and travels in a bus envelope as the string the holder checks.
 * `undefined` for an anonymous slice; `null` for an authenticated one whose id
 * cannot be keyed, which owns nothing and matches nothing.
 *
 * The raw id used to be compared and relayed as it came: a numeric id went
 * into the envelope as a number the holder's shape check drops (the subscribe
 * was acknowledged and lost), and a bigint one could not be serialised at all.
 */
function userIdOf(auth: RelayAuth | undefined): string | undefined | null {
	if (auth?.isAuthenticated !== true) return undefined;
	return userIdKey(auth.user?.id) ?? null;
}

/**
 * The session a request came in with, or `undefined`. A fresh session is a new
 * random id on every request until a cookie pins it: it identifies nobody.
 */
function sessionOf(ctx: RelayContext): string | undefined {
	const session = ctx.session;
	return session !== undefined && session.fresh === false
		? session.sessionId
		: undefined;
}

/**
 * What a connection counts against for the per-owner cap: the user when the
 * request is authenticated, the client address otherwise, nothing when the
 * host gives neither.
 */
function ownerOf(ctx: RelayContext): string | undefined {
	const user = userIdOf(ctx.auth);
	if (typeof user === "string") return `user:${user}`;
	const ip = ctx.request?.ip?.();
	return typeof ip === "string" && ip !== "" ? `ip:${ip}` : undefined;
}

/** A uid or a channel, as it has to arrive to be usable at all. */
function isNonEmptyString(value: unknown): value is string {
	return typeof value === "string" && value.length > 0;
}

/**
 * Type guard for a cross-instance broadcast envelope arriving over the
 * bus. The transport carries `unknown`, so validate the shape before
 * re-delivering — a malformed / foreign message is dropped, not trusted.
 */
function isRelayTransportMessage(
	value: unknown,
): value is RelayTransportMessage {
	if (typeof value !== "object" || value === null) return false;
	if (!("type" in value) || !("channel" in value) || !("payload" in value)) {
		return false;
	}
	if (value.type !== "broadcast" || typeof value.channel !== "string") {
		return false;
	}
	// A malformed exclusion is not "exclude nobody": that would deliver to the
	// very client the sender meant to skip.
	if (!("exceptUids" in value) || value.exceptUids === undefined) return true;
	const except = value.exceptUids;
	return (
		typeof except === "string" ||
		(Array.isArray(except) &&
			except.every((uid: unknown) => typeof uid === "string"))
	);
}

/**
 * Type guard for a relayed hub send. The bus is shared, so the shape is
 * checked before anything reaches a hub: a target that names nobody, or an
 * event that is not a name, is dropped.
 */
function isRelayHubMessage(value: unknown): value is RelayHubMessage {
	if (typeof value !== "object" || value === null) return false;
	if (
		!("type" in value) ||
		value.type !== "hub" ||
		!("hub" in value) ||
		!isNonEmptyString(value.hub) ||
		!("event" in value) ||
		!isNonEmptyString(value.event) ||
		!("data" in value) ||
		!("target" in value)
	) {
		return false;
	}
	const target = value.target;
	if (typeof target !== "object" || target === null || !("kind" in target)) {
		return false;
	}
	const targetOk =
		target.kind === "all" ||
		(target.kind === "group" &&
			"group" in target &&
			isNonEmptyString(target.group));
	if (!targetOk) return false;
	return (
		!("origin" in value) ||
		value.origin === undefined ||
		typeof value.origin === "string"
	);
}

/**
 * Type guard for a relayed subscription change. Validated like the subscribe
 * route validates its body: the bus is shared, and what reaches the channel
 * index must be what a direct subscribe would have accepted.
 */
function isRelaySubscriptionMessage(
	value: unknown,
): value is RelaySubscriptionMessage {
	if (typeof value !== "object" || value === null) return false;
	if (!("type" in value) || !("uid" in value) || !("channel" in value)) {
		return false;
	}
	if (value.type !== "subscribe" && value.type !== "unsubscribe") return false;
	if (!isNonEmptyString(value.uid) || !isNonEmptyString(value.channel)) {
		return false;
	}
	if (
		value.channel.length > 256 ||
		channelNameProblem(value.channel) !== null
	) {
		return false;
	}
	const optionalString = (key: "user" | "session" | "origin"): boolean =>
		!(key in value) ||
		Reflect.get(value, key) === undefined ||
		typeof Reflect.get(value, key) === "string";
	return (
		optionalString("user") &&
		optionalString("session") &&
		optionalString("origin")
	);
}

/** One segment of a channel pattern, in Transmit's (matchit's) grammar. */
type PatternSegment =
	| { kind: "static"; value: string }
	| { kind: "param"; name: string; suffix: string; optional: boolean }
	| { kind: "wildcard" };

/** A registered authorizer and the pattern it was registered under, parsed once. */
interface RegisteredAuthorizer {
	authorize(
		ctx: RelayContext,
		params: Record<string, string>,
	): Promise<boolean> | boolean;
	segments: readonly PatternSegment[];
	/** No param and no wildcard: matched by equality, ahead of every pattern. */
	isStatic: boolean;
}

/** Split on `/`, past one leading and one trailing slash, as matchit does. */
function splitChannel(value: string): string[] {
	let trimmed = value.startsWith("/") ? value.slice(1) : value;
	if (trimmed.endsWith("/")) trimmed = trimmed.slice(0, -1);
	return trimmed.split("/");
}

/**
 * Parse a channel pattern: static segments, `:name`, `:name.suffix`,
 * `:name?` (optional, trailing only) and a trailing `*` — matchit's grammar,
 * which Transmit matches secured channels with.
 *
 * A pattern that could never match as written throws here, at `authorize()`,
 * rather than being stored and silently never matching.
 */
function parseChannelPattern(pattern: string): PatternSegment[] {
	const fail = (why: string): never => {
		throw new E_RELAY_INVALID_CHANNEL_PATTERN([pattern, why]);
	};
	if (splitChannel(pattern).join("") === "") fail("it is empty");
	const problem = channelNameProblem(pattern);
	if (problem !== null) fail(problem);
	const segments: PatternSegment[] = [];
	const names = new Set<string>();
	for (const raw of splitChannel(pattern)) {
		const last = segments.at(-1);
		if (last?.kind === "wildcard")
			fail("the wildcard `*` must be the last segment");
		const optionalBefore = last?.kind === "param" && last.optional;
		if (raw.startsWith("*")) {
			if (raw !== "*") fail("a wildcard segment is `*` alone");
			if (optionalBefore)
				fail("an optional param must be followed only by optional params");
			segments.push({ kind: "wildcard" });
			continue;
		}
		if (!raw.startsWith(":")) {
			if (optionalBefore)
				fail("an optional param must be followed only by optional params");
			segments.push({ kind: "static", value: raw });
			continue;
		}
		const match = /^:([A-Za-z0-9_$-]+)(\.[^?]+)?(\?)?$/.exec(raw);
		const name = match?.[1];
		if (match === null || name === undefined) {
			return fail(
				`'${raw}' is not a param (\`:name\`, \`:name?\` or \`:name.suffix\`)`,
			);
		}
		const optional = match[3] === "?";
		const suffix = match[2] ?? "";
		if (optional && suffix !== "")
			fail(`'${raw}' cannot be both optional and suffixed`);
		if (optionalBefore && !optional) {
			fail("an optional param must be followed only by optional params");
		}
		if (names.has(name)) fail(`the param '${name}' appears twice`);
		names.add(name);
		segments.push({ kind: "param", name, suffix, optional });
	}
	return segments;
}

/**
 * The params `segments` yields for `channel`, or `undefined` when the pattern
 * does not cover it. A trailing `*` hands over everything it matched as `'*'`.
 */
function matchChannel(
	segments: readonly PatternSegment[],
	channel: string,
): Record<string, string> | undefined {
	const parts = splitChannel(channel);
	const wildcard = segments.at(-1)?.kind === "wildcard";
	const required = segments.filter(
		(segment) => !(segment.kind === "param" && segment.optional),
	).length;
	if (wildcard ? parts.length < segments.length : parts.length < required) {
		return undefined;
	}
	if (!wildcard && parts.length > segments.length) return undefined;
	const params: Record<string, string> = {};
	for (const [i, segment] of segments.entries()) {
		const part = parts[i];
		if (segment.kind === "wildcard") {
			params["*"] = parts.slice(i).join("/");
			break;
		}
		// Only an optional param can run out of channel; the length checks
		// above stop at the first required segment.
		if (part === undefined) break;
		if (segment.kind === "static") {
			if (part !== segment.value) return undefined;
			continue;
		}
		if (!part.endsWith(segment.suffix)) return undefined;
		params[segment.name] = part.slice(0, part.length - segment.suffix.length);
	}
	return params;
}
