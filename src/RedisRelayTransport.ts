/**
 * Redis-backed cross-instance bus — the missing half of `RelayTransport`.
 *
 * Relay declares the contract and re-delivers whatever arrives on it, but
 * shipped no implementation: an application running more than one instance
 * had to write its own publisher/subscriber, and until it did, a broadcast
 * reached only the SSE clients attached to the instance that made it. Which
 * looks like it works, right up to the second replica.
 *
 * No import of a Redis package. The client is taken structurally — publish,
 * subscribe, unsubscribe — so this works against a `@c9up/quasar` connection
 * without relay depending on quasar, which is an optional peer.
 */

import { E_RELAY_SUBSCRIBE_FAILED } from "./errors.js";
import type { RelayTransport } from "./Relay.js";
import { hasEnded } from "./vendor/quasarConnection.js";

/** The pub/sub commands this issues. Any client answering them will do. */
export interface RelayPubSubClient {
	publish(channel: string, message: string): unknown;
	subscribe(
		channel: string,
		handler: (message: string, channel: string) => void,
		/**
		 * How a failure is reported. Some clients — `@c9up/quasar` among them —
		 * REPORT a failed subscribe through a callback and resolve normally, so
		 * awaiting the call proves nothing: without this the transport believed
		 * it was subscribed and the instance silently missed every message
		 * published elsewhere.
		 */
		options?: {
			onSubscription?: (count: number) => void;
			onError?: (error: unknown) => void;
		},
	): unknown;
	/**
	 * Stop listening. The HANDLER is what must be passed: a client shared with
	 * the rest of the application drops every listener on the channel when it
	 * is not told which one to remove, so relay shutting down would silence
	 * whatever else was listening on the same channel.
	 */
	unsubscribe(
		channel: string,
		handler?: (message: string, channel: string) => void,
	): unknown;
	/** Closes the sockets, when the client has a way to. */
	quit?(): unknown;
}

/**
 * How the transport gets its client: the client itself, or something that
 * answers with one.
 *
 * The resolver form is what a config file needs. `config/relay.ts` is read
 * before the application boots, so the connection does not exist yet and
 * cannot be awaited there — a function defers the lookup to the first
 * broadcast.
 */
export type RelayPubSubResolver =
	| RelayPubSubClient
	| (() => RelayPubSubClient | Promise<RelayPubSubClient>);

/**
 * How often a transport with listeners checks that its client is still alive.
 * One property read per tick; a client that ended is replaced within this.
 */
const HEAL_INTERVAL_MS = 1000;

export class RedisRelayTransport implements RelayTransport {
	readonly #source: RelayPubSubResolver;
	/**
	 * Per channel, the wrapper registered with the client for each of relay's
	 * handlers.
	 *
	 * Kept so `unsubscribe` can name one. Without it the only available call
	 * was "drop everything on this channel", which is not relay's to do on a
	 * client it shares — and a single wrapper per channel was not enough
	 * either: the client STACKS subscriptions (`@c9up/quasar` keeps a `Set`),
	 * so a second subscribe replaced the map entry while both wrappers stayed
	 * registered. The first became untrackable and every message arrived twice.
	 */
	readonly #handlers = new Map<
		string,
		Map<
			(message: unknown) => void,
			Array<(message: string, channel: string) => void>
		>
	>();
	/**
	 * Whether closing the sockets is relay's business.
	 *
	 * `false` for a connection relay merely looked up — a named `@c9up/quasar`
	 * connection belongs to the application, and `quit()` on it closes BOTH its
	 * sockets, taking the cache, the sessions and the queues down with relay.
	 */
	readonly #ownsConnection: boolean;
	#resolved: Promise<RelayPubSubClient> | undefined;
	/** What {@link #resolved} settled to, so its state can be read. */
	#settled: RelayPubSubClient | undefined;
	/**
	 * The subscriptions to carry over from a client that ended, taken when the
	 * end was noticed, until a new client has them all.
	 */
	#moving:
		| {
				from: RelayPubSubClient;
				wrappers: Array<[string, (message: string, channel: string) => void]>;
		  }
		| undefined;
	/**
	 * Owned clients a shutdown could not close, with the listeners they still
	 * hold. Kept apart from {@link #resolved}, which holds one client at a
	 * time: a subscribe made during the shutdown opens a fresh one, and the
	 * old one must stay reachable for the next shutdown without its listeners
	 * ever moving onto the new one.
	 */
	readonly #unclosed: Array<{
		client: RelayPubSubClient;
		wrappers: Array<[string, (message: string, channel: string) => void]>;
	}> = [];
	/** The check that moves the listeners off a client that ended. */
	#watch: ReturnType<typeof setInterval> | undefined;

	/**
	 * @param ownsConnection Whether closing the sockets is relay's business.
	 *   Defaults to `false`: a client relay was handed belongs to whoever
	 *   handed it over, and closing someone else's connection is the worse
	 *   mistake of the two.
	 */
	constructor(client: RelayPubSubResolver, ownsConnection = false) {
		this.#source = client;
		this.#ownsConnection = ownsConnection;
	}

	/**
	 * The client, resolved once — but a FAILED resolution is not kept.
	 *
	 * Caching the rejected promise meant one blip at start-up was permanent:
	 * every later publish and subscribe rejected instantly, with the original
	 * error, long after Redis came back. The in-flight promise is still shared,
	 * so concurrent callers do not each open a connection; only the failure is
	 * forgotten, so the next call gets to try again.
	 *
	 * A client that has ended for good is not kept either. Quasar retires a
	 * connection whose retry strategy gave up and hands out a fresh one; kept,
	 * the dead one failed every broadcast, and the bus subscription — which
	 * lived on its subscriber socket, whose handlers quasar drops on `end` — was
	 * never made again, so the instance stopped hearing the others for good,
	 * silently. The next call resolves again and subscribes every recorded
	 * wrapper on the new client, and {@link #heal} makes that call on its own
	 * for an instance that only listens. NAMED DEVIATION, better than
	 * upstream, whose bus keeps the client it was built with. A client handed
	 * in directly is kept whatever its state.
	 */
	#client(): Promise<RelayPubSubClient> {
		if (this.#hasEnded()) {
			const from = this.#settled;
			if (from !== undefined) {
				this.#moving ??= { from, wrappers: this.#recorded() };
			}
			this.#settled = undefined;
			this.#resolved = undefined;
		}
		if (!this.#resolved) {
			const attempt = Promise.resolve(
				typeof this.#source === "function" ? this.#source() : this.#source,
			)
				.then(async (client) => {
					// A move that fails rejects this attempt, which is then
					// forgotten below; `#moving` stays, so the next call retries it.
					const moving = this.#moving;
					if (moving !== undefined && moving.from !== client) {
						await this.#move(moving.from, client, moving.wrappers);
					}
					if (this.#resolved === attempt) {
						this.#moving = undefined;
						this.#settled = client;
					}
					return client;
				})
				.catch((err: unknown) => {
					// Forget it only while it is still the current attempt, so a
					// retry already under way is not cleared out from under itself.
					if (this.#resolved === attempt) this.#resolved = undefined;
					throw err;
				});
			this.#resolved = attempt;
		}
		return this.#resolved;
	}

	/**
	 * Start checking, while listeners are recorded, that the client they live
	 * on has not ended. Only for a resolver: a client handed in directly is
	 * kept whatever its state.
	 *
	 * Healing used to happen only inside `publish` and `subscribe`. An
	 * instance that only receives (a worker, a node whose users never post)
	 * never made either call after a Redis outage longer than the client's
	 * retry budget, so it stayed off the bus channel for good, with no error.
	 * Upstream's bus relies on the client reconnecting forever instead.
	 */
	#startWatching(): void {
		if (typeof this.#source !== "function" || this.#watch !== undefined) {
			return;
		}
		this.#watch = setInterval(() => this.#heal(), HEAL_INTERVAL_MS);
		// A check must never be what keeps the process alive.
		this.#watch.unref();
	}

	#stopWatching(): void {
		clearInterval(this.#watch);
		this.#watch = undefined;
	}

	/**
	 * Move the listeners to a new client when theirs ended, or retry a move
	 * that failed (Redis still down). A failure is left for the next tick: an
	 * attempt lasts as long as the new client's own retries, which is the
	 * backoff. Nothing to do while an attempt is in flight.
	 */
	#heal(): void {
		if (this.#handlers.size === 0) {
			this.#stopWatching();
			return;
		}
		const stranded = this.#moving !== undefined && this.#resolved === undefined;
		if (!this.#hasEnded() && !stranded) return;
		this.#client().catch(() => {
			// Retried on the next tick; `#moving` keeps what is to be carried.
		});
	}

	/** Whether the client kept so far came from a resolver and has ended. */
	#hasEnded(): boolean {
		return typeof this.#source === "function" && hasEnded(this.#settled);
	}

	/** Every wrapper registered with the client, with its channel. */
	#recorded(): Array<[string, (message: string, channel: string) => void]> {
		return [...this.#handlers].flatMap(([channel, owners]) =>
			[...owners.values()].flatMap((list) =>
				list.map(
					(wrapper): [string, (message: string, channel: string) => void] => [
						channel,
						wrapper,
					],
				),
			),
		);
	}

	/** Whether `wrapper` is still recorded on `channel`. */
	#isRecorded(
		channel: string,
		wrapper: (message: string, channel: string) => void,
	): boolean {
		for (const list of this.#handlers.get(channel)?.values() ?? []) {
			if (list.includes(wrapper)) return true;
		}
		return false;
	}

	/**
	 * Subscribe on the client that replaced an ended one every wrapper that
	 * lived on the old one, and take each off the old one by name.
	 */
	async #move(
		from: RelayPubSubClient,
		to: RelayPubSubClient,
		wrappers: Array<[string, (message: string, channel: string) => void]>,
	): Promise<void> {
		for (const [channel, wrapper] of wrappers) {
			// Unsubscribed meanwhile: nothing to carry over.
			if (!this.#isRecorded(channel, wrapper)) continue;
			await this.#listen(to, channel, wrapper);
			try {
				await from.unsubscribe(channel, wrapper);
			} catch {
				// The ended socket refuses; nothing listens on it any more anyway.
			}
		}
	}

	async publish(channel: string, message: unknown): Promise<void> {
		const client = await this.#client();
		await client.publish(channel, JSON.stringify(message));
	}

	async subscribe(
		channel: string,
		handler: (message: unknown) => void,
	): Promise<void> {
		const client = await this.#client();
		const wrapper = (raw: string): void => {
			// Anything unreadable is dropped rather than thrown: this runs inside
			// the client's own message loop, where a throw takes down the whole
			// subscription and every later broadcast with it. Relay ignores what
			// it does not recognise anyway.
			const parsed = parseMessage(raw);
			if (parsed !== undefined) handler(parsed);
		};
		// Recorded BEFORE the call, because a client that registers the wrapper
		// and then fails still has it — and forgotten again on ANY failure, not
		// just the reported kind. A direct rejection used to leave the wrapper
		// recorded: `unsubscribe` would then ask the client to remove something
		// it may never have registered, and a retry was refused by bookkeeping
		// for a subscription that never happened.
		// APPENDED, not replaced. Subscribing the same callback twice registers
		// two wrappers with the client; keeping one meant the second overwrote
		// the only way to name the first, and an unsubscribe removed one of the
		// two listeners it was asked about.
		const wrappers = this.#handlers.get(channel) ?? new Map();
		wrappers.set(handler, [...(wrappers.get(handler) ?? []), wrapper]);
		this.#handlers.set(channel, wrappers);
		try {
			await this.#listen(client, channel, wrapper);
			this.#startWatching();
		} catch (error) {
			await this.#rollback(client, channel, handler, wrapper);
			// The client's own error goes through as it is; a non-Error it threw is
			// given a code, so a caller can still branch on it.
			throw error instanceof Error
				? error
				: new E_RELAY_SUBSCRIBE_FAILED([String(error)], { cause: error });
		}
	}

	/**
	 * Subscribe `wrapper`, waited on through the callbacks, not the call's
	 * return value: quasar reports a failure rather than rejecting, and newer
	 * versions declare `subscribe` itself `void`. This shape is correct on both.
	 */
	#listen(
		client: RelayPubSubClient,
		channel: string,
		wrapper: (message: string, channel: string) => void,
	): Promise<void> {
		return new Promise<void>((resolve, reject) => {
			let settled = false;
			const succeed = (): void => {
				if (!settled) {
					settled = true;
					resolve();
				}
			};
			const fail = (error: unknown): void => {
				if (!settled) {
					settled = true;
					reject(error);
				}
			};
			// A callback fired during the call itself is held until the call
			// RETURNS, so a client that registers the handler and then throws
			// synchronously counts as the failure it is — announcing success
			// on the way to throwing must not win.
			let synchronous = true;
			let pending: (() => void) | undefined;
			try {
				client.subscribe(channel, wrapper, {
					onSubscription: () => {
						if (synchronous) pending ??= succeed;
						else succeed();
					},
					onError: (error) => {
						if (synchronous) pending = () => fail(error);
						else fail(error);
					},
				});
			} catch (error) {
				synchronous = false;
				fail(error);
				return;
			}
			synchronous = false;
			pending?.();
		});
	}

	/**
	 * Undo a subscribe that failed, because it may have half-succeeded.
	 *
	 * A client is free to register the callback and THEN fail — an ambiguous
	 * network result, or a duck-typed adapter that does its bookkeeping first.
	 * Simply forgetting the wrapper left it live and unnameable: the later
	 * unsubscribe removed nothing, and every broadcast still reached it.
	 *
	 * The record is dropped only once the client has accepted the removal. If
	 * that fails too, keeping it is the only way a shutdown can still name what
	 * may be listening.
	 */
	async #rollback(
		client: RelayPubSubClient,
		channel: string,
		handler: (message: unknown) => void,
		wrapper: (message: string, channel: string) => void,
	): Promise<void> {
		try {
			await client.unsubscribe(channel, wrapper);
			this.#forget(channel, handler, wrapper);
		} catch {
			// Left recorded on purpose — see above.
		}
	}

	/**
	 * Stop listening — one named handler, or every one relay put on `channel`.
	 *
	 * NOTHING to remove means nothing to call. `unsubscribe(channel)` with no
	 * wrapper means "drop every listener on this channel" on a shared client,
	 * so calling it when relay never subscribed — a failed `ready()`, or a
	 * second shutdown — would cut the cache's and the sessions' listeners
	 * instead of relay's. Reaching the client at all would also connect one
	 * just to disconnect it.
	 */
	async unsubscribe(
		channel: string,
		handler?: (message: unknown) => void,
	): Promise<void> {
		const wrappers = this.#handlers.get(channel);
		if (wrappers === undefined) return;

		// Chosen first, DROPPED last. Clearing the bookkeeping before asking the
		// client left a live subscription nothing could name again when the
		// call failed — neither to retry it nor to remove it at shutdown.
		const doomed: Array<
			[(message: unknown) => void, (message: string, channel: string) => void]
		> = [];
		if (handler === undefined) {
			for (const [owner, list] of wrappers) {
				for (const wrapper of list) doomed.push([owner, wrapper]);
			}
		} else {
			for (const wrapper of wrappers.get(handler) ?? []) {
				doomed.push([handler, wrapper]);
			}
		}
		if (doomed.length === 0) return;

		// The client ended for good: its subscriptions died with its socket.
		// Resolving a new one only to unsubscribe from it would open a
		// connection — at shutdown, after quasar has closed its own.
		if (this.#hasEnded()) {
			for (const [owner, wrapper] of doomed) {
				this.#forget(channel, owner, wrapper);
			}
			return;
		}

		const client = await this.#client();
		// Each forgotten only once the client accepted its removal, so one that
		// refused stays nameable. Every one is still attempted: stopping at the
		// first refusal left the others live on the bus.
		const failures: unknown[] = [];
		for (const [owner, wrapper] of doomed) {
			try {
				await client.unsubscribe(channel, wrapper);
				this.#forget(channel, owner, wrapper);
			} catch (error) {
				failures.push(error);
			}
		}
		rethrow(failures, `relay could not unsubscribe from '${channel}'`);
	}

	/** Drop one registration without touching the client. */
	#forget(
		channel: string,
		handler: (message: unknown) => void,
		wrapper?: (message: string, channel: string) => void,
	): void {
		const wrappers = this.#handlers.get(channel);
		if (wrappers === undefined) return;
		if (wrapper === undefined) {
			wrappers.delete(handler);
		} else {
			const rest = (wrappers.get(handler) ?? []).filter((w) => w !== wrapper);
			if (rest.length > 0) wrappers.set(handler, rest);
			else wrappers.delete(handler);
		}
		if (wrappers.size === 0) this.#handlers.delete(channel);
	}

	/**
	 * Close the connection — only one relay OWNS, only when the client has a
	 * way to, and only when one was ever opened so a shutdown does not connect
	 * just to disconnect.
	 *
	 * A borrowed connection is left alone. `quit()` closes both sockets of a
	 * `@c9up/quasar` connection, so relay stopping used to take down the cache,
	 * the sessions and the queues that shared it.
	 */
	async disconnect(): Promise<void> {
		// Every listener THIS transport put on the bus comes off, whoever owns
		// the connection. A borrowed one is not relay's to close — but the
		// listeners are relay's to remove, and leaving them meant a shutdown
		// that released nothing at all on the connection an application shares.
		// A refusal does not stop the rest: the other channels are still
		// released and an owned connection still closed, and the refusals are
		// thrown once all of it was attempted.
		// Before anything else: a listener the client refuses to release stays
		// recorded, and a check left running would open a connection to carry
		// it over after the shutdown.
		this.#stopWatching();
		const failures: unknown[] = [];
		if (this.#resolved) {
			for (const channel of [...this.#handlers.keys()]) {
				try {
					await this.unsubscribe(channel);
				} catch (error) {
					failures.push(error);
				}
			}
		}
		if (this.#ownsConnection) await this.#closeUnclosed(failures);
		if (this.#ownsConnection && this.#resolved) {
			// FORGOTTEN before it is closed. Left cached, the quit client was
			// handed straight back to the next `subscribe`, so an application
			// that stops and starts again in one process, a hot reload or a
			// test, came up on a socket that was already shut and never reached
			// the bus again.
			const pending = this.#resolved;
			// Taken before anything is awaited: every wrapper recorded now lives
			// on the connection being closed, while one a subscribe records
			// during the close lives on a fresh client and must stay. They leave
			// the bookkeeping now, so the current client is never asked about
			// them; a failed close keeps them in `#unclosed` instead.
			const closing = this.#recorded();
			this.#forgetAll(closing);
			this.#retire();
			let client: RelayPubSubClient | undefined;
			try {
				client = await pending;
				if (client.quit !== undefined) await client.quit();
			} catch (error) {
				failures.push(error);
				// The quit failed before anything closed: the client is still
				// relay's and still holds its listeners. It is kept, with them,
				// for the next disconnect — whatever else was resolved since.
				// One that ended took its listeners with it.
				if (client?.quit !== undefined && !hasEnded(client)) {
					this.#unclosed.push({ client, wrappers: closing });
				}
			}
		}
		rethrow(failures, "relay could not release its Redis connection");
	}

	/**
	 * Retry the cleanup of every owned client an earlier shutdown could not
	 * close: take its remaining listeners off by name, then quit it. One that
	 * closes, or turns out to have ended, is forgotten; the others stay.
	 */
	async #closeUnclosed(failures: unknown[]): Promise<void> {
		for (const entry of this.#unclosed.splice(0)) {
			const left: typeof entry.wrappers = [];
			for (const item of entry.wrappers) {
				try {
					await entry.client.unsubscribe(item[0], item[1]);
				} catch (error) {
					failures.push(error);
					left.push(item);
				}
			}
			try {
				await entry.client.quit?.();
			} catch (error) {
				failures.push(error);
				if (!hasEnded(entry.client)) {
					this.#unclosed.push({ client: entry.client, wrappers: left });
				}
			}
		}
	}

	/**
	 * Drop every reference to the owned client a shutdown is closing, in one
	 * synchronous step, before its `quit()` is even called.
	 *
	 * Kept as `#settled`, the closed client looked to the next resolution
	 * exactly like one that had ended on its own, so `#move` carried its
	 * listeners over to the new client: a listener the client had refused to
	 * unsubscribe received every later broadcast next to its replacement. A
	 * subscribe made while the quit was still pending did the same, before any
	 * cleanup after the quit could run. With nothing left pointing at it, the
	 * closed client is never a source to move listeners from.
	 */
	#retire(): void {
		this.#resolved = undefined;
		this.#settled = undefined;
		this.#moving = undefined;
	}

	/** Forget every listed wrapper, on whichever channel it was recorded. */
	#forgetAll(
		wrappers: Array<[string, (message: string, channel: string) => void]>,
	): void {
		for (const [channel, wrapper] of wrappers) {
			this.#forgetWrapper(channel, wrapper);
		}
	}

	/** Drop `wrapper` from `channel`, whichever handler it was made for. */
	#forgetWrapper(
		channel: string,
		wrapper: (message: string, channel: string) => void,
	): void {
		for (const [owner, list] of [...(this.#handlers.get(channel) ?? [])]) {
			if (list.includes(wrapper)) this.#forget(channel, owner, wrapper);
		}
	}
}

/** Throw what a cleanup collected: one failure as it is, several together. */
function rethrow(failures: unknown[], message: string): void {
	if (failures.length === 1) throw failures[0];
	if (failures.length > 1) throw new AggregateError(failures, message);
}

function parseMessage(raw: string): unknown {
	try {
		return JSON.parse(raw);
	} catch {
		return undefined;
	}
}
