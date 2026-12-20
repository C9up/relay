/**
 * The Redis bus: what carries a broadcast from the instance that made it to
 * the SSE clients of every other one.
 */
import { describe, expect, it, vi } from "vitest";
import {
	RedisRelayTransport,
	Relay,
	type RelayPubSubClient,
	type RelaySseStream,
	transports,
} from "../../src/index.js";

/**
 * A frame's data as the browser client reads it. The relay hands a broadcast
 * payload over as JSON text, which the client parses; its own frames
 * (`connected`, the keep-alive) are objects the stream encodes.
 */
function asClientReadsIt(data: unknown): unknown {
	return typeof data === "string" ? JSON.parse(data) : data;
}

/** Minimal SSE double that records every `send(event, data)`. */
function fakeSse(id: string): RelaySseStream & {
	sent: Array<{ event: string; data: unknown }>;
} {
	const sent: Array<{ event: string; data: unknown }> = [];
	return {
		id,
		sent,
		isOpen: () => true,
		async send(event, data) {
			sent.push({ event, data: asClientReadsIt(data) });
			return true;
		},
		onClose() {},
		async end() {},
	};
}

/** A pub/sub client that delivers to its own subscribers, in-process. */
function fakeRedis() {
	const handlers = new Map<
		string,
		Set<(message: string, channel: string) => void>
	>();
	/** Every `unsubscribe` call, so a test can see WHAT was removed. */
	const unsubscribed: Array<
		[string, ((message: string, channel: string) => void) | undefined]
	> = [];
	const client: RelayPubSubClient & {
		quit: () => void;
		quits: number;
		unsubscribed: typeof unsubscribed;
	} = {
		quits: 0,
		unsubscribed,
		publish(channel, message) {
			for (const handler of handlers.get(channel) ?? []) {
				handler(message, channel);
			}
			return handlers.get(channel)?.size ?? 0;
		},
		subscribe(channel, handler, options) {
			const set = handlers.get(channel) ?? new Set();
			set.add(handler);
			handlers.set(channel, set);
			// Real quasar announces the count once the channel is live, and that
			// is the signal the transport waits on — a double that stays silent
			// models a subscription that never completes.
			options?.onSubscription?.(set.size);
		},
		unsubscribe(channel, handler) {
			unsubscribed.push([channel, handler]);
			// Like a real shared client: named, only that listener goes.
			if (handler) {
				const set = handlers.get(channel);
				set?.delete(handler);
				if (set && set.size > 0) return;
			}
			handlers.delete(channel);
		},
		quit() {
			client.quits += 1;
		},
	};
	return { client, handlers };
}

describe("relay > redis transport", () => {
	it("carries a broadcast from one instance to another", async () => {
		const { client } = fakeRedis();
		const config = {
			allowUnauthorizedChannels: true,
			transport: transports.redis({ connection: client }),
		};
		const publisher = new Relay(config);
		const subscriber = new Relay(config);
		// Constructing opens nothing now; the bus starts in `ready()`.
		await publisher.startTransport();
		await subscriber.startTransport();

		// Let both subscriptions settle — they are established asynchronously.
		await Promise.resolve();
		await Promise.resolve();

		const sse = fakeSse("s-a");
		const connected = subscriber.connect(sse, {
			auth: { isAuthenticated: true, user: { id: "u-a" } },
		});
		if (connected.outcome !== "ok") throw new Error("connect failed");
		await subscriber.subscribe(connected.uid, "news", {
			auth: { isAuthenticated: true, user: { id: "u-a" } },
		});
		sse.sent.length = 0;

		await publisher.broadcast("news", { headline: "it works" });
		await Promise.resolve();

		expect(sse.sent).toEqual([
			{ event: "news", data: { headline: "it works" } },
		]);
	});

	it("drops a payload that is not the envelope it publishes", async () => {
		const { client, handlers } = fakeRedis();
		const relay = new Relay({
			allowUnauthorizedChannels: true,
			transport: transports.redis({ connection: client }),
		});
		await Promise.resolve();

		// A stray producer on the bus channel, and a truncated message. Neither
		// may take down the subscription the next real broadcast needs.
		for (const handler of handlers.get("relay::broadcast") ?? []) {
			expect(() =>
				handler("not json at all", "relay::broadcast"),
			).not.toThrow();
			expect(() =>
				handler(JSON.stringify({ hello: "world" }), "relay::broadcast"),
			).not.toThrow();
		}

		expect(relay).toBeInstanceOf(Relay);
	});

	it("closes a connection it OWNS on shutdown, and only if it opened one", async () => {
		const { client } = fakeRedis();
		const unused = new RedisRelayTransport(() => client, true);
		await unused.disconnect();
		expect(client.quits).toBe(0);

		const used = new RedisRelayTransport(() => client, true);
		await used.publish("relay::broadcast", { type: "broadcast" });
		await used.disconnect();
		expect(client.quits).toBe(1);
	});

	it("never closes a connection it only borrowed", async () => {
		// `quit()` on a shared @c9up/quasar connection closes BOTH its sockets,
		// so relay shutting down took the cache, the sessions and the queues
		// down with it. Ownership is opt-in for exactly this reason.
		const { client } = fakeRedis();
		const borrowed = new RedisRelayTransport(() => client);

		await borrowed.publish("relay::broadcast", { type: "broadcast" });
		await borrowed.disconnect();

		expect(client.quits).toBe(0);
	});

	it("removes its own listener, not every listener on the channel", async () => {
		// Unsubscribing without naming a handler means "drop everything on this
		// channel" — on a shared client that silences the application's own
		// subscriptions the moment relay stops.
		const { client } = fakeRedis();
		const transport = new RedisRelayTransport(() => client);

		await transport.subscribe("relay::broadcast", () => {});
		await transport.unsubscribe("relay::broadcast");

		expect(client.unsubscribed).toHaveLength(1);
		const [channel, handler] = client.unsubscribed[0] ?? [];
		expect(channel).toBe("relay::broadcast");
		expect(typeof handler).toBe("function");
	});

	it("resolves the client once, however many broadcasts follow", async () => {
		const { client } = fakeRedis();
		const resolve = vi.fn(() => client);
		const transport = new RedisRelayTransport(resolve);

		await transport.subscribe("relay::broadcast", () => {});
		await transport.publish("relay::broadcast", { type: "broadcast" });
		await transport.publish("relay::broadcast", { type: "broadcast" });

		expect(resolve).toHaveBeenCalledTimes(1);
	});

	it("says what is missing when a connection name has nothing to resolve", async () => {
		// Either quasar is absent, or it is present and nothing registered its
		// provider yet. Both name the thing to fix, and neither publishes into
		// a connection that does not exist.
		const transport = transports.redis({ connection: "main" })();
		await expect(
			transport.publish("relay::broadcast", { type: "broadcast" }),
		).rejects.toThrow(/quasar|redis/i);
		await expect(
			transport.publish("relay::broadcast", { type: "broadcast" }),
		).rejects.toMatchObject({ code: "E_RELAY_QUASAR_MISSING" });
	});
});

describe("relay > a failed resolution is not kept forever", () => {
	const fakeClient = () => ({
		publish: async () => undefined,
		subscribe: async (
			_channel: string,
			_handler: (message: string, channel: string) => void,
			options?: { onSubscription?: (count: number) => void },
		) => options?.onSubscription?.(1),
		unsubscribe: async () => undefined,
	});

	it("tries again after a blip, instead of failing for the life of the process", async () => {
		let attempts = 0;
		const transport = new RedisRelayTransport(() => {
			attempts += 1;
			if (attempts === 1) throw new Error("ECONNREFUSED");
			return fakeClient();
		});

		await expect(transport.publish("c", {})).rejects.toThrow(/ECONNREFUSED/);

		// Caching the rejected promise made one blip at start-up permanent:
		// every later call failed instantly, with the original error, long
		// after Redis came back.
		await expect(transport.publish("c", {})).resolves.toBeUndefined();
		expect(attempts).toBe(2);
	});

	it("still shares one in-flight resolution between concurrent callers", async () => {
		let attempts = 0;
		const transport = new RedisRelayTransport(async () => {
			attempts += 1;
			await new Promise((resolve) => setTimeout(resolve, 10));
			return fakeClient();
		});

		await Promise.all([
			transport.publish("a", {}),
			transport.publish("b", {}),
			transport.subscribe("c", () => {}),
		]);

		// Forgetting only the FAILURE — three concurrent calls must not open
		// three connections.
		expect(attempts).toBe(1);
	});

	it("keeps a successful resolution", async () => {
		let attempts = 0;
		const transport = new RedisRelayTransport(() => {
			attempts += 1;
			return fakeClient();
		});

		await transport.publish("a", {});
		await transport.publish("b", {});

		expect(attempts).toBe(1);
	});
});

describe("relay > unsubscribing what was never subscribed", () => {
	it("does not touch the client when relay has no listener on the channel", async () => {
		// `unsubscribe(channel)` with no handler means "drop everything here" on
		// a shared connection. Called when relay never subscribed — a failed
		// ready(), or a second shutdown — it would cut the cache's and the
		// sessions' listeners instead of relay's.
		const { client } = fakeRedis();
		const transport = new RedisRelayTransport(() => client);

		await transport.unsubscribe("relay::broadcast");

		expect(client.unsubscribed).toHaveLength(0);
	});

	it("is idempotent: the second call removes nothing", async () => {
		const { client } = fakeRedis();
		const transport = new RedisRelayTransport(() => client);
		await transport.subscribe("relay::broadcast", () => {});

		await transport.unsubscribe("relay::broadcast");
		await transport.unsubscribe("relay::broadcast");

		expect(client.unsubscribed).toHaveLength(1);
	});

	it("gives a code to a subscribe failure that is not an Error", async () => {
		const { client } = fakeRedis();
		const failing = {
			...client,
			subscribe(
				_c: string,
				_h: unknown,
				options?: { onError?: (e: unknown) => void },
			) {
				options?.onError?.("no route to the bus");
			},
		};
		const transport = new RedisRelayTransport(() => failing);
		await expect(
			transport.subscribe("relay::broadcast", () => {}),
		).rejects.toMatchObject({
			code: "E_RELAY_SUBSCRIBE_FAILED",
			message: "no route to the bus",
		});
	});

	it("removes nothing MORE after a subscribe that failed", async () => {
		// The failed subscribe takes its own registration back off — it cannot
		// know whether the client kept one. What must not happen is a LATER
		// unsubscribe reaching the client again: on a shared connection that is
		// relay dropping listeners it never owned, and on a cold one it opens a
		// connection just to close it.
		const { client } = fakeRedis();
		const failing = {
			...client,
			subscribe(
				_c: string,
				_h: unknown,
				options?: { onError?: (e: unknown) => void },
			) {
				options?.onError?.(new Error("no route to the bus"));
			},
		};
		const transport = new RedisRelayTransport(() => failing);
		await expect(
			transport.subscribe("relay::broadcast", () => {}),
		).rejects.toThrow();
		const afterRollback = client.unsubscribed.length;

		await transport.unsubscribe("relay::broadcast");

		expect(client.unsubscribed).toHaveLength(afterRollback);
	});

	it("removes only the handler it is given", async () => {
		// The client STACKS subscriptions. Removing by channel alone takes down
		// a listener this transport does not own; keeping one wrapper per
		// channel loses track of the other and leaves it delivering.
		const { client } = fakeRedis();
		const transport = new RedisRelayTransport(() => client);
		const first: Array<unknown> = [];
		const second: Array<unknown> = [];
		const a = (m: unknown): void => {
			first.push(m);
		};
		const b = (m: unknown): void => {
			second.push(m);
		};
		await transport.subscribe("relay::broadcast", a);
		await transport.subscribe("relay::broadcast", b);

		await transport.unsubscribe("relay::broadcast", a);
		await transport.publish("relay::broadcast", { type: "broadcast" });

		expect(first).toHaveLength(0);
		expect(second).toHaveLength(1);
	});

	it("forgets a connection it has closed", async () => {
		// `quit()` leaves the client unusable, and the resolved promise was
		// kept: an application that stopped and started again in one process —
		// a hot reload, a test — came back up on the socket it had just shut
		// and never reached the bus again.
		const { client } = fakeRedis();
		let resolutions = 0;
		const source = (): RelayPubSubClient => {
			resolutions += 1;
			// Closed state is PER CONNECTION, as a real client's is: reusing a
			// quit one is exactly what this test is about.
			let closed = false;
			const live = {
				...client,
				quit: () => {
					closed = true;
				},
			};
			return {
				publish: (c, m) => live.publish(c, m),
				subscribe: (c, h, o) => {
					if (closed) throw new Error("the connection is closed");
					return live.subscribe(c, h, o);
				},
				unsubscribe: (c, h) => live.unsubscribe(c, h),
				quit: () => live.quit(),
			};
		};
		const transport = new RedisRelayTransport(source, true);
		await transport.subscribe("relay::broadcast", () => {});
		await transport.disconnect();

		await expect(
			transport.subscribe("relay::broadcast", () => {}),
		).resolves.toBeUndefined();
		expect(resolutions).toBe(2);
	});

	it("forgets a subscription the client rejected outright", async () => {
		// The wrapper is recorded BEFORE the client is called, so relay can name
		// it if the call resolves — and the failure path takes it back off,
		// because the client may have registered it before failing. What is
		// pinned here is that a LATER unsubscribe adds nothing: the record is
		// gone, so relay does not ask a shared client to drop a listener it
		// never owned.
		const { client } = fakeRedis();
		const refusing: RelayPubSubClient = {
			...client,
			subscribe() {
				throw new Error("no route to the bus");
			},
		};
		const transport = new RedisRelayTransport(() => refusing);
		const handler = (): void => {};

		await expect(
			transport.subscribe("relay::broadcast", handler),
		).rejects.toThrow("no route to the bus");
		const afterRollback = client.unsubscribed.length;

		await transport.unsubscribe("relay::broadcast", handler);
		expect(client.unsubscribed).toHaveLength(afterRollback);
	});

	it("keeps a subscription the client refused to remove", async () => {
		// Bookkeeping was cleared BEFORE the client was asked. A rejecting
		// unsubscribe then left a live subscription nothing could name again —
		// not to retry it, not to remove it at shutdown.
		const { client } = fakeRedis();
		let refuse = true;
		const flaky: RelayPubSubClient = {
			...client,
			unsubscribe(channel, handler) {
				if (refuse) throw new Error("the connection is busy");
				return client.unsubscribe(channel, handler);
			},
		};
		const transport = new RedisRelayTransport(() => flaky);
		const handler = (): void => {};
		await transport.subscribe("relay::broadcast", handler);

		await expect(
			transport.unsubscribe("relay::broadcast", handler),
		).rejects.toThrow("busy");

		// The retry still knows what to remove.
		refuse = false;
		await transport.unsubscribe("relay::broadcast", handler);
		expect(client.unsubscribed).toHaveLength(1);
	});

	it("takes back a registration the client kept while failing", async () => {
		// A client that registers the callback and THEN fails — an ambiguous
		// network result, or a duck-typed adapter that does its bookkeeping
		// first. Forgetting the wrapper left it live and unnameable: the later
		// unsubscribe did nothing at all.
		const { client } = fakeRedis();
		const half: RelayPubSubClient = {
			...client,
			subscribe(channel, handler, options) {
				client.subscribe(channel, handler, options);
				throw new Error("no route to the bus");
			},
		};
		const transport = new RedisRelayTransport(() => half);
		const handler = (): void => {};

		await expect(
			transport.subscribe("relay::broadcast", handler),
		).rejects.toThrow("no route to the bus");

		// Whatever it registered has been taken back off.
		expect(client.unsubscribed).toHaveLength(1);
		await transport.publish("relay::broadcast", { type: "broadcast" });
	});

	it("keeps a registration it could not take back", async () => {
		// The compensation failed too, so the subscription may still be live —
		// and the only way a later shutdown can name it is if the record stays.
		const { client } = fakeRedis();
		let refuse = true;
		const half: RelayPubSubClient = {
			...client,
			subscribe(channel, handler, options) {
				client.subscribe(channel, handler, options);
				throw new Error("no route to the bus");
			},
			unsubscribe(channel, handler) {
				if (refuse) throw new Error("the connection is busy");
				return client.unsubscribe(channel, handler);
			},
		};
		const transport = new RedisRelayTransport(() => half);
		const handler = (): void => {};
		await expect(
			transport.subscribe("relay::broadcast", handler),
		).rejects.toThrow("no route to the bus");

		refuse = false;
		await transport.unsubscribe("relay::broadcast", handler);

		expect(client.unsubscribed).toHaveLength(1);
	});

	it("keeps every wrapper when the same handler subscribes twice", async () => {
		// One wrapper per handler meant the second registration overwrote the
		// only way to name the first: the client held two listeners and an
		// unsubscribe removed one. The class is exported, so this is not
		// limited to relay's own use of it.
		const { client } = fakeRedis();
		const transport = new RedisRelayTransport(() => client);
		const seen: unknown[] = [];
		const handler = (m: unknown): void => {
			seen.push(m);
		};
		await transport.subscribe("relay::broadcast", handler);
		await transport.subscribe("relay::broadcast", handler);

		await transport.unsubscribe("relay::broadcast", handler);
		await transport.publish("relay::broadcast", { type: "broadcast" });

		expect(seen).toEqual([]);
	});

	it("finishes a shutdown past a channel the client refused to release", async () => {
		// Awaited one by one, the first refusal skipped the other channels and
		// the quit: an owned connection stayed open after the shutdown.
		const { client } = fakeRedis();
		const visited: string[] = [];
		const flaky: RelayPubSubClient & { quit: () => void } = {
			...client,
			unsubscribe(channel, handler) {
				visited.push(channel);
				if (channel === "first") throw new Error("the connection is busy");
				return client.unsubscribe(channel, handler);
			},
			quit: () => client.quit(),
		};
		const transport = new RedisRelayTransport(() => flaky, true);
		await transport.subscribe("first", () => {});
		await transport.subscribe("second", () => {});

		await expect(transport.disconnect()).rejects.toThrow("busy");

		expect(visited).toEqual(["first", "second"]);
		expect(client.unsubscribed.map(([channel]) => channel)).toEqual(["second"]);
		expect(client.quits).toBe(1);
	});

	it("reports every refusal of a shutdown together", async () => {
		const { client } = fakeRedis();
		const flaky: RelayPubSubClient & { quit: () => void } = {
			...client,
			unsubscribe(channel) {
				throw new Error(`refused ${channel}`);
			},
			quit() {
				throw new Error("refused quit");
			},
		};
		const transport = new RedisRelayTransport(() => flaky, true);
		await transport.subscribe("first", () => {});
		await transport.subscribe("second", () => {});

		const failure = await transport.disconnect().then(
			() => undefined,
			(error: unknown) => error,
		);

		if (!(failure instanceof AggregateError)) {
			throw new Error("expected an AggregateError");
		}
		expect(
			failure.errors.map((error) =>
				error instanceof Error ? error.message : error,
			),
		).toEqual(["refused first", "refused second", "refused quit"]);
	});

	it("still removes the other listeners of a channel when one is refused", async () => {
		const { client } = fakeRedis();
		const first = (): void => {};
		const second = (): void => {};
		let refused: ((message: string, channel: string) => void) | undefined;
		const flaky: RelayPubSubClient = {
			...client,
			unsubscribe(channel, handler) {
				if (refused === undefined) {
					refused = handler;
					throw new Error("the connection is busy");
				}
				return client.unsubscribe(channel, handler);
			},
		};
		const transport = new RedisRelayTransport(() => flaky);
		await transport.subscribe("relay::broadcast", first);
		await transport.subscribe("relay::broadcast", second);

		await expect(transport.unsubscribe("relay::broadcast")).rejects.toThrow(
			"busy",
		);
		expect(client.unsubscribed).toHaveLength(1);

		// The refused one is still recorded, and only it is retried.
		await transport.unsubscribe("relay::broadcast");
		expect(client.unsubscribed).toHaveLength(2);
		expect(client.unsubscribed[1]?.[1]).toBe(refused);
	});

	it("removes its own listeners even on a connection it does not own", async () => {
		// A borrowed connection is not relay's to close — but the listeners it
		// put there are its to remove, and leaving them meant a shutdown that
		// released nothing at all.
		const { client } = fakeRedis();
		const transport = new RedisRelayTransport(() => client, false);
		const seen: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => {
			seen.push(m);
		});

		await transport.disconnect();
		await transport.publish("relay::broadcast", { type: "broadcast" });

		expect(seen).toEqual([]);
		expect(client.quits).toBe(0);
	});

	it("keeps a listener a borrowed connection refused to release, for a retry", async () => {
		// The connection is not relay's to close, so it is still live and the
		// listener still on it: forgetting the record would leave it receiving
		// every broadcast with nothing left to name it by.
		const { client } = fakeRedis();
		let refuse = true;
		const flaky: RelayPubSubClient = {
			...client,
			unsubscribe(channel, handler) {
				if (refuse) throw new Error("the connection is busy");
				return client.unsubscribe(channel, handler);
			},
		};
		const transport = new RedisRelayTransport(() => flaky, false);
		const seen: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => {
			seen.push(m);
		});

		await expect(transport.disconnect()).rejects.toThrow("busy");
		refuse = false;
		await transport.disconnect();
		await transport.publish("relay::broadcast", "late");

		expect(seen).toEqual([]);
		expect(client.unsubscribed).toHaveLength(1);
		expect(client.quits).toBe(0);
	});
});

/**
 * Quasar retires a connection whose retry strategy gave up and hands out a
 * fresh one. The transport kept the first: every broadcast failed, and the bus
 * subscription — which lived on the dead subscriber socket — was never made
 * again, so the instance stopped hearing the others for good, silently.
 */
describe("relay > a connection that ended for good", () => {
	function ending() {
		const redis = fakeRedis();
		return {
			...redis,
			client: Object.assign(redis.client, { status: "ready" }),
		};
	}

	it("publishes on the fresh client and subscribes the bus on it again", async () => {
		const first = ending();
		const second = ending();
		const resolver = vi
			.fn<() => RelayPubSubClient>()
			.mockReturnValueOnce(first.client)
			.mockReturnValueOnce(second.client);
		const transport = new RedisRelayTransport(resolver);
		const seen: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => seen.push(m));
		const [wrapper] = first.handlers.get("relay::broadcast") ?? [];

		first.client.status = "end";
		await transport.publish("relay::broadcast", { n: 1 });

		expect(resolver).toHaveBeenCalledTimes(2);
		expect(seen).toEqual([{ n: 1 }]);
		expect([...(second.handlers.get("relay::broadcast") ?? [])]).toEqual([
			wrapper,
		]);
		expect(first.client.unsubscribed).toEqual([["relay::broadcast", wrapper]]);
	});

	it("tries the move again when the new client refused it", async () => {
		const first = ending();
		const refusing = ending();
		refusing.client.subscribe = (_channel, _handler, options) => {
			options?.onError?.(new Error("still down"));
		};
		const third = ending();
		const resolver = vi
			.fn<() => RelayPubSubClient>()
			.mockReturnValueOnce(first.client)
			.mockReturnValueOnce(refusing.client)
			.mockReturnValueOnce(third.client);
		const transport = new RedisRelayTransport(resolver);
		await transport.subscribe("relay::broadcast", () => {});

		first.client.status = "end";
		await expect(transport.publish("relay::broadcast", {})).rejects.toThrow(
			"still down",
		);
		await transport.publish("relay::broadcast", {});

		expect(third.handlers.get("relay::broadcast")?.size).toBe(1);
	});

	it("does not open a connection just to unsubscribe from a dead one", async () => {
		const first = ending();
		const resolver = vi.fn(() => first.client);
		const transport = new RedisRelayTransport(resolver);
		await transport.subscribe("relay::broadcast", () => {});

		first.client.status = "end";
		await transport.disconnect();

		expect(resolver).toHaveBeenCalledOnce();
		expect(first.client.unsubscribed).toEqual([]);
	});

	it("keeps a client that closed but reconnects, and one handed in directly", async () => {
		const resolved = ending();
		const resolver = vi.fn(() => resolved.client);
		const transport = new RedisRelayTransport(resolver);
		await transport.publish("relay::broadcast", {});
		resolved.client.status = "close";
		await transport.publish("relay::broadcast", {});
		expect(resolver).toHaveBeenCalledOnce();

		const direct = ending();
		direct.client.status = "end";
		const fixed = new RedisRelayTransport(direct.client);
		await fixed.subscribe("relay::broadcast", () => {});
		await fixed.disconnect();
		expect(direct.client.unsubscribed).toHaveLength(1);
	});

	it("does not revive a listener from a closed owned Redis connection", async () => {
		// The refused listener stayed recorded after `quit()` closed the owned
		// client, so the next resolution took the closed client for one that
		// had ended and carried the old listener over to the new one.
		const first = ending();
		first.client.unsubscribe = () => {
			throw new Error("the connection is busy");
		};
		first.client.quit = () => {
			first.client.status = "end";
			first.handlers.clear();
		};
		const second = ending();
		const resolver = vi
			.fn<() => RelayPubSubClient>()
			.mockReturnValueOnce(first.client)
			.mockReturnValueOnce(second.client);
		const transport = new RedisRelayTransport(resolver, true);
		const old: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => {
			old.push(m);
		});

		await expect(transport.disconnect()).rejects.toThrow("busy");
		const fresh: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => {
			fresh.push(m);
		});
		await transport.publish("relay::broadcast", "fresh");

		expect(fresh).toEqual(["fresh"]);
		expect(old).toEqual([]);
		expect(second.handlers.get("relay::broadcast")?.size).toBe(1);
	});

	it("does not revive a listener if a fresh subscription races an owned quit", async () => {
		// While `quit()` was pending the closed client was still the one the
		// transport had settled on: a subscribe made then took it for one that
		// had ended and moved the refused listener onto the new client, where
		// the cleanup after the quit could no longer reach it.
		const first = ending();
		first.client.unsubscribe = () => {
			throw new Error("the connection is busy");
		};
		let finishQuit: () => void = () => {};
		const quitting = new Promise<void>((resolve) => {
			finishQuit = resolve;
		});
		first.client.quit = () => {
			first.client.status = "end";
			first.handlers.clear();
			return quitting;
		};
		const second = ending();
		const resolver = vi
			.fn<() => RelayPubSubClient>()
			.mockReturnValueOnce(first.client)
			.mockReturnValueOnce(second.client);
		const transport = new RedisRelayTransport(resolver, true);
		const old: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => {
			old.push(m);
		});

		const shutdown = transport.disconnect();
		await vi.waitFor(() => expect(first.client.status).toBe("end"));
		const fresh: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => {
			fresh.push(m);
		});
		finishQuit();
		await expect(shutdown).rejects.toThrow("busy");
		await transport.publish("relay::broadcast", "fresh");

		expect(fresh).toEqual(["fresh"]);
		expect(old).toEqual([]);
		expect(second.handlers.get("relay::broadcast")?.size).toBe(1);
	});

	it("does not revive a listener of an owned connection whose quit failed", async () => {
		// The records were dropped only after a quit that resolved: one that
		// closed the client and then rejected left the refused listener and the
		// closed client in place, and the next resolution moved it over.
		const first = ending();
		first.client.unsubscribe = () => {
			throw new Error("the connection is busy");
		};
		first.client.quit = () => {
			first.client.status = "end";
			first.handlers.clear();
			throw new Error("the socket closed badly");
		};
		const second = ending();
		const resolver = vi
			.fn<() => RelayPubSubClient>()
			.mockReturnValueOnce(first.client)
			.mockReturnValueOnce(second.client);
		const transport = new RedisRelayTransport(resolver, true);
		const old: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => {
			old.push(m);
		});

		await expect(transport.disconnect()).rejects.toBeInstanceOf(AggregateError);
		const fresh: unknown[] = [];
		await transport.subscribe("relay::broadcast", (m) => {
			fresh.push(m);
		});
		await transport.publish("relay::broadcast", "fresh");

		expect(fresh).toEqual(["fresh"]);
		expect(old).toEqual([]);
		expect(second.handlers.get("relay::broadcast")?.size).toBe(1);
	});

	it("retries cleanup when an owned adapter rejected quit before closing", async () => {
		// A quit that rejects before touching the connection leaves the client
		// open and listening: it has to stay reachable, or a second shutdown
		// resolves without ever asking it to release anything.
		const first = ending();
		const unsubscribe = first.client.unsubscribe.bind(first.client);
		let refuse = true;
		first.client.unsubscribe = (...args: Parameters<typeof unsubscribe>) => {
			if (refuse) throw new Error("the connection is busy");
			return unsubscribe(...args);
		};
		const quit = vi
			.fn<() => Promise<void>>()
			.mockRejectedValueOnce(new Error("quit refused"))
			.mockImplementationOnce(async () => {
				first.client.status = "end";
			});
		first.client.quit = quit;
		const resolver = vi
			.fn<() => RelayPubSubClient>()
			.mockReturnValue(first.client);
		const transport = new RedisRelayTransport(resolver, true);
		await transport.subscribe("relay::broadcast", () => {});

		await expect(transport.disconnect()).rejects.toBeInstanceOf(AggregateError);
		expect(first.handlers.get("relay::broadcast")?.size).toBe(1);

		refuse = false;
		await transport.disconnect();

		expect(quit).toHaveBeenCalledTimes(2);
		expect(first.handlers.get("relay::broadcast")?.size ?? 0).toBe(0);
		expect(resolver).toHaveBeenCalledTimes(1);
	});

	it("retries the old quit after a fresh subscription races a refused shutdown", async () => {
		// The old client refused to close while a subscribe resolved a fresh
		// one: the old client must stay reachable on its own, not only when
		// nothing else was resolved since.
		const first = ending();
		const unsubscribe = first.client.unsubscribe.bind(first.client);
		let refuse = true;
		first.client.unsubscribe = (...args: Parameters<typeof unsubscribe>) => {
			if (refuse) throw new Error("the connection is busy");
			return unsubscribe(...args);
		};
		let failQuit: (error: Error) => void = () => {};
		const quit = vi
			.fn<() => Promise<void>>()
			.mockImplementationOnce(
				() =>
					new Promise<void>((_, reject) => {
						failQuit = reject;
					}),
			)
			.mockImplementationOnce(async () => {
				first.client.status = "end";
			});
		first.client.quit = quit;
		const second = ending();
		second.client.quit = async () => {
			second.client.status = "end";
		};
		const resolver = vi
			.fn<() => RelayPubSubClient>()
			.mockReturnValueOnce(first.client)
			.mockReturnValueOnce(second.client);
		const transport = new RedisRelayTransport(resolver, true);
		await transport.subscribe("relay::broadcast", () => {});

		const shutdown = transport.disconnect();
		await vi.waitFor(() => expect(quit).toHaveBeenCalledTimes(1));
		await transport.subscribe("relay::broadcast", () => {});
		failQuit(new Error("quit refused"));
		await expect(shutdown).rejects.toBeInstanceOf(AggregateError);

		refuse = false;
		await transport.disconnect();

		expect(quit).toHaveBeenCalledTimes(2);
		expect(first.handlers.get("relay::broadcast")?.size ?? 0).toBe(0);
		expect(second.handlers.get("relay::broadcast")?.size ?? 0).toBe(0);
	});
});

describe("relay > an instance that only listens, after its connection ended", () => {
	function ending() {
		const redis = fakeRedis();
		return {
			...redis,
			client: Object.assign(redis.client, { status: "ready" }),
		};
	}

	/** What another instance's publish looks like from this one's client. */
	function deliver(
		redis: ReturnType<typeof ending>,
		channel: string,
		message: unknown,
	): void {
		for (const handler of redis.handlers.get(channel) ?? []) {
			handler(JSON.stringify(message), channel);
		}
	}

	it("subscribes the bus channel again on a fresh client without publishing", async () => {
		vi.useFakeTimers();
		try {
			const first = ending();
			const second = ending();
			const resolver = vi
				.fn<() => RelayPubSubClient>()
				.mockReturnValueOnce(first.client)
				.mockReturnValueOnce(second.client);
			const transport = new RedisRelayTransport(resolver);
			const seen: unknown[] = [];
			await transport.subscribe("relay::broadcast", (m) => seen.push(m));

			first.client.status = "end";
			first.handlers.clear();
			await vi.advanceTimersByTimeAsync(1000);
			deliver(second, "relay::broadcast", { n: 1 });

			expect(resolver).toHaveBeenCalledTimes(2);
			expect(seen).toEqual([{ n: 1 }]);
			await transport.disconnect();
		} finally {
			vi.useRealTimers();
		}
	});

	it("tries again on its own while Redis is still down", async () => {
		vi.useFakeTimers();
		try {
			const first = ending();
			const refusing = ending();
			refusing.client.subscribe = (_channel, _handler, options) => {
				options?.onError?.(new Error("still down"));
			};
			const third = ending();
			const resolver = vi
				.fn<() => RelayPubSubClient>()
				.mockReturnValueOnce(first.client)
				.mockReturnValueOnce(refusing.client)
				.mockReturnValueOnce(third.client);
			const transport = new RedisRelayTransport(resolver);
			const seen: unknown[] = [];
			await transport.subscribe("relay::broadcast", (m) => seen.push(m));

			first.client.status = "end";
			await vi.advanceTimersByTimeAsync(1000);
			expect(resolver).toHaveBeenCalledTimes(2);
			await vi.advanceTimersByTimeAsync(1000);
			deliver(third, "relay::broadcast", "back");

			expect(resolver).toHaveBeenCalledTimes(3);
			expect(seen).toEqual(["back"]);
			await transport.disconnect();
		} finally {
			vi.useRealTimers();
		}
	});

	it("stops checking once the transport is disconnected", async () => {
		vi.useFakeTimers();
		try {
			const first = ending();
			first.client.unsubscribe = () => {
				throw new Error("the connection is busy");
			};
			const resolver = vi.fn(() => first.client);
			const transport = new RedisRelayTransport(resolver);
			await transport.subscribe("relay::broadcast", () => {});

			// The refused listener stays recorded for a retry, but nothing may
			// open a connection to carry it over after the shutdown.
			await expect(transport.disconnect()).rejects.toThrow("busy");
			first.client.status = "end";
			await vi.advanceTimersByTimeAsync(5000);

			expect(resolver).toHaveBeenCalledOnce();
		} finally {
			vi.useRealTimers();
		}
	});
});
