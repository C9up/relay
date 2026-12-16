/**
 * Tests for the Transmit-parity broadcast surface:
 *   - broadcastExcept(channel, payload, senderUid) skips the excluded uid(s)
 *   - multi-instance sync via an injected `transport` bus
 *   - shutdown() releases the bus
 *   - on() returns a detacher
 *   - getSubscribersFor(channel) lists the subscribed uids
 */

import { describe, expect, it, vi } from "vitest";
import {
	PING_CHANNEL,
	Relay,
	type RelaySseStream,
	type RelayTransport,
} from "../../src/Relay.js";

/**
 * A frame's data as the browser client reads it. The relay hands a broadcast
 * payload over as JSON text, which the client parses; its own frames
 * (`connected`, the keep-alive) are objects the stream encodes.
 */
function asClientReadsIt(data: unknown): unknown {
	return typeof data === "string" ? JSON.parse(data) : data;
}

/** Minimal SSE double that records every `send(event, data)`. */
function fakeSse(id = `s_${Math.random()}`): RelaySseStream & {
	sent: Array<{ event: string; data: unknown }>;
} {
	let open = true;
	let closeCb: (() => void) | undefined;
	const sent: Array<{ event: string; data: unknown }> = [];
	return {
		id,
		sent,
		isOpen: () => open,
		async send(event, data) {
			sent.push({ event, data: asClientReadsIt(data) });
			return open;
		},
		onClose(cb) {
			closeCb = cb;
		},
		async end() {
			open = false;
			closeCb?.();
		},
	};
}

/** Subscribe a fresh authenticated client and return its stream + uid. */
async function connectAndSubscribe(
	r: Relay,
	userId: string,
	channel: string,
): Promise<{ sse: ReturnType<typeof fakeSse>; uid: string }> {
	const sse = fakeSse(`s-${userId}`);
	const outcome = r.connect(sse, {
		auth: { isAuthenticated: true, user: { id: userId } },
	});
	if (outcome.outcome !== "ok") throw new Error("connect failed");
	const sub = await r.subscribe(outcome.uid, channel, {
		auth: { isAuthenticated: true, user: { id: userId } },
	});
	if (!sub.ok) throw new Error("subscribe failed");
	// Drop the `connected` frame so assertions only see broadcasts.
	sse.sent.length = 0;
	return { sse, uid: outcome.uid };
}

describe("relay-broadcast > broadcastExcept", () => {
	it("delivers to every subscriber except the excluded uid", async () => {
		const r = new Relay({ allowUnauthorizedChannels: true });
		const a = await connectAndSubscribe(r, "u-a", "room/1");
		const b = await connectAndSubscribe(r, "u-b", "room/1");

		const reached = r.broadcastExcept("room/1", { hi: true }, a.uid);

		expect(reached).toBe(1);
		expect(a.sse.sent).toEqual([]); // excluded sender got nothing
		expect(b.sse.sent).toEqual([{ event: "room/1", data: { hi: true } }]);
	});

	it("accepts an array of excluded uids", async () => {
		const r = new Relay({ allowUnauthorizedChannels: true });
		const a = await connectAndSubscribe(r, "u-a", "room/1");
		const b = await connectAndSubscribe(r, "u-b", "room/1");
		const c = await connectAndSubscribe(r, "u-c", "room/1");

		const reached = r.broadcastExcept("room/1", { n: 1 }, [a.uid, b.uid]);

		expect(reached).toBe(1);
		expect(a.sse.sent).toEqual([]);
		expect(b.sse.sent).toEqual([]);
		expect(c.sse.sent).toEqual([{ event: "room/1", data: { n: 1 } }]);
	});

	it("mirrors onto the bus with the excluded uids, like Transmit", async () => {
		const publish = vi.fn();
		const transport: RelayTransport = { publish, subscribe: vi.fn() };
		const r = new Relay({ allowUnauthorizedChannels: true, transport });
		await r.startTransport();
		const a = await connectAndSubscribe(r, "u-a", "room/1");

		r.broadcastExcept("room/1", { x: 1 }, a.uid);

		expect(publish).toHaveBeenCalledWith("relay::broadcast", {
			type: "broadcast",
			channel: "room/1",
			payload: { x: 1 },
			exceptUids: a.uid,
			origin: expect.any(String),
		});
	});

	it("reaches a subscriber on another instance and skips an excluded uid living there", async () => {
		// One in-process bus shared by two instances, delivering to every
		// subscriber the way a pub/sub server does.
		const handlers: Array<(message: unknown) => void> = [];
		const bus: RelayTransport = {
			publish: (_channel, message) => {
				for (const handler of handlers) handler(message);
			},
			subscribe: (_channel, handler) => {
				handlers.push(handler);
			},
		};
		const a = new Relay({ allowUnauthorizedChannels: true, transport: bus });
		const b = new Relay({ allowUnauthorizedChannels: true, transport: bus });
		await a.startTransport();
		await b.startTransport();
		const onA = await connectAndSubscribe(a, "u-a", "room/1");
		const keptOnB = await connectAndSubscribe(b, "u-b", "room/1");
		const excludedOnB = await connectAndSubscribe(b, "u-c", "room/1");

		const reached = a.broadcastExcept("room/1", { n: 1 }, [
			onA.uid,
			excludedOnB.uid,
		]);

		expect(reached).toBe(0);
		expect(onA.sse.sent).toEqual([]);
		expect(keptOnB.sse.sent).toEqual([{ event: "room/1", data: { n: 1 } }]);
		expect(excludedOnB.sse.sent).toEqual([]);
	});

	it("drops a bus message whose exceptUids is neither a uid nor a list of them", async () => {
		let busHandler: ((message: unknown) => void) | undefined;
		const transport: RelayTransport = {
			publish: vi.fn(),
			subscribe: (_channel, handler) => {
				busHandler = handler;
			},
		};
		const r = new Relay({ allowUnauthorizedChannels: true, transport });
		await r.startTransport();
		const a = await connectAndSubscribe(r, "u-a", "room/1");

		// A malformed exclusion would otherwise read as "exclude nobody" and
		// deliver to the very client the sender meant to skip.
		busHandler?.({
			type: "broadcast",
			channel: "room/1",
			payload: {},
			exceptUids: 42,
		});
		busHandler?.({
			type: "broadcast",
			channel: "room/1",
			payload: {},
			exceptUids: [a.uid, 7],
		});

		expect(a.sse.sent).toEqual([]);
	});
});

describe("relay-broadcast > multi-instance transport sync", () => {
	it("publishes every broadcast onto the bus envelope", async () => {
		const publish = vi.fn();
		const transport: RelayTransport = { publish, subscribe: vi.fn() };
		const r = new Relay({ transport, transportChannel: "custom::bus" });
		await r.startTransport();

		r.broadcast("news", { headline: "hi" });

		expect(publish).toHaveBeenCalledWith("custom::bus", {
			type: "broadcast",
			channel: "news",
			payload: { headline: "hi" },
			// This relay's id, so it can skip its own publication.
			origin: expect.any(String),
		});
	});

	it("re-delivers a bus message to THIS instance's local clients (no re-publish loop)", async () => {
		// Capture the bus handler so the test can inject a remote message.
		let busHandler: ((message: unknown) => void) | undefined;
		const publish = vi.fn();
		const transport: RelayTransport = {
			publish,
			subscribe: (_channel, handler) => {
				busHandler = handler;
			},
		};
		const r = new Relay({ allowUnauthorizedChannels: true, transport });
		await r.startTransport();
		const a = await connectAndSubscribe(r, "u-a", "room/1");

		// A broadcast originating on ANOTHER instance arrives over the bus.
		busHandler?.({
			type: "broadcast",
			channel: "room/1",
			payload: { remote: 1 },
		});

		expect(a.sse.sent).toEqual([{ event: "room/1", data: { remote: 1 } }]);
		// Re-delivery is local-only — it must NOT re-publish (would loop forever).
		expect(publish).not.toHaveBeenCalled();
	});

	it("drops malformed bus messages instead of trusting them", async () => {
		let busHandler: ((message: unknown) => void) | undefined;
		const transport: RelayTransport = {
			publish: vi.fn(),
			subscribe: (_channel, handler) => {
				busHandler = handler;
			},
		};
		const r = new Relay({ allowUnauthorizedChannels: true, transport });
		await r.startTransport();
		const a = await connectAndSubscribe(r, "u-a", "room/1");

		busHandler?.(null);
		busHandler?.({ type: "nope" });
		busHandler?.({ type: "broadcast", channel: 42, payload: {} });

		expect(a.sse.sent).toEqual([]);
	});

	it("shutdown() unsubscribes from and disconnects the bus", async () => {
		const unsubscribe = vi.fn();
		const disconnect = vi.fn();
		const subscribe = vi.fn();
		const transport: RelayTransport = {
			publish: vi.fn(),
			subscribe,
			unsubscribe,
			disconnect,
		};
		const r = new Relay({ transport, transportChannel: "custom::bus" });
		await r.startTransport();

		await r.shutdown();

		// The handler is NAMED, not just the channel: the bus stacks
		// subscriptions, and "drop everything on this channel" would take down
		// whatever else the application put on the client relay shares.
		expect(unsubscribe).toHaveBeenCalledWith(
			"custom::bus",
			subscribe.mock.calls[0]?.[1],
		);
		expect(disconnect).toHaveBeenCalled();
	});

	it("shutdown() is a no-op without a transport", async () => {
		const r = new Relay();
		await expect(r.shutdown()).resolves.toBeUndefined();
	});
});

describe("relay-broadcast > on() detacher + getSubscribersFor", () => {
	it("on() returns a detacher that stops further events", () => {
		const r = new Relay();
		const seen: string[] = [];
		const off = r.on("broadcast", (evt) => seen.push(evt.channel));

		r.broadcast("a", {});
		off();
		r.broadcast("b", {});

		expect(seen).toEqual(["a"]);
	});

	it("getSubscribersFor lists the uids subscribed to a channel", async () => {
		const r = new Relay({ allowUnauthorizedChannels: true });
		const a = await connectAndSubscribe(r, "u-a", "room/1");
		const b = await connectAndSubscribe(r, "u-b", "room/1");

		expect(r.getSubscribersFor("room/1").sort()).toEqual([a.uid, b.uid].sort());
		expect(r.getSubscribersFor("empty")).toEqual([]);
	});
});

describe("relay > a transport that cannot subscribe says so", () => {
	it("surfaces the failure to whoever awaits readiness", async () => {
		const transport: RelayTransport = {
			publish: async () => {},
			subscribe: async () => {
				throw new Error("no route to the bus");
			},
		};
		const relay = new Relay({ transport });
		// Starting it IS where the failure surfaces now — the provider awaits
		// this in `ready()`, the last phase that can still refuse to boot.
		await expect(relay.startTransport()).rejects.toThrow("no route to the bus");

		// A failed subscribe is how an instance stops hearing the others: it
		// keeps serving its own clients and misses everything published
		// elsewhere. A line on stderr left the application reporting itself
		// healthy in a permanent split-brain; the provider awaits this in
		// `ready()`, the last phase that can still refuse to boot.
		await expect(relay.whenTransportReady()).rejects.toThrow(
			"no route to the bus",
		);
	});

	it("resolves readiness when the subscription succeeds", async () => {
		const relay = new Relay({
			transport: { publish: async () => {}, subscribe: async () => {} },
		});
		await relay.startTransport();

		await expect(relay.whenTransportReady()).resolves.toBeUndefined();
	});

	it("is ready immediately with no transport at all", async () => {
		// Single-instance is the default and must not wait on anything.
		await expect(new Relay().whenTransportReady()).resolves.toBeUndefined();
	});
});

describe("relay > a delivery that rejects", () => {
	it("drops the client and keeps broadcasting to the others", async () => {
		const written: string[] = [];
		const original = process.stderr.write.bind(process.stderr);
		process.stderr.write = (chunk: string | Uint8Array): boolean => {
			written.push(String(chunk));
			return true;
		};
		const rejections: unknown[] = [];
		const onUnhandled = (reason: unknown): void => {
			rejections.push(reason);
		};
		process.on("unhandledRejection", onUnhandled);
		try {
			const r = new Relay({ allowUnauthorizedChannels: true });
			const good = await connectAndSubscribe(r, "u-good", "room/1");
			const bad = await connectAndSubscribe(r, "u-bad", "room/1");
			// This client's socket write fails from here on.
			bad.sse.send = async () => {
				throw new Error("socket gone");
			};

			r.broadcast("room/1", { n: 1 });
			await new Promise((resolve) => setTimeout(resolve, 10));

			// The healthy client still got it, and the failing write did not
			// surface as an unhandled rejection — which on a default Node ends
			// the process, so one dead socket ended everybody's stream.
			expect(good.sse.sent).toEqual([{ event: "room/1", data: { n: 1 } }]);
			expect(rejections).toEqual([]);
			expect(written.join("")).toContain("delivery to");
			// …and the client that cannot receive is no longer subscribed.
			expect(r.getSubscribersFor("room/1")).toEqual([good.uid]);
		} finally {
			process.stderr.write = original;
			process.off("unhandledRejection", onUnhandled);
		}
	});
});

/**
 * ream's SSE stream keeps a bounded number of frames for a client that does
 * not read; past that, `send` resolves false and the frame is gone. The relay
 * read only rejections, so such a client stayed subscribed and silently missed
 * events (436 of 4000 in the audit probe on the real server).
 */
describe("relay > a stream that refuses a frame", () => {
	/** A stream that stays open but answers false: its buffer is full. */
	function saturate(sse: ReturnType<typeof fakeSse>): void {
		sse.send = async (event, data) => {
			sse.sent.push({ event, data: asClientReadsIt(data) });
			return false;
		};
	}

	async function capturingStderr(fn: () => Promise<void>): Promise<string> {
		const written: string[] = [];
		const original = process.stderr.write.bind(process.stderr);
		process.stderr.write = (chunk: string | Uint8Array): boolean => {
			written.push(String(chunk));
			return true;
		};
		try {
			await fn();
		} finally {
			process.stderr.write = original;
		}
		return written.join("");
	}

	it("ends the stream of a client that stopped reading, says so, and keeps the others", async () => {
		const r = new Relay({ allowUnauthorizedChannels: true });
		const fast = await connectAndSubscribe(r, "u-fast", "feed");
		const slow = await connectAndSubscribe(r, "u-slow", "feed");
		const disconnected: string[] = [];
		r.on("disconnect", ({ uid }) => {
			disconnected.push(uid);
		});
		saturate(slow.sse);

		const written = await capturingStderr(async () => {
			r.broadcast("feed", { n: 1 });
			await new Promise((resolve) => setTimeout(resolve, 10));
		});

		// Ended, so its EventSource reconnects instead of carrying on with a
		// gap nobody can see.
		expect(slow.sse.isOpen()).toBe(false);
		expect(disconnected).toEqual([slow.uid]);
		expect(r.getSubscribersFor("feed")).toEqual([fast.uid]);
		expect(written).toContain(`delivery to ${slow.uid} on 'feed'`);
		expect(written).toContain("buffer is full");

		r.broadcast("feed", { n: 2 });
		expect(fast.sse.sent.map((f) => f.data)).toEqual([{ n: 1 }, { n: 2 }]);
	});

	it("drops a client whose keep-alive was refused", async () => {
		vi.useFakeTimers();
		try {
			const r = new Relay({
				allowUnauthorizedChannels: true,
				pingInterval: 1_000,
			});
			await r.startTransport();
			const slow = await connectAndSubscribe(r, "u-slow", "feed");
			saturate(slow.sse);

			await capturingStderr(async () => {
				await vi.advanceTimersByTimeAsync(1_000);
			});

			expect(slow.sse.isOpen()).toBe(false);
			expect(r.clientCount()).toBe(0);
		} finally {
			vi.useRealTimers();
		}
	});

	it("drops, without a warning, a client whose stream closed under the write", async () => {
		const r = new Relay({ allowUnauthorizedChannels: true });
		const gone = await connectAndSubscribe(r, "u-gone", "feed");
		// The socket goes while the frame is on its way, before the close
		// callback has run: a client leaving, not a full buffer.
		gone.sse.send = async () => {
			gone.sse.isOpen = () => false;
			return false;
		};

		const written = await capturingStderr(async () => {
			r.broadcast("feed", { n: 1 });
			await new Promise((resolve) => setTimeout(resolve, 10));
		});

		expect(r.getSubscribersFor("feed")).toEqual([]);
		expect(written).toBe("");
	});
});

describe("relay > rejections that used to escape", () => {
	/** Capture unhandled rejections and stderr for the duration of `fn`. */
	async function watch(fn: () => Promise<void>) {
		const written: string[] = [];
		const rejections: unknown[] = [];
		const originalWrite = process.stderr.write.bind(process.stderr);
		const onUnhandled = (reason: unknown): void => {
			rejections.push(reason);
		};
		process.stderr.write = (chunk: string | Uint8Array): boolean => {
			written.push(String(chunk));
			return true;
		};
		process.on("unhandledRejection", onUnhandled);
		try {
			await fn();
			await new Promise((resolve) => setTimeout(resolve, 15));
		} finally {
			process.stderr.write = originalWrite;
			process.off("unhandledRejection", onUnhandled);
		}
		return { written: written.join(""), rejections };
	}

	it("drops a client whose `connected` frame fails", async () => {
		const r = new Relay({ allowUnauthorizedChannels: true });
		const sse = fakeSse("s-bad-connect");
		sse.send = async () => {
			throw new Error("socket gone before the first frame");
		};

		const { rejections, written } = await watch(async () => {
			const outcome = r.connect(sse, {
				auth: { isAuthenticated: true, user: { id: "u" } },
			});
			expect(outcome.outcome).toBe("ok");
		});

		// Without the uid from that frame the client can neither subscribe nor
		// unsubscribe — it is connected to nothing it can use.
		expect(rejections).toEqual([]);
		expect(written).toContain("connected frame");
		expect(r.getSubscribersFor("anything")).toEqual([]);
	});

	it("reports a transport whose subscribe throws SYNCHRONOUSLY", async () => {
		// `Promise.resolve(x())` calls `x()` first, so a synchronous throw used
		// to come straight out of the call that started the subscription.
		const transport: RelayTransport = {
			publish: async () => {},
			subscribe: () => {
				throw new Error("no connection on this client");
			},
		};

		let relay: Relay | undefined;
		const { rejections } = await watch(async () => {
			// Constructing opens nothing, so it cannot throw here whatever the
			// transport does.
			expect(() => {
				relay = new Relay({ transport });
			}).not.toThrow();
			await expect(relay?.startTransport()).rejects.toThrow(
				"no connection on this client",
			);
		});

		// A rejection, not an UNHANDLED one: a handler is attached as it starts.
		expect(rejections).toEqual([]);
		await expect(relay?.whenTransportReady()).rejects.toThrow(
			"no connection on this client",
		);
	});
});

describe("relay > keep-alive", () => {
	it("sends nothing when no interval is configured, which is the default", async () => {
		vi.useFakeTimers();
		try {
			const r = new Relay({ allowUnauthorizedChannels: true });
			const { sse } = await connectAndSubscribe(r, "u1", "feed");
			await vi.advanceTimersByTimeAsync(120_000);

			expect(sse.sent).toEqual([]);
		} finally {
			vi.useRealTimers();
		}
	});

	/**
	 * The reason the option exists: an SSE connection carrying no traffic is
	 * indistinguishable from a hung one to everything in between, and nginx
	 * closes an idle upstream at sixty seconds by default.
	 */
	it("reaches every client on the interval, subscribed or not", async () => {
		vi.useFakeTimers();
		try {
			const r = new Relay({
				allowUnauthorizedChannels: true,
				pingInterval: 1_000,
			});
			// The keep-alive starts with the transport, not with the constructor:
			// a timer opened during an inspection is one nothing would clear.
			await r.startTransport();
			const { sse } = await connectAndSubscribe(r, "u1", "feed");
			const idle = fakeSse("idle");
			r.connect(idle, {});
			idle.sent.length = 0;

			await vi.advanceTimersByTimeAsync(3_000);

			expect(sse.sent.map((s) => s.event)).toEqual([
				PING_CHANNEL,
				PING_CHANNEL,
				PING_CHANNEL,
			]);
			expect(idle.sent.map((s) => s.event)).toEqual([
				PING_CHANNEL,
				PING_CHANNEL,
				PING_CHANNEL,
			]);
		} finally {
			vi.useRealTimers();
		}
	});

	it("stops on shutdown, and drops a client whose socket has gone", async () => {
		vi.useFakeTimers();
		try {
			const r = new Relay({
				allowUnauthorizedChannels: true,
				pingInterval: 1_000,
			});
			const { sse } = await connectAndSubscribe(r, "u1", "feed");
			await sse.end();
			await vi.advanceTimersByTimeAsync(1_000);
			expect(r.clientCount()).toBe(0);

			const live = await connectAndSubscribe(r, "u2", "feed");
			await r.shutdown();
			await vi.advanceTimersByTimeAsync(10_000);

			expect(live.sse.sent).toEqual([]);
		} finally {
			vi.useRealTimers();
		}
	});
});

describe("relay > broadcast payloads", () => {
	/**
	 * `undefined` is not a value JSON carries. Left alone it survived
	 * in-process, vanished through `JSON.stringify` into the SSE frame, and
	 * came back off the bus as a missing key — three answers depending on
	 * where the listener ran. Transmit substitutes null for the same reason.
	 */
	it("carries an absent payload as null, everywhere it is carried", async () => {
		const published: unknown[] = [];
		const bus: RelayTransport = {
			publish: (_channel, message) => {
				published.push(message);
			},
			subscribe: () => {},
		};
		const r = new Relay({ allowUnauthorizedChannels: true, transport: bus });
		await r.startTransport();
		const { sse } = await connectAndSubscribe(r, "u1", "feed");
		const seen: unknown[] = [];
		r.on("broadcast", (evt) => {
			seen.push(evt.payload);
		});

		r.broadcast("feed", undefined);

		expect(sse.sent).toEqual([{ event: "feed", data: null }]);
		expect(seen).toEqual([null]);
		expect(published).toEqual([
			{
				type: "broadcast",
				channel: "feed",
				payload: null,
				origin: expect.any(String),
			},
		]);
	});
});

describe("relay > the transport key, in both shapes", () => {
	it("takes upstream's { driver, channel }", async () => {
		const published: Array<{ channel: string; payload: unknown }> = [];
		const bus: RelayTransport = {
			publish: (channel, payload) => {
				published.push({ channel, payload });
			},
			subscribe: vi.fn(),
		};
		const relay = new Relay({
			allowUnauthorizedChannels: true,
			transport: { driver: bus, channel: "app::bus" },
		});
		await relay.startTransport();

		relay.broadcast("feed", { hello: true });

		expect(published).toHaveLength(1);
		expect(published[0]?.channel).toBe("app::bus");
	});

	it("defaults the channel when the block leaves it out", async () => {
		const published: string[] = [];
		const bus: RelayTransport = {
			publish: (channel) => {
				published.push(channel);
			},
			subscribe: vi.fn(),
		};
		const relay = new Relay({
			allowUnauthorizedChannels: true,
			transport: { driver: bus },
		});
		await relay.startTransport();

		relay.broadcast("feed", {});

		expect(published).toEqual(["relay::broadcast"]);
	});

	it("lets the block's channel win over the flat one beside it", async () => {
		const published: string[] = [];
		const bus: RelayTransport = {
			publish: (channel) => {
				published.push(channel);
			},
			subscribe: vi.fn(),
		};
		const relay = new Relay({
			allowUnauthorizedChannels: true,
			transport: { driver: bus, channel: "block::wins" },
			transportChannel: "flat::loses",
		});
		await relay.startTransport();

		relay.broadcast("feed", {});

		expect(published).toEqual(["block::wins"]);
	});

	it("still takes the driver on its own, with transportChannel", async () => {
		const published: string[] = [];
		const bus: RelayTransport = {
			publish: (channel) => {
				published.push(channel);
			},
			subscribe: vi.fn(),
		};
		const relay = new Relay({
			allowUnauthorizedChannels: true,
			transport: bus,
			transportChannel: "flat::bus",
		});
		await relay.startTransport();

		relay.broadcast("feed", {});

		expect(published).toEqual(["flat::bus"]);
	});

	it("takes null for no bus at all", async () => {
		const relay = new Relay({
			allowUnauthorizedChannels: true,
			transport: null,
		});
		await relay.startTransport();

		// Nothing to publish to, and nothing thrown for saying so explicitly.
		expect(relay.broadcast("feed", {})).toBe(0);
	});

	it("builds a factory exactly once", () => {
		let built = 0;
		const bus: RelayTransport = { publish: vi.fn(), subscribe: vi.fn() };
		new Relay({
			transport: {
				driver: () => {
					built++;
					return bus;
				},
			},
		});

		expect(built).toBe(1);
	});
});

/**
 * Constructing a Relay must open nothing.
 *
 * `register`, `boot` and `start` all run when the application is assembled to
 * be INSPECTED — a route listing, a codegen pass — and `shutdown` does not run
 * on that path. A socket or a timer opened while constructing was therefore
 * left behind by a command that only meant to look.
 */
describe("relay > nothing opens before ready()", () => {
	it("does not subscribe until the transport is started", async () => {
		const subscribed: string[] = [];
		const transport: RelayTransport = {
			publish: async () => {},
			subscribe: async (channel: string) => {
				subscribed.push(channel);
			},
		};

		const relay = new Relay({ transport });
		await Promise.resolve();
		expect(subscribed).toEqual([]);

		await relay.startTransport();

		expect(subscribed).toEqual(["relay::broadcast"]);
	});

	it("does not start the keep-alive until then either", async () => {
		vi.useFakeTimers();
		try {
			const relay = new Relay({
				allowUnauthorizedChannels: true,
				pingInterval: 1_000,
			});
			const { sse } = await connectAndSubscribe(relay, "u1", "feed");

			await vi.advanceTimersByTimeAsync(3_000);
			expect(sse.sent.map((s) => s.event)).toEqual([]);

			await relay.startTransport();
			await vi.advanceTimersByTimeAsync(1_000);

			expect(sse.sent.length).toBeGreaterThan(0);
		} finally {
			vi.useRealTimers();
		}
	});

	it("starts once, however many times it is asked", async () => {
		// A host that readies twice must not stack a second subscription or a
		// second timer.
		const subscribed: string[] = [];
		const relay = new Relay({
			transport: {
				publish: async () => {},
				subscribe: async (channel: string) => {
					subscribed.push(channel);
				},
			},
		});

		await relay.startTransport();
		await relay.startTransport();

		expect(subscribed).toHaveLength(1);
	});
});

/**
 * A failed start, and a shutdown, both have to leave relay startable.
 *
 * `#transportStarted` was set BEFORE the subscribe, so a failure was permanent:
 * every later call handed back the same rejected promise without trying again,
 * and the ping timer kept running for a bus this instance was not on. Nothing
 * was reset on shutdown either, so an application that stopped and started
 * again in one process sat silently off the bus.
 */
describe("relay > recovering from a failed or stopped transport", () => {
	function flaky(failures: number) {
		let calls = 0;
		const transport: RelayTransport = {
			publish: async () => {},
			subscribe: async () => {
				calls += 1;
				if (calls <= failures) throw new Error("no route to the bus");
			},
		};
		return { transport, calls: () => calls };
	}

	it("tries again after a failure instead of replaying the rejection", async () => {
		const { transport, calls } = flaky(1);
		const relay = new Relay({ transport });

		await expect(relay.startTransport()).rejects.toThrow("no route to the bus");
		// Redis is back.
		await expect(relay.startTransport()).resolves.toBeUndefined();

		expect(calls()).toBe(2);
	});

	it("still reports the failure to whoever asks about readiness", async () => {
		// Startable again does not mean "nothing happened": the rejection is
		// what a provider deciding whether to boot needs.
		const { transport } = flaky(1);
		const relay = new Relay({ transport });
		await expect(relay.startTransport()).rejects.toThrow();

		await expect(relay.whenTransportReady()).rejects.toThrow(
			"no route to the bus",
		);
	});

	it("re-subscribes after a shutdown", async () => {
		const { transport, calls } = flaky(0);
		const relay = new Relay({ transport });
		await relay.startTransport();
		await relay.shutdown();

		await relay.startTransport();

		expect(calls()).toBe(2);
	});

	it("refuses to answer 'ready' before anything was started", async () => {
		// Resolving here is the one answer that must not be given: it is what a
		// provider awaits to decide the instance may serve.
		const relay = new Relay({
			transport: { publish: async () => {}, subscribe: async () => {} },
		});

		await expect(relay.whenTransportReady()).rejects.toThrow(
			/before startTransport/,
		);
		await expect(relay.whenTransportReady()).rejects.toMatchObject({
			code: "E_RELAY_TRANSPORT_NOT_STARTED",
		});
	});

	it("is ready immediately with no transport at all", async () => {
		// Single-instance is the default and must not be asked to start a bus.
		await expect(new Relay().whenTransportReady()).resolves.toBeUndefined();
	});

	it("disconnects even when unsubscribing fails", async () => {
		// Left in the happy path, a rejecting unsubscribe skipped disconnect and
		// leaked the connection this relay owns.
		let disconnected = false;
		const relay = new Relay({
			transport: {
				publish: async () => {},
				subscribe: async () => {},
				unsubscribe: async () => {
					throw new Error("connection already gone");
				},
				disconnect: async () => {
					disconnected = true;
				},
			},
		});
		await relay.startTransport();

		await expect(relay.shutdown()).rejects.toThrow("already gone");

		expect(disconnected).toBe(true);
	});
});
