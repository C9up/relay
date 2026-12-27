/**
 * The transport that makes a Hub reachable.
 *
 * `Hub` and `SignalRAdapter` were exported and could not run on anything: the
 * adapter parses frames but owns no socket, and nothing registered a negotiate
 * endpoint, a downstream channel or an upstream route. This drives the three
 * routes end to end against a fake router and a fake SSE stream.
 */

import { describe, expect, it } from "vitest";
import { Hub, type HubContext } from "../../src/Hub.js";
import { SignalRAdapter } from "../../src/SignalRAdapter.js";
import {
	type HubHttpContext,
	type HubSseStream,
	registerHubRoutes,
	splitFrames,
} from "../../src/SignalRTransport.js";

const RS = "\x1e";

class ChatHub extends Hub {
	readonly seen: string[] = [];
	connected = 0;
	disconnected: string[] = [];

	override async onConnect(ctx: HubContext): Promise<void> {
		this.connected += 1;
		ctx.send("welcome", { id: ctx.clientId });
	}

	override async onDisconnect(clientId: string): Promise<void> {
		this.disconnected.push(clientId);
	}

	async onSendMessage(ctx: HubContext, data: unknown): Promise<void> {
		this.seen.push(JSON.stringify(data));
		ctx.send("echo", data);
	}
}

/** A router that records handlers so a test can call them directly. */
function fakeRouter() {
	const routes = new Map<string, (ctx: HubHttpContext) => Promise<void>>();
	return {
		routes,
		get(path: string, handler: (ctx: HubHttpContext) => Promise<void>) {
			routes.set(`GET ${path}`, handler);
			return { path };
		},
		post(path: string, handler: (ctx: HubHttpContext) => Promise<void>) {
			routes.set(`POST ${path}`, handler);
			return { path };
		},
	};
}

/** An SSE stream that records what was written. */
function fakeSse(): HubSseStream & {
	frames: string[];
	closers: Array<() => void>;
} {
	const frames: string[] = [];
	const closers: Array<() => void> = [];
	let open = true;
	return {
		id: "sse-1",
		frames,
		closers,
		isOpen: () => open,
		async send(_event, data) {
			frames.push(String(data));
			return true;
		},
		onClose(cb) {
			closers.push(cb);
		},
		async end() {
			open = false;
			for (const cb of closers) cb();
		},
	};
}

function context(
	url: string,
	raw = "",
): HubHttpContext & {
	body: unknown;
	code: number;
	sse: ReturnType<typeof fakeSse>;
} {
	const sse = fakeSse();
	const ctx = {
		body: undefined as unknown,
		code: 200,
		sse,
		request: {
			// As Ream's Request does: the query string only when asked for.
			url: (includeQueryString?: boolean) =>
				includeQueryString === true ? url : (url.split("?")[0] ?? url),
			raw: () => raw,
		},
		response: {
			status(code: number) {
				ctx.code = code;
				return {
					json(body: unknown) {
						ctx.body = body;
					},
				};
			},
			json(body: unknown) {
				ctx.body = body;
			},
			async sse() {
				return sse;
			},
		},
		auth: { isAuthenticated: true, user: { id: "u1" } },
	};
	return ctx;
}

function mount(hub: ChatHub) {
	const router = fakeRouter();
	const adapter = new SignalRAdapter(hub);
	registerHubRoutes(router, { path: "/hubs/chat", hub, adapter });
	return { router, adapter };
}

const HANDSHAKE = `${JSON.stringify({ protocol: "json", version: 1 })}${RS}`;

async function connectedClient(hub: ChatHub) {
	const { router, adapter } = mount(hub);
	const neg = context("/hubs/chat/negotiate");
	await router.routes.get("POST /hubs/chat/negotiate")?.(neg);
	const { connectionToken } = neg.body as { connectionToken: string };

	const stream = context(`/hubs/chat?id=${connectionToken}`);
	await router.routes.get("GET /hubs/chat")?.(stream);
	return { router, adapter, connectionToken, stream };
}

describe("relay > SignalR transport", () => {
	it("encodes an event once for all the clients it goes to", async () => {
		class NewsHub extends ChatHub {
			encoded = 0;
			#payload(text: string) {
				return {
					toJSON: () => {
						this.encoded += 1;
						return { text };
					},
				};
			}
			async onPublish(ctx: HubContext, text: string): Promise<void> {
				ctx.broadcast("news", this.#payload(text));
			}
			async onRoom(ctx: HubContext, text: string): Promise<void> {
				ctx.joinGroup("room");
				ctx.group("room").send("said", this.#payload(text));
			}
		}
		const hub = new NewsHub();
		const { router } = mount(hub);
		const streams = [];
		let token = "";
		for (let i = 0; i < 3; i++) {
			const neg = context("/hubs/chat/negotiate");
			await router.routes.get("POST /hubs/chat/negotiate")?.(neg);
			token = (neg.body as { connectionToken: string }).connectionToken;
			const stream = context(`/hubs/chat?id=${token}`);
			await router.routes.get("GET /hubs/chat")?.(stream);
			await router.routes.get("POST /hubs/chat")?.(
				context(`/hubs/chat?id=${token}`, HANDSHAKE),
			);
			streams.push(stream);
		}
		const invoke = async (target: string, text: string) => {
			const frame = JSON.stringify({ type: 1, target, arguments: [text] }) + RS;
			await router.routes.get("POST /hubs/chat")?.(
				context(`/hubs/chat?id=${token}`, frame),
			);
		};
		const event = (target: string, text: string) =>
			JSON.stringify({ type: 1, target, arguments: [{ text }] }) + RS;

		// Two events in a row do not share a frame.
		await invoke("publish", "one");
		await invoke("publish", "two");
		expect(hub.encoded).toBe(2);
		for (const { sse } of streams) {
			expect(sse.frames.slice(-2)).toEqual([
				event("news", "one"),
				event("news", "two"),
			]);
		}

		await invoke("room", "hello");
		expect(hub.encoded).toBe(3);
		expect(streams[2]?.sse.frames.at(-1)).toBe(event("said", "hello"));
		expect(streams[0]?.sse.frames.at(-1)).toBe(event("news", "two"));
	});

	it("negotiates a connection token", async () => {
		const { router } = mount(new ChatHub());
		const ctx = context("/hubs/chat/negotiate");

		await router.routes.get("POST /hubs/chat/negotiate")?.(ctx);

		const body = ctx.body as { connectionId: string; connectionToken: string };
		expect(body.connectionId).toBeTruthy();
		expect(body.connectionToken).toBeTruthy();
		expect(body.connectionToken).not.toBe(body.connectionId);
	});

	it("runs onConnect once the handshake is answered, never before", async () => {
		const hub = new ChatHub();
		const { router, connectionToken, stream } = await connectedClient(hub);
		// The stream is open, the handshake is not done: nothing may be sent,
		// or the SignalR client refuses the connection.
		expect(hub.connected).toBe(0);
		expect(stream.sse.frames).toHaveLength(0);

		await router.routes.get("POST /hubs/chat")?.(
			context(`/hubs/chat?id=${connectionToken}`, HANDSHAKE),
		);

		expect(hub.connected).toBe(1);
		// The handshake reply first, then what onConnect sent.
		expect(stream.sse.frames[0]).toBe(`{}${RS}`);
		expect(stream.sse.frames[1]).toContain("welcome");
	});

	it("refuses a stream with no negotiated token, before upgrading", async () => {
		const { router } = mount(new ChatHub());
		const ctx = context("/hubs/chat?id=not-a-token");

		await router.routes.get("GET /hubs/chat")?.(ctx);

		expect(ctx.code).toBe(400);
		expect(ctx.sse.frames).toHaveLength(0);
	});

	it("carries an invocation up and the answer back down", async () => {
		const hub = new ChatHub();
		const { router, connectionToken, stream } = await connectedClient(hub);
		const invocation =
			JSON.stringify({
				type: 1,
				target: "sendMessage",
				arguments: [{ text: "bonjour" }],
			}) + RS;

		const post = context(
			`/hubs/chat?id=${connectionToken}`,
			HANDSHAKE + invocation,
		);
		await router.routes.get("POST /hubs/chat")?.(post);

		expect(post.code).toBe(200);
		expect(hub.seen).toEqual(['{"text":"bonjour"}']);
		// welcome + handshake ack + the echo the handler pushed
		expect(stream.sse.frames.join("")).toContain("echo");
	});

	it("drops the client when the stream closes", async () => {
		const hub = new ChatHub();
		const { stream } = await connectedClient(hub);

		await stream.sse.end();

		expect(hub.disconnected).toHaveLength(1);
		expect(hub.stats().clients).toBe(0);
	});

	it("ends a stream that refused a frame, so the client reconnects", async () => {
		const hub = new ChatHub();
		const { router, connectionToken, stream } = await connectedClient(hub);
		await router.routes.get("POST /hubs/chat")?.(
			context(`/hubs/chat?id=${connectionToken}`, HANDSHAKE),
		);
		// The client stopped reading: ream's stream is still open, its buffer
		// is full, and every write now answers false and discards the frame.
		stream.sse.send = async () => false;

		const invocation =
			JSON.stringify({
				type: 1,
				target: "sendMessage",
				arguments: [{ text: "lost" }],
			}) + RS;
		await router.routes.get("POST /hubs/chat")?.(
			context(`/hubs/chat?id=${connectionToken}`, invocation),
		);
		await new Promise((resolve) => setTimeout(resolve, 10));

		expect(stream.sse.isOpen()).toBe(false);
		expect(hub.disconnected).toHaveLength(1);
		expect(hub.stats().clients).toBe(0);
	});

	it("refuses an upstream post with no negotiated token", async () => {
		const { router } = mount(new ChatHub());
		const ctx = context("/hubs/chat", HANDSHAKE);

		await router.routes.get("POST /hubs/chat")?.(ctx);

		expect(ctx.code).toBe(400);
	});
});

describe("relay > splitFrames", () => {
	it("splits a batch on the record separator, keeping it", () => {
		expect(splitFrames(`{"a":1}${RS}{"b":2}${RS}`)).toEqual([
			`{"a":1}${RS}`,
			`{"b":2}${RS}`,
		]);
	});

	it("treats a separator-less body as one frame rather than dropping it", () => {
		// The adapter reports the protocol error better than silence would.
		expect(splitFrames('{"a":1}')).toEqual([`{"a":1}${RS}`]);
	});

	it("returns nothing for an empty body", () => {
		expect(splitFrames("")).toEqual([]);
	});
});

describe("relay > SignalR transport ownership", () => {
	/**
	 * The connectionToken travels in a query string — SignalR's own design — so
	 * it reaches access logs, proxies and `Referer` headers. The frames a POST
	 * carries are dispatched with the auth recorded when the STREAM opened, so
	 * holding the token was an invocation as somebody else.
	 */
	it("refuses an upstream POST from another user", async () => {
		const hub = new ChatHub();
		const { router, connectionToken } = await connectedClient(hub);

		const attacker = context(`/hubs/chat?id=${connectionToken}`, HANDSHAKE);
		attacker.auth = { isAuthenticated: true, user: { id: "mallory" } };
		await router.routes.get("POST /hubs/chat")?.(attacker);

		expect(attacker.code).toBe(403);
		expect(attacker.body).toEqual({
			error: {
				code: "E_RELAY_NOT_OWNER",
				message: "This connection belongs to another user.",
			},
		});
		expect(hub.seen).toEqual([]);
	});

	it("refuses a stream opened on someone else's token", async () => {
		const hub = new ChatHub();
		const { router, connectionToken } = await connectedClient(hub);

		const attacker = context(`/hubs/chat?id=${connectionToken}`);
		attacker.auth = { isAuthenticated: true, user: { id: "mallory" } };
		await router.routes.get("GET /hubs/chat")?.(attacker);

		expect(attacker.code).toBe(403);
		expect(attacker.sse.frames).toEqual([]);
	});

	it("lets the owner keep talking on their own connection", async () => {
		const hub = new ChatHub();
		const { router, connectionToken } = await connectedClient(hub);

		const own = context(
			`/hubs/chat?id=${connectionToken}`,
			`${HANDSHAKE}${JSON.stringify({
				type: 1,
				target: "sendMessage",
				arguments: [{ text: "hi" }],
			})}${RS}`,
		);
		await router.routes.get("POST /hubs/chat")?.(own);

		expect(own.code).toBe(200);
		expect(hub.seen).toEqual([JSON.stringify({ text: "hi" })]);
	});
});

describe("relay > a token's first use is held to whoever negotiated it", () => {
	/**
	 * Before any connection exists there was nobody to compare with, so the
	 * first request presenting a token owned it: a token read between the
	 * victim's negotiate and its connect opened the connection as the
	 * attacker, and the victim's own connect was then the one refused.
	 */
	async function negotiated(auth: HubHttpContext["auth"]) {
		const hub = new ChatHub();
		const { router } = mount(hub);
		const neg = context("/hubs/chat/negotiate");
		neg.auth = auth;
		await router.routes.get("POST /hubs/chat/negotiate")?.(neg);
		const token = Reflect.get(Object(neg.body), "connectionToken");
		if (typeof token !== "string") throw new Error("no token");
		return { hub, router, token };
	}

	it("refuses another user's first stream on the token", async () => {
		const { hub, router, token } = await negotiated({
			isAuthenticated: true,
			user: { id: "u1" },
		});
		const attacker = context(`/hubs/chat?id=${token}`);
		attacker.auth = { isAuthenticated: true, user: { id: "mallory" } };
		await router.routes.get("GET /hubs/chat")?.(attacker);
		expect(attacker.code).toBe(403);
		expect(hub.stats().clients).toBe(0);

		const owner = context(`/hubs/chat?id=${token}`);
		await router.routes.get("GET /hubs/chat")?.(owner);
		expect(owner.code).toBe(200);
		expect(hub.stats().clients).toBe(1);
	});

	it("refuses an anonymous first stream on a user's token, and the reverse", async () => {
		const users = await negotiated({
			isAuthenticated: true,
			user: { id: "u1" },
		});
		const anonymous = context(`/hubs/chat?id=${users.token}`);
		anonymous.auth = { isAuthenticated: false };
		await users.router.routes.get("GET /hubs/chat")?.(anonymous);
		expect(anonymous.code).toBe(403);

		const guests = await negotiated({ isAuthenticated: false });
		const signedIn = context(`/hubs/chat?id=${guests.token}`);
		await guests.router.routes.get("GET /hubs/chat")?.(signedIn);
		expect(signedIn.code).toBe(403);
		const guest = context(`/hubs/chat?id=${guests.token}`);
		guest.auth = { isAuthenticated: false };
		await guests.router.routes.get("GET /hubs/chat")?.(guest);
		expect(guest.code).toBe(200);
	});

	it("refuses another user's upstream POST before any stream is open", async () => {
		const { hub, router, token } = await negotiated({
			isAuthenticated: true,
			user: { id: "u1" },
		});
		const attacker = context(`/hubs/chat?id=${token}`, HANDSHAKE);
		attacker.auth = { isAuthenticated: true, user: { id: "mallory" } };
		await router.routes.get("POST /hubs/chat")?.(attacker);
		expect(attacker.code).toBe(403);
		expect(hub.seen).toEqual([]);
	});

	it("refuses a token negotiated with no identity on record: fail closed", async () => {
		const hub = new ChatHub();
		const { router, adapter } = mount(hub);
		const { connectionToken } = adapter.negotiate("direct");
		const ctx = context(`/hubs/chat?id=${connectionToken}`);
		await router.routes.get("GET /hubs/chat")?.(ctx);
		expect(ctx.code).toBe(403);
	});
});

describe("relay > SignalR transport ownership with numeric user ids", () => {
	/** A connection negotiated and opened by user `id`, numeric as atlas keys are. */
	async function openedBy(id: unknown) {
		const hub = new ChatHub();
		const { router } = mount(hub);
		const neg = context("/hubs/chat/negotiate");
		neg.auth = { isAuthenticated: true, user: { id } };
		await router.routes.get("POST /hubs/chat/negotiate")?.(neg);
		const connectionToken = String(
			Reflect.get(Object(neg.body), "connectionToken"),
		);
		const stream = context(`/hubs/chat?id=${connectionToken}`);
		stream.auth = { isAuthenticated: true, user: { id } };
		await router.routes.get("GET /hubs/chat")?.(stream);
		return { hub, router, connectionToken, stream };
	}

	const invoke = `${HANDSHAKE}${JSON.stringify({
		type: 1,
		target: "sendMessage",
		arguments: [{ text: "hi" }],
	})}${RS}`;

	it("refuses another numeric user posting on the victim's token", async () => {
		const { hub, router, connectionToken, stream } = await openedBy(1);
		const before = stream.sse.frames.length;

		const attacker = context(`/hubs/chat?id=${connectionToken}`, invoke);
		attacker.auth = { isAuthenticated: true, user: { id: 2 } };
		await router.routes.get("POST /hubs/chat")?.(attacker);

		expect(attacker.code).toBe(403);
		expect(attacker.body).toMatchObject({
			error: { code: "E_RELAY_NOT_OWNER" },
		});
		expect(hub.seen).toEqual([]);
		expect(stream.sse.frames).toHaveLength(before);
	});

	it("lets the numeric owner post on their own connection", async () => {
		const { hub, router, connectionToken } = await openedBy(1);

		const own = context(`/hubs/chat?id=${connectionToken}`, invoke);
		own.auth = { isAuthenticated: true, user: { id: 1 } };
		await router.routes.get("POST /hubs/chat")?.(own);

		expect(own.code).toBe(200);
		expect(hub.seen).toEqual([JSON.stringify({ text: "hi" })]);
	});

	it("refuses an authenticated request with no usable id rather than treating it as anonymous", async () => {
		const hub = new ChatHub();
		const { router } = mount(hub);
		const neg = context("/hubs/chat/negotiate");
		neg.auth = { isAuthenticated: false };
		await router.routes.get("POST /hubs/chat/negotiate")?.(neg);
		const connectionToken = String(
			Reflect.get(Object(neg.body), "connectionToken"),
		);
		const stream = context(`/hubs/chat?id=${connectionToken}`);
		stream.auth = { isAuthenticated: false };
		await router.routes.get("GET /hubs/chat")?.(stream);

		const idless = context(`/hubs/chat?id=${connectionToken}`, invoke);
		idless.auth = { isAuthenticated: true, user: { id: { nested: 1 } } };
		await router.routes.get("POST /hubs/chat")?.(idless);

		expect(idless.code).toBe(403);
		expect(hub.seen).toEqual([]);
	});
});

describe("relay > SignalR transport connection lifecycle", () => {
	it("does not let a stale stream's close tear down the one that replaced it", async () => {
		const hub = new ChatHub();
		const { router, connectionToken, stream } = await connectedClient(hub);

		// A reconnect that opens before the old socket finished closing.
		const reconnect = context(`/hubs/chat?id=${connectionToken}`);
		await router.routes.get("GET /hubs/chat")?.(reconnect);
		await stream.sse.end();

		// Unguarded, the stale close unregistered the live client and dropped
		// its token, leaving an open socket that could receive nothing.
		expect(hub.stats().clients).toBe(1);
		expect(reconnect.sse.isOpen()).toBe(true);
	});

	/**
	 * A Close from the client is the client saying it is done. The adapter
	 * answers it with nothing — correctly; the protocol asks for no reply — so
	 * watching only the outbound frames left the stream open until the socket
	 * happened to drop.
	 */
	it("closes the stream when the client sends a Close", async () => {
		const hub = new ChatHub();
		const { router, connectionToken, stream } = await connectedClient(hub);

		const bye = context(
			`/hubs/chat?id=${connectionToken}`,
			`${JSON.stringify({ type: 7 })}${RS}`,
		);
		await router.routes.get("POST /hubs/chat")?.(bye);

		expect(stream.sse.isOpen()).toBe(false);
		expect(hub.stats().clients).toBe(0);
		expect(hub.disconnected).toHaveLength(1);
	});
});
