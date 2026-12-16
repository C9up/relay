/**
 * Two ream applications, each with its own relay, on one real Redis: a hub
 * send made on instance A reaches the clients connected to instance B, over
 * WebSockets and over Server-Sent Events, through stock `@microsoft/signalr`
 * clients. Then Redis drops every connection, and delivery has to come back
 * on its own.
 *
 * Needs a Redis server on REDIS_TEST_URL. CI starts one (relay-ci.yml) and
 * this suite refuses to run there without it. Outside CI, with no URL,
 * vitest.config.ts leaves the file out of the run and says so, so nothing
 * reads as a skipped pass.
 */

import { QuasarConnection, QuasarManager } from "@c9up/quasar";
import { Ignitor } from "@c9up/ream";
import { createHyperServerFactory } from "@c9up/ream/bootstrap";
import {
	HttpTransportType,
	type HubConnection,
	HubConnectionBuilder,
	LogLevel,
} from "@microsoft/signalr";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Hub, type HubContext } from "../../src/Hub.js";
import { RedisRelayTransport } from "../../src/RedisRelayTransport.js";
import { Relay, type RelaySseStream } from "../../src/Relay.js";
import { SignalRAdapter } from "../../src/SignalRAdapter.js";
import { registerHubRoutes } from "../../src/SignalRTransport.js";

const url = process.env.REDIS_TEST_URL;
if (url === undefined && process.env.CI !== undefined) {
	throw new Error(
		"REDIS_TEST_URL is not set: relay's CI starts a Redis service for this suite.",
	);
}

class RoomHub extends Hub {
	async onJoin(ctx: HubContext, room: string): Promise<string> {
		ctx.joinGroup(`room:${room}`);
		return `joined ${room}`;
	}

	async onSay(ctx: HubContext, room: string, text: string): Promise<void> {
		ctx.group(`room:${room}`).send("said", { text });
	}
}

interface Instance {
	ignitor: Ignitor;
	relay: Relay;
	connection: QuasarConnection;
	base: string;
}

/** Waits until `check` holds, or fails with `what` after `ms`. */
async function until(
	check: () => boolean,
	what: string,
	ms = 10_000,
): Promise<void> {
	const deadline = Date.now() + ms;
	while (!check()) {
		if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 25));
	}
}

if (url !== undefined) {
	describe("relay > hub sends across two instances on one Redis", () => {
		const instances: Instance[] = [];
		const open: HubConnection[] = [];
		let admin: QuasarConnection;
		// One channel per run, so two runs on one server never hear each other.
		const channel = `relay-test::${process.pid}::${Date.now()}`;

		async function start(name: string): Promise<Instance> {
			const serverFactory = createHyperServerFactory();
			const connection = new QuasarConnection(name, { url });
			const relay = new Relay({
				transport: new RedisRelayTransport(connection),
				transportChannel: channel,
			});
			const hub = new RoomHub();
			relay.hub("/hubs/rooms", hub);
			const ignitor: Ignitor = await new Ignitor({
				port: 0,
				gracefulShutdown: false,
				serverFactory,
			})
				.routes((router) => {
					registerHubRoutes(
						router,
						{ path: "/hubs/rooms", hub, adapter: new SignalRAdapter(hub) },
						{ webSockets: () => ignitor.getServer().supportsWebSockets() },
					);
				})
				.httpServer()
				.start();
			await relay.startTransport();
			const instance = {
				ignitor,
				relay,
				connection,
				base: `http://127.0.0.1:${await ignitor.port()}`,
			};
			instances.push(instance);
			return instance;
		}

		async function connect(
			instance: Instance,
			transport: HttpTransportType,
		): Promise<HubConnection> {
			const connection = new HubConnectionBuilder()
				.withUrl(`${instance.base}/hubs/rooms`, { transport })
				.configureLogging(LogLevel.None)
				.build();
			await connection.start();
			open.push(connection);
			return connection;
		}

		function heardBy(connection: HubConnection): unknown[] {
			const heard: unknown[] = [];
			connection.on("said", (payload: unknown) => {
				heard.push(payload);
			});
			return heard;
		}

		let a: Instance;
		let b: Instance;

		beforeAll(async () => {
			admin = new QuasarConnection("admin", { url });
			a = await start("a");
			b = await start("b");
		});

		afterAll(async () => {
			await Promise.all(open.map((connection) => connection.stop()));
			for (const instance of instances) {
				await instance.relay.shutdown();
				await instance.ignitor.stop();
				await instance.connection.quit();
			}
			await admin?.quit();
		});

		it("delivers a group send made on A to a WebSocket and an SSE client on B", {
			timeout: 30_000,
		}, async () => {
			const sender = await connect(a, HttpTransportType.WebSockets);
			const onSocket = await connect(b, HttpTransportType.WebSockets);
			const onStream = await connect(b, HttpTransportType.ServerSentEvents);
			const outsider = await connect(b, HttpTransportType.WebSockets);
			expect(await onSocket.invoke("join", "kitchen")).toBe("joined kitchen");
			expect(await onStream.invoke("join", "kitchen")).toBe("joined kitchen");
			const socketHeard = heardBy(onSocket);
			const streamHeard = heardBy(onStream);
			const outsiderHeard = heardBy(outsider);

			await sender.invoke("say", "kitchen", "from A");

			await until(
				() => socketHeard.length > 0 && streamHeard.length > 0,
				"B's clients to hear A's send",
			);
			expect(socketHeard).toEqual([{ text: "from A" }]);
			expect(streamHeard).toEqual([{ text: "from A" }]);
			expect(outsiderHeard).toEqual([]);
		});

		it("delivers again once Redis has dropped every connection", {
			timeout: 30_000,
		}, async () => {
			const sender = await connect(a, HttpTransportType.WebSockets);
			const listener = await connect(b, HttpTransportType.WebSockets);
			await listener.invoke("join", "after-restart");
			const heard = heardBy(listener);

			// Every client but this one: both instances' command and subscriber
			// sockets go, as they do when the server restarts.
			await admin.ioConnection.call("CLIENT", "KILL", "SKIPME", "yes");
			await until(
				() =>
					[a, b].every(
						(instance) =>
							instance.connection.status === "ready" &&
							instance.connection.subscriberStatus === "ready",
					),
				"both instances to reconnect to Redis",
			);
			// ioredis resubscribes after reconnecting; the channel is live once
			// Redis counts both instances on it again.
			let subscribers = 0;
			const deadline = Date.now() + 10_000;
			while (subscribers < 2 && Date.now() < deadline) {
				const reply: unknown = await admin.ioConnection.call(
					"PUBSUB",
					"NUMSUB",
					channel,
				);
				subscribers = Array.isArray(reply) ? Number(reply[1]) : 0;
				if (subscribers < 2) await new Promise((r) => setTimeout(r, 25));
			}
			expect(subscribers).toBe(2);

			await sender.invoke("say", "after-restart", "back");
			await until(() => heard.length > 0, "B to hear A after the reconnect");
			expect(heard).toEqual([{ text: "back" }]);
		});
	});
}

if (url !== undefined) {
	describe("relay > an instance that only listens, after Redis dropped it for good", () => {
		const channel = `relay-test::listener::${process.pid}::${Date.now()}`;
		// Its sockets are found by this name to be killed, and nothing else is.
		const listenerName = `relay-listener-${process.pid}-${Date.now()}`;
		let admin: QuasarConnection;
		let speaker: QuasarConnection;
		// A retry strategy that gives up at once: the first drop ends the
		// connection for good, as a long outage does with quasar's generated
		// config, and the manager hands out a fresh one afterwards.
		const manager = new QuasarManager({
			connection: "main",
			connections: {
				main: { url, connectionName: listenerName, retryStrategy: () => null },
			},
		});
		const relays: Relay[] = [];

		afterAll(async () => {
			for (const relay of relays) await relay.shutdown();
			await manager.quitAll();
			await speaker?.quit();
			await admin?.quit();
		});

		function stream(): RelaySseStream & { events: string[] } {
			const events: string[] = [];
			return {
				id: "listener",
				events,
				isOpen: () => true,
				async send(event) {
					events.push(event);
					return true;
				},
				onClose() {},
				async end() {},
			};
		}

		it("hears the others again without publishing anything itself", {
			timeout: 30_000,
		}, async () => {
			admin = new QuasarConnection("admin", { url });
			speaker = new QuasarConnection("speaker", { url });
			const a = new Relay({
				transport: new RedisRelayTransport(speaker),
				transportChannel: channel,
			});
			const b = new Relay({
				transport: new RedisRelayTransport(() => manager.connection("main")),
				transportChannel: channel,
			});
			relays.push(a, b);
			b.authorize("news/*", () => true);
			await a.startTransport();
			await b.startTransport();
			const sse = stream();
			const connected = b.connect(sse, {});
			if (connected.outcome !== "ok") throw new Error("connect failed");
			expect(await b.subscribe(connected.uid, "news/1", {})).toEqual({
				ok: true,
			});
			const dropped = manager.connection("main");

			const list: unknown = await admin.ioConnection.call("CLIENT", "LIST");
			const ids = String(list)
				.split("\n")
				.filter((line) => line.includes(` name=${listenerName} `))
				.map((line) => /\bid=(\d+)/.exec(line)?.[1])
				.filter((id): id is string => id !== undefined);
			expect(ids.length).toBeGreaterThan(0);
			for (const id of ids)
				await admin.ioConnection.call("CLIENT", "KILL", "ID", id);
			await until(() => dropped.status === "end", "B's connection to end");

			// Only A publishes from here on.
			await until(() => {
				a.broadcast("news/1", { n: 1 });
				return sse.events.includes("news/1");
			}, "B to hear A again");
		});
	});
}
