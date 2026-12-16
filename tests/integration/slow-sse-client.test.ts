/**
 * A client that stops reading, on the native server.
 *
 * ream's stream keeps a bounded number of frames for a client; past that,
 * `send` resolves false and the frame is gone. The relay used to keep such a
 * client subscribed: in the audit probe it got 436 of 4000 broadcasts, stayed
 * connected and was never told. Now its stream is ended, so it reconnects.
 */

import { connect, type Socket } from "node:net";
import { Ignitor } from "@c9up/ream";
import { createHyperServerFactory } from "@c9up/ream/bootstrap";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Relay } from "../../src/Relay.js";

/** A raw SSE client over TCP, so that it can stop reading. */
function sseClient(port: number) {
	const socket: Socket = connect(port, "127.0.0.1");
	let tail = "";
	let uid: string | undefined;
	let frames = 0;
	let ended = false;
	socket.setEncoding("utf8");
	socket.on("data", (chunk: string) => {
		const scan = tail + chunk;
		for (const match of scan.matchAll(/event: feed\n/g)) {
			if (match.index + match[0].length > tail.length) frames++;
		}
		uid ??= /"uid":"([^"]+)"/.exec(scan)?.[1];
		tail = scan.slice(-64);
	});
	socket.on("close", () => {
		ended = true;
	});
	socket.write(
		"GET /__relay/events HTTP/1.1\r\nHost: x\r\nAccept: text/event-stream\r\n\r\n",
	);
	return {
		socket,
		uid: () => uid,
		frames: () => frames,
		ended: () => ended,
	};
}

async function until(
	what: string,
	check: () => boolean,
	timeoutMs = 10_000,
): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!check()) {
		if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
}

describe("relay > a client that stops reading, on the native server", () => {
	let ignitor: Ignitor;
	let port = 0;
	const relay = new Relay({ allowUnauthorizedChannels: true });
	const sockets: Socket[] = [];

	beforeAll(async () => {
		ignitor = await new Ignitor({
			port: 0,
			gracefulShutdown: false,
			serverFactory: createHyperServerFactory(),
		})
			.routes((router) => {
				// The events route of RelayProvider, without the auth it reads.
				router.get("/__relay/events", async (ctx) => {
					const sse = await ctx.response.sse();
					if (relay.connect(sse, {}).outcome !== "ok") await sse.end();
				});
			})
			.httpServer()
			.start();
		port = await ignitor.port();
	});

	afterAll(async () => {
		for (const socket of sockets) socket.destroy();
		await relay.shutdown();
		await ignitor.stop();
	});

	it("is disconnected once its stream is full, and the others get everything", async () => {
		const slow = sseClient(port);
		const fast = sseClient(port);
		sockets.push(slow.socket, fast.socket);
		await until("both uids", () => !!slow.uid() && !!fast.uid());
		const slowUid = slow.uid() ?? "";
		const fastUid = fast.uid() ?? "";
		expect(await relay.subscribe(slowUid, "feed", {})).toEqual({ ok: true });
		expect(await relay.subscribe(fastUid, "feed", {})).toEqual({ ok: true });
		slow.socket.pause();

		const warnings: string[] = [];
		const original = process.stderr.write.bind(process.stderr);
		process.stderr.write = (chunk: string | Uint8Array): boolean => {
			warnings.push(String(chunk));
			return true;
		};
		const payload = { blob: "x".repeat(16 * 1024) };
		const count = 2000;
		try {
			for (let i = 0; i < count; i++) {
				relay.broadcast("feed", payload);
				// Let the server write, so the fast client keeps up as a reading
				// client does.
				if (i % 50 === 0)
					await new Promise((resolve) => setTimeout(resolve, 5));
			}
			await until(
				"the slow client to be dropped",
				() => !relay.getSubscribersFor("feed").includes(slowUid),
			);
		} finally {
			process.stderr.write = original;
		}

		expect(relay.getSubscribersFor("feed")).toEqual([fastUid]);
		expect(warnings.join("")).toContain(`delivery to ${slowUid}`);
		await until(
			"the fast client to get every frame",
			() => fast.frames() === count,
		);
		// Reading again, the slow client finds its stream ended: its
		// EventSource would reconnect.
		slow.socket.resume();
		await until("the slow stream to end", () => slow.ended());
		expect(slow.frames()).toBeLessThan(count);
	}, 30_000);
});
