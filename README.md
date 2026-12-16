# @c9up/relay

> Realtime client transport for the Ream framework — SSE event streams and
> SignalR hubs over WebSockets or SSE.

### Which transports run

- the **event stream** — `authorize` / `broadcast` / `on`, over Server-Sent
  Events, on the three routes `relay.registerRoutes()` declares (call it from a
  preload such as `start/routes.ts`; the provider declares no route itself);
- **hubs** — `relay.hub('/hubs/chat', new ChatHub())` registers SignalR's
  negotiate, WebSocket, downstream and upstream routes. A stock
  `@microsoft/signalr` client speaks to it unchanged, over
  `HttpTransportType.WebSockets` or `HttpTransportType.ServerSentEvents`.

`negotiate` announces WebSockets only when the server under the application
can upgrade — ream's `server.supportsWebSockets()`, true once its native
server listens (ream 0.2.32 or later) — and Server-Sent Events always. On an
older ream, or another host, hubs run over SSE alone. The socket and the SSE
stream share the hub's path.

A hub's `useGuards()` is what it takes to connect: negotiate, the stream and
the socket's handshake answer a client the guards refuse with `401` or `403`,
before anything opens. Every invocation is checked again — against the
handshake's auth over a socket (the only request a socket has), against the
POST that carries it over SSE — and one the guards refuse ends the connection.
`hub.disconnectUser(id)` ends the connections of a user who logs out.

Part of **[Ream](https://github.com/C9up/ream)** — a Rust-powered Node.js framework. Independent, publishable package.

## Installation

```bash
pnpm add @c9up/relay
```

`ream add @c9up/relay` installs it, registers the provider and writes
`config/relay.ts`. To do it by hand:

```ts
// reamrc.ts
providers: [
  () => import('@c9up/relay/provider'),
]
```

## Usage

`POST /__relay/subscribe` and `POST /__relay/unsubscribe` read `{ uid, channel }`
from a JSON body, and ream parses one only where its body parser runs. Keep it in
the router middleware of `start/kernel.ts`, as the web starter kit does, and send
`content-type: application/json`:

```ts
router.use([
  () => import('@c9up/ream/bodyparser_middleware'),
  // ...
])
```

Without it the body reads as `{}` and every subscribe answers
`400 E_RELAY_BAD_REQUEST`. The hub routes read the raw body and need nothing.

Running more than one instance? A broadcast only reaches the SSE clients of the
instance that made it, unless you give relay a bus:

```ts
// config/relay.ts
import { defineConfig, transports } from '@c9up/relay'

export default defineConfig({
  transport: { driver: transports.redis({ connection: 'main' }) },
})
```

`transport` takes `{ driver, channel? }`, and `null` for no bus at all. The
channel is what every instance publishes on and listens to — leave it out and
it is `relay::broadcast`. Passing the driver on its own
(`transport: transports.redis(…)`, with `transportChannel` beside it) is the
form this config had before and still resolves.

Give each application its own channel when several share one Redis server.
Pub/sub ignores the connection's `keyPrefix` and database number, so two
applications on the default channel receive each other's broadcasts.

With a bus, a `subscribe` or `unsubscribe` may land on any instance: the one it
reaches authorizes it, then relays it to the instance holding the stream, which
applies it only if the requester is the user and session that opened the stream
and the stream is under `maxChannelsPerClient`.

A hub connection lives on the instance that negotiated it, so route a client's
hub requests to one instance (sticky sessions on the hub paths: the negotiate,
then the socket, or the stream and its posts). What a hub sends to a group or
to everyone crosses the bus: every instance delivers it to the members it
holds, as SignalR's Redis backplane does.

### Keeping a stream alive

An SSE connection carrying no traffic is indistinguishable from a hung one to
everything between the client and the process: nginx closes an idle upstream at
sixty seconds by default, and most load balancers and mobile networks are less
patient still. The client reconnects, so the symptom is not silence but a
connection that drops and reopens forever, losing whatever was published in
between. `pingInterval` is what stops that — off by default, in milliseconds:

```ts
export default defineConfig({
  pingInterval: 30_000,
})
```

The frames go out on the `$$relay/ping` event, which no application channel can
collide with. Browser clients using `EventSource` never see them unless they
add a listener for that name.

A client that stops reading is not kept. ream's stream holds a bounded number
of frames for it (256); once they are all waiting, the next frame cannot be
written, and relay ends the stream with a warning on stderr rather than let the
client miss events without knowing. Its `EventSource` reconnects; resync what
it may have missed on `connect`. Hub connections over Server-Sent Events get
the same rule.

### Channels nobody authorized

`allowUnauthorizedChannels` is `false`, so a channel with no `authorize(...)`
covering it refuses subscribers. Set it to `true` to serve them instead.

### Channel names

A channel is the SSE `event:` name its frames arrive under, so a subscribe is
refused with `400 E_RELAY_BAD_REQUEST` when the name holds a control character
(CR, LF, NUL, tab, DEL…) or is one of the stream's own event names —
`connected`, `error` and `$$relay/ping` — and `authorize()` throws on such a
pattern. A name longer than 256 characters answers `E_RELAY_CHANNEL_TOO_LONG`.

## Entry points

- `@c9up/relay` — main API
- `@c9up/relay/provider` — Ream IoC provider
- `@c9up/relay/services/main` — container service accessor
- `@c9up/relay/testing` — test fakes & helpers

## License

MIT
