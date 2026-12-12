# Parity with the JavaScript clients

How far each layer follows its JavaScript counterpart, and which differences are on purpose. Module docs name the JS version each layer follows, and doc comments name each item's counterpart.

Most deliberate differences come from two Rust choices. Every queue is bounded, so a full queue waits instead of growing. And the application reads events from a receiver in its own loop instead of registering callbacks.

## sioc and socket.io-client

`Client` plays the JS `Manager`, and a `SocketSender` and `SocketReceiver` pair plays one `Socket`.

### Implemented

- Namespaces multiplexed over one Engine.IO session, with `Client::connect` or `client.socket(ns).auth(&value).connect()` for `manager.socket(nsp, { auth })` followed by `socket.connect()`.
- Events, acks in both directions, and binary attachments, typed by the derive macros.
- Ack timeouts through `AckHandle::timeout`, like `socket.timeout(ms).emit(...)`.
- Reconnection with the same backoff options: attempts, delay, maximum delay, and randomization factor. CONNECT goes out again for every open namespace after a reconnection.
- The `path`, `timeout`, and `transports` options, as `ClientBuilder::path`, `ClientBuilder::timeout`, and `ClientBuilder::transport`.
- `multiplex: false`, as a separate `Client` per namespace.

### Not implemented

- `volatile`, `compress`, and the `retries` and `ackTimeout` options.
- Connection state recovery, so a reconnection always starts a new socket.
- An `auth` callback that runs again on each reconnection.
- `onAnyOutgoing`. Every incoming event already arrives through `recv`, which covers `onAny`.

### Different on purpose

| Behavior | socket.io-client | sioc | Reason |
| --- | --- | --- | --- |
| A full receiver | Runs handlers as packets arrive, without a limit | Holds one packet and reads nothing more from the connection until the application reads | Bounded memory without losing events. Isolating namespaces would need a hold deadline, see `docs/decisions.md` |
| Events emitted before the server confirms | Queued in `sendBuffer` without a limit | Wait in a bounded buffer | Bounded memory |
| `sendBuffer` across `disconnect()` | Kept and replayed by the next `connect()` of the same `Socket` | Discarded with the unconfirmed participation | Each `connect` returns new handles |
| Reusing a namespace | DISCONNECT goes into the write buffer at once, and a later `connect()` follows it | `connect` waits until the old participation's accepted events and DISCONNECT are submitted or cancelled | Keeps the write buffer bounded |
| Lifecycle signal | `Socket.active` turns false; `Socket.disconnected` is also true during a temporary Engine loss | `SocketSender::closed()` matches `active`, with no counterpart for `disconnected`. A reconnection shows up as another `ServerPacket::Connect` | The receive loop sees reconnections in order with events |
| Receiver end | No counterpart | `recv()` returns `None` once the participation's cleanup ends | A Rust channel ends when its senders are gone |
| Auth | Sends any value, and the server's parser then closes the connection | Must serialize to a JSON object, or `connect` fails locally | Fails early instead of losing the connection |
| An event that arrives before the server's CONNECT | Held in `receiveBuffer` until `"connect"` | Delivered in wire order | Servers send nothing before CONNECT, so this only changes the order of a protocol violation |
| An ack held across a reconnection | Answers on the current connection | Fails with the closed error, because it belongs to the connection that delivered its event | Servers that count ack ids per socket would match it to a new request |
| Unsent events at server termination | Packets already in the write buffer still go out | Cancelled | The server closes the whole connection on a packet for a namespace it left |

## eioc engine and engine.io-client's `Socket`

### Implemented

- The handshake, heartbeat, and session close, with `pingInterval + pingTimeout` as the window for the server's pings.
- The handshake timeout, like the `timeout` option of socket.io-client's `Manager`.
- Out-of-place Open, Pong, and Upgrade packets are logged and ignored.

### Different on purpose

| Behavior | engine.io-client | eioc | Reason |
| --- | --- | --- | --- |
| A ping while an earlier pong is unsent | Writes a pong for each ping | Replaces the unsent pong | The server needs one pong per window, and a bounded channel cannot queue one per ping |
| A stalled manager | Never stalls, because nothing applies backpressure | Pings behind an undelivered message are not read, so a manager stalled for a whole ping window times the session out | Bounded channels between the layers |
| When the manager sends CONNECT | `Socket.connect` waits for the manager's `"open"` event | The manager sends CONNECT after Engine.IO Open | Same behavior, listed because the layers are split differently |
| A close the transport cannot finish | `ws` destroys the socket after its 30-second `closeTimeout` | The engine drops the transport 30 seconds after the session closes, without an error | Same bound for both transports, see below |

## eioc transports and the polling and WebSocket transports

### Implemented

- HTTP long-polling that upgrades to WebSocket when the server offers it, and a direct WebSocket connection, like the `transports` option.
- Polling writes batched up to the server's `maxPayload`.
- Custom HTTP settings through the `reqwest::Client`, and custom WebSocket connections through a `WebSocketConnector`.
- A WebSocket close sends the Close packet and a close frame without waiting for the server's reply, like `doClose`.

### Not implemented

- WebTransport, `rememberUpgrade`, and `tryAllTransports`.

### Different on purpose

| Behavior | engine.io-client | eioc | Reason |
| --- | --- | --- | --- |
| Closing a polling session | Sends the Close request without waiting for the answer | Waits for the server's answer, for at most 30 seconds | The request is a future the transport owns until it ends. The 30-second bound keeps a silent server from holding the close |
