# Parity with the JavaScript clients

The references are [socket.io-client 4.8.4](https://github.com/socketio/socket.io/tree/socket.io-client@4.8.4/packages/socket.io-client/lib) and [engine.io-client 6.6.7](https://github.com/socketio/socket.io/blob/11a6f561a757264c3231c3383c4cdbf37bcf52de/packages/engine.io-client/lib/socket.ts).

Most differences come from two Rust choices. Every queue is bounded, so a full queue waits instead of growing. And the application reads events from a receiver in its own loop instead of registering callbacks. Ids such as A7 refer to the rules of the [specification](spec.md).

## Manager and socket.io-client

`Client` corresponds to the JavaScript `Manager`. A `SocketSender` and `SocketReceiver` pair represents one `Socket`.

Implemented:

- Namespaces multiplexed over one engine, with `client.socket().namespace(ns).auth(&value).connect()` for `manager.socket(nsp, { auth })` followed by `socket.connect()`.
- Events, acks in both directions, and binary attachments, typed by the derive macros.
- Ack timeouts through `AckHandle::timeout`.
- Reconnection with the same backoff options, and CONNECT again for every namespace after a reconnection.
- The `path`, `timeout`, and `transports` options, and `multiplex: false` as a separate `Client` per namespace.

Not implemented: `volatile`, `compress`, the `retries` and `ackTimeout` options, connection state recovery, an `auth` callback, and `onAnyOutgoing`. Every server event arrives through `recv`, which covers `onAny`.

| Behavior | socket.io-client | sioc | Reason |
| --- | --- | --- | --- |
| When the engine opens | When the manager is created | With the first namespace, and it closes after the last | No connection for a client without namespaces |
| A full receiver | Runs handlers as packets arrive | Holds one packet and reads nothing more until the application reads | Bounded memory without losing events (A7) |
| Events emitted before the server confirms | Queued in `sendBuffer` without a limit | Wait in a buffer bounded by the sender capacity | Bounded memory |
| `sendBuffer` across `disconnect()` | Replayed by the next `connect()` of the same `Socket` | Discarded, because each `connect` returns new handles | Handles stay one-shot |
| Lifecycle signal | `Socket.active` and `Socket.disconnected` | `SocketSender::closed()` resolves to a `CloseReason` when the socket is no longer active, and a reconnection arrives as another `ServerPacket::Connect` | The receive loop sees reconnections in order with events |
| Receiver end | No counterpart | `recv()` returns `None` after the namespace ends | A Rust channel ends when its senders are gone |
| Connection errors | `"connect_error"` and `"reconnect_error"` events | Each attempt is logged. `CloseReason` tells whether the server refused the namespace or the connection failed for good | One reason per socket, without an error queue |
| Namespace names | Passes the name to the encoder | Requires a leading slash and rejects delimiters (C4) | A comma ends the name, U+001E separates polling packets and python-socketio strips everything from `?` onward |
| Auth | Sends any value. A non-object can close the connection | Must serialize to a JSON object, or `connect` fails | Fails early instead of losing the connection (C4) |
| An event before the server's CONNECT | Held in `receiveBuffer` | Held until CONNECT, up to 64 per namespace, unless a previous socket could still have events in flight | Python can emit during the connect handler |
| An ack that cannot come | Fails only with a timeout, or when the connection drops | Also tells an event that never left, as `AckError::NotSent`, from one that did, as `Lost` | Only the first is safe to send again (A5) |
| Ack timeout | Removes the buffered event | Stops waiting for the reply. The event may still be delivered | The sender already accepted the event, so retrying can duplicate it |
| Binary placeholders | Builds placeholders from the actual binary values | Checks indices before sending or collecting attachments | Rust callers can construct raw packets or reuse a placeholder |
| Half a surrogate pair in a string | Keeps it | Reads U+FFFD, and `DynEvent::payload` keeps the escape | Rust text cannot hold it |
| Reserved event names | `emit` throws, and one from the server ends the connection | A typed `emit` does not compile, a raw packet fails, and one from the server ends the connection | The name is a constant, and the server closes the connection on one (C4) |
| DISCONNECT with a message | Rejected by the parser | Ends that namespace | Python sends this when it refuses a connection with `always_connect` enabled |
| DISCONNECT before confirmation | Ends the socket | Ignored until CONNECT | A late DISCONNECT may belong to the previous socket. Servers refuse CONNECT with CONNECT_ERROR |
| Local disconnect during CONNECT | Leaves without waiting | A replacement waits for the outstanding response or session loss. Late success triggers DISCONNECT | A confirmation carries no request id (P1) |
| CONNECT after a local disconnect | Sent as soon as the transport is writable | Waits until the server has processed DISCONNECT | The server closes the connection if it reads both at once (C1) |
| An ack held across a reconnection | Answers on the current connection | Fails with `SocketError::Closed` | Servers that count ack ids per socket would match it to a new request (C2) |
| Unsent events when the engine drops | Lost with the write buffer | Return to their namespace's buffer and go out after the next CONNECT | Only events still in the manager for live handles can return. Submission to the engine rules out replay (A3) |
| Unsent events at server termination | Packets in the write buffer still go out | Dropped | The server closes the connection on a packet for a namespace it left (C3) |

## Engine and engine.io-client

Implemented:

- The handshake, heartbeat, and close, with `pingInterval + pingTimeout` as the window for the server's pings, and the handshake timeout of the `Manager`'s `timeout` option.
- HTTP long-polling that upgrades to WebSocket, and a direct WebSocket connection.
- Polling writes batched up to the server's `maxPayload`. A single larger packet travels alone.
- Custom HTTP settings through `reqwest::ClientBuilder`, and custom WebSocket connections through `ClientBuilder::websocket_connector`.
- Out-of-place Open, Pong, and Upgrade packets are ignored, and a failed upgrade keeps polling.

Not implemented: WebTransport, `rememberUpgrade`, and `tryAllTransports`.

| Behavior | engine.io-client | sioc | Reason |
| --- | --- | --- | --- |
| Polling POST response | Accepts status 200 with any body | Also needs the body `ok` or `OK` | The protocol specifies `ok` and python-engineio sends `OK` |
| HTTP retries | Depends on the browser | Disabled for polling | Repeating a POST can repeat an event |
| Redirects | The browser follows them | End the session | A redirect can turn a POST into a GET, or send events to another server |
| Polling batch size | Limits bytes | Also limits each POST to 16 packets | python-engineio rejects larger batches |
| Polling GET | Decodes the whole response | Rejects a response over the byte or packet limit | Bounds memory and the queue behind a full receiver (A9) |
| Session query | Copies the query and sets `sid` once connected | Reserves `EIO`, `transport` and `sid` even on the first request | A stale `sid` would address a different session |
| A ping while a pong is unsent | Writes a pong for each ping | Keeps the one unsent pong | The server needs one pong per window (P5) |
| A stalled manager | Never stalls | A manager that takes no message for a whole ping window times the session out | Bounded channels between the layers |
| Closing a polling session | Sends Close without waiting | Waits for the answer | The request is a future the session owns |
| Closing after a connection loss | `ws` sends a close frame and waits for the answer | Sends or answers a close frame only if the socket takes it at once | The session ends with the loss, so the manager can reconnect at once |
| A close that cannot finish | `ws` destroys the socket after 30 seconds | Both transports are aborted after 30 seconds | One bound for both transports |
