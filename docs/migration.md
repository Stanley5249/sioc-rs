# Migrating from 0.5 to 0.6

Follow the [installation instructions](../README.md#installation) for 0.6. Remove the `eioc` dependency. Engine.IO is now private to `sioc`. The [first connection example](../sioc/README.md#first-connection) shows how to check the server's answer and shut down.

## Connection lifecycle

- Replace `Client::builder(url)` with `ClientBuilder::new(url)`. Pass a `url::Url`. The connection opens with the first namespace and closes when the last one disconnects.
- Remove `.await` from `client.connect(ns)` and `client_tx.disconnect()`. Use `client.socket().connect()` for the root namespace. Replace `connect_with` with `client.socket().namespace(ns).auth(&value).connect()`. Auth must serialize to a JSON object.
- Namespace names must start with `/` and cannot contain `,`, `?` or U+001E. Put query parameters on the server URL. Trying to open a namespace twice returns `SocketError::NamespaceConflict`.
- Each handshake has a 20-second timeout. The client retries connection failures indefinitely with backoff. Use `.timeout(None)` to disable the deadline or `.reconnection(None)` to disable retries. A new `ServerPacket::Connect` confirms each reconnection.
- The client no longer follows HTTP redirects, which WebSocket connections never did. Use the final URL, such as `https` instead of a redirecting `http`. `ClientBuilder::http_client` takes a `reqwest::ClientBuilder` and returns a `Result`, so that sioc can turn off redirects and retries. Pass the server origin to `ClientBuilder::new`. The `path` option only sets the path.
- A polling response over 64 MiB or 65,536 packets ends the connection.
- A `#[sioc(flatten)]` field needs `FromIterator` and `IntoIterator` instead of `Default` and `push`. The collections of the standard library have both.
- In 0.5, a lost connection ended the receiver. Now the receiver stays open while the client reconnects, and the server sees a new session. If your state belongs to one server session, such as a joined room, set `.reconnection(None)` or treat each later `Connect` as a fresh start.
- If the server disconnects or refuses a namespace, the receiver ends. Call `connect` again for new handles. `server_rx.close_reason()` then tells whether the server refused or disconnected the namespace, or which failure ended the connection. It can be set while packets still wait in the receiver, so read until `recv` returns `None`. `ServerPacket` only has `Connect` and `Event`.
- Read every receiver or drop it. A full one pauses reads for every namespace, and the server closes the connection when that takes too long.
- Keep a sender alive while receiving. Drop all senders or disconnect before calling `client.join().await`. Remove the trailing `?` because `join` returns `()`. The connection failure that `join` used to return is now in `CloseReason::Connection`.
- `SocketReceiver` no longer exposes Tokio's receiver. `len` and `is_empty` remain, and `capacity` and `close` are gone. Read the capacity from `ChannelConfig::receiver`. `try_recv` still returns Tokio's `TryRecvError`.

## Configuration and packets

| In 0.5 | In 0.6 |
| --- | --- |
| `TransportStrategy` and the `eioc` TLS features | Use `sioc::client::Transport`. For native TLS, disable default features on `sioc` and enable `native-tls`. The default is `rustls-tls`. |
| One-shot WebSocket connector | Pass a reusable closure to `ClientBuilder::websocket_connector`. It takes a `Url` and returns a future of `tokio_tungstenite::tungstenite::Result<sioc::client::WebSocketStream>`. |
| `ChannelConfig` struct literal | Set `engine`, `sender` and `receiver`, and end the literal with `..Default::default()`. All must be positive. The last two limits apply per namespace. |
| `Signal` and direct access to Tokio's receiver | Match `ServerPacket` through `recv` or `try_recv`. Use `listen` for typed events. |
| `Directive`, `Ns`, `Packet` and public manager internals | Use `sioc::packet::ClientPacket` with `client_tx.send()` for raw events and replies. The wire codec is private. |
| `event::EventType` and `ack::AckType` | Import both marker traits from `sioc::marker` or use the prelude. |
| `client::Emit` and `client::Acknowledge` | Import them from `sioc::event` and `sioc::ack` or use the prelude. Calls and bounds such as `Emit<HasAck<A>, NoBinary>` stay the same. Your own implementation returns `Result<ClientPacket, SocketError>`, and `?` converts a `PayloadError`. |
| Optional attachments in packets | `attachments` is a `Vec<Bytes>` that is empty without any. |
| One ack error for a lost connection | `AckError::NotSent` means that the event never left, so emitting it again is safe. `AckError::Lost` means that the server may have handled it. |
| Numeric ack ids in custom handlers | Pass `Option<DynAckId>` to `EventHandler::handle`. A reply on a different connection fails with `SocketError::Closed`. |
| `handle.timeout_at(deadline)` | Use `handle.timeout(duration)` or `tokio::time::timeout_at(deadline, handle)` and handle the outer timeout separately. |
| `payload::to_json` and `from_json` | Use `event_to_json`, `event_from_json`, `ack_to_json` or `ack_from_json`. `event_name` returns a `Cow` and reads nothing after the name. |
| `miette::Diagnostic` and manager errors | Match the non-exhaustive errors in `sioc::error`. Several variants hold the event name or the reason, such as `MissingAckId(event)`, and `CloseReason::Connection` holds a `SessionError`. The errors no longer implement `Diagnostic`, so replace `Report::new(error)` with `Report::from_err(error)`, or call `into_diagnostic()` on the `Result`. `open()` returns `url::ParseError` on an invalid path. |
| `Display` for `Signal` | `ServerPacket` has no `Display`. Format the fields you log, such as `Connect::sid`. |

A typed `emit` of an event named `connect`, `connect_error`, `disconnect`, `disconnecting`, `newListener` or `removeListener` no longer compiles, because the JavaScript server closes the connection on one. Rename the event. The client also ends the connection when the server sends one. A router with two variants for the same event no longer compiles either. Remove the second one, which never matched.

Traces no longer include packet contents or session ids. `sioc=trace` logs each packet with its type, length, namespace and ack id, so capture payloads in your application if you need them.

Binary packets must carry 1 to `MAX_ATTACHMENTS` attachments with valid placeholder indices. After a connection loss, the client retries only events that still have live handles and never reached the engine. Retrying a submitted event yourself can duplicate it.
