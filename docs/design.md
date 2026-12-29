# Design

How the client works now. The [specification](spec.md) says what it promises, and ids such as A7 refer to its rules. The [decisions](decisions.md) say why it works this way and not another. A change that makes a sentence here wrong updates the sentence in the same commit.

## Layers

```text
Application
    | emit, acknowledge, connect          ^ recv, listen
    v                                     |
SocketSender, SocketReceiver              client.rs
    | one call under the lock, then wake  ^ receiver queue
    v                                     |
Core                                      manager/core.rs
    | what to do next                     ^ what happened
    v                                     |
Driver                                    manager/driver.rs
    | engine queue                        ^ engine queue
    v                                     |
Engine                                    engine/
    | polling or WebSocket                ^
    v                                     |
Server
```

- The public API speaks Socket.IO only. Engine.IO, the wire codec and the channels between the layers are private.
- `Core` makes every Socket.IO decision and performs no I/O. It does not know Tokio, so tests, Loom and Verus can run it.
- The driver is one task. It asks `Core` for the next step, performs it, waits for one event and reports that event back.
- The engine is one task per session. It knows Engine.IO and nothing about namespaces. `Session` decides what a packet, a message or a missed deadline means and performs no I/O. The loop of each transport asks it what to wait for and what to send.
- `engine/io.rs` and `manager/io.rs` hold the calls into Tokio, reqwest and Tungstenite that Verus cannot read. Those functions are a few lines long, and their callers say what to wait for and what to send.

## State

- `Core` sits behind one mutex. A handle finishes its whole change under the lock and then wakes the driver. Nothing awaits or runs application code with the lock held.
- `Name` keeps two things apart. `socket` is what the application has, and `wire` is what the server was told. A new socket can therefore start while the wire still belongs to the one before it (C1, A8).
- The driver tracks each CONNECT it sends. It remembers up to 1,024 local DISCONNECTs per session because a receipt can overtake events in the engine queue. It skips early events for those names, or for any new attempt once that history fills. Python can send events from the connect handler, so the driver keeps up to 64 of them per pending namespace. Once confirmed, they go through the same ack and receiver checks as later events. Refusal and session loss discard the queue.
- The driver alone starts and ends engines. One close can overlap the next session. If that session ends too, the driver awaits its close before opening another (A9).
- `Core` keeps the names in the order of their turns. The one that submits goes behind the others, and a new one starts last (A1).
- One counter numbers sockets, requests and receipts, and it never repeats a number. Each connection has a number that is unique in the process, which a reply carries (C2).

## Queues and backpressure

- Every queue that the server or the application can fill is bounded (A9). `ChannelConfig` sets channel capacities. Those count entries, not bytes. Polling also limits the bytes of each response while it reads them, and the packets in it.
- An accepted packet keeps its send slot until the engine takes it or the client drops it, also while the client reconnects.
- `Core` holds at most one packet for a full receiver, and the driver reads nothing more from the engine until it is delivered (A7). Writes, receipts and commands from handles go on.
- When a polling part fails to decode, the engine marks that part and the rest of the batch invalid. The error reaches the session after the valid prefix, even when the receiver is full.
- The end of a session waits behind the packets read before it, so a slow receiver still gets them. The engine meanwhile takes no message, because `Core` keeps the unsent ones for the next connection (A3).
- A loop that has other inputs never awaits a send. It waits for room as one of its branches.
- Next to its queues, an engine holds one packet for the manager, and over polling the rest of its GET. For the server it holds one message, and over polling about one POST before it.
- A pong goes out right behind what the engine already took from its queue. If more pings arrive until then, the first one gets the answer (P5).

## Sessions

- The engine opens with the first namespace and closes after the last one. Opening includes the handshake.
- After a lost connection the driver waits for the backoff, opens a new engine, and `Core` connects every live namespace again. Unsent events stay with their socket, and replies end (A3).
- The engine reports a receipt once the server has processed a DISCONNECT. The answer to the POST or the Pong to a Ping sent after the packet shows that. The WebSocket tracks the oldest unanswered Ping and the newest one. The first lets a busy session make progress, and the last lets the server answer several Pings with one Pong.
- The decoder takes every attachment that a packet announced, also when its namespace ended in between, because the next packet starts after them (P4).
- A session starts with polling and probes a WebSocket next to it. A failed probe leaves polling running.

## Ending

- Every component has one signal that ends it. The engine closes when the driver drops its queue. A dropped or failed session shows as the end of the engine's task. The driver finishes after the client, the last namespace and the last closing engine.
- A socket ends with one `CloseReason`, stored beside its receiver queue (A6).
- `ShutdownGuard` exists before the driver first runs, so the handles end even if the task is aborted or panics.
- `CLOSE_TIMEOUT` bounds how long an engine may take to close. A WebSocket session sends its close frame and reads until the server's.

## Waits

No wait depends on the network alone. Where a limit is missing, the application or the end of the socket decides.

| Who waits | For what | At the latest until |
| --- | --- | --- |
| `engine::open` | The handshake | `ClientBuilder::timeout` |
| The driver when a second session ends during a close | The second close | `CLOSE_TIMEOUT` in `Engine::close` |
| The driver after a lost connection | The next attempt | The delay of `Backoff` |
| The engine | A packet, a message, the answer to a request, or room at either end | The ping deadline |
| The engine after a lost connection | Room for the packets it read | The application reads or drops the receiver (A7), or the driver drops the engine |
| The probe of an upgrade | Its answer | Polling ends, which goes on meanwhile |
| The engine after Close | The server to take and answer it | `CLOSE_TIMEOUT` in `Engine::close` |
| The driver with a held packet | The application to read or drop the receiver | No limit (A7) |
| `emit` and `acknowledge` | A slot in the send buffer | The socket ends, or the connection that asked |
| `AckHandle` | The ack | The connection that carried the request ends, or the socket |
| `Client::join` | The last namespace and the closing engines | The application ends its sockets, then `CLOSE_TIMEOUT` for engines already open (A8) |

## Public API

- One operation has one method. Marker types on the event choose whether `emit` returns an ack handle and whether it takes a closure for attachments.
- A mistake that the types can show does not compile, such as a reserved name in a typed event. The rest fails in the call that makes it, before anything is sent (C4).
- The connection shows up in the receive loop. Each `ServerPacket::Connect` after the first one is a reconnection.
- `send` with a `ClientPacket` and `recv` are the raw way in and out, for names or payloads that the application only knows at run time.
- A connection error tells what the caller can act on, such as a status code. Request URLs, response bodies and backend error text stay out of it.

## Logs

The logs alone must show what the client did with each packet and each connection. Removing one is a change of behavior.

| Level | What it shows | Where |
| --- | --- | --- |
| `trace` | Every Engine.IO packet's type and length. Valid Socket.IO headers also show the type, attachment count, namespace and ack id. | `engine/io.rs`, `parser.rs` |
| `debug` | An engine that opened or upgraded, and a Socket.IO packet that crossed another on its way and was ignored | `engine/io.rs`, `manager/io.rs` |
| `warn` | A lost connection with the delay before the next attempt, a failed upgrade, a close that timed out and an Engine.IO packet out of place | `engine/io.rs` |

Payloads, auth values, session ids, URLs and the query of a namespace never appear.
