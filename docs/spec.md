# Specification

What `sioc` promises about connections and namespaces, and how each promise is checked. The sources are the [Socket.IO protocol](https://socket.io/docs/v4/socket-io-protocol/), the [Engine.IO protocol](https://socket.io/docs/v4/engine-io-protocol/), the behavior of released servers and our own design decisions, in that order.

- A protocol requirement (P) comes from the two documents. We never trade it for anything.
- A compatibility choice (C) is stricter than the documents, because a released server needs it.
- An application policy (A) is our decision. The protocol would allow another one.

## Rules

| Id | Rule | Checked by |
| --- | --- | --- |
| P1 | A namespace starts with CONNECT, and the server answers it before anything else goes out for that namespace. | Lean, checker |
| P2 | Nothing follows DISCONNECT until the next CONNECT. | Lean, checker, TLC |
| P3 | An ack resolves the request with its id, and no other. | Checker |
| P4 | Attachments directly follow the packet that announces them. | Tests |
| P5 | A ping gets a pong, and pings that arrive together may share one. A session ends when no ping came for `pingInterval + pingTimeout`. | Tests |
| P6 | Polling has at most one GET and one POST in flight, and an upgrade loses no packet. | Tests |
| C1 | CONNECT for a name waits until the server has processed the DISCONNECT before it, because Node closes the connection otherwise. | Lean, checker, TLC |
| C2 | A reply goes only to the connection that asked, because some servers count ack ids per connection. | Checker |
| C3 | Once the client reads that the server ended a namespace, it sends nothing more for the old socket. | Lean, checker |
| C4 | A payload, name or auth value that makes a server close the whole connection is refused before it is sent. | Tests |
| A1 | The namespaces of a `Client` share one connection and submit in turn. | Lean, checker, TLC |
| A2 | The server gets the events of a socket in the order of `emit`, each at most once. | Lean, checker |
| A3 | Events that never left go out after a reconnection. Replies end with their connection. | Lean, checker |
| A4 | `disconnect` on a confirmed namespace first sends what was accepted. Without confirmation the buffer is dropped. | Lean, checker |
| A5 | An ack that will not come fails. `NotSent` means that the event never left, and `Lost` that the server may have handled it. | Checker, tests |
| A6 | A socket ends once and for one reason. No handle waits for a client that is gone. | Checker, tests |
| A7 | A full receiver pauses reads for every namespace instead of losing packets. They go on once it takes a packet or is dropped. | Checker, TLC, tests |
| A8 | A name can connect again right after it disconnected. A name and a connection that nobody uses are released. | Lean, checker, TLC |
| A9 | Every queue is bounded. Only requests that wait for an ack are not, because the application holds their handles. | Checker, tests |

C3 cannot cover packets that crossed the server's notice on their way. A Node server may close the connection over them, and then the client reconnects.

A7 leaves the pace to the application. Behind a full receiver the queues fill up until no pong goes out, and then the server may close the connection. The client notices the end only after the packets before it, so a receiver that is never read holds up every namespace for good.

## What each check covers

`just prove` runs the first four. It needs [pixi](https://pixi.sh/latest/installation/), which installs Java, Lean and TLC into `spec/.pixi` at the versions in `spec/pixi.lock` and `spec/lean-toolchain`. They take about 4 GB.

1. **Lean proves** the rules of one namespace in [`spec/Sioc`](../spec/Sioc/Name.lean), for queues of any length, any payload and runs of any length. The server may refuse, end or defer at any time, and the connection may fail at any time. `Many.each` extends the proof to any number of namespaces, because each step changes one of them or loses the session of all. `turn_comes` shows that fewer than `N` of `N` namespaces go first.
2. **The checker exhausts** the real `Core` in [`checker.rs`](../sioc/src/manager/checker.rs), with one namespace and up to two slots per queue, and with two namespaces and one slot. Runs have any length, because states that differ only in how far they counted are the same. It also shows that every run without new input ends in a settled state. `Refine.lean` then confirms that every step the core took is a step that the Lean proof covers.
3. **TLC exhausts** [`Client.tla`](../spec/Client.tla), which was written from these rules and not from the code. It checks what must happen in the end while the application never stops sending and reads every receiver at its own pace. If `Turns` is `FALSE`, it finds a run that breaks A1, so the rule is needed.
4. **Loom exhausts** the interleavings of the real core, its lock and its wakeups for up to two threads in [`wake.rs`](../sioc/src/manager/wake.rs).
5. **Tests compare** the real driver and handles with the checker's states, for every script of five actions, in [`conformance.rs`](../sioc/src/manager/conformance.rs). The other tests cover the engine, time and real servers.

The checker is itself under test. It must reach a list of named situations and take every action at least once. Two broken assumptions must make it fail. In debug builds, two states that count as the same must also have the same successors.

## Assumptions

- A receipt means that the server has processed every message up to that one. The answer to a POST and the Pong after a WebSocket Ping mean this on servers that handle packets in order.
- The application goes on reading each receiver, or drops it.
- The server keeps reading, however much it sends, and in the end answers CONNECT.
- Tokio runs the driver again after a wakeup. Its channels, `Notify`, semaphores and `select!` do what they document.
- No two of the checker's states share a 128-bit hash.

## What is not proved

- The link from Lean to the Rust code is checked for the queue lengths above. Beyond them it rests on an argument. The core only takes the first message of a queue and never looks into one, and each `Name` decides from its own fields.
- Acks, replies to an old connection and the held packet are not in the Lean proof. The checker covers them for its sizes only.
- `Client.tla` and the core are linked by review.
- The driver's I/O, the engine, both transports, the packet codec and all timing are tested, not proved.
