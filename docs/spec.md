# Specification

What `sioc` promises about connections and namespaces, and how each promise is checked. The sources are the [Socket.IO protocol](https://socket.io/docs/v4/socket-io-protocol/), the [Engine.IO protocol](https://socket.io/docs/v4/engine-io-protocol/), the behavior of released servers and our own design decisions, in that order.

- A protocol requirement (P) comes from the two documents. We trade it for nothing but the differences listed below.
- A compatibility choice (C) is stricter than the documents, because a released server needs it.
- An application policy (A) is our decision. The protocol would allow another one.

## Rules

The last column names the theorems in [`rules.rs`](../sioc/src/spec/rules.rs), [`shared.rs`](../sioc/src/spec/shared.rs) and [`runtime.rs`](../sioc/src/spec/runtime.rs), or the functions whose contracts state the rule. A row that also says "tests" has a part that no contract covers.

| Id | Rule | Shown by |
| --- | --- | --- |
| P1 | A namespace starts with CONNECT, and the server answers it before anything else goes out for that namespace. | `server_gets_what_fits` |
| P2 | Nothing follows DISCONNECT until the next CONNECT. | `server_gets_what_fits` |
| P3 | An ack resolves the request with its id, and no other. | `Core::emit`, `Core::receive`, `Core::next_message` |
| P4 | Attachments directly follow the packet that announces them. | `Decoder::add`, `Session::take`, `websocket::run`, `polling::run` |
| P5 | A ping gets a pong, and pings that arrive together may share one. A session ends when no ping came for `pingInterval + pingTimeout`. | `Session::new`, `Session::on_packet`, `Session::wants`, tests |
| P6 | Polling has at most one GET and one POST in flight, and an upgrade loses no packet. | `Http::get`, `Http::post`, `polling::run`, `Session::upgrade` |
| C1 | CONNECT for a name waits until the server has processed the DISCONNECT before it, because Node closes the connection otherwise. | `server_gets_what_fits`, `exchange`, `Session::posted`, tests |
| C2 | A reply goes only to the connection that asked, because some servers count ack ids per connection. | `server_gets_what_fits`, `Core::reply` |
| C3 | Once the client reads that the server ended a namespace, it sends nothing more for the old socket. | `server_gets_what_fits` |
| C4 | Refuse a namespace that a server would truncate, and any payload, name or auth value that would make it close the connection. Only size is unchecked. | `is_namespace`, `Payload`, `Core::connect`, tests |
| A1 | The namespaces of a `Client` share one connection and submit in turn. | `all_come`, `Core::next_message` |
| A2 | The events of a socket leave in the order of `emit`, each at most once. The server gets them in that order on each connection. | `in_order_at_most_once` |
| A3 | Events that never left go out after a reconnection. Replies end with their connection. | `events_survive`, `all_come`, `reconnect` |
| A4 | `disconnect` on a confirmed namespace first sends what was accepted, unless the connection fails meanwhile. Without confirmation the buffer is dropped. | `nothing_lost`, `all_come` |
| A5 | An ack that will not come fails. `NotSent` means that the event never left, and `Lost` that the server may have handled it. | `Core::next_message`, `fate`, tests |
| A6 | A socket ends once and for one reason. No handle waits for a client that is gone. | `socket_gets_its_own`, `Handle::end`, `Core::shut_down`, tests |
| A7 | A full receiver pauses reads for every namespace instead of losing packets. They go on once it takes a packet or is dropped. | `Core::receive`, `Core::retry_held`, the arguments of `room`, `Session::finish`, `all_come`, tests |
| A8 | A name can connect again right after it disconnected. A name and a connection that nobody uses are released. After cancelling an attempt, the driver checks for shutdown before waiting again. | `settled`, `disconnect`, `join`, `Core::step`, `driver::run`, tests |
| A9 | Every queue and every message from the server is bounded. Only requests that wait for an ack are not, because the application holds their handles. | `buffers`, `Io::switch`, `Session::has_room`, `Session::bounded`, `websocket::run`, `decode_payload`, `Polling::wf`, tests |

The Engine.IO path cannot change the server or the scheme. Polling disables HTTP retries because repeating a POST can duplicate an event (A2).

Raw JSON starts at the array because JavaScript reads leading spaces as an ack id (P3). A Python DISCONNECT with a refusal reason ends only its namespace. A non-string CONNECT_ERROR message stays in the extra fields.

For C1, a WebSocket Pong counts as a receipt only if it echoes a pending Ping on that connection. A receipt covers all earlier requests. Unrelated and duplicate Pongs have no effect. The answer to a POST counts only if it has status 200 and the body `ok` or `OK`, and no redirect led to it. Any other answer ends the session.

A session starts with an Open packet that has a `sid` and a ping window above zero. Without them no later request could name the session, or it would time out at once.

Each polling session has at most one GET, one POST and one upgrade probe in flight. At each transport wait the engine has at most 28 unsent entries. Up to 15 can remain when it adds a pong, a header, up to 10 attachments and a receipt.

The driver keeps at most one close task in the background (A9). If another session ends while that task is outstanding, the driver closes the second session itself before opening another.

A pending `emit` waits for a send slot or the end of its socket. A2 to A5 apply once the core accepts the event. After the last socket leaves, `join` waits for accepted work and closing engines. A cancelled handshake needs no answer from the server.

C4 leaves out the size, because the server announces `maxPayload` after the client may already hold packets, and servers before 4.5 announce none. The server closes the connection over a larger packet.

C3 cannot cover packets that crossed the server's notice on their way. A Node server may close the connection over them, and then the client reconnects.

A2 speaks of each connection, because a packet that was on its way when the connection got lost may still arrive. The server gives it to its old socket, maybe after the new socket got newer events. No client can call such a packet back. Its ack fails with `Lost`.

A7 covers events sent while CONNECT is pending. The driver delivers them after confirmation and drops them on refusal or session loss. A 65th early event for one pending namespace ends the session (A9).

Early events carry no socket id, so the driver ignores them for names that disconnected locally on the same session. After 1,024 local disconnects it ignores early events for all new attempts on that session.

A7 also holds when the connection ends, for whatever reason. The engine hands over every packet that it read before the client notices the end. Packets that it had not read are lost, as Socket.IO delivers them at most once.

A7 leaves the pace to the application. Behind a full receiver the queues fill up until no pong goes out, and then the server may close the connection. The client notices the end only after the packets before it, so a receiver that is never read holds up every namespace for good.

## Differences from the documents

- A polling response over the size or packet limit of [`ClientBuilder::http_client`](../sioc/src/client.rs) ends the session before any packet in that response is accepted (A9). The limits also apply to the handshake. Within a UTF-8 response that meets those limits, a malformed Engine.IO packet ends the batch after the preceding valid packets have been delivered. A WebSocket message has the same size limit, unless a custom connector changes it.
- The Engine.IO document pauses polling before it opens the WebSocket. This client probes first and pauses polling once the server answers, like the JavaScript client. Otherwise a proxy that blocks WebSocket would hold up every packet until the probe fails. P6 states what the pause is for.
- The documents set no limit for attachments. A received packet with more than `MAX_ATTACHMENTS` ends the connection, because the limit bounds what a server can make the client hold.
- An event from the server with a [reserved name](parity.md#manager-and-socketio-client) ends the connection, like in the JavaScript client. The documents only forbid clients to send one.
- JavaScript can send half a surrogate pair, such as from a text cut inside an emoji, and Rust text cannot hold one. The client reads it as U+FFFD, including in event names and CONNECT fields.
- Binary placeholder checks can read past the default nesting limit of `serde_json`. The fallback scans the input and allows up to 64 MiB of rescans across nested values.
- An event with an ack id must get a reply. Only the application can give one, so this client passes the id on and does not check that a reply follows.

## What each check covers

`just prove` runs the first two. It needs [pixi](https://pixi.sh/latest/installation/), which installs Verus into `spec/.pixi` at the version in `spec/pixi.lock`.

1. **Verus proves** the code that ships.
   - The manager: [`client.rs`](../sioc/src/spec/client.rs) says how the state of one namespace changes, and every function of [`core.rs`](../sioc/src/manager/core.rs) promises that change and leaves the other namespaces alone. The [driver](../sioc/src/manager/driver.rs) tells the core what happened to its engine, and nothing else.
   - The model: [`session.rs`](../sioc/src/spec/session.rs) puts such a client in front of a server that may refuse, end or defer at any time, on a connection that may fail at any time. [`shared.rs`](../sioc/src/spec/shared.rs) lets any number of them share the connection. The theorems hold for queues and runs of any length.
   - The link between the two: `follows` in [`link.rs`](../sioc/src/spec/link.rs) says that whatever happens to the core under its lock is a run of the model, and that the engine gets the packet that the model sends. So what the theorems say about safety holds for every run of the core. The ones about what happens in the end also need the [assumptions](#assumptions).
   - The runtime model tracks notifications, retries, handshakes, channel space, reads and receipts. `fair` derives `Run::fair` from the assumptions below once losses stop. `emit` covers the wait for a slot. `join` covers the last wakeup, cancellation, close and task completion after the client and all sockets leave.
   - The handles: `connect`, `emit`, `acknowledge`, `disconnect` and a dropped client change the core only as one step of the application would, and never the part of the driver.
   - The packets: [`wire.rs`](../sioc/src/spec/wire.rs) gives the text of a Socket.IO packet. The encoder writes that text, the decoder reads it and refuses a reserved event name, and a theorem says that reading undoes writing.
   - The engine: [`engine.rs`](../sioc/src/spec/engine.rs) keeps a log of each channel and connection. At every step of both loops, what was read is with the manager or waits for room there, unless the manager is gone, and what was taken from the manager is with the server or waits in the [`Session`](../sioc/src/engine/session.rs), all in order. While the WebSocket loop waits, it flushes what the socket still holds.
2. **Loom exhausts** the interleavings of the real core, its lock and its wakeups for up to two threads in [`wake.rs`](../sioc/src/manager/wake.rs).
3. **Tests compare** the real driver and handles with the proved core, for every script of five actions, in [`conformance.rs`](../sioc/src/manager/conformance.rs). In [`faults.rs`](../sioc/tests/integration/e2e/faults.rs) a relay cuts, stalls and splits the connections to a real server, and the client must recover with A2, A5 and A7 intact. In [`differential.rs`](../sioc/src/parser/differential.rs) the decoder reads every combination of packet parts like socket.io-parser, except for the differences listed there. The other tests cover the public handles, time and real servers.

## Assumptions

- A receipt means that the server has processed every message up to that one. The answer to a POST and the Pong after a WebSocket Ping mean this on servers that handle packets in order.
- A connection keeps the order of what each side sends, and the client reaches the server again in the end.
- The application goes on reading each receiver, or drops it.
- The server keeps reading, however much it sends. In the end it answers CONNECT and is done with DISCONNECT.
- Tokio runs the driver again after a wakeup. Its channels, `Notify`, semaphores and `select!` do what they document.
- In the runtime model, continuously requested inputs arrive and continuously ready branches eventually win. The semaphore admits sends in order when slots become available. Senders that get a permit run or release it. Close finishes or times out, and the caller keeps polling the future. These are fairness assumptions, with no time bound.
- The lock lets in one change at a time, and each finds the core as the last one left it.
- The functions marked `external_body` do what their contracts say, together with the helpers that they call. Most sit in [`engine/io.rs`](../sioc/src/engine/io.rs), [`manager/io.rs`](../sioc/src/manager/io.rs) and [`text.rs`](../sioc/src/text.rs), are a few lines long and only call another crate. The few that also decide something, such as which direction of a WebSocket goes first, have a test that fails with a wrong decision. [`trusted.txt`](../sioc/tests/fixtures/trusted.txt) lists all of them except helpers without a mark, and names that test, together with the contracts of other crates and the axioms below. A test compares the list with the sources, so no contract is trusted without a new line there.
- Verus, its standard library and the compiler are sound, and [`outside.rs`](../sioc/src/spec/outside.rs) describes the types of other crates correctly. Its contracts repeat what the documentation of those crates says, or promise nothing about the result. The axioms in `sioc/src/spec` give a meaning to a name that only the proofs use, or say how Rust reads a `u64` and that a text takes at most `isize::MAX` bytes.

## What is not proved

- Time. A contract says when the ping deadline moves and which wait it bounds, and tests check that it fires.
- The mapping of every Tokio execution to the runtime model. Verus checks individual driver decisions and progress in the model. It does not check the executor, the wakeup implementation or the timing of `select!`.
- Progress of the engine. Its loops keep their promises at every step, and until Close each wait ends at the ping deadline. But a function of `engine/io.rs` that never returns breaks no contract. The design lists [what ends each wait](design.md#waits), and tests cover it.
- Panics in other crates. A contract says what a call does once it returns, and tests check that no task panics.
- JSON. `serde_json` decides what an array, a name and a placeholder are.
- Typed payloads, the builders, `listen` and the derive macros are tested only. They follow common patterns. Their tests do not check the value of every default, such as the handshake timeout.
