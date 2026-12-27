# Specification

What `sioc` promises about connections and namespaces, and how each promise is checked. The sources are the [protocol rules](protocol.md), pinned to one revision of the Socket.IO and Engine.IO documents, the [profiles](profiles/) of released servers and our own design decisions, in that order.

- A protocol requirement (P) comes from the two documents, and its row names the rules of [`protocol.md`](protocol.md) that it keeps. We trade it for nothing but the differences listed below.
- A compatibility choice (C) is stricter than the documents, because a released server needs it.
- An application policy (A) is our decision. The protocol would allow another one.

## Rules

The last column names the theorem in [`rules.rs`](../sioc/src/spec/rules.rs) or [`shared.rs`](../sioc/src/spec/shared.rs), or the functions whose contracts state the rule. A row that also says "tests" has a part that no contract covers.

| Id | Rule | Shown by |
| --- | --- | --- |
| P1 | A namespace starts with CONNECT, and the server answers it before anything else goes out for that namespace (SIO-C1, SIO-B2). | `server_gets_what_fits` |
| P2 | Nothing follows DISCONNECT until the next CONNECT (SIO-B7). | `server_gets_what_fits` |
| P3 | An ack resolves the request with its id, and no other (SIO-B5). The ids that a name asks with grow, so no two requests share one on a connection. | `Core::receive`, `Core::next_message`, `ids_fresh`, `ids_never_shared` |
| P4 | Attachments directly follow the packet that announces them (SIO-F3). | `Decoder::add`, `Session::take`, `websocket::run`, `polling::run` |
| P5 | A ping gets a pong, and pings that arrive together may share one. A session ends when no ping came for `pingInterval + pingTimeout` (EIO-C6, EIO-C7). | `Session::new`, `Session::on_packet`, `Session::wants`, tests |
| P6 | Polling has at most one GET and one POST in flight, a session probes WebSocket at most once, and an upgrade loses no packet (EIO-C3, EIO-C4, EIO-C5, EIO-C9). | `Http::get`, `Http::post`, `Http::probe`, `polling::run`, `Session::upgrade` |
| C1 | Given R1, CONNECT for a name waits until the server has processed the DISCONNECT before it, because Node closes the connection otherwise. | `server_gets_what_fits` |
| C2 | A reply goes only to the connection that asked, because some servers count ack ids per connection. | `server_gets_what_fits`, `Core::reply` |
| C3 | Once the client reads that the server ended a namespace, it sends nothing more for the old socket. | `server_gets_what_fits` |
| C4 | A payload, name or auth value that makes a server close the whole connection is refused before it is sent. Only its size is not checked. | `Payload`, `Core::connect`, tests |
| A1 | The namespaces of a `Client` share one connection and submit in turn. | `all_come`, `Core::next_message` |
| A2 | The events of a socket leave in the order of `emit`, each at most once. The server gets them in that order on each connection. | `in_order_at_most_once` |
| A3 | The manager retains unsent events for live sockets across reconnections. Delivery still needs a connection that stays up and accepts writes. Replies end with their connection. | `events_survive`, `all_come` |
| A4 | `disconnect` on a confirmed namespace first sends what was accepted. Without confirmation the buffer is dropped. | `nothing_lost`, `all_come` |
| A5 | An ack that will not come fails. `NotSent` means that the event never left, and `Lost` that the server may have handled it. | `Core::next_message`, `fate`, tests |
| A6 | A socket ends once and for one reason. No handle waits for a client that is gone. | `socket_gets_its_own`, `Handle::end`, `Core::shut_down`, tests |
| A7 | A full receiver pauses reads for every namespace instead of losing packets. They go on once it takes a packet or is dropped. | `Core::receive`, `Core::retry_held`, the arguments of `room`, `Session::finish`, `all_come`, tests |
| A8 | Given R1, a name can connect again right after it disconnected. A name and a connection that nobody uses are released. | `settled`, `all_come`, `Core::step` |
| A9 | Channel capacities bound entries, and the sender limits each outgoing batch. The engine separately limits the bytes and packet count of each polling GET before delivery. It reads at most two bytes into the POST response buffer. Outstanding ack handles have no fixed limit. | `Session::has_room`, `websocket::run`, tests |

C4 leaves out the size, because the server announces `maxPayload` after the client may already hold packets, and servers before 4.5 announce none. The server closes the connection over a larger packet.

C3 cannot cover packets that crossed the server's notice on their way. A Node server may close the connection over them, and then the client reconnects.

A2 speaks of each connection, because a packet that was on its way when the connection got lost may still arrive. The server gives it to its old socket, maybe after the new socket got newer events. No client can call such a packet back. Its ack fails with `Lost`.

A7 also holds when the connection ends, for whatever reason. The engine hands over every packet that it read before the client notices the end. Packets that it had not read are lost, as Socket.IO delivers them at most once.

A7 leaves the pace to the application. Behind a full receiver the queues fill up until no pong goes out, and then the server may close the connection. The client notices the end only after the packets before it, so a receiver that is never read holds up every namespace for good.

## Differences from the documents

- The Engine.IO document pauses polling before it opens the WebSocket. This client probes first and pauses polling once the server answers, like the JavaScript client. Otherwise a proxy that blocks WebSocket would hold up every packet until the probe fails. P6 states what the pause is for.
- The documents set no limit for attachments. A received packet with more than `MAX_ATTACHMENTS` ends the connection, because the limit bounds what a server can make the client hold.
- An event with an ack id must get a reply. Only the application can give one, so this client passes the id on and does not check that a reply follows.

## What each check covers

`just prove` runs the first two. It needs [pixi](https://pixi.sh/latest/installation/), which installs Verus into `spec/.pixi` at the version in `spec/pixi.lock`.

The [build inventory](../spec/inventory.py) lists the Rust compiler's control flow for the library and the derive crate. Each build has its own functions, branches, cycles and returns of `Poll::Pending`. The inventory includes generated code. A pending return marks a place to check cancellation. Counts describe the compiled program on this host. They cannot be divided into the number of Verus checks to get a coverage percentage.

1. **Verus checks** the annotated code in the `sioc` library with default features disabled. CI repeats the check with Rustls, native TLS and both features. The TLS libraries and the connector remain outside these proofs.
   - The manager: [`client.rs`](../sioc/src/spec/client.rs) says how the state of one namespace changes, and every function of [`core.rs`](../sioc/src/manager/core.rs) promises that change and leaves the other namespaces alone. The [driver](../sioc/src/manager/driver.rs) tells the core what happened to its engine, and nothing else.
   - The model: [`session.rs`](../sioc/src/spec/session.rs) puts such a client in front of a server that may refuse, end or defer at any time, on a connection that may fail at any time. [`shared.rs`](../sioc/src/spec/shared.rs) lets any number of them share the connection. The theorems hold for queues and runs of any length.
   - The link between the two: `follows` in [`link.rs`](../sioc/src/spec/link.rs) says that whatever happens to the core under its lock is a run of the model, and that the engine gets the packet that the model sends. So what the theorems say about safety holds for every run of the core. The ones about what happens in the end also need the [assumptions](#assumptions).
   - The handles: `connect`, `emit`, `acknowledge`, `disconnect` and a dropped client change the core only as one step of the application would, and never the part of the driver.
   - The packets: [`wire.rs`](../sioc/src/spec/wire.rs) gives the text of a Socket.IO packet. The encoder writes that text, and the decoder accepts only text of that form that a server may send: an event or ack is an array with the attachments it names, an event has a name that Socket.IO does not keep, and DISCONNECT carries nothing. `decode` reads exactly the packets that `wire::accepts` describes, so it refuses no packet of that form, and `reads_its_form` shows that it reads back every packet that it could write. The JSON of a payload is judged by functions that tests check, as the trusted list says. A theorem says that reading undoes writing, and `Payload::into_message` writes a frame that it covers in every namespace that `is_namespace` allows.
   - The protocol: [`protocol/engineio.rs`](../sioc/src/spec/protocol/engineio.rs) states the client's rules on the requests of a session, which the contracts of `Http` demand, so each GET, POST and probe keeps EIO-C3, EIO-C4, EIO-C5 and EIO-C9. `packet_round_trip` and `batch_round_trip` show that modeled packet types and polling batches round-trip. For Open the model covers the type byte only; the runtime JSON decoder is checked by `handshake_needs_every_field_but_the_payload_limit`, not by that theorem. `rules_allow_polling` shows the rules leave a session room. The server rules of that layer are checked by the client, not assumed. [`protocol/socketio.rs`](../sioc/src/spec/protocol/socketio.rs) states the rules of both sides for one namespace. `client_keeps_its_side`, `client_hears_anything` and `client_acts_alone` show that the client keeps SIO-C1 and SIO-B2 whatever it hears, so this guarantee needs no assumption about the server. `model_server_keeps_its_side`, `protocol_server_is_modeled` and `world_server_is_modeled` show that the server of the model takes exactly the steps that SIO-S1, SIO-B2 and SIO-B7 allow, apart from ACK. `rules_allow_an_exchange` shows that both sides can keep the rules with data on the wire. Verus also refuses any panic that some input could reach in the code that it proves.
   - The engine: [`engine.rs`](../sioc/src/spec/engine.rs) keeps a log of each channel and connection. At every step of both loops, what was read is with the manager or waits for room there, unless the manager is gone, and what was taken from the manager is with the server or waits in the [`Session`](../sioc/src/engine/session.rs), all in order. While the WebSocket loop waits, it flushes what the socket still holds.
2. **Loom exhausts** the interleavings of the real core, its lock and its wakeups for up to two threads in [`wake.rs`](../sioc/src/manager/wake.rs).
3. **Tests compare** the real driver and handles with the proved core, for every script of five actions, in [`conformance.rs`](../sioc/src/manager/conformance.rs). In [`faults.rs`](../sioc/tests/integration/e2e/faults.rs) a relay cuts, stalls and splits the connections to a real server, and the client must recover with A2, A5 and A7 intact. `just trace-e2e` records what each real server sends and reads during the end-to-end tests, and [`traces.rs`](../sioc/tests/integration/traces.rs) checks the trace against the server rules and the client's SIO-C1 and SIO-B2. What a server does beyond them must be in its [profile](profiles/). The other tests cover the public handles, time and real servers.

The client requires HTTP 200 for polling and checks each POST body against EIO-S2 or the Python exception before reporting a receipt. The default polling client refuses redirects. The HTTP status and response size checks run in the I/O layer and have tests. Verus checks which decoded POST bodies, Open packets and probe replies the client accepts. An Open needs a nonempty session id, a positive heartbeat window and a positive payload limit when present.

`SessionError::summary` preserves the terminal cause and maps protocol detail to a fixed category. Invalid JSON produces a fixed diagnostic. The manager derives the model of a handle and a waiter from their fields. Polling compares the sum of two byte counts in `u128`, so it needs no separate axiom about allocation sizes. `text::cut` and `text::digits` prove the split at the first separator or non-digit, including the UTF-8 byte boundary. `text::trim` proves which leading whitespace it skips. `text::number` proves decimal conversion and overflow against `wire::id`.

R2 uses a channel reservation. When a wait returns `Signal::Room`, the engine holds an owned permit or the manager has closed the receiver. `Ports::deliver` uses that permit for the waiting message. This relies on Tokio's permit and closure semantics and the I/O contracts in [io.rs](../sioc/src/engine/io.rs).

## Assumptions

- R1: a receipt means that the server has processed every message up to that one. `State::assumed_receipt` in [`session.rs`](../sioc/src/spec/session.rs) states it, and the [trusted list](../sioc/tests/fixtures/trusted.txt) names it. The engine accepts the POST response or a Pong matching an outstanding Ping on this connection. Neither transport proves that the server finished its namespace handler. This requires server-specific ordering, not a protocol rule. Both [server profiles](profiles/) record a WebSocket run where the server queued its Pong before the namespace disconnect handler started. The reuse test passed on both servers, but neither trace establishes R1 at the point the client consumes the receipt. Python PY-4 covers polling only. Without it, `step_receipt` in [`invariant.rs`](../sioc/src/spec/invariant.rs) and `progress_ends` fail, so C1 and A8 rest on it.
- R3: a wait that polls several inputs serves each ready one in its turn. `select!` picks a ready branch at random, and a WebSocket lets its directions go first in turn. No theorem takes it as a premise, because no contract can say that an input is ready. The tests of the manager's `ready`, of `Http::next` and of the turns of a WebSocket fail with a fixed order, and the trusted list names them.
- A connection keeps the order of what each side sends, and the client reaches the server again in the end.
- The application goes on reading each receiver, or drops it.
- The server keeps reading, however much it sends. In the end it answers CONNECT and is done with DISCONNECT.
- Tokio runs the driver again after a wakeup. Its channels, `Notify`, semaphores and `select!` do what they document.
- The lock lets in one change at a time, and each finds the core as the last one left it. `Shared::with` requires `Core::wf` and `asked` directly. Loom substitutes its test core and synchronization types.
- The server keeps the server rules of [`protocol.md`](protocol.md), over a connection that keeps EIO-T1. `assumed_server_sends` in [`socketio.rs`](../sioc/src/spec/protocol/socketio.rs) states it: a packet for a namespace is one that the rules allow once the server read on, in order, as far as the client wrote. `Change::environment` in [`link.rs`](../sioc/src/spec/link.rs) asks only this and R1, and `follows` builds the steps of the model's server from it: the server reads as far as it must, sends the packet and the client hears it. Against a server that breaks the rules, the client's side of the protocol still holds, and `Core::receive` ignores a packet out of place.
- Verus, its standard library and the compiler are sound. The external types and contracts in [outside.rs](../sioc/src/spec/outside.rs) match their implementations.
- The functions marked `external_body` satisfy their contracts, including calls to helpers marked `external`. [trusted.txt](../sioc/tests/fixtures/trusted.txt) lists these functions, contracts for other crates, unbounded loops, environment premises and abstract symbols. Each `uninterp spec fn` names a value without defining it. Contracts and proved facts constrain its use.

The [inventory test](../sioc/tests/integration/trusted.rs) compares the list with source declarations and checks that named tests have test attributes. It rejects direct uses of `axiom`, `assume`, `admit` and `assume_new` in the Rust tokens of both production crates. It does not expand macros or establish that a named test covers the full contract.

### What an early receipt allows

`early_receipt` in [rules.rs](../sioc/src/spec/rules.rs) checks the case where the server has read DISCONNECT but still holds the namespace. If a replacement socket is waiting, the receipt lets the client write CONNECT immediately. The model excludes that receipt under R1. `reuse_can_wait` constructs a reachable state with a replacement socket waiting for that receipt. If the server finishes the old disconnect before handling the next CONNECT, the two steps leave the same state as finishing before the receipt. This covers one namespace and that pair of steps. It does not establish how a server schedules its handlers. `receipt_cannot_decide` constructs two reachable states with the same client, queues and receipt. The server has finished in only one. Any decision based on the client and receipt alone gets one of these states wrong.

### Why progress needs a server

`silent_server` in [liveness.rs](../sioc/src/spec/liveness.rs) constructs an infinite legal execution. The server reads CONNECT and never answers. No packet is lost, yet the socket never connects or ends. The fairness premise of `comes` excludes this execution. A transport heartbeat alone does not require a namespace answer.

`starved_write` constructs a different legal execution. The server accepts CONNECT and keeps sending events. The client delivers every incoming event while its first outgoing event stays queued forever. The run violates write fairness. This is a counterexample in the model without R3. It says nothing about the probability of that schedule in Tokio.

## What is not proved

- Time. A contract says when the ping deadline moves and which wait it bounds, and tests check that it fires.
- Progress of the engine. Its loops keep their promises at every step, and until Close each wait ends at the ping deadline. But a function of `engine/io.rs` that never returns breaks no contract. The design lists [what ends each wait](design.md#waits), and tests cover it.
- Fairness of the manager and the WebSocket. `poll` proves a bound: each wait that no request ends lowers `Polling::quiet`, which counts the packets that wait for the manager, the room left in the batch, the POST and the manager hanging up. So only so many waits in a row end without a request, whatever order `Http::next` takes, using the R2 reservation. No such bound exists for the manager's `ready` or for a WebSocket, because the server can send without end, so there a request or a write gets its turn only by R3.
- Panics in other crates. A contract says what a call does once it returns, and tests check that no task panics.
- Cancellation. The contract of an async function speaks of the moment it returns. A future that is dropped while it waits, such as a losing branch of `select!`, never gets there, and no proof says what it leaves behind. The [conventions](conventions.md#code) ask for cancel-safe branches, and tests cover the handles. `room_reserves_the_slot_until_delivery` drops a pending polling wait after another sender releases the only slot but before the engine polls again. It checks that the next sender can reserve that slot.
- JSON and Base64. `serde_json` decides what an array, a name and a placeholder are. The Base64 contracts share an abstract encoding. They do not define its alphabet, padding or bit layout.
- Typed payloads, the builders, `listen` and the derive macros are tested only. They follow common patterns. Their tests do not check the value of every default, such as the handshake timeout.
