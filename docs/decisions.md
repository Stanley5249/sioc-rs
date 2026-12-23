# Decisions

This file records the reasons behind the current design, and the [specification](spec.md) lists the rules. The cited issues, pull requests and commits explain the alternatives considered at the time. See the [parity notes](parity.md) for differences from JavaScript and module docs for implementation details.

## Structure

- The crate merger in [a0d9a07] made Engine.IO private to `sioc`. Even after the API changes in [#35], the separate `eioc` crate exposed channels, errors and handshake types for its only consumer.
- The shared manager core in [#40] replaced the actor proposed in [#11]. Handles finish each transition under one mutex and wake the driver that owns the engine. Splitting a transition across loops required a three-step handshake to agree on namespace ownership.
- Engine.IO opens with a handshake future, then runs independent reader and writer futures in one session task. The engine actor proposed in [#13] needed a watch channel, a forwarded Close packet and transport channels to report the same end.

## Capacity and backpressure

- The crate merger removed some of the channels behind the five capacity settings in [#43]. `engine` sizes both queues between the manager and engine. Each namespace has a `receiver` queue and one `sender` budget for events and replies. Separate reply capacity compensated for the old actor's polling order.
- A queued packet retains its permit until submission or cancellation. Releasing it during a reconnect would admit another buffer of events.
- As discussed in [#12], queue limits count entries. A shared byte budget would couple independent queues and still leave individual transport reads unconstrained. The application must account for payload sizes and outstanding ack handles.
- As discussed in [#37], a full receiver pauses reads across namespaces. Writes and shutdown can still proceed. Ending that namespace, at once or after a time limit, would lose data to protect the application from its own pace. The protocol already ends a connection whose pong is late, so a limit in the client adds nothing that it asks for.
- The end of a session waits behind the packets read before it. Draining them at the end dropped what did not fit, so a full receiver lost packets that the client had already read.

## Async and shutdown

- Flushing every WebSocket frame slowed bursts of small requests. The writer now batches ready messages as described in [ad14f6a]. It flushes after a pong so the heartbeat never waits for a full batch.
- A loop never awaits a send while it has other inputs to serve. One loop that served both directions stalled the heartbeat, and the engine and the manager deadlocked once both inboxes filled.
- Every channel the server can fill is bounded. An unbounded control channel let a server grow it with repeated CONNECT or DISCONNECT packets.
- Closing an engine drops its channels and aborts the session after 30 seconds, like the `closeTimeout` of `ws`. The writer used to enforce the deadline, so a full transport channel hid the hang-up and a peer that stopped reading held `Client::join` open.
- After its close frame, the WebSocket session reads until the server's close frame, like `ws`. Dropping a socket with unread frames makes the OS reset the connection, and the server then lost packets sent just before, such as DISCONNECT.
- Process packets batched after Open in the polling reader. Processing them before starting the writer let a full manager channel block every POST, including Close.
- The driver's shutdown guard exists before its first poll and ends every handle when the task drops or panics. Cleanup inside the async body left handles open if the task was aborted before it started.

## Manager and namespaces

- Backoff doubles a `Duration` instead of a float. Verus hardly reasons about floats, and a limit below a millisecond used to round down to zero. Only the random share is still a float.
- A fresh connection from idle resets the retry budget. Cancelling a backoff or handshake used to cost the next namespace one of its retries.
- Before confirmation, only CONNECT_ERROR refuses a namespace. A DISCONNECT can cross the next CONNECT when both peers disconnect at once.
- The engine opens with the first namespace and closes after the last, once queued packets are sent. Connecting when the client opens, like JS, kept an engine for a client with no namespace.
- A receiver ends with one `CloseReason` that is stored beside its queue. Final packets and a separate terminal error left two places to look, and a full queue could hide the packet.
- A namespace that disconnects before confirmation keeps its outstanding CONNECT on a shared engine. A late success needs DISCONNECT before reuse, or the replacement could inherit the old session and auth.
- Once the server ends a namespace, it may close the whole connection if it receives more packets for that namespace. The manager discards queued writes, including DISCONNECT.
- Replaying every unsent event after a reconnect risks sending an old namespace's events under new credentials. The manager only replays events for handles that stayed open.
- In [#39], `connect` waited for the previous namespace to close. This kept one capacity pool per name but made callers wait for transport progress. Synchronous `connect` admits one live replacement. The predecessor keeps wire ownership until the server has processed DISCONNECT, ends the namespace itself or the session ends. The replacement buffers events under its own limit.
- The JavaScript server defers DISCONNECT to the next tick but handles CONNECT at once, so on Node one batch with both closed the whole connection. Submitting or flushing DISCONNECT proves nothing about the server. The engine reports a receipt instead, which is the answer to the POST or the Pong to a WebSocket Ping sent after the packet. Only the CONNECT for that name waits.

## Acks

- As discussed in [#38], each reply belongs to the connection that delivered the event. Looking up the connection only at reply time let a stale reply answer a new request on servers that reuse ids per socket.
- Reusing ack ids let late replies resolve new requests. One counter numbers sockets, requests and receipts across namespaces, and a waiter is registered only when its event leaves.
- An ack that never comes says whether the event left. Without that, an application had to treat every failure as a possible repetition.

## Engine.IO

- The heartbeat window saturates, and a deadline past what `Instant` holds falls back to 30 years. A hostile handshake with huge ping values made the addition overflow and panic the client.
- A failed WebSocket upgrade keeps polling, and out-of-place Open, Pong, and Upgrade packets are ignored, like JS. Failing the session on either ended working connections.
- The reader answers pings through a one-slot channel that keeps the pong it holds. The server needs one pong per window, and a bounded channel cannot queue one per ping.
- Traces show the start of each packet, up to its payload or the query of its namespace, because several namespaces are hard to tell apart without it. Session ids, payloads and backend error text stay out. Redacting the URL alone left other ways to log credentials or payload fragments.

- The query of the server URL is encoded again for every request. Copying it unchanged when it held no protocol parameter was a second path that only tests could check.

## Errors

- `CloseReason::Connection` carries the final connection failure. A status code can tell a caller to refresh credentials or correct a path, without exposing a backend error, request URL or response body.
- Errors are plain `thiserror` types without `miette`. Diagnostic codes and help text added a dependency tree to every build for messages an application rarely shows.
- A zero or oversized channel capacity panics in `open`, like `tokio::sync::mpsc::channel`, because it is a programming error, not a runtime condition.

## Binary

- Placeholders are checked before attachments are held, and a packet carries 1 to `MAX_ATTACHMENTS` attachments. Unchecked references reached application indexing code and could hold reassembly open.
- A namespace that closes mid-reassembly still consumes its remaining attachments. Dropping them broke the alignment of the next packet.

## Public API

- `EventRouter` reads the event name, then lets the matching variant parse the payload. A generated serde visitor per router repeated the payload parser in every user crate.
- `emit` takes a value or a closure through one trait, and so does `acknowledge`. This is the maintainer's choice. Separate `emit_binary` and `acknowledge_binary` methods were tried and reverted, because the event type already says whether it has attachments. The price is that a closure must name its parameter type, `&mut AttachmentsBuilder`.
- A WebSocket connector is a closure behind a box. A trait made the builder and the whole engine generic for one call per connection.
- Packets hold their attachments in a plain `Vec`. An optional list made an empty one a third case that every reader had to reject.
- The auth payload must serialize to a JSON object, checked at `connect`. A raw value went onto the wire, and the server answers any other CONNECT payload by closing the connection.

## Dependencies

- Tungstenite reloaded native roots on each connection and could panic with two crypto providers. The default WebSocket connector shares a rustls configuration that follows reqwest's choice of platform verifier and provider.
- aws-lc-rs stays the provider, because it is the default of rustls and reqwest. ring builds faster from cold, but most applications that use reqwest would then compile both.
- Polling decodes bodies as strict UTF-8 without reqwest's `charset` feature. Engine.IO payloads are always UTF-8, and `charset` pulled in `encoding_rs` to decode other encodings that no server sends.
- Derive output reaches serde through `sioc`, so users need no `serde` dependency for the derives alone.

## Tooling

- Use [Cargo benchmark targets](../CONTRIBUTING.md#websocket-throughput) for performance measurements. An environment switch inside an ignored test hid the workload from benchmark discovery and produced one timing per run. Criterion samples the same workload that CI runs once in test mode. Shared runners are too noisy for throughput thresholds.
- Recipes skip lockfile flags, and CI enforces every lockfile. Public recipes take no arguments, because a variadic recipe consumes the recipe names after it.
- CI runs tools directly. Raw commands show exactly what runs, use annotated output, and split into parallel jobs without a Rust toolchain for the Python and JavaScript checks.
- The MSRV job also checks the published crates against the latest dependency versions. The MSRV-aware lockfile kept an older `bytestring` and hid that a new dependent needed a newer Rust.
- The manager's decisions live in a synchronous core, so [Verus](https://github.com/verus-lang/verus) can prove the code that ships. A Lean proof, a TLA+ model and an exhaustive checker came first. Each stated the rules again in its own words, and the link between them and the code was another program or a review.
- The annotations are attributes behind `cfg(verus_only)`, so a normal build has no trace of them and no dependency on `vstd`. Verus lacks `let` chains, `retain` and some match forms, and the core avoids them.
- Waits and I/O that Verus cannot read sit in `engine/io.rs` and `manager/io.rs`, and the loops around them are proved. Each trusted function is a few lines long and decides nothing. When the trusted code still covered whole loops, one contract claimed that a polling writer never pauses before the reader, which was wrong.
- Two loops that run together meet in `futures_util::future::select` over boxed futures, because Verus has no `select!`. The boxes cost a few allocations per session.
- The proofs have their own workflow, which runs when `sioc/src` or `spec` changes, because they download a second compiler. If a new rule breaks a proof and the repair is not worth it, mark the function `external_body` and list it under "What is not proved" in the [specification](spec.md).
- Pixi manages Verus, so one lock file pins it and its compiler on every platform. No conda channel has it, so a small recipe in `spec/tools` packages the release with its checksums. This uses the `pixi-build` preview.
- [Kani](https://github.com/model-checking/kani) 0.69 proved the transition of a leaving namespace with one-slot queues, but `write` did not finish in minutes because of the maps and queues of the standard library.
- [Shuttle](https://github.com/awslabs/shuttle) needs renamed Tokio crates in the source and a cold build of minutes. Its `shuttle-tokio-impl-inner` 0.1.8 also keeps a channel open after a cancelled `reserve_owned`, which looks like a deadlock in the manager. Loom compiles `shared.rs` with its own lock and `Notify` instead.
- The integration tests share one binary, and trybuild runs only on Linux. Each test binary linked the whole client again, and trybuild took minutes on a cold Windows runner for errors that match on every platform.

[a0d9a07]: https://github.com/Stanley5249/sioc-rs/commit/a0d9a07
[#35]: https://github.com/Stanley5249/sioc-rs/pull/35
[#40]: https://github.com/Stanley5249/sioc-rs/pull/40
[#11]: https://github.com/Stanley5249/sioc-rs/issues/11
[#13]: https://github.com/Stanley5249/sioc-rs/issues/13
[#43]: https://github.com/Stanley5249/sioc-rs/issues/43
[#12]: https://github.com/Stanley5249/sioc-rs/issues/12
[#37]: https://github.com/Stanley5249/sioc-rs/issues/37
[ad14f6a]: https://github.com/Stanley5249/sioc-rs/commit/ad14f6a
[#39]: https://github.com/Stanley5249/sioc-rs/pull/39
[#38]: https://github.com/Stanley5249/sioc-rs/issues/38
