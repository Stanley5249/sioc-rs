# Decisions

This repository records the current decisions. The cited issues, pull requests and commits explain the alternatives considered at the time. See the [parity notes](parity.md) for differences from JavaScript and module docs for implementation details.

## Structure

- The crate merger in [a0d9a07] made Engine.IO private to `sioc`. Even after the API changes in [#35], the separate `eioc` crate exposed channels, errors and handshake types for its only consumer.
- The shared manager core in [#40] replaced the actor proposed in [#11]. Handles finish each transition under one mutex and wake the driver that owns the engine. Splitting a transition across loops required a three-step handshake to agree on namespace ownership.
- Engine.IO opens with a handshake future, then runs independent reader and writer futures in one session task. Task completion tells the manager when to drain, even with a full receiver. The engine actor proposed in [#13] needed a watch channel, a forwarded Close packet and transport channels to report the same end.

## Capacity and backpressure

- The crate merger removed some of the channels behind the five capacity settings in [#43]. `engine` sizes both queues between the manager and engine. Each namespace has a `receiver` queue and one `sender` budget for events and replies. Separate reply capacity compensated for the old actor's polling order.
- A sender's semaphore identifies its handles, so the manager needs no separate owner id. A queued packet retains its permit until submission or cancellation. Releasing it during a reconnect would admit another buffer of events.
- As discussed in [#12], queue limits count entries. A shared byte budget would couple independent queues and still leave individual transport reads unconstrained. The application must account for payload sizes and outstanding ack handles.
- As discussed in [#37], a full receiver pauses reads across namespaces. Writes and shutdown can still proceed. Disconnecting that namespace loses data on a burst. Holding one extra packet per namespace only delays the stall.
- At session end, retry the held packet before draining later messages. Drop packets that still cannot fit. Guaranteeing delivery after the session ends would require unbounded storage or waiting for the application.

## Async and shutdown

- Flushing every WebSocket frame slowed bursts of small requests. The writer now batches ready messages as described in [ad14f6a]. It flushes after a pong so the heartbeat never waits for a full batch.
- A loop never awaits a send while it has other inputs to serve. One loop that served both directions stalled the heartbeat, and the engine and the manager deadlocked once both inboxes filled.
- Every channel the server can fill is bounded. An unbounded control channel let a server grow it with repeated CONNECT or DISCONNECT packets.
- Closing an engine drops its channels and aborts the session after 30 seconds, like the `closeTimeout` of `ws`. The writer used to enforce the deadline, so a full transport channel hid the hang-up and a peer that stopped reading held `Client::join` open.
- After its close frame, the WebSocket session reads until the server's close frame, like `ws`. Dropping a socket with unread frames makes the OS reset the connection, and the server then lost packets sent just before, such as DISCONNECT.
- Process packets batched after Open in the polling reader. Processing them before starting the writer let a full manager channel block every POST, including Close.
- The driver's shutdown guard exists before its first poll and ends every handle when the task drops or panics. Cleanup inside the async body left handles open if the task was aborted before it started.

## Manager and namespaces

- A fresh connection from idle resets the retry budget. Cancelling a backoff or handshake used to cost the next namespace one of its retries.
- Before confirmation, only CONNECT_ERROR refuses a namespace. A DISCONNECT can cross the next CONNECT when both peers disconnect at once.
- The engine opens with the first namespace and closes after the last, once queued packets are sent. Connecting when the client opens, like JS, kept an engine for a client with no namespace.
- A full data queue used to block shutdown. A separate oneshot carries the final server packet or connection failure.
- A namespace that disconnects before confirmation keeps its outstanding CONNECT on a shared engine. A late success needs DISCONNECT before reuse, or the replacement could inherit the old session and auth.
- Once the server ends a namespace, it may close the whole connection if it receives more packets for that namespace. The manager discards queued writes, including DISCONNECT.
- Replaying every unsent event after a reconnect risks sending an old namespace's events under new credentials. The manager only replays events for handles that stayed open.
- In [#39], `connect` waited for the previous namespace to close. This kept one capacity pool per name but made callers wait for transport progress. Synchronous `connect` admits one live replacement. The predecessor keeps wire ownership until the server has processed DISCONNECT, ends the namespace itself or the session ends. The replacement buffers events under its own limit.
- The JavaScript server defers DISCONNECT to the next tick but handles CONNECT at once, so on Node one batch with both closed the whole connection. Submitting or flushing DISCONNECT proves nothing about the server. The engine reports a receipt instead, which is the answer to the POST or the Pong to a WebSocket Ping sent after the packet. Only the CONNECT for that name waits.

## Acks

- As discussed in [#38], each reply belongs to the connection that delivered the event. Looking up the connection only at reply time let a stale reply answer a new request on servers that reuse ids per socket.
- Reusing ack ids let late replies resolve new requests. The manager assigns ids across namespaces and registers a waiter only when it submits the event.

## Engine.IO

- The heartbeat window saturates, and a deadline past what `Instant` holds falls back to 30 years. A hostile handshake with huge ping values made the addition overflow and panic the client.
- A failed WebSocket upgrade keeps polling, and out-of-place Open, Pong, and Upgrade packets are ignored, like JS. Failing the session on either ended working connections.
- The reader answers pings through a one-slot channel that keeps the pong it holds. The server needs one pong per window, and a bounded channel cannot queue one per ping.
- Keep session ids, namespaces and backend error text out of traces. Redacting the URL alone left other ways to log credentials or payload fragments.

## Errors

- A receiver records the final connection failure after EOF. A status code can tell a caller to refresh credentials or correct a path, without exposing a backend error, request URL or response body.
- Errors are plain `thiserror` types without `miette`. Diagnostic codes and help text added a dependency tree to every build for messages an application rarely shows.
- A zero or oversized channel capacity panics in `open`, like `tokio::sync::mpsc::channel`, because it is a programming error, not a runtime condition.

## Binary

- Placeholders are checked before attachments are held, and a packet carries 1 to `MAX_ATTACHMENTS` attachments. Unchecked references reached application indexing code and could hold reassembly open.
- A namespace that closes mid-reassembly still consumes its remaining attachments. Dropping them broke the alignment of the next packet.

## Public API

- `EventRouter` reads the event name, then lets the matching variant parse the payload. A generated serde visitor per router repeated the payload parser in every user crate.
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
- `manager/model.rs` runs random sequences of `Core` calls against a strict server. Handles and the driver change the core one locked transition at a time, so a sequence stands for any interleaving of them. Hand-written scenarios had missed the CONNECT that overtook a DISCONNECT. A seeded loop over `fastrand` needs no new dependency, and most sequences are too short to need shrinking.
- [Shuttle](https://github.com/awslabs/shuttle) checked the driver's wakeups outside the repository and found no fault. Running it here needs renamed Tokio crates in the source and a cold build of minutes. In `shuttle-tokio-impl-inner` 0.1.8, a cancelled `reserve_owned` also keeps its channel open, which looks like a deadlock in the manager.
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
