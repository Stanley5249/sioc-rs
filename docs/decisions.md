# Decisions

Choices that someone could reasonably want to reverse. Each entry says what was chosen, which option lost and why. "Revisit" names the change that would reopen it. "Maintainer" marks a choice that belongs to the maintainer, so ask before reversing it.

The [design](design.md) describes the result, and the [protocol comparison](parity.md) gives the reasons for differences from the JavaScript client.

## Public API

- **Maintainer.** `emit` takes a value or a closure through the `Emit` trait, and `acknowledge` does the same through `Acknowledge`. Separate `emit_binary` and `acknowledge_binary` methods were tried and reverted, because the event type already says whether it has attachments. The price is that a closure must name its parameter type, `&mut AttachmentsBuilder`. The parameters of both traits are public, because applications name them in the bounds of their own wrappers.
- `connect` returns at once, also for a name that is still disconnecting. In [#39] it waited for the old namespace, which kept one buffer per name but made callers wait for the network. Now each socket has its own buffer.
- `try_recv` returns Tokio's `TryRecvError`. An error of our own would hide nothing, because `AckHandle::new` and `AckError::Timeout` expose Tokio types too. Revisit if those two go away.
- A WebSocket connector is a closure behind a box. A trait made the builder and the whole engine generic for one call per connection.
- Packets hold their attachments in a plain `Vec`. An optional list made an empty one a third case that every reader had to reject.
- `EventRouter` reads the event name, then lets the matching variant parse the payload. A generated serde visitor per router repeated the payload parser in every user crate.
- Errors are plain `thiserror` types without `miette`, which added a dependency tree to every build for messages that an application rarely shows.
- A zero or oversized channel capacity panics in `open`, like `tokio::sync::mpsc::channel`, because it is a programming error.
- Derive output reaches serde through `sioc`, so users need no `serde` dependency for the derives alone.

## Structure

- Engine.IO is a private module since [a0d9a07]. The separate `eioc` crate exposed channels, errors and handshake types for its only consumer. Revisit if another crate needs Engine.IO alone.
- Handles change a shared core under a mutex, since [#40]. The actor of [#11] split one transition across loops and needed a three-step handshake to agree on who owns a namespace.
- One session task runs one loop. The engine actor of [#13] needed a watch channel, a forwarded Close packet and transport channels to report the same end. A reader and a writer inside one task still had to agree on which of them pauses or ends first, and a proof could only say what each had done once it returned. The loop keeps all of that in `Session`, so its promises hold at every step.

## Queues

- Polling limits each incoming GET separately. A byte limit alone still lets many short packets fill a much larger queue. The byte limit matches the default WebSocket message limit. Revisit both limits if a supported server needs larger batches.
- The default polling client refuses redirects because a redirected POST can send application data to a different endpoint. Applications that need redirects can supply their own HTTP client.
- Queue limits count entries, as discussed in [#12]. A shared byte budget would couple independent queues and still not bound a single read.
- A full receiver pauses reads, as discussed in [#37]. Ending its namespace, at once or after a time limit, would lose data to protect the application from its own pace.
- Events and replies share one send buffer. A separate reply capacity in [#43] only made up for the polling order of the old actor.
- A reconnection keeps the send slots of waiting packets. Releasing them would admit another buffer of events on each attempt.

## Sessions

- Only sockets that stayed open replay their events. Keeping them for the next `connect` of the same name could send them under new credentials.
- Namespace reuse assumes the server has processed DISCONNECT by the time its receipt arrives (R1). Waiting for the write or the flush is not enough, because Node defers DISCONNECT to the next tick, handles CONNECT at once and then closes the whole connection.
- Ack ids never repeat, also across namespaces. Reused ids let a late reply resolve a new request.
- A fresh connection from idle resets the retry budget. Otherwise a cancelled attempt costs the next namespace one of its retries.
- Backoff doubles a `Duration`. Verus hardly reasons about floats, and a limit below a millisecond used to round down to zero.
- After its close frame, a WebSocket session reads until the server's. Dropping a socket with unread frames makes the OS reset the connection, and the server then loses packets sent just before.
- The driver enforces the close timeout by aborting the session. When the writer enforced it, a full channel or a peer that stopped reading held `Client::join` open.
- The WebSocket loop batches ready messages since [ad14f6a], because a flush per frame slowed bursts of small requests. It flushes after a pong, so the heartbeat never waits for a full batch.
- The heartbeat window is at most 30 years long. A hostile handshake with huge ping values would otherwise overflow and panic the client.

## Dependencies

- The default WebSocket connector shares one rustls configuration that follows reqwest's platform verifier and provider. Tungstenite's own reloaded the native roots on each connection and could panic with two crypto providers.
- aws-lc-rs stays the provider, because it is the default of rustls and reqwest. ring builds faster from cold, but most applications that use reqwest would then compile both. Revisit when that default changes.
- Polling decodes bodies as strict UTF-8 without reqwest's `charset` feature, which pulls in `encoding_rs` for encodings that no server sends.

## Proofs

- Verus proves the code that ships, so each rule is stated once in prose and once in Verus. A Lean proof, a TLA+ model and an exhaustive checker came first. Each stated the rules again in its own words, and only a program or a review linked them to the code. Revisit if Verus stops following the Rust versions that this crate supports.
- The annotations are attributes behind `cfg(verus_only)`. A normal build has no trace of them and no dependency on `vstd`.
- Trusted functions are a few lines long. When they covered whole loops, one contract claimed that a polling writer never pauses before the reader, which was wrong.
- Each loop waits in one trusted function, `Http::next` or `Socket::next`, because Verus cannot read `tokio::select!`. Both directions of a WebSocket need the same stream, so `Socket` polls them by hand and lets them take turns. When reads always went first, a flood from the server used up Tokio's budget and no pong went out. Revisit when Verus reads `select!`.
- **Maintainer.** Proved code stays proved. A change that breaks a proof comes with the repaired proof. If the repair would hurt the API, the readability or the speed, change the code. Only the maintainer may drop a theorem, turn a proved function into a trusted one, or weaken a rule in the [specification](spec.md) to make a proof pass. Stop and ask, because otherwise any rule could lose its proof whenever a repair looks expensive. A theorem may move to another function if it promises as much there.
- Loom tries the interleavings of `shared.rs`. [Shuttle](https://github.com/awslabs/shuttle) needs renamed Tokio crates in the source, and its `shuttle-tokio-impl-inner` 0.1.8 keeps a channel open after a cancelled `reserve_owned`, which looks like a deadlock in the manager.
- [Kani](https://github.com/model-checking/kani) 0.69 did not finish `write` in minutes because of the maps and queues of the standard library. It could still check small functions that Verus only trusts.
- Pixi pins Verus and its compiler in one lock file. No conda channel has Verus, so a recipe in `spec/tools` packages the release through the `pixi-build` preview. Revisit when a channel has it.

## Tooling

- [Cargo benchmark targets](../CONTRIBUTING.md#websocket-throughput) measure performance. An environment switch inside an ignored test hid the workload and gave one timing per run. CI sets no threshold, because shared runners are too noisy.
- Public recipes take no arguments, because a variadic recipe consumes the recipe names after it. They skip lockfile flags, and CI enforces every lockfile.
- CI runs the tools directly and not through `just`. Raw commands show exactly what runs, annotate errors and split into parallel jobs.
- The proofs have their own workflow, because they download a second compiler. It runs when `sioc/src` or `spec` changes.
- The MSRV job also checks the published crates against the latest dependency versions. The lockfile once hid that a new dependent needed a newer Rust.
- The integration tests share one binary, and trybuild runs only on Linux. Each extra binary links the whole client again, and trybuild takes minutes on a cold Windows runner.

[a0d9a07]: https://github.com/Stanley5249/sioc-rs/commit/a0d9a07
[ad14f6a]: https://github.com/Stanley5249/sioc-rs/commit/ad14f6a
[#11]: https://github.com/Stanley5249/sioc-rs/issues/11
[#12]: https://github.com/Stanley5249/sioc-rs/issues/12
[#13]: https://github.com/Stanley5249/sioc-rs/issues/13
[#37]: https://github.com/Stanley5249/sioc-rs/issues/37
[#39]: https://github.com/Stanley5249/sioc-rs/pull/39
[#40]: https://github.com/Stanley5249/sioc-rs/pull/40
[#43]: https://github.com/Stanley5249/sioc-rs/issues/43
