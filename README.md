# sioc-rs

[![crates.io](https://img.shields.io/crates/v/sioc.svg)](https://crates.io/crates/sioc) [![docs.rs](https://docs.rs/sioc/badge.svg)](https://docs.rs/sioc) [![CI](https://github.com/Stanley5249/sioc-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/Stanley5249/sioc-rs/actions/workflows/ci.yml) [![codecov](https://codecov.io/gh/Stanley5249/sioc-rs/graph/badge.svg)](https://codecov.io/gh/Stanley5249/sioc-rs) [![License](https://img.shields.io/crates/l/sioc.svg)](https://crates.io/crates/sioc) [![MSRV](https://img.shields.io/badge/rustc-1.89+-blue.svg)](https://blog.rust-lang.org/2025/08/07/Rust-1.89.0.html)

A type-safe, async client for Rust that speaks [Socket.IO protocol revision 5](https://socket.io/docs/v4/socket-io-protocol/), the protocol of Socket.IO 3.x and 4.x servers.

## Quick start

Create a client and connect to a namespace. `tx` is cheap to clone and share across tasks.

```rust
use sioc::prelude::*;
use url::Url;

let url = Url::parse("http://localhost:3000")?;
let client = ClientBuilder::new(url).open()?;
let (tx, mut rx) = client.socket().connect()?;
```

To send an auth payload with the CONNECT, like socket.io-client's `auth` option, use `client.socket`. The payload must serialize to a JSON object.

```rust
let auth = serde_json::json!({ "token": "secret" });
let (tx, mut rx) = client.socket().namespace("/admin").auth(&auth).connect()?;
```

### Emit

`EventType` gives the event name, which defaults to the struct name in snake case. `SerializePayload` writes the fields as a JSON array, so `Say` goes out as `42["message","Hello World!"]`.

```rust
#[derive(Debug, EventType, SerializePayload)]
#[sioc(event(name = "message"))]
struct Say {
    text: String,
}

tx.emit(Say { text: "Hello World!".into() }).await?;
```

### Listen

Collect the server event types into an enum that derives `EventRouter`, and call `rx.listen()` in a loop. `Event<E>` carries the payload, the ack id, and the binary attachments.

```rust
#[derive(Debug, EventType, DeserializePayload)]
#[sioc(event(name = "message"))]
struct Message {
    from: String,
    text: String,
}

#[derive(Debug, EventRouter)]
enum ChatEvent {
    Message(Event<Message>),
}

while let Some(event) = rx.listen::<ChatEvent>().await? {
    match event {
        ChatEvent::Message(Event { payload: Message { from, text }, .. }) => {
            println!("{from}: {text}");
        }
    }
}
```

### Acks

An event declares its ack type with `ack = "TypeName"`, so the compiler catches a mismatched reply. Emitting such an event returns an `AckHandle<A>`, which you await with an optional timeout.

```rust
use std::time::Duration;

#[derive(Debug, EventType, SerializePayload)]
#[sioc(event(name = "join", ack = "RoomInfo"))]
struct Join {
    room: String,
    name: String,
}

#[derive(Debug, AckType, DeserializePayload)]
struct RoomInfo {
    members: u32,
}

let Ack { payload: RoomInfo { members }, .. } = tx
    .emit(Join { room: "rust".into(), name: "ferris".into() })
    .await?
    .timeout(Duration::from_secs(5))
    .await?;

println!("joined rust with {members} members");
```

An ack timeout stops waiting for a reply. Even a buffered event may reach the server later, so a retry can repeat an operation.

When the server asks for an ack, `Event<E>` carries an `AckId<A>`, and `tx.acknowledge` takes it with a value of the expected type.

```rust
#[derive(Debug, EventType, DeserializePayload)]
#[sioc(event(name = "confirm", ack = "Answer"))]
struct Confirm {
    question: String,
}

#[derive(Debug, AckType, SerializePayload)]
struct Answer(bool);

#[derive(Debug, EventRouter)]
enum ChatEvent {
    Confirm(Event<Confirm>),
}

while let Some(event) = rx.listen::<ChatEvent>().await? {
    match event {
        ChatEvent::Confirm(Event { payload: Confirm { question }, id, .. }) => {
            println!("? {question}");
            tx.acknowledge(id, Answer(true)).await?;
        }
    }
}
```

### Binary

Socket.IO sends binary data as attachments, separate frames that follow the JSON packet. The JS library finds binary objects at runtime, but `sioc` has you attach the bytes in an `AttachmentsBuilder` closure and store the returned `Placeholder`. The receiver reads them back with `data.get(&attachments)`. A binary packet carries 1 to `MAX_ATTACHMENTS` attachments. The client checks placeholder indices before sending the packet.

```rust
use bytes::Bytes;

#[derive(Debug, EventType, SerializePayload, DeserializePayload)]
#[sioc(event(name = "image", binary))]
struct Image {
    name: String,
    data: Placeholder,
}
```

```rust
let png = Bytes::from_static(b"\x89PNG\r\n\x1a\n");
tx.emit(|a: &mut AttachmentsBuilder| Image {
    name: "crab.png".into(),
    data: a.attach(png), // slot 0
})
.await?;
```

```rust
#[derive(Debug, EventRouter)]
enum ChatEvent {
    Image(Event<Image>),
}

while let Some(event) = rx.listen::<ChatEvent>().await? {
    match event {
        ChatEvent::Image(Event {
            payload: Image { name, data },
            attachments, // Vec<Bytes>
            ..
        }) => {
            let bytes = data.get(&attachments)?;
            println!("image {name}: {} bytes", bytes.len());
        }
    }
}
```

## Migrating from 0.5

See the [0.6 migration guide](docs/migration.md) for API changes, reconnection defaults and shutdown behavior.

## Status

Early development. Expect breaking changes. End-to-end tests run against the reference JavaScript server, and [`docs/parity.md`](docs/parity.md) lists where the client differs from the JavaScript clients.

## Comparison

[rust-socketio](https://github.com/1c3t3a/rust-socketio) is a client with a callback API, so state shared between callbacks and other tasks may need synchronization. [socketioxide](https://github.com/Totodore/socketioxide) is a server with registered handlers and extractors. `sioc` is a client whose events arrive in the caller's receive loop, where the application state can stay.

## Examples

See [examples](examples/README.md) for runnable clients and reference servers.

## Development

Read [`CONTRIBUTING.md`](CONTRIBUTING.md) before opening an issue or a pull request. You need [just](https://just.systems/man/en/packages.html) and [rustup](https://rustup.rs/), and `just install` sets up the pinned nightly formatter. Run `just --list` to browse commands. Unsuffixed recipes cover Rust, and `-all` variants add other languages and end-to-end tests. Public recipes take no arguments, so pass arguments to a private helper, such as `just _nextest -E 'test(ack)'`.

Other workflows need their own tools:

- Tests: [cargo-nextest](https://nexte.st/docs/installation/pre-built-binaries/).
- End-to-end tests and JavaScript tooling: [Bun](https://bun.sh/docs/installation).
- The Python example and tooling: [uv](https://docs.astral.sh/uv/getting-started/installation/).
- Dependency checks: [cargo-deny](https://embarkstudios.github.io/cargo-deny/cli/index.html).
- Coverage: [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov#installation) and `rustup component add llvm-tools-preview`.
- MSRV checks: the toolchain named by `msrv` in [`justfile`](justfile).

### WebSocket throughput

Install [cargo-nextest 0.9.117 or newer](https://nexte.st/docs/features/benchmarks/) and run `bun install`. Then run the benchmarks on an idle machine.

```sh
cargo nextest bench --workspace --all-targets
```

Criterion measures WebSocket requests with one or 64 outstanding acks against a local Bun server. Each element is one checked ack. Compare the throughput intervals for the same window on the same machine. Startup, the handshake and shutdown fall outside the timed samples.

`just test-e2e` and CI run one iteration per window without timing thresholds. Use `just test` for Rust tests without Bun.

## Origin

`sioc` was written in the first year of learning Rust. It took 4 months to reach 0.1 and was published in May 2026. The goal was to build a generals.io bot, now [Shuai](https://github.com/Stanley5249/shuai), but existing clients made it frustrating enough to justify writing one from scratch. That turned out to be the fun part.

## License

MIT OR Apache-2.0.
