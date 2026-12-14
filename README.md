# sioc-rs

[![crates.io](https://img.shields.io/crates/v/sioc.svg)](https://crates.io/crates/sioc) [![docs.rs](https://docs.rs/sioc/badge.svg)](https://docs.rs/sioc) [![CI](https://github.com/Stanley5249/sioc-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/Stanley5249/sioc-rs/actions/workflows/ci.yml) [![codecov](https://codecov.io/gh/Stanley5249/sioc-rs/graph/badge.svg)](https://codecov.io/gh/Stanley5249/sioc-rs) [![License](https://img.shields.io/crates/l/sioc.svg)](https://crates.io/crates/sioc) [![MSRV](https://img.shields.io/badge/rustc-1.89+-blue.svg)](https://blog.rust-lang.org/2025/08/07/Rust-1.89.0.html)

A type-safe, async [Socket.IO](https://socket.io/docs/v4/socket-io-protocol/) client for Rust. It works with Socket.IO 3.x and 4.x servers.

## Installation

The examples use sioc 0.6 and require Rust 1.89 or later. If you use 0.5, see the [migration guide](docs/migration.md).

Until 0.6 reaches crates.io, install the development version from `main`.

```sh
cargo add sioc --git https://github.com/Stanley5249/sioc-rs
```

After release, use `cargo add sioc@0.6`.

## Quick start

Start the [JavaScript server](sioc/README.md#typed-events-and-acks). The examples below use Tokio and anyhow.

```sh
cargo add tokio --features macros,rt-multi-thread
cargo add anyhow
```

```rust
use sioc::prelude::*;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = "http://localhost:3000".parse()?;
    let client = ClientBuilder::new(url).open()?;
    let (client_tx, mut server_rx) = client.socket().connect()?;

    // Emit and listen here.

    Ok(())
}
```

The default namespace is `/`. You can clone `client_tx` to send events from other tasks.

### Emit

`EventType` converts the struct name to snake case. `SerializePayload` turns each field into a separate argument. This sends the equivalent of `socket.emit("echo", 42)`.

```rust
#[derive(EventType, SerializePayload)]
struct Echo(u32);

client_tx.emit(Echo(42)).await?;
```

### Listen

The server sends the number back as `socket.emit("item", 42)`. `EventRouter` maps the event name to an enum variant.

```rust
#[derive(EventType, DeserializePayload)]
struct Item(u32);

#[derive(EventRouter)]
enum ServerEvent {
    Item(Event<Item>),
}

if let Some(ServerEvent::Item(event)) = server_rx.listen::<ServerEvent>().await? {
    println!("echoed {}", event.payload.0);
}
```

### Acks

Ask the server how many numbers it has seen. Declaring `Total` as the reply type makes `emit` return an ack handle. Wait up to five seconds for the reply.

```rust
use std::time::Duration;

#[derive(EventType, SerializePayload)]
#[sioc(event(ack = "Total"))]
struct Count;

#[derive(AckType, DeserializePayload)]
struct Total(u32);

let ack = client_tx.emit(Count).await?;
let reply = ack.timeout(Duration::from_secs(5)).await?;
println!("count: {}", reply.payload.0);
```

## Comparison

[rust-socketio] registers async callbacks with `.on("item", callback)`. Each callback returns a boxed future. With `sioc`, you receive typed events in a loop and match on them. Each match arm can borrow local state.

[socketioxide] implements the server side of Socket.IO in Rust. A server registers a handler with `socket.on("echo", handler)`, and a `sioc` client sends the event with `client_tx.emit(Echo(42)).await?`.

[rust-socketio]: https://github.com/1c3t3a/rust-socketio
[socketioxide]: https://github.com/Totodore/socketioxide

## Resources

- [Examples](examples/README.md)
- [Protocol compatibility](docs/parity.md)
- [Contributing](CONTRIBUTING.md)

## Origin

`sioc` was written in the first year of learning Rust. It took 4 months to reach 0.1 and was published in May 2026. The goal was to build a generals.io bot, now [Shuai](https://github.com/Stanley5249/shuai), but existing clients made it frustrating enough to justify writing one from scratch. That turned out to be the fun part.

## License

MIT OR Apache-2.0.
