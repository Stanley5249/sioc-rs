# sioc

A type-safe, async [Socket.IO](https://socket.io/docs/v4/socket-io-protocol/) client for Rust.

Socket.IO numbers its libraries and its protocols separately. `sioc` speaks Socket.IO protocol revision 5 over [Engine.IO](https://socket.io/docs/v4/engine-io-protocol/) protocol revision 4, which Socket.IO 3.x and 4.x servers use, and its behavior follows the JavaScript client, socket.io-client.

- Namespaces share one connection, which opens with the first namespace and reconnects with backoff like the JavaScript client.
- Derive macros type every event and ack, and events arrive in a match loop where the application state lives.
- Binary attachments travel with events and acks.
- Networking uses [`tokio`](https://docs.rs/tokio), [`reqwest`](https://docs.rs/reqwest), and [`tokio-tungstenite`](https://docs.rs/tokio-tungstenite), over HTTP long-polling or WebSocket.

## First connection

Add `sioc`, `url` and `tokio` with Tokio's `macros` and `rt-multi-thread` features. Run this against a local Socket.IO server.

```rust,no_run
use sioc::prelude::*;
use url::Url;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClientBuilder::new(Url::parse("http://localhost:3000")?)
        .reconnection(None)
        .open()?;
    let (tx, mut rx) = client.socket().connect()?;
    match rx.recv().await {
        Some(ServerPacket::Connect(info)) => println!("connected as {}", info.sid),
        Some(ServerPacket::ConnectError(error)) => eprintln!("refused: {error}"),
        None => eprintln!("connection ended: {:?}", rx.terminal_error()),
        _ => eprintln!("unexpected packet before confirmation"),
    }
    drop(tx);
    client.join().await;
    Ok(())
}
```

Keep a sender alive while receiving events. Dropping the last sender disconnects the namespace. `join` waits for all namespaces and the transport to close.

Use `recv` to check whether the server accepted the namespace. A successful `emit` means the client accepted the event for delivery. After a connection loss, the client sends only buffered events that never reached the engine and whose namespace handles remain live. The typed event loop below uses `listen`, which skips confirmations and refusals.

After EOF, `terminal_error()` reports the last connection failure if retries ran out or were disabled. Set `RUST_LOG=sioc=warn` with a tracing subscriber to see failed attempts.

Drain every receiver. Queue capacities count items, so applications must limit payload sizes and the number of requests awaiting an ack. One full receiver can stall all namespaces, and packets that still cannot fit when the session ends are lost.

## Typed events and acks

This Socket.IO server echoes each number and acknowledges a request for the total.

```js
import { Server } from "socket.io";

new Server(3000).on("connection", (socket) => {
  let seen = 0;
  socket.on("echo", (n) => {
    seen++;
    socket.emit("item", n);
  });
  socket.on("count", (ack) => ack(seen));
});
```

`EventType::Ack` determines what a successful emit returns. `Echo` uses the default `NoAck` and returns `()`. `Count` declares `Total` as its reply, so it returns an `AckHandle<Total>`.

```rust,no_run
use sioc::prelude::*;
use sioc::error::EventError;
use std::time::Duration;

#[derive(EventType, SerializePayload)]
struct Echo(u32);

#[derive(EventType, SerializePayload)]
#[sioc(event(ack = "Total"))]
struct Count;

#[derive(AckType, DeserializePayload)]
struct Total(u32);

#[derive(EventType, DeserializePayload)]
struct Item(u32);

#[derive(EventRouter)]
enum Incoming {
    Item(Event<Item>),
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClientBuilder::new("http://localhost:3000".parse()?).open()?;
    let (tx, mut rx) = client.socket().connect()?;
    tx.emit(Echo(42)).await?;
    loop {
        match rx.listen::<Incoming>().await {
            Ok(Some(Incoming::Item(event))) => {
                println!("echoed {}", event.payload.0);
                break;
            }
            Err(EventError::UnknownEvent(name)) => eprintln!("ignored {name}"),
            Err(error) => return Err(error.into()),
            Ok(None) => return Ok(()),
        }
    }
    let reply = tx.emit(Count).await?.timeout(Duration::from_secs(5)).await?;
    println!("server saw {} events", reply.payload.0);
    drop(tx);
    client.join().await;
    Ok(())
}
```

An ack timeout leaves the event queued if the client has yet to send it. Retrying may repeat the operation.

## License

MIT OR Apache-2.0.
