# sioc

A type-safe, async [Socket.IO](https://socket.io/docs/v4/socket-io-protocol/) client for Rust.

It connects to Socket.IO 3.x and 4.x servers over HTTP long-polling or WebSocket. Both versions use Socket.IO protocol revision 5 and [Engine.IO](https://socket.io/docs/v4/engine-io-protocol/) protocol revision 4.

## First connection

This example uses `url` and `tokio` with Tokio's `macros` and `rt-multi-thread` features.

`client.socket().connect()?` selects the default namespace `/`. Use `client.connect("/chat")?` for a named namespace. Namespaces share one connection. The client reconnects with backoff by default. This example disables retries so you can inspect a failed attempt.

```rust,no_run
use sioc::prelude::*;
use url::Url;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClientBuilder::new(Url::parse("http://localhost:3000")?)
        .reconnection(None)
        .open()?;
    let (client_tx, mut server_rx) = client.socket().connect()?;
    match server_rx.recv().await {
        Some(ServerPacket::Connect(info)) => println!("connected as {}", info.sid),
        Some(ServerPacket::Event(_)) => unreachable!("events follow the confirmation"),
        None => eprintln!("not connected: {:?}", server_rx.close_reason()),
    }
    drop(client_tx);
    client.join().await;
    Ok(())
}
```

Keep a sender alive while receiving events. Dropping the last sender disconnects the namespace. `join` waits for all namespaces and the transport to close.

Use `recv` to check whether the server accepted the namespace. The typed event loop below uses `listen`, which skips confirmations. A successful `emit` means the client accepted the event for delivery. The client sends each event at most once, in order, and keeps events that never left for the next connection.

When `recv` returns `None`, `close_reason()` tells why the namespace ended. Set `RUST_LOG=sioc=warn` with a tracing subscriber to see failed connection attempts.

Read every receiver continuously. One full receiver pauses every namespace of the client, and the server may close the connection if that takes too long. Queue capacities count items, so applications must limit payload sizes and the number of requests awaiting an ack.

## Typed events and acks

This server echoes each number and acknowledges a request for the total. Install [Bun](https://bun.sh/docs/installation) and save the code as `server.mjs`. Run `bun add socket.io@4`, then start the server with `bun server.mjs`.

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

`EventType` derives the event name `echo` from `Echo`. Each field becomes a separate argument in declaration order, so `client_tx.emit(Echo(42))` sends the equivalent of `socket.emit("echo", 42)`. `EventRouter` maps the server's `item` event to `ServerEvent::Item`.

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
enum ServerEvent {
    Item(Event<Item>),
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClientBuilder::new("http://localhost:3000".parse()?).open()?;
    let (client_tx, mut server_rx) = client.socket().connect()?;
    client_tx.emit(Echo(42)).await?;
    loop {
        match server_rx.listen::<ServerEvent>().await {
            Ok(Some(ServerEvent::Item(event))) => {
                println!("echoed {}", event.payload.0);
                break;
            }
            Err(EventError::UnknownEvent(name)) => eprintln!("ignored {name}"),
            Err(error) => return Err(error.into()),
            Ok(None) => return Ok(()),
        }
    }
    let reply = client_tx.emit(Count).await?.timeout(Duration::from_secs(5)).await?;
    println!("server saw {} events", reply.payload.0);
    drop(client_tx);
    client.join().await;
    Ok(())
}
```

An ack timeout leaves the event queued if the client has yet to send it, so retrying may repeat the operation. Only `AckError::NotSent` tells that the event never left.

### Send an object

JavaScript applications often send one object instead of several arguments. Add `#[sioc(object)]` and derive serde's traits on the same struct.

```rust
use sioc::prelude::*;

#[derive(serde::Serialize, EventType, SerializePayload)]
#[serde(rename_all = "camelCase")]
#[sioc(object)]
struct Join { user_name: String }

let event = Join { user_name: "ann".into() };
assert_eq!(event_to_json(&event).unwrap(), r#"["join",{"userName":"ann"}]"#);
```

The [attribute reference](https://docs.rs/sioc-macros) lists the other options, such as optional trailing arguments.

### Reply to a server event

When the server calls `socket.emit("ready", callback)`, the client receives an `Event<Ready>` with an `AckId<Answer>`. Pass that ID to `acknowledge` so the server can match the reply to the request.

```rust,no_run
use sioc::prelude::*;

#[derive(EventType, DeserializePayload)]
#[sioc(event(ack = "Answer"))]
struct Ready;

#[derive(AckType, SerializePayload)]
struct Answer(bool);

async fn reply(client_tx: &SocketSender, event: Event<Ready>) -> Result<(), sioc::error::SocketError> {
    client_tx.acknowledge(event.id, Answer(true)).await
}
```

## Binary attachments

Mark the event as `binary` and use a `Placeholder` for each attachment. The server receives the file name and the bytes as separate arguments.

```rust,no_run
use sioc::prelude::*;

#[derive(EventType, SerializePayload, DeserializePayload)]
#[sioc(event(binary))]
struct Image {
    name: String,
    data: Placeholder,
}

async fn send_image(client_tx: &SocketSender, png: Vec<u8>) -> Result<(), Box<dyn std::error::Error>> {
    client_tx.emit(|files: &mut AttachmentsBuilder| Image {
        name: "crab.png".into(),
        data: files.attach(png.into()),
    })
    .await?;
    Ok(())
}

fn show_image(event: Event<Image>) -> Result<(), Box<dyn std::error::Error>> {
    let bytes = event.payload.data.get(&event.attachments)?;
    println!("{} ({} bytes)", event.payload.name, bytes.len());
    Ok(())
}
```

## License

MIT OR Apache-2.0.
