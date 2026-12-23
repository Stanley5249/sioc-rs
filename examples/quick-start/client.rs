//! Demonstrates a Socket.IO chat client exchanging typed events,
//! acknowledgements, and binary attachments with a server and its bot.
//! `sioc` derive macros enforce event schemas at compile time:
//! [`EventType`]/[`AckType`] define the event contract,
//! [`SerializePayload`]/[`DeserializePayload`] handle wire encoding, and
//! [`EventRouter`] dispatches incoming events by name.

use std::error::Error;
use std::time::Duration;

use bytes::Bytes;
use sioc::prelude::*;
use tracing_subscriber::EnvFilter;
use url::Url;

/// Asks the server to join a chat room, answered by a [`RoomInfo`] ack.
#[derive(Debug, EventType, SerializePayload)]
#[sioc(event(name = "join", ack = "RoomInfo"))]
struct Join {
    room: String,
    name: String,
}

/// Ack for the [`Join`] event. The member count includes the bot.
#[derive(Debug, AckType, DeserializePayload)]
struct RoomInfo {
    members: u32,
}

/// Sends a chat message to the room.
#[derive(Debug, EventType, SerializePayload)]
#[sioc(event(name = "message"))]
struct Say {
    text: String,
}

/// Carries a chat message from another room member.
#[derive(Debug, EventType, DeserializePayload)]
#[sioc(event(name = "message"))]
struct Message {
    from: String,
    text: String,
}

/// Carries a room announcement from the server.
#[derive(Debug, EventType, DeserializePayload)]
#[sioc(event(name = "notice"))]
struct Notice {
    text: String,
}

/// Asks the client a yes-or-no question, answered by an [`Answer`] ack.
#[derive(Debug, EventType, DeserializePayload)]
#[sioc(event(name = "confirm", ack = "Answer"))]
struct Confirm {
    question: String,
}

/// Ack for the [`Confirm`] event.
#[derive(Debug, AckType, SerializePayload)]
struct Answer(bool);

/// Carries an image as a binary attachment, both to and from the room.
#[derive(Debug, EventType, SerializePayload, DeserializePayload)]
#[sioc(event(name = "image", binary))]
struct Image {
    name: String,
    data: Placeholder,
}

/// Routes incoming server events by name.
#[derive(Debug, EventRouter)]
enum ChatEvent {
    Message(Event<Message>),
    Notice(Event<Notice>),
    Confirm(Event<Confirm>),
    Image(Event<Image>),
}

async fn run() -> Result<(), Box<dyn Error>> {
    let url = Url::parse("http://127.0.0.1:3000")?;

    let client = ClientBuilder::new(url).open()?;
    let (tx, mut rx) = client.connect("/")?;

    let room = "rust".to_string();

    let Ack {
        payload: RoomInfo { members },
        ..
    } = tx
        .emit(Join {
            room: room.clone(),
            name: "ferris".into(),
        })
        .await?
        .timeout(Duration::from_secs(5))
        .await?;

    println!("client <- ack       join: {members} members");

    let png = Bytes::from_static(b"\x89PNG\r\n\x1a\n");
    tx.emit(|a: &mut AttachmentsBuilder| Image {
        name: "crab.png".into(),
        data: a.attach(png), // slot 0
    })
    .await?;

    tx.emit(Say {
        text: "hello from Rust!".into(),
    })
    .await?;

    while let Some(event) = rx.listen::<ChatEvent>().await? {
        match event {
            ChatEvent::Message(Event {
                payload: Message { from, text },
                ..
            }) => {
                println!("client <- message   {from}: {text}");
            }
            ChatEvent::Notice(Event {
                payload: Notice { text },
                ..
            }) => {
                println!("client <- notice    {text}");
            }
            ChatEvent::Confirm(Event {
                payload: Confirm { question },
                id,
                ..
            }) => {
                println!("client <- confirm   {question}");

                tx.acknowledge(id, Answer(true)).await?;
            }
            ChatEvent::Image(Event {
                payload: Image { name, data },
                attachments,
                ..
            }) => {
                let bytes = data.get(&attachments)?;
                println!("client <- image     {name} ({} bytes)", bytes.len());
            }
        }
    }

    tx.disconnect();
    client.join().await;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    // Logs go to stderr so they never interleave with the chat transcript on
    // stdout.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .pretty()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    run().await
}
