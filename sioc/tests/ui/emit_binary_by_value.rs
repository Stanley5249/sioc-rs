use sioc::prelude::*;

#[derive(EventType, SerializePayload)]
#[sioc(event(binary))]
struct Image(Placeholder);

async fn send(tx: SocketSender, image: Image) {
    tx.emit(image).await.unwrap();
}

fn main() {}
