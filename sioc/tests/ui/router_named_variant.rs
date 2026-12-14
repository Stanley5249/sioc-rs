use sioc::prelude::*;

#[derive(EventType, DeserializePayload)]
struct Ping;

#[derive(EventRouter)]
enum Router {
    Ping { event: Event<Ping> },
}

fn main() {}
