use sioc::prelude::*;

#[derive(EventType, DeserializePayload)]
struct Ping;

#[derive(EventRouter)]
enum Repeated {
    Ping(Event<Ping>),
    Again(Event<Ping>),
}

#[derive(EventRouter)]
enum Bare {
    Ping(Ping),
}

fn main() {}
