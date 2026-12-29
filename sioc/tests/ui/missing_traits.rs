use sioc::prelude::*;

struct Total(u32);

#[derive(EventType, SerializePayload)]
#[sioc(event(ack = "Total"))]
struct Count(Total);

fn main() {}
