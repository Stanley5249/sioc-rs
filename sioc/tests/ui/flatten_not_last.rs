use sioc::prelude::*;

#[derive(SerializePayload)]
struct Spread(#[sioc(flatten)] Vec<u32>, u32);

fn main() {}
