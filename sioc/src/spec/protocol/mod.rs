//! The protocol by role, with the rule ids of `docs/protocol.md`. Each side
//! owes its own rules, and the proofs take the server's rules as the
//! environment that every server keeps.
//!
//! [`engineio`] is the session layer: the client's rules on its requests, which
//! the contracts of `Http` demand, and the round trip of packets through their
//! text. [`socketio`] is the namespace layer on top. It rests on the Engine.IO
//! rule EIO-T1, a transport that keeps the order of each direction until it
//! fails, which the queues of [`crate::spec::shared::World`] and its `Lose`
//! stand for.

pub mod engineio;
pub mod socketio;
