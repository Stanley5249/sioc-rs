//! The protocol by role, with the rule ids of `docs/protocol.md`. Each side
//! owes its own rules, and the proofs take the server's rules as the
//! environment that every server keeps.
//!
//! [`socketio`] is the namespace layer. It rests on the Engine.IO rule EIO-T1,
//! a transport that keeps the order of each direction until it fails, which the
//! queues of [`crate::spec::shared::World`] and its `Lose` stand for. The other
//! Engine.IO rules are stated by the contracts that `docs/protocol.md` names.

pub mod socketio;
