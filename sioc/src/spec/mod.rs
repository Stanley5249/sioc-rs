//! The rules of `docs/spec.md` as definitions and theorems. Only
//! `cargo verus` compiles this module, and `just prove` checks it.
//!
//! [`client`] says how the state of one namespace changes, and each function
//! in `manager/core.rs` promises exactly that change. [`session`] puts such a
//! client in front of a hostile server and a network that may fail, and
//! [`rules`] proves the rules for runs and queues of any length. [`shared`]
//! puts many names on one connection.

pub mod client;
pub mod driver;
pub mod engine;
mod invariant;
pub mod liveness;
pub mod outside;
pub mod rules;
pub mod session;
pub mod shared;
pub mod wire;
