# eioc

**This crate is no longer maintained.** Use [`sioc`](https://crates.io/crates/sioc) instead. Since version 0.6, `sioc` includes its own Engine.IO client. The [migration guide](https://github.com/Stanley5249/sioc-rs/blob/v0.6.0/docs/migration.md) explains how to upgrade from 0.5.

Version 0.5.1 has the same code as 0.5.0, so projects on `sioc` 0.5 keep working.

Async [Engine.IO protocol v4](https://socket.io/docs/v4/engine-io-protocol/) client for Rust.

## What is the Engine.IO protocol?

The [Engine.IO protocol v4](https://socket.io/docs/v4/engine-io-protocol/) enables full-duplex, low-overhead communication between a client and a server. It is based on the WebSocket protocol and uses HTTP long-polling as fallback if a WebSocket connection cannot be established.

## Usage

Only `sioc` 0.5 and earlier use this crate. There is no replacement for using Engine.IO on its own.

## License

MIT OR Apache-2.0.
