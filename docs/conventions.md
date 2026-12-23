# Conventions

## Ownership and progress

- Give mutable state one owner. A task or a synchronous core can own it. Under a mutex, finish the whole transition before unlocking and never await with the guard held.
- Bound every queue the server can fill. Count a queued item against its permit until submission or cancellation. Moving it to another buffer must preserve that charge.
- A full output may pause its ordered input. Keep independent writes, deadlines, shutdown and cleanup runnable. Check what wakes each wait and avoid circular waits.
- Use cancel-safe branches in `select!`. Keep a future that must survive another branch winning, such as an HTTP request in flight, outside the selection.
- Give each component one end signal. Cleanup must finish even if the application stops reading or the owner drops before its first poll.
- Put protocol decisions in synchronous code when possible. Add a task, channel, buffer or flag only when it has a distinct responsibility.

## Protocol and naming

- Follow the [specification](spec.md). The protocol documents come first, then what released servers do. The JavaScript client is a reference for the rest. Use protocol names first and Rust conventions for ownership and APIs.
- Send strictly. When receiving, accept only a deviation that a released server shows.
- Name directional types and channel ends after the sender, such as `ServerMessage` and `client_tx`. A transport carries frames, each protocol defines packets, and Engine.IO messages carry Socket.IO data.
- Engines open and close. Namespaces connect and disconnect. Joining waits for a task. Draining consumes queued items.
- Use `Config` for subsystem settings, `Options` for one operation's parameters and `Builder` for stepwise construction.

## Public API

- Each public item has one public path, and `prelude` is the only other re-export. `Result` and `Error` stay out of `prelude`, so they do not shadow `std`.
- Make an item public only for callers outside the workspace, such as users, derive expansions, and implementations of public traits.
- Public error enums are `#[non_exhaustive]`, and so is a configuration type likely to grow. A type that mirrors a fixed protocol set, such as a packet, stays exhaustive.

## Style

`rustfmt.toml`, Clippy, and the workspace lints cover formatting, imports, and missing docs. Write a Cargo requirement to its leftmost nonzero component, such as `"1"` or `"0.7"`, or to the release that added what the code uses, and let the lockfile pin exact versions.

## Tests

- Unit tests sit at the bottom of their file or in the module's `tests.rs`. Derive and end-to-end tests share the `sioc/tests/integration` binary. Put performance measurements in Cargo benchmark targets under `sioc/benches`.
- Test a rule at the layer that decides it. The checker covers the core's decisions, so manager tests only drive the client against a fake engine for what the driver and the handles add, engine tests run against local HTTP and WebSocket servers, and end-to-end tests check interoperability with the reference server.
- Change a rule in the [specification](spec.md) before the code. A decision belongs in `manager/core.rs`, where the checker reaches it, and new state there needs the checker's `World` to follow. Run `just prove` after such a change.
- Keep the checker honest. A new situation or assumption needs an entry in `situations` or `Fault`, or the checker can pass without reaching it.
- Name each test after the contract it protects, and assert the whole outcome, including order and the absence of extra outputs.
- Synchronize on an explicit event or Tokio's paused clock, never a fixed wait.

## Changes that go together

- Explain local invariants in the module. Record rejected approaches in the [decision log](decisions.md) when the reason would otherwise be easy to lose. Keep the [protocol comparison](parity.md) up to date when behavior differs from the JavaScript client.
- Update the [Quick start](../README.md#quick-start), examples and doctests when the public API changes. Run the Quick start separately because rustdoc skips the root README. Explain breaking changes in the [migration guide](migration.md).
- Keep tool versions, test filters and coverage options in the `justfile` and CI in sync.
- Pin the same rustfmt nightly in the `justfile`, CI and Zed settings.
- Match the MSRV in the `justfile`, CI and README badge to `rust-version` in `Cargo.toml`.
