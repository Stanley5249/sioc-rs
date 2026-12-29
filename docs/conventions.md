# Conventions

## Code

- Follow the [design](design.md). Give mutable state one owner, and give each component one signal that ends it.
- Put decisions in synchronous code, where Verus and Loom reach them. Add a task, channel, buffer or flag only for a job that nothing else has.
- Use cancel-safe branches in `select!`. Keep a future that must survive another branch winning, such as an HTTP request in flight, outside the selection.
- Poll the inputs of a loop in a random order. With a fixed order, one that is always ready can hold up the rest. `biased` needs a reason.
- Before you add a wait, find what wakes it, and check that two loops cannot wait for each other.
- A line count is a signal to look closer. It is never a reason to delete code, a log or a test.

## Protocol and naming

- Follow the [specification](spec.md). The protocol documents come first, then what released servers do. The JavaScript client is a reference for the rest. Use protocol names first and Rust conventions for ownership and APIs.
- Send strictly. When receiving, accept only a deviation that a released server shows.
- Name directional types and channel ends after the sender, such as `ServerMessage` and `client_tx`. A transport carries frames, each protocol defines packets, and Engine.IO messages carry Socket.IO data.
- Engines open and close. Namespaces connect and disconnect. Joining waits for a task. Draining consumes queued items.
- Use `Config` for subsystem settings, `Options` for one operation's parameters and `Builder` for stepwise construction.

## Public API

- Each public item has one public path, and `prelude` is the only other re-export. `Result` and `Error` stay out of `prelude`, so they do not shadow `std`.
- Make an item public only for callers outside the workspace, such as users, derive expansions, and implementations of public traits.
- Public error enums are `#[non_exhaustive]`. A type that mirrors a fixed protocol set, such as a packet, stays exhaustive. So does a configuration struct, because callers write `..Default::default()`, which keeps working when a field is added.

## Style

`rustfmt.toml`, Clippy, and the workspace lints cover formatting, imports, and missing docs. Write a Cargo requirement to its leftmost nonzero component, such as `"1"` or `"0.7"`, or to the release that added what the code uses, and let the lockfile pin exact versions.

## Tests

- Unit tests sit at the bottom of their file or in the module's `tests.rs`. Derive and end-to-end tests share the `sioc/tests/integration` binary. Put performance measurements in Cargo benchmark targets under `sioc/benches`.
- Test a rule at the layer that decides it, unless a contract states it. Manager tests drive the client against a fake engine for what the handles and the waits add, engine tests run against local HTTP and WebSocket servers, and end-to-end tests check interoperability with real servers.
- Change a rule in `docs/spec.md` first, then in `sioc/src/spec`, then in the code, and run `just prove`.
- Never weaken a rule to make its proof pass. After you change a contract, break the code on purpose and check that the proof fails. Where no contract covers the break, a test must fail.
- Name each test after the contract it protects, and assert the whole outcome, including order and the absence of extra outputs.
- Synchronize on an explicit event or Tokio's paused clock, never a fixed wait.

## Documentation

Each fact has one home, and the [table in AGENTS.md](../AGENTS.md#where-knowledge-belongs) says where. To choose between two files, ask what would happen if someone swapped the approach. A sentence that stops being true belongs in the design. A reason not to swap belongs in the decisions.

- Repeat a fact only where the reader needs it to go on, as one plain sentence with a link. Do not repeat its numbers, conditions or lists, because those go stale first.
- The README files, rustdoc and the [migration guide](migration.md) must read well alone. They say what happens in their own words, without rule ids.
- The other files and code comments name a rule by its id, such as A7, so a search for the id finds every place that depends on it.
- A default or a limit lives in the rustdoc of the item that sets it.
- Prefer a type, a test, a doctest or a lint to a sentence. Write down what those cannot hold.
- Describe the present. Git keeps the history. Keep a rejected option only while someone could propose it again.
- Explain a local invariant in the module that keeps it.

## Changes that go together

| When this changes | Update |
| --- | --- |
| A rule | The [specification](spec.md), every place that names its id, and the rustdoc of `client.rs`, the READMEs and the migration guide where they describe it |
| How a layer works | The [design](design.md) |
| A choice that someone could want back | The [decisions](decisions.md) |
| Behavior that differs from the JavaScript client | The [protocol comparison](parity.md) |
| The public API | The [Quick start](../README.md#quick-start), examples, doctests and, if it breaks callers, the migration guide. Rustdoc skips the root README, so run the Quick start on its own |
| Tool versions, test filters or coverage options | The `justfile` and CI |
| The rustfmt nightly | The `justfile`, CI and the Zed settings |
| The MSRV | `rust-version` in `Cargo.toml`, the `justfile`, CI and the README badge |
