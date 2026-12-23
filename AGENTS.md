# Agent instructions

## Before making changes

- Read the [README](README.md) and run `just` to see the available recipes.
- Check the [project conventions](docs/conventions.md), the relevant module docs and any related [design decisions](docs/decisions.md). The [specification](docs/spec.md) holds the rules of connections and namespaces.
- Update the [protocol comparison](docs/parity.md) when behavior diverges from the JavaScript client or a difference goes away.
- Read the [example instructions](examples/AGENTS.md) before changing examples.
- Follow the [contribution guide](CONTRIBUTING.md) for commits, issues, pull requests and releases.

## Build and debug

- Use `--workspace --all-targets` for workspace builds, linting and tests that need unified features. Run doctests separately.
- Set `RUST_LOG=sioc=trace` to log the type and length of every packet and the connection lifecycle.
