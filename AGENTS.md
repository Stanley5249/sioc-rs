# Agent instructions

## Where knowledge belongs

| File | What it holds |
| --- | --- |
| [Specification](docs/spec.md) | What the client promises, and how each promise is checked |
| [Design](docs/design.md) | How the client works now |
| [Decisions](docs/decisions.md) | What was chosen over what, and when to revisit it |
| [Conventions](docs/conventions.md) | How to write code, tests and documentation |
| [Protocol comparison](docs/parity.md) | Differences from the JavaScript client |
| [Contributing](CONTRIBUTING.md) | Checks, debugging, commits, pull requests and releases |
| [Examples](examples/AGENTS.md) | Rules for the examples |

Read only what your change needs.

## Always

- Change a rule in the specification before the code.
- Ask before you reverse a decision marked "Maintainer".
- Find out why code, a log or a test exists before you delete it. A line count is not a reason.
- Never log what a packet, a URL or a credential contains.
- When behavior changes, update what [goes together](docs/conventions.md#changes-that-go-together) in the same commit.
