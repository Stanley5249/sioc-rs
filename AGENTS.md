# Agent instructions

## Where knowledge belongs

| File | What it holds |
| --- | --- |
| [Specification](docs/spec.md) | What the client promises, and how each promise is checked |
| [Protocol rules](docs/protocol.md) | The rule ids of the protocol documents at a pinned revision, by party |
| [Server profiles](docs/profiles/) | What each released server does beyond the protocol, with evidence |
| [Design](docs/design.md) | How the client works now |
| [Decisions](docs/decisions.md) | What was chosen over what, and when to revisit it |
| [Conventions](docs/conventions.md) | How to write code, tests and documentation |
| [Protocol comparison](docs/parity.md) | Differences from the JavaScript client |
| [Contributing](CONTRIBUTING.md) | Checks, debugging, commits, pull requests and releases |
| [Examples](examples/README.md#updating-an-example) | How to update an example |

Read the ones that your change touches before you start.

## Always

- Change a rule in the specification before the code.
- Ask before you reverse a decision marked "Maintainer".
- Find out why code, a log or a test exists before you delete it. A line count is not a reason.
- Never log what a packet, a URL or a credential contains.
- When behavior changes, update every file that states it in the same commit. The [documentation rules](docs/conventions.md#documentation) say how to find them.
