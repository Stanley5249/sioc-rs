# Contributing

## Prerequisites

Install [Rust with rustup](https://rustup.rs/), [just](https://just.systems/man/en/packages.html) and [cargo-nextest](https://nexte.st/docs/installation/pre-built-binaries/).

Run `just install` from the repository root to install the pinned nightly formatter. The rest of the build uses stable Rust.

For `just ci-all`, install [Bun](https://bun.sh/docs/installation) for the JavaScript server and [uv](https://docs.astral.sh/uv/getting-started/installation/) for the Python code. Run `just install-all` to set up the formatter and both environments.

## Check a change

Run `just fmt` to format Rust and the justfiles. Use `just check` for a quick formatting and Clippy check. Run `just --list` to see all recipes. To run only tests with `ack` in the name, pass a filter to the nextest helper.

```sh
just _nextest -E 'test(ack)'
```

Outside `just`, use `--workspace --all-targets` for builds, Clippy and tests, because the crates need unified features. Run doctests separately.

- `just ci` checks Rust, runs tests and doctests, and builds the API docs.
- `just test-e2e` tests the client against the latest JavaScript server. Run `bun install` first if you skipped `just install-all`. Set `SIOC_SERVER` to `python-socketio` to test against that server, or to `socket.io-3` or `socket.io-4.4` for an old version, which needs Node 24.2 or newer. CI tests all of them. `just test-differential` compares the decoder with socket.io-parser, and needs Bun too.
- `just ci-all` also checks Python and TypeScript, checks Markdown formatting and runs the end-to-end tests. Use `just fmt-all` to format these files.

### Debug a connection

Set `RUST_LOG=sioc=trace` in an application whose `tracing` subscriber reads it, to follow every packet and connection. The [design](docs/design.md#logs) lists what each level shows.

### Optional checks

- `just prove` proves that the code follows the [specification](docs/spec.md). Run it after a change in `sioc/src`. It needs [pixi](https://pixi.sh/latest/installation/), which installs the rest. To check a TLS feature as CI does, run `pixi run --manifest-path spec/pixi.toml verus rustls-tls`, replacing `rustls-tls` with `native-tls` or `rustls-tls,native-tls` for the other builds.
- Run `uv run spec/inventory.py` to compare the production builds with the scope of `just prove`. Add `--details` to list each function, branch, cycle, pending return and dependency. The script reads rustc's textual MIR, which can change between compiler releases.
- `just msrv` needs the Rust toolchain named by `msrv` in the `justfile`.
- `just deny` needs [cargo-deny](https://embarkstudios.github.io/cargo-deny/cli/index.html).
- `just coverage` runs the Bun tests too. Install [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov#installation) and run `rustup component add llvm-tools-preview`.

### WebSocket throughput

Use [cargo-nextest 0.9.117 or newer](https://nexte.st/docs/features/benchmarks/) and run `bun install`. Then run the benchmarks on an idle machine.

```sh
cargo nextest bench --workspace --all-targets
```

Criterion counts acknowledgements from a local Bun server with one or 64 requests in flight. Compare runs on the same machine with the same window size. Timing excludes startup, the handshake and shutdown. CI runs one iteration per window without a timing threshold.

## Before you submit

- Update what [goes together](docs/conventions.md#changes-that-go-together) in the same commit.
- Search the open and closed issues and pull requests for the same change, and link the related ones.
- Read the issue you work on, including its comments, because later comments may replace earlier plans.
- Write issue and pull request titles as natural sentences that say what changes, such as "Reconnect after the server restarts".

## Commits

Keep each commit to one reviewable change, including its tests and documentation. Amend an unpushed commit to correct a mistake in it.

Use a Conventional Commit subject of the form `type(scope): verb object`. Aim for 50 characters. Start with a lowercase imperative verb, keep names such as WebSocket capitalized and omit the final period.

| Type       | Change                                              |
| ---------- | --------------------------------------------------- |
| `feat`     | Add or change public behavior                       |
| `fix`      | Correct a defect                                    |
| `perf`     | Improve runtime performance                         |
| `refactor` | Change implementation without changing behavior     |
| `test`     | Add or change tests, fixtures or benchmarks         |
| `docs`     | Change documentation or agent instructions          |
| `style`    | Change formatting only                              |
| `build`    | Change dependencies, packaging or development tools |
| `ci`       | Change hosted checks or release automation          |
| `chore`    | Maintain repository metadata or bump a version      |
| `revert`   | Undo an earlier commit                              |

Omit the scope for a repository-wide change. Otherwise use a stable package or directory name such as `sioc`, `sioc-macros`, `engine`, `manager` or `examples`. Use `deps` for dependency updates and `agents` for agent instructions.

Include the lowercase word `security` in the subject of a security fix or a `build(deps)` security update.

Skip the body when the subject is enough. Otherwise leave a blank line and explain the problem, the decision and any consequence a reviewer needs to know. Wrap body and footer lines at 72 characters.

Mark a breaking change with both `!` and a `BREAKING CHANGE:` footer. Describe how callers migrate. Include incompatible changes to dependency types exposed by the public API.

```text
feat(sioc)!: reconnect after a transport failure

Keep live namespace handles across sessions so callers can keep
using their receive loops.

BREAKING CHANGE: Retries are unlimited by default. Use
`.reconnection(None)` to stop after a connection failure.
```

## References

- In commit messages and GitHub conversations, use a unique seven-character commit hash or an issue or pull request number prefixed with #. Leave the reference as plain text so GitHub can link it.
- In Markdown, link issues, pull requests and commits explicitly. Use relative links for repository files. Prefer reference-style links when long URLs interrupt the text.
- Write `docs/migration.md` as plain text in a breaking change footer. Git-cliff turns it into a link.
- Keep explicit links in generated release notes. Show seven characters for each commit and link to the full hash. Link files at the release tag.

## Releases

Update the workspace version and both local dependency requirements in `Cargo.toml`. Refresh `Cargo.lock`, review the [migration guide](docs/migration.md) and update the [installation command](README.md#installation) for crates.io.

Preview the notes with `git cliff --unreleased --tag vX.Y.Z` and run `cargo publish --locked --dry-run -p sioc-macros -p sioc` from a clean checkout. Pushing the matching tag starts the [release job](.github/workflows/ci.yml), which publishes both crates through [Trusted Publishing](https://crates.io/docs/trusted-publishing) and creates the GitHub release.

If the job fails, check crates.io and GitHub first. Retry only the missing step from the same tag.
