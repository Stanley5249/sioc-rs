# Contributing

## Prerequisites

Install [Rust with rustup](https://rustup.rs/), [just](https://just.systems/man/en/packages.html) and [cargo-nextest](https://nexte.st/docs/installation/pre-built-binaries/).

Run `just install` from the repository root to install the pinned nightly formatter. The rest of the build uses stable Rust.

For `just ci-all`, install [Bun](https://bun.sh/docs/installation) for the JavaScript server and [uv](https://docs.astral.sh/uv/getting-started/installation/) for the Python example. Run `just install-all` instead of `just install` to set up the formatter and both environments.

## Check a change

Run `just fmt` to format Rust and the justfiles. Use `just check` for a quick formatting and Clippy check. Run `just --list` to see all recipes. To run only tests with `ack` in the name, pass a filter to the nextest helper.

```sh
just _nextest -E 'test(ack)'
```

- `just ci` checks Rust, runs tests and doctests, and builds the API docs.
- `just test-e2e` tests the client against the JavaScript server. Run `bun install` first if you skipped `just install-all`.
- `just ci-all` also checks Python and TypeScript, checks Markdown formatting and runs the end-to-end tests. Use `just fmt-all` to format these files.

### Optional checks

- `just msrv` needs the Rust toolchain named by `msrv` in the [justfile](justfile).
- `just deny` needs [cargo-deny](https://embarkstudios.github.io/cargo-deny/cli/index.html).
- `just coverage` runs the Bun tests too. Install [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov#installation) and run `rustup component add llvm-tools-preview`.

### WebSocket throughput

Install [cargo-nextest 0.9.117 or newer](https://nexte.st/docs/features/benchmarks/) and run `bun install`. Then run the benchmarks on an idle machine.

```sh
cargo nextest bench --workspace --all-targets
```

Criterion counts acknowledgements from a local Bun server with one or 64 requests in flight. Compare runs on the same machine with the same window size. Timing excludes startup, the handshake and shutdown. CI runs one iteration per window without a timing threshold.

## Before you submit

- Follow the [project conventions](docs/conventions.md#changes-that-go-together) when updating the API and its documentation.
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
- In repository Markdown, use reference-style links such as [a0d9a07] and [#38]. Work the reference into the sentence and put its URL at the end of the file. Use the same short hash in the label and URL. Check that it still resolves after a history rewrite.
- Use relative links for repository files and explicit links for external resources. In a breaking change footer, write docs/migration.md as plain text. Git-cliff turns that path into a link.
- Keep explicit links in generated release notes. Show seven characters for each commit and link to the full hash. Link files at the release tag.

## Releases

The maintainer updates the workspace version and both local dependency requirements in [Cargo.toml](Cargo.toml), refreshes [Cargo.lock](Cargo.lock) and checks the [migration guide](docs/migration.md). Update the [installation instructions](README.md#installation) to use the new crates.io version.

Preview the notes with `git cliff --unreleased --tag vX.Y.Z` and run `cargo publish --locked --dry-run -p sioc-macros -p sioc` from a clean checkout. Pushing the matching tag starts the [release job](.github/workflows/ci.yml), which publishes both crates through [Trusted Publishing] and creates the GitHub release.

If the job fails, check crates.io and GitHub first. Retry only the missing step from the same tag.

[a0d9a07]: https://github.com/Stanley5249/sioc-rs/commit/a0d9a07
[#38]: https://github.com/Stanley5249/sioc-rs/issues/38
[Trusted Publishing]: https://crates.io/docs/trusted-publishing
