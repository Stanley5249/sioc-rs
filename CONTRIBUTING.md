# Contributing

## Before you submit

- Search the open and closed issues and pull requests for the same change, and link the related ones.
- Read the issue you work on, including its comments, because later comments may replace earlier plans.

## Titles

Write issue and pull request titles as natural sentences that say what changes, such as "Reconnect after the server restarts".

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

### Setup

Configure [Trusted Publishing] on crates.io for both `sioc` and `sioc-macros`. Use this repository, the [workflow](.github/workflows/ci.yml) filename and the environment from the `release` job. Restrict that environment to release tags on GitHub.

### Prepare a release

Update the workspace version and both local dependency requirements in [`Cargo.toml`](Cargo.toml). Refresh [`Cargo.lock`](Cargo.lock) and review the [migration guide](docs/migration.md).

Preview the release notes with `git cliff --unreleased --tag v0.6.0`, substituting the target version. Compare the notes with the public API and defaults at the previous tag. See [`cliff.toml`](cliff.toml) for the commit filters and grouping rules.

To check both packages locally, run the following command from a clean checkout.

```sh
cargo publish --locked --dry-run -p sioc-macros -p sioc
```

Push a `vX.Y.Z` tag matching the workspace version to publish the release.

### Recover from a failed release

Check crates.io and GitHub before retrying. If only one crate is missing, run `cargo publish --locked -p <crate>` for that crate from a clean checkout of the same tag.

If both crates are available but the GitHub release is missing, follow the `release` job to generate the notes and create the release.

[a0d9a07]: https://github.com/Stanley5249/sioc-rs/commit/a0d9a07
[#38]: https://github.com/Stanley5249/sioc-rs/issues/38
[Trusted Publishing]: https://crates.io/docs/trusted-publishing
