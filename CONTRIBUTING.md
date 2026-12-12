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

## Release notes

Preview the next release with `git cliff --unreleased --tag v0.6.0`, substituting the target version. The command only labels the preview. Compare the notes with the public API and defaults at the previous tag.

[`cliff.toml`](cliff.toml) includes breaking changes of any type, features, fixes, performance improvements and reverts. Use the lowercase word `security` in the subject of a security fix or a `build(deps)` security update. Routine dependency updates, example changes and internal work stay out of the notes.

## Release checks

Keep the workspace version and the `sioc` and `sioc-macros` dependency versions in [`Cargo.toml`](Cargo.toml) in sync. Refresh [`Cargo.lock`](Cargo.lock) and check the [migration guide](docs/migration.md). Before tagging, preview the notes and run `cargo publish --locked --dry-run -p sioc-macros -p sioc` from a clean checkout.

The [release job](.github/workflows/ci.yml) requires a `vX.Y.Z` tag matching both crates. It generates the notes and verifies both packages before uploading either. Coverage runs independently.

If publication stops partway through, check crates.io and GitHub before retrying. From a clean checkout of the same tag, publish only the missing crate with `cargo publish --locked -p <crate>`. Once both versions are available, use the workflow's git-cliff and GitHub CLI commands to create the release if it is missing.

[a0d9a07]: https://github.com/Stanley5249/sioc-rs/commit/a0d9a07
[#38]: https://github.com/Stanley5249/sioc-rs/issues/38
