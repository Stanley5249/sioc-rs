# Unsuffixed recipes cover Rust and the justfiles. The -all variants add
# Python, TypeScript, Oxfmt-managed files, and the Bun-backed E2E tests.
# Public recipes take no arguments. Each private helper runs one tool and
# passes its arguments through, such as `just _nextest -E 'test(ack)'`.

[windows]
set shell := ["pwsh", "-NoLogo", "-NoProfile", "-Command"]

set default-list

# Example recipes, such as `just examples::quick-start`.
mod examples

# rustfmt.toml uses nightly-only options, so formatting pins one nightly.
# Keep CI and .zed/settings.json in sync with this value.
rustfmt_toolchain := "nightly-2026-12-10"

# Keep rust-version in Cargo.toml and CI in sync with this value.
msrv := "1.89"

# Cargo fails on lint warnings, including clippy and rustdoc, as in CI.
export CARGO_BUILD_WARNINGS := "deny"

# Set up the pinned nightly formatter for basic Rust development.
[group("installation")]
install: install-rustfmt

# Set up Rust formatting and all JavaScript and Python dependencies.
[group("installation")]
install-all: install _bun-install _uv-sync

# Install the minimal nightly toolchain with rustfmt.
[group("installation")]
install-rustfmt:
    rustup toolchain install "{{ rustfmt_toolchain }}" --profile minimal --component rustfmt

# Check Rust and justfile formatting, and lint Rust targets.
[group("checks")]
[parallel]
check: (_rustfmt "--check") (_just-fmt "--check") lint

# Run format, lint, and type checks for every language.
[group("checks")]
[parallel]
check-all: check (_ruff-format "--check") _ruff _pyrefly (_oxfmt "--check") _oxlint

# Lint libraries, examples, and tests, and sioc without rustls.
[group("checks")]
lint: _clippy (_clippy "--all-features") _clippy-sioc (_clippy-sioc "--features native-tls")

# Format Rust sources and the justfiles.
[group("formatting")]
[parallel]
fmt: _rustfmt _just-fmt

# Format Rust, Python, Oxfmt-managed files, and the justfiles.
[group("formatting")]
[parallel]
fmt-all: fmt _ruff-format _oxfmt

# Run Rust unit and integration tests, then documentation examples.
[group("tests")]
test: (_nextest "-E 'not kind(bench)'") _doctest

# Review new ignored tests before adding them, because this enables every one.
[doc("Run regular and E2E tests in one pass, then documentation examples.")]
[group("tests")]
test-all: (_nextest "--run-ignored all") _doctest

# SIOC_SERVER picks socket.io-3, socket.io-4.4 or python-socketio.
[doc("Run the end-to-end tests against a reference server.")]
[group("tests")]
test-e2e: (_nextest "--run-ignored all -E 'test(/^e2e::/) | binary(pipelined_acks)'")

# The parser comes with the socket.io package.
[doc("Decode every combination of the parts of a packet with sioc and socket.io-parser, and compare.")]
[group("tests")]
test-differential: (_nextest "--run-ignored all -E 'test(/^parser::differential::/)'")

# The trace keeps the shape of each packet and none of its content.
[doc("Run the end-to-end tests with a trace of the server, and check the trace against the protocol rules.")]
[group("tests")]
trace-e2e:
    rm -f target/trace.jsonl
    SIOC_TRACE="{{ justfile_directory() }}/target/trace.jsonl" {{ just_executable() }} test-e2e
    SIOC_TRACE="{{ justfile_directory() }}/target/trace.jsonl" cargo nextest run --workspace --all-targets --run-ignored only --no-capture -E 'test(traces::server_traces_keep_the_protocol)'

# docs/spec.md lists what each part shows.
[doc("Prove the code with Verus, and try every interleaving of two handles.")]
[group("tests")]
[parallel]
prove: (_pixi "verus") _loom

# Build the documentation.
[group("docs")]
doc: _rustdoc

# Run the Rust merge gate, including doctests and documentation.
[group("ci")]
ci: check test doc

# Run the full-project merge gate, including Bun-backed E2E tests.
[group("ci")]
ci-all: check-all test-all doc

# Check dependency advisories, licenses, bans, and sources.
[group("extra")]
deny: _deny

# Check every target with the minimum supported Rust version.
[group("extra")]
msrv: _msrv

# Include Bun E2Es in coverage. Only trybuild runs in uninstrumented child processes.
[group("extra")]
coverage: (_llvm-cov "--run-ignored all -E 'not test(misused_derives_point_at_the_mistake)'")

_bun-install *args:
    bun install --quiet {{ args }}

_uv-sync *args:
    uv sync --quiet {{ args }}

_rustfmt *args:
    cargo +{{ rustfmt_toolchain }} fmt --all {{ args }}

_just-fmt *args:
    just --fmt {{ args }}
    just --fmt --justfile examples/justfile {{ args }}

_clippy *args:
    cargo clippy --quiet --workspace --all-targets {{ args }}

_clippy-sioc *args:
    cargo clippy --quiet -p sioc --all-targets --no-default-features {{ args }}

_nextest *args:
    cargo nextest run --workspace --all-targets {{ args }}

_loom:
    cargo nextest run --release -p sioc --lib --run-ignored all --ignore-default-filter -E 'test(/^manager::wake::/)'

# spec/pixi.toml holds the task, and pixi installs its tools on first use.
_pixi *args:
    pixi run --manifest-path spec/pixi.toml {{ args }}

_doctest *args:
    cargo test --quiet --workspace --doc {{ args }}

_rustdoc *args:
    cargo doc --quiet --no-deps --workspace --lib --examples {{ args }}

_deny *args:
    cargo deny check --hide-inclusion-graph {{ args }}

_msrv *args:
    cargo +{{ msrv }} check --quiet --workspace --all-targets {{ args }}

_llvm-cov *args:
    cargo llvm-cov nextest --workspace --all-targets {{ args }}

_ruff *args:
    uv run ruff check -q {{ args }}

_ruff-format *args:
    uv run ruff format -q {{ args }}

# pyrefly warnings fail too.
_pyrefly *args:
    uv run pyrefly check --summary=none --min-severity warn {{ args }}

# .oxlintrc.json enables type-aware rules and denies warnings.
_oxlint *args:
    bun run oxlint {{ args }}

_oxfmt *args:
    bun run oxfmt {{ args }}
