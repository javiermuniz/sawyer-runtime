# Contributing to sawyer-runtime

Thank you for your interest in contributing to `sawyer-runtime`.

## Prerequisites

Install Rust `1.96.1` with the `rustfmt` and `clippy` components.
`rust-toolchain.toml` pins this version automatically when you use `rustup`.

If you change formal specifications, install these tools:

- Quint `0.33.1`. The gate of the host model refuses a different version.
- Java 17 or later. Apalache and TLC need it. CI uses Java 21. On macOS, the gates use `/opt/homebrew/opt/openjdk@21` if it is there.
- Python 3.11 or later, as `python3` on `PATH`. `specs/host/checker.py` needs `hashlib.file_digest`.

The gates stop before the first check if Java or Python is too old.

## Local checks

Run these commands from the repository root before you open a pull request:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build --workspace --all-targets --locked
cargo test --workspace --locked
```

If a command fails, fix the issue before you push your branch.

## Workspace rules

- Update `Cargo.lock` when you change dependencies in any `Cargo.toml`.
- Keep `sawyer-runtime` free of transport and host dependencies.
- Do not add `unwrap` or `expect` in production code. Workspace clippy lints deny both calls.
- Store canned runtime prompt text as `.md` files in each owning crate's `prompts/` directory with LF line endings.
- Do not put host-specific logic in any crate in this repository.

## Formal specifications

Protocol changes in the kernel, host controller, MCP client, or Responses WebSocket transport require matching specification updates in `specs/`.

Run the model checks with `quint`, `java`, and `python3` on `PATH`:

```bash
python3 specs/check_gate_test.py
bash specs/check.sh
```

You can also check one model at a time, for example `bash specs/check.sh lane`.
The CI job `model-check` runs the gate of each model on each pull request.
[specs/README.md](specs/README.md) lists the models, the gates, and what each gate establishes.

Run the replays of the model traces on the real code when `quint` is on `PATH`:

```bash
QUINT_SEED=1 cargo test --workspace --locked --lib --bins --tests -- --ignored --skip platform_measure_durable_control_latency
```

The CI job `model-replay` runs this command on each pull request.

## Pull requests

Keep pull requests focused on one change.
Include tests for bug fixes and new behavior.

## Public enums

Mark each new public enum `#[non_exhaustive]` unless a written reason is recorded.
A valid reason is a closed set by definition, or safety where a new variant must cause a compile error.
Record safety reasons in a doc comment on the enum.

## Release checklist

Confirm these items before you tag a release:

- No exhaustive public enum has a new variant, unless the release is a breaking release.
- Each new public enum in a published crate is `#[non_exhaustive]`, unless a reason is recorded.
