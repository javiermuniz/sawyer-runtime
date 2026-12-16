# Contributing to sawyer-runtime

Thank you for your interest in contributing to `sawyer-runtime`.

## Prerequisites

Install Rust `1.96.1` with the `rustfmt` and `clippy` components.
`rust-toolchain.toml` pins this version automatically when you use `rustup`.

If you change formal specifications, install `quint` and `python3`.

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

Run the model checks with `quint` and `python3` on `PATH`:

```bash
python3 specs/check_gate_test.py
bash specs/check.sh
bash specs/responses-ws/check.sh
```

You can also check one model at a time, for example `bash specs/check.sh lane`.

Run the Quint-to-Rust trace tests when `quint` is on `PATH`:

```bash
cargo test --workspace quint_ -- --ignored --nocapture
```

## Pull requests

Keep pull requests focused on one change.
Include tests for bug fixes and new behavior.
