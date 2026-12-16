# sawyer-runtime

`sawyer-runtime` is a host-neutral Rust runtime for durable model and tool execution.

The kernel owns execution order, checkpoints, and state transitions.
A store commits each transition before the runtime returns an effect or an acknowledgment.
Hosts keep control of model transports, credentials, tool policies, and transcripts.

## Workspace crates

This workspace publishes nine crates:

| Crate | Path | Purpose |
| --- | --- | --- |
| `sawyer-runtime` | `.` | Durable model and tool execution kernel, checkpoint protocol, and file store. |
| `sawyer-runtime-messages` | `crates/messages` | Typed model messages, stream events, partial JSON decoding, and argument validation. |
| `sawyer-runtime-interfaces` | `crates/interfaces` | Neutral traits for model providers, tools, skills, and cancellation signals. |
| `sawyer-runtime-host` | `crates/host` | Typed-message projection, context preparation, compaction, and host controller. |
| `sawyer-runtime-providers` | `crates/providers` | Configured HTTP and WebSocket clients for Anthropic and OpenAI model wires. |
| `sawyer-runtime-skills` | `crates/skills` | Text-only skill metadata parsing, catalog loading, and prompt formatting. |
| `sawyer-runtime-skills-fs` | `crates/skills-fs` | Explicit file-map implementation of `SkillSource` without directory discovery. |
| `sawyer-runtime-mcp` | `crates/mcp` | Explicitly configured Streamable HTTP MCP client and runtime tool adapter. |
| `sawyer-runtime-session` | `crates/session` | Session types, replay, and canonical storage policies for runtime consumers. |

## Architecture

Dependency boundaries keep core crates independent from transports and hosts:

- `sawyer-runtime` has no dependency on `tokio`, `reqwest`, `serde_yaml_ng`, or any host crate.
- `sawyer-runtime-messages` and `sawyer-runtime-interfaces` define shared data types and traits.
- `sawyer-runtime-host` builds on `sawyer-runtime`, `sawyer-runtime-messages`, `sawyer-runtime-interfaces`, and `sawyer-runtime-skills`.
- `sawyer-runtime-providers`, `sawyer-runtime-mcp`, `sawyer-runtime-skills-fs`, and `sawyer-runtime-session` are optional edge crates.
- `tests/dependency_boundary.rs`, `tests/mcp_boundary.rs`, and `tests/session_boundary.rs` check these crate boundaries during tests.

## Skipped tool calls

A call that never receives a dispatch reservation emits `tool_execution_skipped`, not execution start and end events.
Control skips are not tool failures. Consumers must handle the skipped event without a prior start.
The repository reads checkpoint version 17 and writes version 18 on the next durable update.
See the [control contract](specs/control-suppression.md) for result ordering and upgrade behavior.

## Build and test

This repository pins Rust `1.96.1` in `rust-toolchain.toml`.

Run these commands from the repository root to format, lint, build, and test the workspace:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build --workspace --all-targets --locked
cargo test --workspace --locked
```

## Formal specifications

The `specs/` directory holds Quint specifications for kernel protocols, cancellation, host presentation, MCP lifecycle, and Responses WebSocket continuation.
See [specs/README.md](specs/README.md) for model details.

If `quint` and `python3` are on `PATH`, run the specification checks:

```bash
bash specs/check.sh
bash specs/responses-ws/check.sh
```

Run the connected Rust trace tests with `quint` on `PATH`:

```bash
cargo test --workspace quint_ -- --ignored --nocapture
```

## Contributing and security

Read [CONTRIBUTING.md](CONTRIBUTING.md) before you open a pull request.
Read [SECURITY.md](SECURITY.md) to report a security vulnerability.

## License

This project uses the MIT License.
See [LICENSE](LICENSE) for the full text.
