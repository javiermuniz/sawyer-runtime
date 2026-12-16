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
The repository reads checkpoint versions 17 and 18, and it writes version 19 on the next durable update.
See the [control contract](specs/control-suppression.md) for result ordering and upgrade behavior.

## Nested tool calls

A tool that runs can make calls to other tools with the `NestedCalls` handle of `Tool::execute_nested`.
Each nested call goes through the same path as a call of the model: authorization, a committed grant, dispatch, and a committed receipt.
The handle gives no authority. A nested call that the policy denies does not run.
A nested call of an exclusive tool runs alone: it waits for the other calls of the round, and a parallel tool can make it. A tool that makes nested calls must make each effect through a nested call. When a tool ends, each of its nested calls that still runs gets an abort request.
The result message of a tool has the list of the nested calls that the tool made, with the end of each one. `protocol::nested_calls` reads it. The list stays with the message, so a host can show the calls of a stored session.
A tool that still runs gets the same list from `NestedCalls::close()`. The close ends the calls of the tool, and the answer comes when each call has an end. A script tool uses it to report the calls of a script that failed.
See the [nested call contract](specs/nested-tool-calls.md) for the rules, the stored format, and the model.

## Build and test

This repository pins Rust `1.96.1` in `rust-toolchain.toml`.

Run these commands from the repository root to format, lint, build, and test the workspace:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build --workspace --all-targets --locked
cargo test --workspace --locked
```

One more check runs the reader of tag `v0.1.2` on session files of checkpoint version 19, and on a branch archive of version 5.
That reader must refuse each of them:

```bash
bash tests/compat/check-v18-reader.sh
```

A second check runs the reader of tag `v0.2.0` on two checkpoints of this revision.
That reader must read the checkpoint of a run with no nested call, and it must refuse a result message with a list of nested calls:

```bash
bash tests/compat/check-v0.2.0-reader.sh
```

A third check runs the reader of tag `v0.2.1` on two checkpoints of this revision.
That reader must read a checkpoint whose policy revision has the label of a tool list, and it must refuse a checkpoint and a result message with the skip cause `tool_withheld`:

```bash
bash tests/compat/check-v0.2.1-reader.sh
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

The CI job `model-replay` runs five of them on each pull request, with the fixed seed 1: `quint_nested`, `quint_scheduling`, `quint_edits`, `quint_unknown_successor`, and `quint_tool_list`. The last one is in the host crate: it replays the tool list model on the real kernel and on the real controller host. Its fixed corpus comes from eight commands, with the seeds 1 to 8, because the Quint tool holds each trace of one command in memory. The fixed corpus of `quint_nested` comes from two commands, with the seeds 1 and 2. The job also runs the tests of `crates/session-traces`, which replay the edits model on the real seal of the session crate.

## Contributing and security

Read [CONTRIBUTING.md](CONTRIBUTING.md) before you open a pull request.
Read [SECURITY.md](SECURITY.md) to report a security vulnerability.

## License

This project uses the MIT License.
See [LICENSE](LICENSE) for the full text.
