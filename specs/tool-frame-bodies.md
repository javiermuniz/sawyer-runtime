# Tool bodies in session transactions

[Issue 2](https://github.com/javiermuniz/sawyer-runtime/issues/2) changes how a file stores a round of model calls. It does not change the logical checkpoint, the delta algebra, or the owner protocol.

## Schema 11, checkpoint version 19

Snapshots stay self-contained. A transaction without `tool_bodies` has the original inline form. A reader can open an old file and append a compact transaction without replacing the snapshot. Readers without this extension reject a compact transaction because its header has an unknown field. They cannot interpret indexes as tool data.

The optional `tool_bodies` field gives a positive count of JSON lines between the transaction header and the sections. The lines have these forms:

- `{"Json":value}` stores a complete argument value or a result value.
- `{"Arguments":arguments}` stores `CompleteJson` or `Invalid` without changing the provider text.
- `{"Previous":[i,field]}` selects tool `i` in the preceding checkpoint. Its round must equal `rounds` in that checkpoint. `Call` selects its arguments. `Done` and `Held` select the value of a completed outcome.

The writer compares bodies, not provider IDs. Equal JSON values can share one entry across calls, grants, and results. The comparison distinguishes signed floating-point zeros. An argument uses `{"Complete":index}` and a result uses `index`. All indexes start at zero. The rule applies to these replacements:

- model tool records, including grants, dispatches, and held outcomes
- assistant and tool messages in canonical history or the frozen model request in a context update
- dispatches in recovery events

Other fields, including grant authority, message metadata, and the records of nested calls, keep their original meaning. A reference cannot point into a future transaction or another file. A replacement snapshot needs no table from the old file.

## Replay and projections

Both owning readers expand the typed rows before applying the delta. They reject missing sources, wrong body types, bad indexes, and unused entries. Normal positional checks and checkpoint validation still apply.

In `kernel/store_protocol.qnt`, `Frame.image` is the expanded image. A complete transaction with a bad reference and a valid checksum has shape `semantic`. A torn final append still leaves the previous image. No new action or failure state is necessary. `bytesIn` still includes the source payload until replacement.

A full projection reads tool rows even when the visitor skips them. It keeps the current round and its predecessor because recovery can rewind one reserved model round. It resolves sources before updating that window. A torn frame ends the stream without applying the staged visitor.

A projection that ignores tool bodies can set `EXPAND_TOOL_BODIES` to `false`. It skips the table and does not keep tool rows. It receives selected compact rows through `on_compact_row`, never through the ordinary typed callback. The session count uses this mode. A shallow projection does not validate execution authority or references.

## Reproduce the measurements

Run these commands from the repository root:

```bash
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=4
base=$(mktemp -d)
git archive 8568cd0 | tar -x -C "$base"
cp tests/tool_frame_heap.rs "$base/tests/"
(cd "$base" && cargo test --locked --test tool_frame_heap -- --nocapture)
cargo test --locked --test tool_frame_heap -- --nocapture
```

The baseline prints all samples and then fails the new slope assertion. The new writer must pass. The isolated test uses the reducer and `file_codec::append` with a live checkpoint on each side. It excludes snapshot replacement and does not retain previous frame buffers.

`peak` is the maximum live heap during any append, including the existing checkpoints and test harness. `extra` is the largest increase over the live heap at entry to an append. The allocator counts requested bytes after each successful allocation or resize. It does not measure RSS, allocator overhead, or temporary copies inside `realloc`. `bytes` sums complete frames, including headers, checksums, and footers.

The four frames contain the model result, dispatch, paired result, and next request. The seven frames separate authorization, grant, and dispatch. They also separate completion and pairing. Each large body contains 1,048,576 unescaped ASCII bytes. All measurements are bytes on Linux with Rust 1.96.1. Small differences in the harness allocation can change `peak`.

| Frames | Large bodies | Peak before | Peak after | Extra before | Extra after | Bytes before | Bytes after |
|---:|---|---:|---:|---:|---:|---:|---:|
| 4 | Arguments | 9470324 | 5276338 | 4196456 | 1181971 | 5247565 | 1053350 |
| 4 | Result | 6324986 | 3311210 | 4196372 | 1182615 | 2101837 | 1053350 |
| 4 | Both | 10519546 | 7505514 | 4196628 | 1182615 | 7344717 | 2101926 |
| 7 | Arguments | 10519575 | 6325557 | 4196456 | 1181971 | 9444274 | 1055870 |
| 7 | Result | 7372543 | 3179891 | 4196004 | 1181189 | 3152818 | 1055870 |
| 7 | Both | 10519575 | 6454625 | 4196456 | 1181971 | 12590002 | 2104446 |

The table compares `8568cd0` with the standalone change `fe0fee2`. After integration with `aec8ac1`, four-frame peaks were 5276859, 3311803, and 7506107 bytes in the same order. Seven-frame peaks were 6326078, 3180452, and 6455170 bytes. The frame lengths did not change.

The test repeats each case at 262,144 bytes. Empty strings cost 4685 bytes before and 4774 after for four frames. Seven frames cost 7090 before and 7294 after. Subtracting those fixed costs gives the same slopes at both sizes. The argument and result slopes fell from 5 and 2 to 1 and 1 for four frames. They fell from 9 and 3 to 1 and 1 for seven frames.
