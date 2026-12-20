# Large message rows

The [store model](kernel/store_protocol.qnt) treats a validated checkpoint as an opaque `Image`. Reusing bytes during decoding must produce the same image, with the same valid prefix and revision. The model's `payload` set cannot distinguish the order, multiplicity or encoding of strings inside a message. The Rust tests below check those properties at the file and extractor boundaries.

## Owning readers

For a snapshot message or an indexed replacement, the reference result is ordinary Serde decoding of the original row. A successful optimized read must preserve the index, message fields, block boundaries and order, including repeated or empty strings, nested JSON and Unicode escapes. If the optimization declines a row, its input bytes must remain intact for the ordinary reader. An invalid string in any position must never become a successful read.

The writer, checksum, transaction framing and [tool body references](tool-frame-bodies.md) keep their existing rules. A reader must never install an extraction-only projection in a checkpoint or fork.

## History extraction

Apply the same rules to each archived branch and then to the active branch. A user text block emits its own event at its original block ordinal. An omitted image still occupies its ordinal.

A tool result emits one event at block zero. Start with empty output and visit the original blocks in order. Ignore images. For each text block, append a newline if the output is already nonempty, then append the text. Thus leading empty blocks add nothing, and empty blocks after the first nonempty text add a newline each. The event retains the call ID, tool name, error flag, timestamp and message ordinal.

Joining strings during decoding is valid only when every payload belongs to a nonempty text block and every block is represented. Validate the envelope, pairing and each original block before removing any boundaries. A malformed later block must still fail extraction. A successful read must leave the file unchanged and resuming at its watermark on the same file must emit no events.

## Executable coverage

- [Row decoder tests](../src/repository/file_message.rs) compare snapshots and indexed replacements with the original messages and Serde. They exercise escape boundaries, marker collisions, unsupported fields and invalid later strings.
- [Host codec tests](../crates/host/src/codec_tests.rs) check typed text and image fields, malformed values and envelope validation.
- [Extractor tests](../crates/session/tests/extractor.rs) cover active and archived events, joins across images and empty blocks, malformed signatures, unchanged resumes and torn frames.
- The [Linux RSS benchmark](../crates/session/bench/u4-rss.md) checks the 25,000,000-byte peak limit on its specified fixtures. It also checks block contents, source digests, valid prefixes and installed forks. This resource bound depends on the workload and allocator.
