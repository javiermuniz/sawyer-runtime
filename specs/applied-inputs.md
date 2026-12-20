# Applied inputs

`lane.qnt` uses one logical `payload` for each control. `sameMeaning` compares the full value, not a message ID or a digest. `appliedInputRestartTest` checks the receipt after recovery, a different value, and a different class.

## Ownership

The applied control owns the input. History holds an immutable view of the same `Message`. This applies to steering, follow-ups, and observations. A write to either record detaches that record. An explicit `Record::as_arc` call on a view also materializes a separate message. The kernel does not need that copy.

A fork keeps the applied control. Compaction changes the model view, not the input. An edit that removes the input keeps only the existing erased receipt. A retained input still requires an exact match.

## Storage

Logical checkpoint JSON and delta JSON keep the version 19 shape. The logical session reader and the native reader share legacy copies only after full equality at a trusted input turn.

A native snapshot or delta can link an applied control to its message in the same record. Only records that already share an owner can use this form. The `controls` section then has an `inputs` list of `[control_row, message_row]` pairs. Both offsets start at zero. In a delta, they refer to replacement rows, not history positions.

The linked row has an `input` wrapper. It holds the control metadata and the class in the `Erased` field. The reader requires the wrapper and the link together. It restores the original kind before it returns a control. Offsets must be in range and unique. Control offsets must increase. The target must be a user message at a trusted input turn. Pending and closed controls cannot use links.

Earlier native readers reject the unknown section field. A reader cannot silently interpret a linked input as an erased control. Projections that request controls receive expanded rows. Other projections do not retain the linked messages for controls. Admission and application remain separate transactions. A journal can still contain the earlier admission until snapshot replacement.

## Measurements

Run `cargo test --locked --test applied_input_size -- --nocapture` from the repository root. For the baseline, copy `tests/applied_input_size.rs` into a checkout of `8568cd0`. The baseline prints both rows before it fails the new size limit.

Each run applies one 1,048,576-byte steer. The allocator counts live requested bytes, not peak allocation or RSS. Reopen reads a snapshot. Replay reads a pending snapshot and the application frame. The serialized sizes include native framing. These samples used Linux x86-64 and `CARGO_PROFILE_DEV_DEBUG=0` before integration with the host changes.

| Bytes | Text before | Text after | Image before | Image after |
| --- | ---: | ---: | ---: | ---: |
| Live checkpoint | 2098552 | 1049905 | 2098570 | 1049914 |
| Reopen | 2100947 | 1051964 | 2100965 | 1051973 |
| Replay | 2100899 | 1051892 | 2100917 | 1051901 |
| Native snapshot | 2099591 | 1050982 | 2099653 | 1051013 |
| Application frame | 2098553 | 1049944 | 2098615 | 1049975 |
| Logical JSON | 2098761 | 2098761 | 2098823 | 2098823 |
