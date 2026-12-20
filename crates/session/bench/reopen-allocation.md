# Imported history after reopen (issue #5)

Run the release measurement from the repository root.

```sh
cargo test --locked --release -p sawyer-runtime-session --test reopen_allocation -- --nocapture --test-threads=1
```

## Compact message metadata

On Linux arm64 with Rust 1.96.1 the same fixtures saved 576 B per message compared with `2d0adab`.
These numbers measure live allocations above payload after reopen. The test subtracts the smaller session from the larger one to exclude fixed costs.

| Kind | Payload bytes | Messages | Before (B/message) | After (B/message) | Limit (B/message) |
|---|---:|---:|---:|---:|---:|
| User | 320 | 512, 1056 | 914.28 | 338.28 | 400 |
| User | 65536 | 160, 512 | 880.64 | 304.64 | 400 |
| Assistant | 65536 | 160, 512 | 1144.64 | 568.64 | 700 |
| Call | 65536 | 160, 512 | 1172.64 | 596.64 | 700 |
| Result | 65536 | 160, 512 | 1028.64 | 452.64 | 550 |

The 1056-message user fixture fell from 1,298,416 to 690,160 retained bytes.
The stored message JSON, checkpoint and snapshot sizes stayed the same.
`Message.metadata` now holds sorted key-value pairs in `MessageMetadata`. Rust callers assigning a `BTreeMap<String, Value>` can use `metadata: map.into()`. JSON remains an ordered object and a duplicate key keeps its last value.

## Earlier compact replay measurements

The baseline is `8568cd0` on Linux x86-64 with Rust 1.96.1. Both revisions used the same `crates/session/tests/reopen_allocation.rs`.
To repeat the baseline, copy that test into a separate checkout of `8568cd0`. The old code prints the measurements before it fails the new limits.

Each fixture has a linear JSONL history with one message kind. The payload is text, a `query` argument, or the text of a result.
The assistant has one block and default usage. The calls have no signature. The results have no details.

### Live heap

The test drops the import repository before it measures `SessionService::open_existing`. It counts live allocation sizes, not RSS or peak usage.
Projection and serialization occur after measurement. All sizes are in bytes. Each pair shows the baseline and the new result.

| Kind | Count | Payload each | Retained | Above payload |
|---|---:|---:|---:|---:|
| User | 1056 | 320 | 2357016 → 1282008 | 2019096 → 944088 |
| User | 512 | 320 | 1144064 → 622848 | 980224 → 459008 |
| User | 160 | 65536 | 10799712 → 10636832 | 313952 → 151072 |
| User | 512 | 65536 | 34534656 → 34013440 | 980224 → 459008 |
| Assistant | 512 | 320 | 2243542 → 759254 | 2079702 → 595414 |
| Assistant | 160 | 65536 | 11144150 → 10680310 | 658390 → 194550 |
| Assistant | 512 | 65536 | 35634134 → 34149846 | 2079702 → 595414 |
| Call | 512 | 320 | 2588520 → 773480 | 2424680 → 609640 |
| Call | 160 | 65536 | 11251880 → 10684680 | 766120 → 198920 |
| Call | 512 | 65536 | 35979112 → 34164072 | 2424680 → 609640 |
| Result | 512 | 320 | 1223409 → 697073 | 1059569 → 533233 |
| Result | 160 | 65536 | 10823441 → 10658961 | 337681 → 173201 |
| Result | 512 | 65536 | 34614001 → 34087665 | 1059569 → 533233 |

Subtract the overhead at 160 messages from the overhead at 512. Divide by 352 to exclude the fixed session cost.
For users, `(459008 - 151072) / 352 = 874.82` B per message. That is 53.78% below the baseline and below the previous limit of 946.41 B.
At 512 messages, the overhead above payload is identical for both payload sizes in each kind.

| Kind | Payload each | Counts | B per message above payload |
|---|---:|---:|---:|
| User | 320 | 512, 1056 | 1909.69 → 891.69 |
| User | 65536 | 160, 512 | 1892.82 → 874.82 |
| Assistant | 65536 | 160, 512 | 4037.82 → 1138.82 |
| Call | 65536 | 160, 512 | 4711.82 → 1166.82 |
| Result | 65536 | 160, 512 | 2050.82 → 1022.82 |

### Serialized bytes

The checkpoint and the session file include the original JSONL source. On reopen, the source stays in the file.
The columns measure overlapping data. Do not add them.

| Kind | Count | Payload each | Messages JSON | Checkpoint JSON | Snapshot file |
|---|---:|---:|---:|---:|---:|
| User | 1056 | 320 | 487819 → 442411 | 999402 → 953994 | 1000990 → 955582 |
| User | 512 | 320 | 236435 → 214419 | 485150 → 463134 | 486715 → 464699 |
| User | 160 | 65536 | 10508371 → 10501491 | 21021630 → 21014750 | 21024138 → 21017258 |
| User | 512 | 65536 | 33627027 → 33605011 | 67266334 → 67244318 | 67270961 → 67248945 |
| Assistant | 512 | 320 | 352659 → 232339 | 747321 → 627001 | 748852 → 628532 |
| Assistant | 160 | 65536 | 10544691 → 10507091 | 21103577 → 21065977 | 21106044 → 21068444 |
| Assistant | 512 | 65536 | 33743251 → 33622931 | 67528505 → 67408185 | 67533097 → 67412777 |
| Call | 512 | 320 | 409893 → 282917 | 836701 → 709725 | 838235 → 711259 |
| Call | 160 | 65536 | 10562501 → 10522821 | 21131357 → 21091677 | 21133827 → 21094147 |
| Call | 512 | 65536 | 33800485 → 33673509 | 67617885 → 67490909 | 67622480 → 67495504 |
| Result | 512 | 320 | 283831 → 252087 | 586709 → 554965 | 588107 → 556363 |
| Result | 160 | 65536 | 10523031 → 10513111 | 21053141 → 21043221 | 21055482 → 21045562 |
| Result | 512 | 65536 | 33674423 → 33642679 | 67367893 → 67336149 | 67372353 → 67340609 |

An import has no events. The empty array costs 2 B in both revisions.
After the 1056-user import, one 320 B steering input produced a 90 B event and a 1220 B delta frame in both revisions.
The frame includes the event. The test checks the complete frame and recovery after loss of its last byte.

## Compatibility

The reader accepts both `runtime.replay.v2` and `runtime.replay.v3`. It does not rewrite earlier records.
New imports use v3 for plain user text, simple assistant text, unsigned calls, and plain text results.
Richer messages retain the original encoding. Live receipts retain v2 because retries compare the entire message.
Older hosts reject the unknown v3 key on compact imports. The kernel schema and the frame format do not change.
