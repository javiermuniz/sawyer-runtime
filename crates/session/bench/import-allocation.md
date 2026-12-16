# First JSONL import: issue #25

Run from the repository root:

```sh
CARGO_BUILD_JOBS=5 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=4 cargo test --release --locked -p sawyer-runtime-session --test import_allocation -- --nocapture
```

`import_allocation.rs` has one test in a separate executable. Each row uses a fresh directory and the linear `owning_allocation` fixture from Sawyer.
The counters measure requested live heap bytes above the start of each call, not RSS or cumulative allocations.
Fixture creation and message count checks are outside both measurements.
The first call measures all of `open_explicit_legacy`, including commit and cleanup.
The repository remains live for the retained reading. The test drops it before measuring `open_existing("source", None)`.

To reproduce a baseline, copy the test into a checkout of the indicated revision.
The test prints all four rows before it rejects the old inline record.

## Release results with issue #5

The baseline is `75ba130` with compact replay. The second run adds the import changes at `a8449e6`.
Each pair is peak / retained in bytes. The reopen control did not change. Import retained at most 21 bytes more than reopen.

| Messages × text bytes | Import before | Import after | Reopen control | Peak ratio before → after |
|---|---:|---:|---:|---:|
| 640 × 4,096 | 15,030,377 / 6,238,531 | 6,080,844 / 3,195,812 | 3,483,634 / 3,195,791 | 4.315 → 1.746 |
| 1,056 × 320 | 5,190,669 / 2,435,714 | 1,958,491 / 1,282,020 | 1,593,350 / 1,282,023 | 3.258 → 1.229 |
| 160 × 65,536 | 53,107,729 / 21,227,707 | 21,361,429 / 10,636,844 | 10,991,034 / 10,636,847 | 4.832 → 1.944 |
| 512 × 65,536 | 169,244,241 / 67,801,611 | 67,917,541 / 34,013,452 | 34,397,002 / 34,013,455 | 4.920 → 1.975 |

## Release results before issue #5

All runs used Rust 1.96.1 on Linux x86-64. The baseline at `8568cd0` reproduced the issue table exactly. The second run used `81e7981`.
Each pair is peak / retained in bytes. Reopen measurements were identical before and after this change.

| Messages × text bytes | JSONL bytes | Import before | Import after | Reopen control | Peak ratio before → after |
|---|---:|---:|---:|---:|---:|
| 640 × 4,096 | 2,698,735 | 15,451,497 / 6,659,651 | 6,501,964 / 3,616,932 | 4,135,154 / 3,847,311 | 3.737 → 1.572 |
| 1,056 × 320 | 465,662 | 5,885,517 / 3,130,562 | 2,653,339 / 1,976,868 | 2,668,358 / 2,357,031 | 2.206 → 0.994 |
| 160 × 65,536 | 10,504,975 | 53,213,009 / 21,332,987 | 21,466,709 / 10,742,124 | 11,153,914 / 10,799,727 | 4.771 → 1.925 |
| 512 × 65,536 | 33,616,239 | 169,581,137 / 68,138,507 | 68,254,437 / 34,350,348 | 34,918,218 / 34,534,671 | 4.857 → 1.955 |

## Remaining costs

The native read still allocates one full input buffer under the lease. The checkpoint shares the valid prefix until commit.
The first parse builds typed entries to check all branches and select replay. These entries drop before checkpoint construction.
Conversion and validation each parse selected lines from the immutable prefix, one at a time. This trades parsing time for a lower peak.
The peak also includes line buffers, entry indexes, and checkpoint records. The largest peak exceeds retained heap plus JSONL size by 287,850 bytes.
The test allows one source plus 512 KiB above retained heap for the two large cases. It also limits import peak to twice reopen peak.

A separate run before issue #5 measured the cost of keeping the source inline after indexing:

| Messages × text bytes | Inline peak | Inline retained | Retained bytes removed by pinning |
|---|---:|---:|---:|
| 640 × 4,096 | 6,429,021 | 6,315,603 | 2,698,671 |
| 1,056 × 320 | 2,653,339 | 2,442,466 | 465,598 |
| 160 × 65,536 | 21,466,709 | 21,247,035 | 10,504,911 |
| 512 × 65,536 | 68,254,437 | 67,966,523 | 33,616,175 |

After durable replacement, the store reads the snapshot again to check its checksum. It skips message rows without decoding their bodies.
It checks the pinned text against the inline record on the same open file. A failed read or mismatch leaves the validated record inline.
The normal path retains the file handle and range instead of the input buffer. It does not pin the original JSONL file.

After Sawyer updates the runtime dependency, repeat these measurements with `crates/membench` in Sawyer.
