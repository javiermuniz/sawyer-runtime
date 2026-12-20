# Linux peak RSS for native open, fork and extraction

Run this command from the worktree root on Linux with Bash, GNU coreutils, and GNU time at `/usr/bin/time`:

```bash
bash crates/session/bench/u4-rss.sh
```

The script builds `examples/u4_rss.rs` in release mode with the workspace lockfile. Each run has a new directory under `target/u4-rss.*`. It retains `results.csv`, source digests, and both session images for each size. Allow about 600 MB of disk space per run, apart from the build.

`tests/support/u4.rs` supplies the same fixture to this benchmark and `tests/snapshot_peak.rs`. Each fixture has one active 10 MiB user message and 0, 5, or 20 archived messages of the same size. A separate process creates each fixture and exits before measurement.

For each fixture, GNU time measures three separate worker processes against the same file:

- **Open:** `SessionService::open_existing` opens the canonical source under lease. It must return a ready repository. The worker does not start an execution runtime or clone a checkpoint.
- **Fork:** `read_canonical` reads the source. `SessionService::fork` installs the destination before the worker exits.
- **Extract** runs `extractor::read` with a fresh cursor, checks every message length and verifies the final count and watermark.

`%M` is the whole process peak RSS in KiB, not incremental heap allocation. `%e` is elapsed time in seconds, including process startup and exit. The benchmark does not clear the filesystem cache. Source hashing before each measurement warms the cache.

Outside each measurement, the script checks that the source digest has not changed. A separate worker reads both images, rejects torn tails, and compares the installed checkpoint with the expected fork conversion. The script reports results only after these checks pass.

## Baseline

Measured on Linux x86_64 with rustc `1.96.1`. These are single observations, not regression limits.

| Archives | Source bytes | Open peak (KiB) | Fork peak (KiB) | Open (s) | Fork (s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 10,488,909 | 24,708 | 25,352 | 0.01 | 0.02 |
| 5 | 62,927,561 | 65,576 | 66,160 | 0.07 | 0.12 |
| 20 | 220,243,633 | 219,356 | 219,904 | 0.25 | 0.44 |

## Original-file ranges

Open keeps the active message in memory. It checks archived text in chunks and keeps file ranges instead of the text. Fork copies those ranges into the destination. Neither operation skips the session checksum.

| Source | Open before → after (MB) | Fork before → after (MB) |
| ---: | ---: | ---: |
| 10.5 MB | 25.6 → 25.5 | 25.8 → 25.0 |
| 62.9 MB | 67.5 → 25.0 | 67.8 → 25.4 |
| 220.2 MB | 224.6 → 25.2 | 224.4 → 25.3 |

The table uses decimal MB. The script fails if any worker reaches 50 MB. The open and fork measurements exclude explicit archive reads and active conversation growth. A live handle can retain disk space after replacement until its last owner releases it.

## Read-only extraction

A release run on Linux arm64 with rustc `1.96.1` produced the following single observations. The worker consumed one active message and every archived message, dropping each event after checking its length.

| Archives | Source bytes | Extract peak (KiB) | Extract (s) |
| ---: | ---: | ---: | ---: |
| 0 | 10,488,923 | 26,344 | 0.07 |
| 5 | 62,927,575 | 26,580 | 0.90 |
| 20 | 220,243,647 | 24,556 | 3.23 |

The 50 MB limit covers these fixtures. Other workloads depend on the largest row, message and branch counts, tool bodies in the codec's round cache and how much output the caller retains.
