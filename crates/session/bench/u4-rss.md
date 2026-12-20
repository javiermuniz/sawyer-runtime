# Linux peak RSS for native open, fork and extraction

Run this command from the worktree root on Linux with Bash, GNU coreutils, and GNU time at `/usr/bin/time`.

```bash
bash crates/session/bench/u4-rss.sh
```

The script builds `examples/u4_rss.rs` in release mode with the workspace lockfile. Each run has a new directory under `target/u4-rss.*`. It retains `results.csv`, source digests, and both session images for each fixture. Allow about 1 GB of disk space per run, apart from the build.

Each fixture in `tests/support/u4.rs` has one active 10 MiB message. Plain user text has 0, 5, or 20 archived messages of the same size. Escaped user text and a typed tool result each have one archived message and a newline every 16 bytes. The multi-block fixtures split 10 MiB equally across 2 or 10 blocks, with one archive for each of the three message types. Each block uses a distinct byte pattern to detect changes in order. A separate process creates the session before measurement.

GNU time measures three fresh worker processes against the same file.

- **Open** calls `SessionService::open_existing` under lease and returns a ready repository without starting a runtime or cloning a checkpoint.
- **Fork** calls `read_canonical` and installs the destination with `SessionService::fork`.
- **Extract** runs `extractor::read` with a fresh cursor and checks every event's kind, content, count and final watermark. Each event is dropped after inspection.

`%M` reports whole-process peak RSS in KiB. `%e` reports elapsed seconds, including startup and exit. Hashing warms the filesystem cache. The script checks the source digest after each operation. A separate worker reads both images, rejects torn tails, and compares the installed checkpoint with the expected fork conversion.

## Message buffer reuse

The script fails if any of the 33 measured operations reaches **25,000,000 bytes**. A canonical message or indexed replacement of at least 256 KiB can reuse its row allocation when replacing large payload strings (at least 32 KiB encoded) with placeholders leaves at most 64 KiB of JSON. Unsupported locations, placeholder collisions and noncanonical structure fall back to the regular decoder.

Open and fork preserve block boundaries. The decoder splits strings off the end of the row, copying the smaller side of each split and decoding escapes in bounded pieces. Extraction can join a tool result directly in the row buffer when every block contains large text and all large strings belong to those text fields. It validates the original blocks before combining them and inserts a newline between blocks. User text still produces one event per block.

## Multi-block measurements

The same release benchmark ran on Linux arm64 with Rust 1.96.1 against `7b68b8f` and the multi-block decoder. Each fixture below has one archived message and one active message. The source files for all 11 fixtures matched byte for byte across revisions. Each cell shows one observation per revision, with memory in decimal MB.

| Fixture | Blocks | Open peak (MB) | Fork peak (MB) | Extract peak (MB) | Extract time (s) |
|---|---:|---:|---:|---:|---:|
| Plain user | 2 | 25.2 → 20.1 | 24.9 → 19.8 | 25.1 → 20.0 | 0.30 → 0.29 |
| Plain user | 10 | 25.3 → 16.0 | 24.9 → 16.0 | 25.1 → 15.9 | 0.30 → 0.29 |
| Escaped user | 2 | 31.1 → 21.1 | 30.8 → 20.8 | 31.1 → 22.0 | 0.37 → 0.38 |
| Escaped user | 10 | 27.0 → 16.7 | 26.7 → 16.3 | 27.0 → 17.4 | 0.36 → 0.38 |
| Typed tool result | 2 | 31.1 → 21.1 | 30.8 → 20.8 | 52.2 → 15.9 | 0.39 → 0.37 |
| Typed tool result | 10 | 27.0 → 16.7 | 26.7 → 16.3 | 48.0 → 15.9 | 0.38 → 0.41 |

Across all 33 measurements, 16 reached the budget before the change. All passed afterward. Two equal blocks require a larger temporary copy than ten equal blocks, so two-block escaped user extraction had the highest peak at 22.0 MB.

## Single-block measurements

The same release benchmark ran on Linux arm64 with Rust 1.96.1 at `2d0adab` and with buffer reuse. Each cell shows one before and after observation. Memory figures use decimal MB. All five source session files were byte-for-byte identical across revisions.

| Fixture | Archives | Open peak (MB) | Fork peak (MB) | Extract peak (MB) | Extract time (s) |
|---|---:|---:|---:|---:|---:|
| Plain user | 0 | 25.2 → 15.3 | 25.0 → 15.6 | 24.7 → 15.2 | 0.07 → 0.07 |
| Plain user | 5 | 25.2 → 15.5 | 25.0 → 15.6 | 25.2 → 15.5 | 0.90 → 1.16 |
| Plain user | 20 | 25.2 → 15.5 | 25.0 → 15.6 | 25.5 → 15.5 | 3.26 → 4.40 |
| Escaped user | 1 | 36.3 → 15.5 | 36.1 → 15.7 | 36.1 → 16.0 | 0.28 → 0.38 |
| Typed tool result | 1 | 37.7 → 15.6 | 36.1 → 15.8 | 46.8 → 16.3 | 0.30 → 0.39 |

Archive extraction trades time for memory. The reader records the current array element while serde checks its boundaries, then decodes it in place. The 20-archive run took about 35% longer. Two additional runs of extraction on the same 20-archive file took 4.44 and 4.46 seconds and both peaked at 15.5 MB.

The limit covers these fixtures. Open and fork retain the active conversation. In a separate probe with 20 active 1 MiB messages they reached 26.0 and 26.4 MB, respectively. Other workloads also depend on the size of encoded strings, the tool cache, the number of rows and branches, and how many events the caller retains.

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

The table uses decimal MB. The open and fork measurements exclude explicit archive reads and active conversation growth. A live handle can retain disk space after replacement until its last owner releases it.

## Read-only extraction

A release run on Linux arm64 with rustc `1.96.1` produced the following single observations. The worker consumed one active message and every archived message, dropping each event after checking its length.

| Archives | Source bytes | Extract peak (KiB) | Extract (s) |
| ---: | ---: | ---: | ---: |
| 0 | 10,488,923 | 26,344 | 0.07 |
| 5 | 62,927,575 | 26,580 | 0.90 |
| 20 | 220,243,647 | 24,556 | 3.23 |
