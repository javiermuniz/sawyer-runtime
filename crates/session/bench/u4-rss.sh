#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
[[ $(uname -s) == Linux ]]
cd "$(dirname "$0")/../../.."
export CARGO_TARGET_DIR="$PWD/target"
cargo build --locked --release -p sawyer-runtime-session --example u4_rss
worker="$CARGO_TARGET_DIR/release/examples/u4_rss"
run=$(mktemp -d "$CARGO_TARGET_DIR/u4-rss.XXXXXXXX")
printf 'Run directory: %s\n' "$run" >&2
printf 'archives,bytes,operation,max_rss_KiB,elapsed_s\n' > "$run/results.csv"
for n in 0 5 20; do
    root="$run/$n"
    "$worker" prepare "$root" "$n"
    src="$root/folder/.runtime/id-00000.session"
    sha256sum "$src" > "$root/source.sha256"
    bytes=$(stat -c %s "$src")
    for op in open fork extract; do
        /usr/bin/time -f "$n,$bytes,$op,%M,%e" -o "$root/$op.csv" "$worker" "$op" "$root" "$n"
        sha256sum --status -c "$root/source.sha256"
    done
    "$worker" check "$root" "$n"
    for op in open fork extract; do
        tee -a "$run/results.csv" < "$root/$op.csv"
    done
done
# GNU time reports KiB. The budget is 50 decimal MB per fresh process.
awk -F, 'NR > 1 && $4 * 1024 >= 50000000 { print "RSS budget exceeded: " $0 > "/dev/stderr"; failed=1 } END { exit failed }' "$run/results.csv"
