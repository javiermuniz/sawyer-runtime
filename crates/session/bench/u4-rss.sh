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
printf 'kind,archives,bytes,operation,max_rss_KiB,elapsed_s\n' > "$run/results.csv"
for fixture in plain-0 plain-5 plain-20 escaped-1 result-1; do
    kind=${fixture%-*}
    n=${fixture#*-}
    root="$run/$fixture"
    "$worker" prepare "$root" "$n" "$kind"
    src="$root/folder/.runtime/id-00000.session"
    sha256sum "$src" > "$root/source.sha256"
    bytes=$(stat -c %s "$src")
    for op in open fork extract; do
        /usr/bin/time -f "$kind,$n,$bytes,$op,%M,%e" -o "$root/$op.csv" "$worker" "$op" "$root" "$n" "$kind"
        sha256sum --status -c "$root/source.sha256"
    done
    "$worker" check "$root" "$n" "$kind"
    for op in open fork extract; do
        tee -a "$run/results.csv" < "$root/$op.csv"
    done
done
# GNU time reports KiB. The budget is 25 decimal MB per fresh process.
awk -F, 'NR > 1 && $5 * 1024 >= 25000000 { print "RSS budget exceeded: " $0 > "/dev/stderr"; failed=1 } END { exit failed }' "$run/results.csv"
