#!/usr/bin/env bash
# The shared part of the scripts that give files of this revision to the
# reader of an older tag. A script sources this file, calls `old_reader_tree`
# one time, and calls `old_reader` for each test.
#
# `old_reader_tree` makes a temporary worktree of the tag, in `$work/tree`.
# `old_reader` adds one test to a test module of that tree, and runs the test
# there. No tracked file changes.
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)

# usage: old_reader_tree <tag>
old_reader_tree() {
  tag=$1
  cd "$root"
  if ! git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
    git fetch --depth 1 origin "refs/tags/$tag:refs/tags/$tag"
  fi
  work=$(mktemp -d "${TMPDIR:-/tmp}/sawyer-runtime-$tag.XXXXXX")
  trap old_reader_cleanup EXIT
  git worktree add --detach "$work/tree" "$tag" >/dev/null
  # Share one build directory between runs. It is not the directory of this
  # workspace, because the two revisions have the same package name.
  old_target="${CARGO_TARGET_DIR:-$root/target}/compat-$tag"
}

old_reader_cleanup() {
  git -C "$root" worktree remove --force "$work/tree" >/dev/null 2>&1 || true
  rm -rf "$work"
}

# Add one test to a test module of the old tree, and run it there.
# usage: old_reader <test file> <test module> <test name> <lines to show> <cargo option>...
old_reader() {
  local source=$1 module=$2 name=$3 show=$4 output
  shift 4
  cat "$root/tests/compat/$source" >> "$work/tree/$module"
  output=$(cd "$work/tree" && CARGO_TARGET_DIR=$old_target cargo test "$@" --lib --locked "$name" -- --nocapture 2>&1) || {
    echo "$output" >&2
    exit 1
  }
  echo "$output" | grep -E "$show|^test |^test result" || true
  # A filter that matches no test also exits with zero. Require the one test.
  if ! grep -q "test result: ok. 1 passed" <<< "$output"; then
    echo "the $tag reader test $name did not run" >&2
    exit 1
  fi
}
