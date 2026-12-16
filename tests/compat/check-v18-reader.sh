#!/usr/bin/env bash
# Give version 19 session files to the reader of tag v0.1.2, which knows the
# checkpoint versions 17 and 18. That reader must refuse each file. This is
# the downgrade rule of the v0.2.0 release:
# - A file whose snapshot holds no nested call record: the reader gives the
#   error "unsupported checkpoint schema 19".
# - A file whose snapshot holds nested call records: the reader gives a JSON
#   error that names the section `nested`, which it does not know.
#
# A branch archive is a JSON text inside the checkpoint, with its own
# version. The script gives a version 5 branch to the same reader, which
# knows branch version 4:
# - A branch with a nested call that has an unknown result: the reader gives
#   a JSON error that names the field `parent`, which it does not know.
# - A branch with no such call: the reader gives the error for version 5.
#
# The script makes a temporary worktree of the tag, adds one test to each of
# two test modules, and runs those tests there. It changes no tracked file.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
tag=v0.1.2
cd "$root"
if ! git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
  git fetch --depth 1 origin "refs/tags/$tag:refs/tags/$tag"
fi
work=$(mktemp -d "${TMPDIR:-/tmp}/sawyer-runtime-$tag.XXXXXX")
cleanup() {
  git -C "$root" worktree remove --force "$work/tree" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
git worktree add --detach "$work/tree" "$tag" >/dev/null
# Share one build directory between runs. It is not the directory of this
# workspace, because the two revisions have the same package name.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}/compat-$tag"
# Add one test to a test module of the old tree, and run it there.
# usage: old_reader <test file> <test module> <test name> <lines to show> <cargo option>...
old_reader() {
  local source=$1 module=$2 name=$3 show=$4 output
  shift 4
  cat "$root/tests/compat/$source" >> "$work/tree/$module"
  output=$(cd "$work/tree" && cargo test "$@" --lib --locked "$name" -- --nocapture 2>&1) || {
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

export V19_FIXTURES="$root/src/repository/fixtures"
old_reader v18_reader.rs src/repository/file_codec_tests.rs \
  v18_reader_refuses_each_v19_image "^v19-nested.session:"
echo "the $tag reader refuses each version 19 image"

export V5_BRANCH="$root/crates/session/src/fixtures/runtime_archive_v5.json"
old_reader v4_branch_reader.rs crates/session/src/runtime_archive_tests.rs \
  v4_branch_reader_refuses_each_v5_branch "^v5 branch" -p sawyer-runtime-session
echo "the $tag reader refuses each version 5 branch"
