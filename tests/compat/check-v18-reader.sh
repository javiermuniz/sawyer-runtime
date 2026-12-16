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
# The script adds one test to each of two test modules of the tag, and runs
# those tests there. See old-reader.sh.
set -euo pipefail
source "$(dirname "$0")/old-reader.sh"
old_reader_tree v0.1.2

export V19_FIXTURES="$root/src/repository/fixtures"
old_reader v18_reader.rs src/repository/file_codec_tests.rs \
  v18_reader_refuses_each_v19_image "^v19-nested.session:"
echo "the $tag reader refuses each version 19 image"

export V5_BRANCH="$root/crates/session/src/fixtures/runtime_archive_v5.json"
old_reader v4_branch_reader.rs crates/session/src/runtime_archive_tests.rs \
  v4_branch_reader_refuses_each_v5_branch "^v5 branch" -p sawyer-runtime-session
echo "the $tag reader refuses each version 5 branch"
