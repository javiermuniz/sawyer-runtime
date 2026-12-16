#!/usr/bin/env bash
# Give checkpoints of this revision to the reader of tag v0.2.1. Both
# revisions have the checkpoint version 19. This revision adds two parts to
# the stored form: the label of a tool list in the policy revision, and the
# skip cause `tool_withheld`. This is the downgrade rule of the v0.3.0
# release:
# - A session with a label in its policy revision, and with no withheld
#   call: the v0.2.1 reader reads its checkpoint. The revision is a text
#   with no meaning for that reader.
# - A session in which a call was refused with the cause `tool_withheld`:
#   the kernel of v0.2.1 refuses the checkpoint while it has the event of
#   the refusal, with an error that starts with
#   "unknown variant `ToolWithheld`". The host codec of v0.2.1 refuses the
#   result message of that call, with an error that starts with
#   "unknown variant `tool_withheld`".
#
# A test of this revision makes the two checkpoints with a real run of the
# controller. The script adds one test to a test module of the tag, and runs
# it there. See old-reader.sh.
set -euo pipefail
source "$(dirname "$0")/old-reader.sh"
old_reader_tree v0.2.1

export V030_SESSIONS="$work/sessions"
mkdir "$V030_SESSIONS"
(cd "$root" && cargo test -p sawyer-runtime-host --test controller_entry --locked \
  a_run_with_no_withheld_call_has_the_stored_form_of_v0_2_1)
for name in labeled.json withheld.json messages-labeled.json messages-withheld.json; do
  if [[ ! -s "$V030_SESSIONS/$name" ]]; then
    echo "this revision did not write $name" >&2
    exit 1
  fi
done
old_reader v021_reader.rs crates/host/src/codec_tests.rs \
  v021_reader_refuses_only_a_run_with_a_withheld_call "^withheld.json:" -p sawyer-runtime-host
echo "the $tag reader refuses only a checkpoint with a withheld call"
