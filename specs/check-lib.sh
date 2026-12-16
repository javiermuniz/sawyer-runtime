#!/usr/bin/env bash
set -euo pipefail
# A selected model is used by the CI matrix; no argument checks the whole area.
# Each proof has a hard deadline. Keep its depth; a slow proof fails the gate
# with 124 instead of silently skipping it.
bounded_verify() {
  python3 - "$@" <<'VERIFY'
import os
import signal
import subprocess
import sys

timeout_seconds = 1200
process = subprocess.Popen(
    ["quint", "verify", *sys.argv[1:]], start_new_session=True,
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
)
try:
    output, _ = process.communicate(timeout=timeout_seconds)
    print(output, end="", flush=True)
    result = process.returncode
    # Quint can exit 0 after Apalache rejects an unsupported expression. Require
    # an actual successful proof, never infer it from the command status alone.
    if result == 0 and not (
        "[ok] No violation found" in output and "The outcome is: NoError" in output
    ):
        print("bounded verification did not report a successful proof", file=sys.stderr)
        result = 1
except subprocess.TimeoutExpired:
    os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
    print(f"bounded verification timed out after {timeout_seconds} seconds", file=sys.stderr)
    sys.exit(124)
sys.exit(result)
VERIFY
}
