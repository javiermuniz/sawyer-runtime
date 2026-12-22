#!/usr/bin/env python3
"""Run the declared TLC gate; tool errors and timeouts never count as evidence."""
import os
import signal
import subprocess
import sys

negative = sys.argv[1] == "negative"
# The deadline of one search, in seconds. TLC_DEADLINE gives a different one
# for a machine with few cores. CI uses it for the nested and tool list gates.
deadline = int(os.environ.get("TLC_DEADLINE", "900"))
process = subprocess.Popen(
    ["quint", "verify", *sys.argv[2:]],
    start_new_session=True,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    text=True,
)
try:
    output, _ = process.communicate(timeout=deadline)
except subprocess.TimeoutExpired:
    os.killpg(process.pid, signal.SIGTERM)
    try:
        output, _ = process.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        output, _ = process.communicate()
    print(output, end="", flush=True)
    print(f"the TLC search exceeded its deadline of {deadline} seconds", file=sys.stderr)
    sys.exit(124)
print(output, end="", flush=True)
if negative:
    passed = (process.returncode != 0 and "[violation]" in output
              and "Invariant q_inv is violated" in output)
else:
    passed = (process.returncode == 0 and "[ok] No violation found" in output
              and "Model checking completed. No error has been found." in output)
if not passed:
    print("TLC did not report the required " + ("counterexample" if negative else "exhaustive success"), file=sys.stderr)
    sys.exit(process.returncode or 1)
