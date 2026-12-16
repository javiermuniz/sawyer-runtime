#!/usr/bin/env python3
"""Run the declared TLC gate; tool errors and timeouts never count as evidence."""
import os
import signal
import subprocess
import sys

negative = sys.argv[1] == "negative"
process = subprocess.Popen(
    ["quint", "verify", *sys.argv[2:]],
    start_new_session=True,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    text=True,
)
try:
    output, _ = process.communicate(timeout=900)
except subprocess.TimeoutExpired:
    os.killpg(process.pid, signal.SIGTERM)
    try:
        output, _ = process.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        output, _ = process.communicate()
    print(output, end="", flush=True)
    print("TLC verification timed out after 900 seconds", file=sys.stderr)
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
