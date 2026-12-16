"""Reject a zero-status checker response unless it actually reports a proof."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class ProofGateTests(unittest.TestCase):
    def test_checker_status_and_report_must_both_succeed(self):
        source = Path(__file__).with_name("check-lib.sh").read_text()
        # Exercise the production shell/Python wrapper, replacing only Quint.
        wrapper = source
        cases = [
            ("unsupported-zero", "unsupported expression: sequential init", 0, 1),
            ("counterexample-zero", "[violation] found", 0, 1),
            ("proof-zero", "The outcome is: NoError\n[ok] No violation found", 0, 0),
            ("proof-nonzero", "The outcome is: NoError\n[ok] No violation found", 1, 1),
        ]
        with tempfile.TemporaryDirectory(prefix="quint-proof-gate-") as directory:
            root = Path(directory)
            gate = root / "gate.sh"
            gate.write_text(wrapper + "\nbounded_verify fixture\n")
            executable = root / "quint"
            for name, report, status, expected in cases:
                with self.subTest(name=name):
                    executable.write_text(
                        "#!/usr/bin/env python3\n"
                        f"print({report!r})\nraise SystemExit({status})\n"
                    )
                    executable.chmod(0o700)
                    result = subprocess.run(
                        ["bash", str(gate)],
                        env={**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"]},
                        capture_output=True,
                        text=True,
                        timeout=15,
                    )
                    self.assertEqual(
                        result.returncode, expected, result.stdout + result.stderr
                    )


if __name__ == "__main__":
    unittest.main()
