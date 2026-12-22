"""Tests of the gate functions of check-lib.sh and of one_main.py."""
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


MODEL = """// A model with one fault module.
module types { type T = int }
module protocol {
  import types.*
  import spells.* from "./spells"
  import other(N=1, NAME="a (b)") as o from "./other"
  import third as t from "./third"
  const FAULT: bool
}
// Do not import absent: a comment is not an import.
module model_fixed { import protocol(FAULT=false).* }
module model_fault { import protocol(FAULT=true).* }
module model_broken { import absent(FAULT=true) as a }
module model_user { import model_broken as b }
"""


class OneMainTests(unittest.TestCase):
    """one_main.py keeps only the modules that a main module needs."""

    def reduce(self, main):
        with tempfile.TemporaryDirectory(prefix="quint-one-main-") as directory:
            model = Path(directory) / "model.qnt"
            model.write_text(MODEL)
            return subprocess.run(
                ["python3", str(Path(__file__).with_name("one_main.py")), str(model), main],
                capture_output=True,
                text=True,
                timeout=15,
            )

    def test_the_main_module_and_its_imports_stay(self):
        result = self.reduce("model_fixed")
        self.assertEqual(result.returncode, 0, result.stderr)
        # `model_fixed` imports `protocol`, and `protocol` imports `types`.
        for kept in ("// A model", "module types", "module protocol", "module model_fixed"):
            self.assertIn(kept, result.stdout)
        for dropped in ("module model_fault", "module model_broken", "module model_user"):
            self.assertNotIn(dropped, result.stdout)
        # An import from a different file stays as it is.
        for other_file in ("spells.*", 'other(N=1, NAME="a (b)") as o', "third as t"):
            self.assertIn("import " + other_file + " from", result.stdout)
        self.assertIn("model_fixed needs 3 of 6 modules", result.stderr)

    def test_a_missing_main_module_fails(self):
        result = self.reduce("model_absent")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("the model file has no module model_absent", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_a_missing_imported_module_fails(self):
        # Directly, and through a module that the main module imports.
        for main in ("model_broken", "model_user"):
            with self.subTest(main=main):
                result = self.reduce(main)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn(
                    "module model_broken imports absent, and the model file has no module absent",
                    result.stderr,
                )
                self.assertEqual(result.stdout, "")


class QuintOneTests(unittest.TestCase):
    """`quint_one` gives Quint the copy of one_main.py, and removes it."""

    def gate(self, main, quint):
        with tempfile.TemporaryDirectory(prefix="quint-one-") as directory:
            root = Path(directory)
            (root / "model.qnt").write_text(MODEL)
            library = Path(__file__).with_name("check-lib.sh")
            (root / "gate.sh").write_text(
                f"source {library}\nquint_one test {root}/model.qnt --main={main} --match=aTest\n"
            )
            executable = root / "quint"
            executable.write_text("#!/usr/bin/env python3\n" + quint)
            executable.chmod(0o700)
            result = subprocess.run(
                ["bash", str(root / "gate.sh")],
                env={**os.environ, "PATH": str(root) + os.pathsep + os.environ["PATH"]},
                capture_output=True,
                text=True,
                timeout=15,
            )
            # The copy of the model is gone after each result.
            self.assertEqual(sorted(p.name for p in root.glob(".one-*")), [])
            return result

    def test_quint_gets_the_copy_and_its_status_comes_back(self):
        # The replacement prints its options and the model text that it got.
        quint = "import sys\nprint(sys.argv[1], sys.argv[3:])\nprint(open(sys.argv[2]).read())\n"
        result = self.gate("model_fault", quint)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("test ['--main=model_fault', '--match=aTest']", result.stdout)
        self.assertIn("module model_fault", result.stdout)
        self.assertNotIn("module model_fixed", result.stdout)
        result = self.gate("model_fault", quint + "raise SystemExit(3)\n")
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)

    def test_a_missing_module_fails_and_quint_does_not_run(self):
        result = self.gate("model_absent", "print('quint ran')\n")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("the model file has no module model_absent", result.stderr)
        self.assertNotIn("quint ran", result.stdout)


class GateFunctionTests(unittest.TestCase):
    """The functions of check-lib.sh that refuse an old tool or an empty result."""

    def gate(self, body, tools=None, stdin=""):
        """Run `body` after check-lib.sh, with replacement tools first on PATH."""
        with tempfile.TemporaryDirectory(prefix="quint-gate-") as directory:
            root = Path(directory)
            for name, text in (tools or {}).items():
                (root / name).write_text("#!/bin/sh\n" + text)
                (root / name).chmod(0o700)
            (root / "log").write_text(stdin)
            library = Path(__file__).with_name("check-lib.sh")
            # check-lib.sh can put Java of Homebrew first, so PATH changes after it.
            (root / "gate.sh").write_text(
                f'source {library}\nPATH="{root}:$PATH"\ncd {root}\n{body}\n'
            )
            return subprocess.run(
                ["bash", str(root / "gate.sh")], capture_output=True, text=True, timeout=15
            )

    def test_an_old_tool_fails_with_its_name(self):
        java = "echo 'openjdk version \"%s\" 2024-10-15' >&2\n"
        good = "exit 0\n"
        cases = [
            ("21.0.5", good, 0, ""),
            ("17", good, 0, ""),
            ("1.8.0_461", good, 1, "need Java 17 or later, and `java` on PATH is Java 8"),
            ("11.0.2", good, 1, "need Java 17 or later, and `java` on PATH is Java 11"),
            ("21.0.5", "exit 1\n", 1, "need Python 3.11 or later"),
        ]
        for version, python, expected, message in cases:
            with self.subTest(version=version, python=python):
                tools = {"java": java % version, "python3": python, "quint": good}
                result = self.gate("require_tools", tools)
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                self.assertIn(message, result.stderr)

    def test_a_slow_check_fails_at_its_deadline(self):
        # The replacement Quint is silent for 3 seconds. The deadline of one
        # call is 1 second, and the default deadline is 1200 seconds.
        quint = "sleep 3\necho 'The outcome is: NoError'\necho '[ok] No violation found'\n"
        for deadline, expected in (("BOUNDED_DEADLINE=1 ", 124), ("", 0)):
            with self.subTest(deadline=deadline):
                result = self.gate(deadline + "bounded_verify fixture", {"quint": quint})
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)

    def test_the_parts_of_a_gate_have_each_unit_one_time(self):
        # A gate with 23 units: one unit, a loop of units, and fault rows.
        body = (
            "SHARD_GATE=1\nif in_shard; then echo base; fi\n"
            "for i in 1 2 3 4 5 6 7 8 9 10 11 12; do if in_shard; then echo search$i; fi; done\n"
            "row() { echo row$1; }\n"
            "printf '%s\\tt\\ti\\ts\\n' a b c d e f g h i j > rows.tsv\n"
            "tlc_fault_rows rows.tsv row | grep -v counterexample\n"
        )
        units = sorted(["base"] + [f"search{i}" for i in range(1, 13)] + [f"row{c}" for c in "abcdefghij"])
        for count in range(1, 6):
            seen = []
            for part in range(1, count + 1):
                result = subprocess.run(
                    ["bash", "-c", f"source {Path(__file__).with_name('check-lib.sh')}\ncd $(mktemp -d)\n{body}"],
                    env={**os.environ, "SHARD": f"{part}/{count}"}, capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                seen += result.stdout.split()
            with self.subTest(count=count):
                self.assertEqual(sorted(seen), units)

    def test_a_wrong_part_fails(self):
        library = Path(__file__).with_name("check-lib.sh")
        cases = [("3/2", "true"), ("0/2", "true"), ("x", "true"), ("2/2", "in_shard")]
        for shard, body in cases:
            with self.subTest(shard=shard):
                result = subprocess.run(
                    ["bash", "-c", f"source {library}\n{body}"],
                    env={**os.environ, "SHARD": shard}, capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

    def test_a_filter_with_no_test_fails(self):
        cases = [("  2 passing (10ms)\n", 0), ("  0 passing (1ms)\n", 1), ("\n", 1)]
        for output, expected in cases:
            with self.subTest(output=output):
                result = self.gate("require_quint_tests < log", stdin=output)
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                self.assertEqual(result.stdout, output)

    def test_a_witness_with_a_zero_total_fails(self):
        log = (
            "WFirst was witnessed in 0 trace(s) out of 500 explored (0.00%)\n"
            "WSecond was witnessed in 0 trace(s) out of 500 explored (0.00%)\n"
            "WFirst was witnessed in 2 trace(s) out of 500 explored (0.40%)\n"
            "WSecond was witnessed in 0 trace(s) out of 500 explored (0.00%)\n"
        )
        cases = [
            ("WFirst", 0, "witness total: WFirst 2"),
            ("WFirst WSecond", 1, "the witness WSecond has no trace"),
            ("WFirst WAbsent", 1, "the witness WAbsent has no trace"),
        ]
        for names, expected, message in cases:
            with self.subTest(names=names):
                result = self.gate(f"require_witnesses log {names}", stdin=log)
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                self.assertIn(message, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
