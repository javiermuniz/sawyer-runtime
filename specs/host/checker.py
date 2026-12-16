#!/usr/bin/env python3
"""Pin the installed checker bytes, including the TLC classes in Apalache."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys

EXPECTED_QUINT = "0.33.1"
EXPECTED_JAR = "e5223915507b65cc5f1638bd037ede60f8a4fc1644aff46355779f9b05df9262"
version = subprocess.check_output(["quint", "--version"], text=True).strip()
if version != EXPECTED_QUINT:
    sys.exit(f"Quint {EXPECTED_QUINT} required, found {version}")
root = Path(os.environ.get("QUINT_HOME", str(Path.home() / ".quint")))
jar = root / "apalache-dist-0.62.4/apalache/lib/apalache.jar"
if not jar.exists():
    # A cold verify.yml matrix job has no distribution yet. Use the pinned
    # Quint installer's download-only entry point; do not run unchecked code
    # from the distribution or invent a second archive installer here.
    quint = Path(shutil.which("quint")).resolve()
    installer = quint.parent / "apalache.js"
    subprocess.run(
        ["node", "-e", """
const {fetchApalache} = require(process.argv[1]);
fetchApalache('0.62.4', 1).then(result => {
  if (!result.isRight()) { console.error(result); process.exitCode = 1; }
}).catch(error => { console.error(error); process.exitCode = 1; });
""", str(installer)],
        check=True,
        timeout=900,
    )
try:
    with jar.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
except OSError as error:
    sys.exit(f"Pinned Apalache/TLC jar unavailable: {error}")
if digest != EXPECTED_JAR:
    sys.exit(f"Apalache/TLC jar hash mismatch: {jar}: {digest}")
print(f"Quint {version}; Apalache 0.62.4 bundled TLC: {jar}; sha256 {digest}")
