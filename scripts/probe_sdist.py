"""Run on a known-good sdist. Repack only temporary copies, never extract."""
import io
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path


def check(file, expected, reason):
    result = subprocess.run([sys.executable, "-I", "scripts/check_sdist.py", file, "."],
                            capture_output=True, text=True)
    if result.returncode != expected or reason not in result.stdout + result.stderr:
        raise SystemExit(f"unexpected checker response: {result}")


with tempfile.TemporaryDirectory() as work:
    check(sys.argv[1], 0, "PASS metadata")
    for mode in ("missing", "wrong", "duplicate", "missing-test"):
        out = Path(work) / "fixture.tar.gz"
        changed = False
        with tarfile.open(sys.argv[1]) as src, tarfile.open(out, "w:gz") as dst:
            for item in src:
                if mode == "missing-test" and item.name.endswith("/tests/test_admin.py"):
                    changed = True
                    continue
                data = src.extractfile(item) if item.isfile() else None
                if mode != "missing-test" and item.name.partition("/")[2] == "PKG-INFO":
                    raw = data.read()
                    replacement = {"missing": b"", "wrong": b"Requires-Python: >=99\n",
                                   "duplicate": rb"\g<0>\g<0>"}[mode]
                    blob = re.sub(rb"(?m)^Requires-Python: .*\n", replacement, raw, count=1)
                    changed = raw != blob
                    item.size = len(blob)
                    data = io.BytesIO(blob)
                dst.addfile(item, data)
        if not changed:
            raise SystemExit(f"fixture unchanged: {mode}")
        check(out, 1, "tests/test_admin.py" if mode == "missing-test" else "Requires-Python")
        print("refused", mode)
