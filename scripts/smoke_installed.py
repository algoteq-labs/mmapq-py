"""Smoke test for an installed mmapq (sdist or registry install), not the repo tree."""
import importlib.metadata
import os
import subprocess
import sys
import sysconfig
import tempfile

import mmapq
from mmapq import IndexedBatchQueue, IndexedQueue, NextMove
from mmapq.admin import inspect_appender_ids

want = sys.argv[1]
assert mmapq.__version__ == want, (mmapq.__version__, want)
assert importlib.metadata.version("mmapq") == want
assert "site-packages" in mmapq.__file__, mmapq.__file__

got = []


def handler(index, appender_id, data):
    got.append((index, bytes(data)))
    return NextMove.ADVANCE


with tempfile.TemporaryDirectory() as d:
    with IndexedQueue.create(d, "smoke") as q:
        with q.create_appender() as a:
            assert (a.append(b"one"), a.append(b"two")) == (0, 1)
        with q.create_poller() as p:
            p.poll(handler)
            p.poll(handler)
    assert got == [(0, b"one"), (1, b"two")], got
    with IndexedBatchQueue.create(d, "smokeb") as q:
        with q.create_appender() as a:
            with a.start_batch() as b:
                b.append(b"e1")
                b.append(b"e2")
                bi = b.commit()
        with q.create_reader() as r:
            assert r.read(bi) == [b"e1", b"e2"]
        # mmapq.admin is in the extension; the appender above released its ID
        assert not any(f.taken for f in inspect_appender_ids(d, "smokeb"))
# the mmapq-ids command is installed next to this interpreter's scripts, and runs
ids = os.path.join(sysconfig.get_path("scripts"), "mmapq-ids")
assert os.access(ids, os.X_OK), ids
h = subprocess.run([ids, "--help"], capture_output=True, text=True)
assert h.returncode == 0 and "usage:" in h.stderr, (h.returncode, h.stderr)
with tempfile.TemporaryDirectory() as d:
    with IndexedQueue.create(d, "smokeids") as q:
        with q.create_appender_with_id(7):
            r = subprocess.run([ids, d, "smokeids"], capture_output=True, text=True)
            assert r.returncode == 0, (r.returncode, r.stderr)
            assert "1/256 IDs taken" in r.stdout, r.stdout
            assert any(l.split()[:2] == ["7", "yes"] for l in r.stdout.splitlines()), r.stdout
        r = subprocess.run([ids, d, "smokeids"], capture_output=True, text=True)
        assert r.returncode == 0 and "0/256 IDs taken" in r.stdout, (r.returncode, r.stdout, r.stderr)
print("smoke ok", mmapq.__version__)
