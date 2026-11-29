"""0.2.1: pins for documentation claims added in the walk-through docs card.

- Every poller cursor method has a docstring (the walk-through found the
  return values and the no-move-on-failure rule documented only in C).
- copy_queue / copy_batch_queue with preserve=True keep the source's index
  space, so a reader of the copy sees the same indices (now in both
  docstrings and the README).
- The snapshot + ARCHIVED loop in chapter 6 of the guide (in the vendored C
  tree at c/doc/guide/06-archiving-and-reclamation.md) runs as written: a
  consumer that falls behind archiving gets ARCHIVED, rebases on the
  snapshot and ends with the ground-truth state.
"""
import inspect
import shutil
import struct
import tempfile
import unittest
from pathlib import Path

import mmapq
from mmapq import (IndexedArchiver, IndexedBatchQueue, IndexedBatchReader,
                   IndexedQueue, IndexedReader, copy_batch_queue, copy_queue)

GUIDE_06 = (Path(__file__).parents[1] / "c" / "doc" / "guide"
            / "06-archiving-and-reclamation.md")


def guide_06_loop():
    text = GUIDE_06.read_text()
    section = text.split("The three rules written out in Python", 1)[1]
    code = section.split("```python\n", 1)[1].split("```", 1)[0]
    ns = {}
    exec(compile(code, str(GUIDE_06), "exec"), ns)
    return ns


class TestDocsClaims(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp(suffix="_mmap_docs")

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_single_poller_cursor_methods_are_documented(self):
        for name in ("move_to_index", "move_to_end", "move_to_last",
                     "move_to_start", "current_index", "start_index", "exists"):
            with self.subTest(method=name):
                self.assertTrue(inspect.getdoc(getattr(mmapq.IndexedPoller, name)))

    def test_batch_poller_cursor_methods_are_documented(self):
        for name in ("move_to_index", "move_to_end", "move_to_last_existing_batch",
                     "move_to_start", "current_batch_index", "start_index", "exists"):
            with self.subTest(method=name):
                self.assertTrue(inspect.getdoc(getattr(mmapq.IndexedBatchPoller, name)))

    def test_copy_queue_preserve_keeps_the_index_space(self):
        q = IndexedQueue.create(self.test_dir, "src", archivable=True)
        a = q.create_appender()
        for i in range(10):
            self.assertEqual(a.append(b"m%d" % i), i)
        arch = IndexedArchiver.create(self.test_dir, "src")
        arch.archive_up_to_index(4)
        copy_queue(self.test_dir, "src", self.test_dir, "kept", preserve=True)
        copy_queue(self.test_dir, "src", self.test_dir, "renumbered", preserve=False)
        kept = IndexedReader.create(self.test_dir, "kept")
        renumbered = IndexedReader.create(self.test_dir, "renumbered")
        self.assertEqual((kept.start_index(), kept.last_index()), (4, 9))
        self.assertEqual(kept.read(4), b"m4")
        self.assertEqual((renumbered.start_index(), renumbered.last_index()), (0, 5))
        self.assertEqual(renumbered.read(0), b"m4")

    def test_copy_batch_queue_preserve_keeps_the_index_space(self):
        q = IndexedBatchQueue.create(self.test_dir, "bsrc", archivable=True)
        a = q.create_appender()
        for g in range(10):
            with a.start_batch() as w:
                w.append(b"g%d" % g)
                w.commit()
        q.create_archiver().archive_up_to_index(4)
        copy_batch_queue(self.test_dir, "bsrc", self.test_dir, "kept", preserve=True)
        copy_batch_queue(self.test_dir, "bsrc", self.test_dir, "renumbered", preserve=False)
        kept = IndexedBatchReader.create(self.test_dir, "kept")
        renumbered = IndexedBatchReader.create(self.test_dir, "renumbered")
        self.assertEqual((kept.start_index(), kept.last_index()), (4, 9))
        self.assertEqual((renumbered.start_index(), renumbered.last_index()), (0, 5))

    def test_guide_06_snapshot_loop_rebases_a_consumer_that_fell_behind(self):
        ns = guide_06_loop()
        q = IndexedQueue.create(self.test_dir, "q", archivable=True,
                                region_size=64 * 1024, max_file_size=256 * 1024)
        appender = q.create_appender()
        snapper = q.create_poller()
        consumer = q.create_poller()
        archiver = IndexedArchiver.create(self.test_dir, "q")
        snapshots = {0: 0}
        truth = {"total": 0, "written": 0}

        def save(n, state):
            snapshots[n] = state

        def load(n):
            return snapshots[n]

        def apply(state, data):
            return state + struct.unpack("<q", bytes(data[:8]))[0]

        snap = {"state": ns["position_and_load"](snapper, load)}

        def snap_handler(index, appender_id, data):
            snap["state"] = apply(snap["state"], data)
            return mmapq.NextMove.ADVANCE

        def produce(count, archive_every):
            for _ in range(count):
                v = (truth["written"] * 7919) % 1000
                truth["total"] += v
                truth["written"] += 1
                appender.append(struct.pack("<q", v) + b"x" * 56)
                while snapper.poll(snap_handler) == mmapq.PollResult.ADVANCED:
                    pass
                if truth["written"] % archive_every == 0:
                    ns["snapshot_and_archive"](snapper, snap["state"], save, archiver)

        rebases = {"n": 0}
        position_and_load = ns["position_and_load"]

        def counting(poller, load_snapshot):
            rebases["n"] += 1
            return position_and_load(poller, load_snapshot)

        ns["position_and_load"] = counting
        produce(200, 1000)            # nothing archived yet
        stage = {"done": False}

        def running():
            # After the consumer has applied 100 entries, the producer and
            # the snapshotter run far ahead and archive past it.
            if not stage["done"] and consumer.current_index() >= 100:
                stage["done"] = True
                produce(5800, 1000)
            return consumer.current_index() < truth["written"]

        state = ns["consume"](consumer, load, apply, running)
        self.assertEqual(state, truth["total"])
        self.assertEqual(snap["state"], truth["total"])
        self.assertGreaterEqual(rebases["n"], 2)   # the start, then ARCHIVED


if __name__ == "__main__":
    unittest.main()
