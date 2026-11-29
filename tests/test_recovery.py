"""Recovery-surface tests (CAND-49 §5.5): uncommitted iterators,
complete_uncommitted/commit_batch, join_completed_open_batch.

Shapes mirror the C pins in test_indexed_queue.c and
test_indexed_batch_queue.c (offsets are exact: a fresh lane starts at
payload offset 64) and the Rust suite (mmapq-rs/tests/recovery.rs).
"""

import tempfile
import types
import unittest
from unittest.mock import patch

from mmapq import IndexedBatchQueue, IndexedQueue, MmapqError, NextMove, PollResult
from mmapq import batch_appender


class TestSingleMessageRecovery(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def queue(self):
        queue = IndexedQueue.create(self.directory.name, "q")
        self.addCleanup(queue.close)
        return queue

    def test_c51e_rejoin_exact_infile_region_end_default_runtime(self):
        """CAND-51e pin (owner ruling: the RW rejoin walk). A message ends
        exactly at an in-file region end; clean close; reopen + append.
        Default arguments — no runtime (the NULL/sync path,
        single_queue.py create()). Pre-fix the rejoin walk probed the
        unwritten in-file region through the RO payload accessor (no size
        check) and the process died with SIGBUS — hence the subprocess
        (multiprocessing 'fork'), which keeps the suite alive and reports
        the signal as the exit code."""
        import multiprocessing
        import os

        directory = self.directory.name

        def child():
            try:
                q = IndexedQueue.create(directory, "q")   # default args, no runtime
                a = q.create_appender()
                # default geometry: region 4 MiB, file 1 GiB — 4 MiB is an
                # in-file region boundary. [64, 4194304): len = 4194304-68.
                big = b"E" * (4 * 1024 * 1024 - 68)
                assert a.append(big) == 0
                a.close()
                q.close()
                q = IndexedQueue.create(directory, "q")
                a = q.create_appender()
                off = a.append_uncommitted(b"recovery")
                assert off == 4 * 1024 * 1024, off      # exact position
                assert a.commit(off) == 1
                a.close()
                q.close()
            finally:
                os._exit(0)   # never return to the parent's unittest state

        # os._exit(0) above must be reached on success; wrap to force a
        # nonzero exit on assertion failure
        def child_guarded():
            try:
                child()
            except BaseException:
                import traceback, sys
                traceback.print_exc()
                sys.stdout.flush()
                os._exit(2)

        # Explicit "fork": Python 3.14 made forkserver the Linux default, which
        # cannot pickle these local functions.
        p = multiprocessing.get_context("fork").Process(target=child_guarded)
        p.start()
        p.join(60)
        if p.exitcode is None:
            p.kill()
            p.join()
            self.fail("c51e pin: child did not exit")
        self.assertEqual(p.exitcode, 0,
                         f"child exitcode {p.exitcode} (-7 = SIGBUS: the "
                         "pre-fix rejoin walk probed the unwritten region)")

        # parent: both records readable, exact bytes
        queue = self.queue()
        r = queue.create_reader()
        self.assertEqual(len(r.read(0)), 4 * 1024 * 1024 - 68)
        self.assertEqual(r.read(1), b"recovery")
        r.close()

    def test_uncommitted_finds_uncommitted(self):
        queue = self.queue()
        with queue.create_appender() as a:
            self.assertEqual(a.append(b"committed"), 0)
            off = a.append_uncommitted(b"uncommitted")
            # 64 (start of stream) + 4 (len prefix) + 9 ("committed")
            self.assertEqual(off, 77)

            self.assertEqual(list(a.uncommitted()), [(77, b"uncommitted")])

            self.assertEqual(a.commit(off), 1)
            self.assertEqual(list(a.uncommitted()), [])

    def test_uncommitted_is_a_call_time_snapshot(self):
        queue = self.queue()
        with queue.create_appender() as a:
            self.assertEqual(a.append_uncommitted(b"one"), 64)
            self.assertEqual(list(a.uncommitted()), [(64, b"one")])

            self.assertEqual(a.append_uncommitted(b"two"), 71)  # 64 + 4 + 3
            # A fresh iterator (a new snapshot) sees both.
            self.assertEqual(
                list(a.uncommitted()), [(64, b"one"), (71, b"two")])

    def test_uncommitted_rejoin_and_commit_validation(self):
        queue = self.queue()
        with queue.create_appender() as a:
            off_a = a.append_uncommitted(b"msg-a")
            self.assertEqual(off_a, 64)
            off_b = a.append_uncommitted(b"msg-bb")
            self.assertEqual(off_b, 73)  # 64 + 4 + 5
            # Committing an offset never written uncommitted is EINVAL.
            with self.assertRaises(ValueError):
                a.commit(8)
        # "Restart" — the appender closed with both messages uncommitted.

        with queue.create_appender() as a:
            self.assertEqual(
                list(a.uncommitted()), [(64, b"msg-a"), (73, b"msg-bb")])

            # Refilled by the walk: both offsets committable after rejoin.
            self.assertEqual(a.commit(off_b), 0)
            self.assertEqual(a.commit(off_a), 1)
            # Already committed: EINVAL.
            with self.assertRaises(ValueError):
                a.commit(off_a)


class TestBatchRecovery(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def queue(self):
        queue = IndexedBatchQueue.create(self.directory.name, "q")
        self.addCleanup(queue.close)
        return queue

    def test_complete_uncommitted_then_commit_batch(self):
        queue = self.queue()
        with queue.create_appender() as a:
            with a.start_batch() as w:
                self.assertEqual(w.append(b"a"), 0)
                self.assertEqual(w.append(b"bb"), 1)
                self.assertEqual(w.append(b"ccc"), 2)
                off = w.complete_uncommitted()
            self.assertEqual(off, 64)  # first batch of a fresh lane

            # Staged is not visible yet.
            with queue.create_poller() as p:
                result = p.poll(lambda bi, msgs: NextMove.ADVANCE)
                self.assertEqual(result, PollResult.END_OF_STREAM)

            self.assertEqual(a.commit_batch(off), 0)
            # Already committed: EINVAL. Never staged: EINVAL.
            with self.assertRaises(ValueError):
                a.commit_batch(off)
            with self.assertRaises(ValueError):
                a.commit_batch(8)

            with queue.create_poller() as p:
                captured = []

                def handler(bi, msgs):
                    captured.extend(msgs)
                    return NextMove.ADVANCE

                result = p.poll(handler)
                self.assertEqual(result, PollResult.ADVANCED)
                self.assertEqual(captured, [b"a", b"bb", b"ccc"])

    def test_discarded_batch_reappears_in_recovery(self):
        queue = self.queue()
        with queue.create_appender() as a:
            with a.start_batch() as w:
                w.append(b"d1")
                w.append(b"d2")
            # Exiting without commit/stage: discard-only (never publish).
            # Discard is final in-session.
            with self.assertRaises(ValueError):
                a.commit_batch(64)
        # "Restart".

        with queue.create_appender() as a:
            self.assertEqual(
                list(a.uncommitted_batches()), [(64, [b"d1", b"d2"])])

            # Refill made the discarded offset committable; recovery decides.
            self.assertEqual(a.commit_batch(64), 0)

    def test_uncommitted_batches_mid_batch_error_raises_not_truncates(self):
        """A negative from the checked batch step raises — a walked batch
        must never surface as a silently truncated message list (the
        unchecked advance() loop shape; commit-4 review).

        The C fault paths (mapping timeout / corruption mid-batch) are
        injected in the C suite via internal stub accessors that are not
        part of the public ABI, so this pins the wrapper's error
        propagation with a mocked lib — the same hook style as
        tests/test_safety.py.
        """
        queue = self.queue()
        with queue.create_appender() as a:
            ffi = batch_appender.ffi

            def fake_factory(_app, out):
                out[0] = ffi.cast("MmapqUncommittedBatchIterator *", 0)
                return 0

            def fake_batch_next(_it, offset, count, msgs):
                offset[0] = 64
                count[0] = 2
                msgs[0] = ffi.cast("MmapqBatchPayloadIterator *", 0)
                return 1

            def fake_step(_cursor, _data, _length):
                return -1  # MMAPQ_ETIMEDOUT, mid-batch

            fake = types.SimpleNamespace(
                mmapq_indexed_batch_appender_uncommitted_batches_checked=fake_factory,
                mmapq_uncommitted_batch_next=fake_batch_next,
                mmapq_batch_iterator_next=fake_step,
            )
            with patch.object(batch_appender, "lib", fake):
                with self.assertRaises(MmapqError):
                    list(a.uncommitted_batches())

    def test_rejoin_completes_open_batch(self):
        queue = self.queue()
        a = queue.create_appender()
        self.addCleanup(a.close)
        w = a.start_batch()
        for _ in range(3):
            w.append(b"A" * 200)
        # "Crash" with the batch open: abandon the writer (no __exit__) and
        # close the appender with the batch still open on disk.
        a.close()

        with queue.create_appender() as a2:
            self.assertEqual(a2.join_completed_open_batch(), 64)
            self.assertIsNone(a2.join_completed_open_batch())  # read-and-clear

            # The position moved past the completed batch: the next batch
            # publishes at index 0.
            with a2.start_batch() as w2:
                w2.append(b"y")
                self.assertEqual(w2.commit(), 0)

            # The walker yields the join-completed batch (count 3, exact).
            self.assertEqual(
                list(a2.uncommitted_batches()),
                [(64, [b"A" * 200, b"A" * 200, b"A" * 200])])


if __name__ == "__main__":
    unittest.main()


class TestBatchC51bPins(unittest.TestCase):
    """CAND-51b F-REC-3 wrapper pins (batch): overtaken commit rejection,
    out-of-order commit, archiver forward/undo, empty-batch rejection.

    ORPHANED recovery is a C-only pin (test_batch_start_recovers_orphaned_
    open_batch): the pre-store fault that creates ORPHANED is unreachable
    from the wrapper. reclaim_files has no wrapper binding (C-only for both
    queue types).
    """

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def queue(self, archivable=False):
        queue = IndexedBatchQueue.create(
            self.directory.name, "q", archivable=archivable)
        self.addCleanup(queue.close)
        return queue

    def test_commit_batch_overtaken_is_rejected(self):
        """Mirrors the C §3.5 overtaken pre-check
        (test_batch_uncommitted_dg_line_respected)."""
        queue = self.queue(archivable=True)
        with queue.create_appender() as a:
            with a.start_batch() as w:
                w.append(b"b1")
                off_b1 = w.complete_uncommitted()
            self.assertEqual(off_b1, 64)
            with a.start_batch() as w:
                w.append(b"b2")
                self.assertEqual(w.commit(), 0)

            arch = queue.create_archiver()
            arch.archive_up_to_index(1)  # boundary past B1
            arch.close()

            with self.assertRaises(ValueError):
                a.commit_batch(off_b1)

            # Never published; start_index moved past B2: a fresh poller
            # starts at 1 and sees EOS — nothing live remains.
            with queue.create_poller() as p:
                self.assertEqual(
                    p.poll(lambda bi, msgs: NextMove.ADVANCE),
                    PollResult.END_OF_STREAM)

    def test_batch_commit_out_of_order_multi_legal(self):
        """Mirrors test_batch_commit_out_of_order_multi_legal: stage A then
        B, commit B then A — membership is the gate; exact indices."""
        queue = self.queue()
        with queue.create_appender() as a:
            with a.start_batch() as w:
                w.append(b"a")
                off_a = w.complete_uncommitted()
            with a.start_batch() as w:
                w.append(b"b")
                off_b = w.complete_uncommitted()
            self.assertEqual(off_a, 64)
            self.assertEqual(off_b, 73)  # 64 + 4 (count) + 4 (len) + 1 ("a")

            self.assertEqual(a.commit_batch(off_b), 0)
            self.assertEqual(a.commit_batch(off_a), 1)

    def test_batch_archiver_forward_and_undo(self):
        queue = self.queue(archivable=True)
        with queue.create_appender() as a:
            for i, msg in enumerate([b"m0", b"m1", b"m2"]):
                with a.start_batch() as w:
                    w.append(msg)
                    self.assertEqual(w.commit(), i)

        # Poller created BEFORE the archive: cursor 0. After archiving to 2
        # the cursor is below start_index → ARCHIVED; undo restores reads.
        with queue.create_poller() as p:
            captured = []

            def handler(bi, msgs):
                captured.extend(msgs)
                return NextMove.ADVANCE

            self.assertEqual(p.poll(handler), PollResult.ADVANCED)
            self.assertEqual(captured, [b"m0"])

            arch = queue.create_archiver()
            arch.archive_up_to_index(2)
            # archivable_files binding: nothing is wholly below the boundary
            # at the default geometry (everything is in payload file 0).
            self.assertEqual(arch.archivable_files(), [])
            self.assertEqual(p.poll(handler), PollResult.ARCHIVED)
            arch.archive_up_to_index(0)  # undo
            arch.close()

            self.assertEqual(p.poll(handler), PollResult.ADVANCED)
            self.assertEqual(p.poll(handler), PollResult.ADVANCED)
            self.assertEqual(captured, [b"m0", b"m1", b"m2"])

    def test_batch_empty_commit_and_stage_rejected(self):
        """EINVAL on complete/complete_uncommitted of an empty batch; the
        context manager discards on exit and the lane stays usable."""
        queue = self.queue()
        with queue.create_appender() as a:
            with a.start_batch() as w:
                with self.assertRaises(ValueError):
                    w.commit()
            with a.start_batch() as w:
                with self.assertRaises(ValueError):
                    w.complete_uncommitted()
            with a.start_batch() as w:
                w.append(b"ok")
                self.assertEqual(w.commit(), 0)
