"""A queue that cannot be read is reported, never taken for an empty or a new
one, and a position taken before the queue exists holds. Both queue types.

The full set of cases is in the C suite (test/test_position_errors.c); these
tests cover what the binding makes of C's answers, and the exception classes.
"""

import contextlib
import os
import shutil
import tempfile
import unittest

import mmapq
from mmapq import (
    ArchiveOpenFailedError,
    ArchiveOpenIOError,
    ArchiveOpenTimeoutError,
    IndexedBatchQueue,
    IndexedQueue,
    MessageTooLongError,
    MmapqError,
    NextMove,
    NotArchivableError,
    OvertakenError,
    PollResult,
    QueueIOError,
    QueueTimeoutError,
    SchemaMismatchError,
    check_rc,
)

REGION = 32 * 1024
PER_FILE = REGION // 8          # headers in one header file
COUNT = 2 * PER_FILE + 100      # three header files


class Single:
    Queue = IndexedQueue
    last = "move_to_last"
    cursor = "current_index"

    @staticmethod
    def append(appender, data):
        return appender.append(data)

    @staticmethod
    def poll(poller):
        got = []

        def handler(index, appender_id, data):
            got.append(index)
            return NextMove.ADVANCE
        return poller.poll(handler), got


class Batch:
    Queue = IndexedBatchQueue
    last = "move_to_last_existing_batch"
    cursor = "current_batch_index"

    @staticmethod
    def append(appender, data):
        with appender.start_batch() as batch:
            batch.append(data)
            return batch.commit()

    @staticmethod
    def poll(poller):
        got = []

        def handler(index, messages):
            got.append(index)
            return NextMove.ADVANCE
        return poller.poll(handler), got


class PositionErrorsTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="mmapq-py-position-")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def each_type(self):
        for kind in (Single, Batch):
            with self.subTest(kind.__name__):
                shutil.rmtree(os.path.join(self.dir, "q"), ignore_errors=True)
                yield kind

    def queue(self, kind, **options):
        q = kind.Queue.create(self.dir, "q", region_size=REGION, max_file_size=REGION, **options)
        self.addCleanup(q.close)
        return q

    def fill(self, q, kind, count, archive=0):
        with q.create_appender() as a:
            for i in range(count):
                self.assertEqual(kind.append(a, b"message"), i)
        if archive:
            arch = q.create_archiver()
            arch.archive_up_to_index(archive)
            arch.close()

    @contextlib.contextmanager
    def unreadable(self, file):
        """Puts a symlink to itself in place of the file: fails for root too."""
        path = os.path.join(self.dir, "q", file)
        os.rename(path, path + ".aside")
        os.symlink(file, path)
        try:
            yield
        finally:
            os.unlink(path)
            os.rename(path + ".aside", path)

    def assert_raises(self, cls, *calls):
        for call in calls:
            with self.assertRaises(cls) as cm:
                call()
            self.assertIs(type(cm.exception), cls)

    def test_unreadable_header_file(self):
        for kind in self.each_type():
            q = self.queue(kind)
            self.fill(q, kind, COUNT)
            p, r = q.create_poller(), q.create_reader()
            last, cursor = getattr(p, kind.last), getattr(p, kind.cursor)
            self.assertIs(p.move_to_index(17), True)
            with self.unreadable("header_1"):
                self.assert_raises(QueueIOError, p.move_to_end, last, r.last_index,
                                   lambda: p.move_to_index(PER_FILE + 1),
                                   lambda: p.exists(PER_FILE))
                self.assertEqual(cursor(), 17)
                self.assertIs(p.move_to_index(COUNT + PER_FILE), False)
                self.assertEqual(p.start_index(), 0)
                # the one before is committed: valid, and the poll reports it
                self.assertIs(p.move_to_index(PER_FILE), True)
                self.assert_raises(QueueIOError, lambda: kind.poll(p))
            self.assertIs(p.move_to_end(), True)
            self.assertEqual(cursor(), COUNT)
            self.assertEqual(kind.poll(p), (PollResult.END_OF_STREAM, []))
            self.assertEqual(r.last_index(), COUNT - 1)
            p.close()
            r.close()

    def test_unreadable_queue_is_not_a_new_one(self):
        for kind in self.each_type():
            q = self.queue(kind, archivable=True)
            self.fill(q, kind, 20, archive=5)
            p, r, arch = q.create_poller(), q.create_reader(), q.create_archiver()
            with self.unreadable("meta"):
                self.assert_raises(QueueIOError, p.start_index, p.move_to_start, p.move_to_end,
                                   lambda: p.move_to_index(0), lambda: p.exists(7),
                                   r.start_index, r.last_index, arch.archivable)
                self.assert_raises(ArchiveOpenIOError, lambda: arch.archive_up_to_index(6))
            self.assertEqual((p.start_index(), r.start_index(), r.last_index()), (5, 5, 19))
            self.assertIs(p.move_to_index(0), False)
            p.close()
            r.close()
            arch.close()

    def test_wrong_queue_type(self):
        q = self.queue(Batch)
        self.fill(q, Batch, 3)
        p = self.queue(Single).create_poller()
        self.addCleanup(p.close)
        self.assert_raises(SchemaMismatchError, p.start_index, p.move_to_end, p.move_to_last)

    def test_position_taken_before_the_queue_exists(self):
        for kind in self.each_type():
            q = self.queue(kind, archivable=True)
            p, r = q.create_poller(), q.create_reader()
            self.assertEqual((p.start_index(), r.start_index(), r.last_index()), (0, 0, -1))
            self.assertIs(p.exists(0), False)
            self.assertIs(getattr(p, kind.last)(), False)
            self.assertIs(p.move_to_index(1), False)
            self.assertIs(p.move_to_index(0), True)
            self.fill(q, kind, 20, archive=5)
            self.assertEqual(kind.poll(p), (PollResult.ARCHIVED, []))
            self.assertIs(p.move_to_start(), True)
            self.assertEqual(kind.poll(p), (PollResult.ADVANCED, [5]))
            p.close()
            r.close()

    def test_refusals_have_their_own_class(self):
        for kind in self.each_type():
            q = self.queue(kind)
            with q.create_appender() as a:
                self.assert_raises(MessageTooLongError, lambda: kind.append(a, bytes(REGION - 3)))
                self.assertEqual(kind.append(a, bytes(REGION - 4)), 0)
                self.assert_raises(ValueError, lambda: kind.append(a, b""))
            arch = q.create_archiver()
            self.assert_raises(NotArchivableError, lambda: arch.archive_up_to_index(1))
            self.assert_raises(ValueError, lambda: arch.archive_up_to_index(-1))
            arch.close()

    def test_overtaken_is_raised_once(self):
        q = self.queue(Single, archivable=True)
        with q.create_appender() as a:
            late = a.append_uncommitted(b"late")
            for i in range(5):
                self.assertEqual(a.append(b"message"), i)
            arch = q.create_archiver()
            arch.archive_up_to_index(3)
            arch.close()
            self.assert_raises(OvertakenError, lambda: a.commit(late))
            self.assert_raises(ValueError, lambda: a.commit(late))

    def test_classes(self):
        """Exported, and still caught by what caught the same error before."""
        for cls, old, rc in ((QueueTimeoutError, MmapqError, -1), (QueueIOError, MmapqError, -10),
                             (MessageTooLongError, ValueError, -13),
                             (NotArchivableError, ValueError, -14), (OvertakenError, ValueError, -15)):
            with self.subTest(cls.__name__):
                self.assertIn(cls.__name__, mmapq.__all__)
                self.assertTrue(issubclass(cls, old))
                with self.assertRaises(cls) as cm:
                    check_rc(rc)
                self.assertIs(type(cm.exception), cls)
        for cls, usual in ((ArchiveOpenTimeoutError, QueueTimeoutError), (ArchiveOpenIOError, QueueIOError)):
            self.assertIn(cls.__name__, mmapq.__all__)
            for old in (ArchiveOpenFailedError, usual, MmapqError, ValueError):
                self.assertTrue(issubclass(cls, old))


if __name__ == "__main__":
    unittest.main()
