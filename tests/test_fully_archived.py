"""Second release review.

RCR-03: the reader contract after a full archive. Tuples are
(start_index, last_index): (0, 0); archive up to 1 → a reused reader keeps
its cached tail (1, 0), a fresh reader sees no live entry (1, -1); one more
append → both (1, 1). Same for the batch queue.

RCR-25: ``EntryStatus.ERROR`` also covers an invalid index (above 2**56 - 1);
``entry_status`` reports ERROR and ``read`` raises ValueError."""
import shutil
import tempfile
import unittest

from mmapq import BatchEntryStatus, EntryStatus, IndexedBatchQueue, IndexedQueue

REGION = 32 * 1024
FILE = REGION * 8


def _one_batch(appender, payload):
    with appender.start_batch() as w:
        w.append(payload)
        return w.commit()


class TestFullyArchived(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp(suffix="_mmap_fullarch")

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_single_last_index_after_full_archive(self):
        q = IndexedQueue.create(self.test_dir, "q", archivable=True,
                                region_size=REGION, max_file_size=FILE)
        a = q.create_appender()
        cached = q.create_reader()
        arch = q.create_archiver()
        fresh = None
        try:
            self.assertEqual(a.append(b"x"), 0)
            self.assertEqual((cached.start_index(), cached.last_index()), (0, 0))
            arch.archive_up_to_index(1)
            fresh = q.create_reader()
            self.assertEqual((cached.start_index(), cached.last_index()), (1, 0))
            self.assertEqual((fresh.start_index(), fresh.last_index()), (1, -1))
            self.assertEqual(a.append(b"y"), 1)
            self.assertEqual((cached.start_index(), cached.last_index()), (1, 1))
            self.assertEqual((fresh.start_index(), fresh.last_index()), (1, 1))
        finally:
            for h in (fresh, cached, arch, a):
                if h is not None:
                    h.close()
            q.close()

    def test_batch_last_index_after_full_archive(self):
        q = IndexedBatchQueue.create(self.test_dir, "q", archivable=True,
                                     region_size=REGION, max_file_size=FILE)
        a = q.create_appender()
        cached = q.create_reader()
        arch = q.create_archiver()
        fresh = None
        try:
            self.assertEqual(_one_batch(a, b"x"), 0)
            self.assertEqual((cached.start_index(), cached.last_index()), (0, 0))
            arch.archive_up_to_index(1)
            fresh = q.create_reader()
            self.assertEqual((cached.start_index(), cached.last_index()), (1, 0))
            self.assertEqual((fresh.start_index(), fresh.last_index()), (1, -1))
            self.assertEqual(_one_batch(a, b"y"), 1)
            self.assertEqual((cached.start_index(), cached.last_index()), (1, 1))
            self.assertEqual((fresh.start_index(), fresh.last_index()), (1, 1))
        finally:
            for h in (fresh, cached, arch, a):
                if h is not None:
                    h.close()
            q.close()

    def test_entry_status_error_covers_invalid_index(self):
        q = IndexedQueue.create(self.test_dir, "q", region_size=REGION, max_file_size=FILE)
        a = q.create_appender()
        r = q.create_reader()
        try:
            a.append(b"x")
            self.assertEqual(r.entry_status(2 ** 56), EntryStatus.ERROR)
            with self.assertRaises(ValueError):
                r.read(2 ** 56)
        finally:
            r.close()
            a.close()
            q.close()

    def test_batch_entry_status_error_covers_invalid_index(self):
        q = IndexedBatchQueue.create(self.test_dir, "q", region_size=REGION, max_file_size=FILE)
        a = q.create_appender()
        r = q.create_reader()
        try:
            _one_batch(a, b"x")
            self.assertEqual(r.entry_status(2 ** 56), BatchEntryStatus.ERROR)
            with self.assertRaises(ValueError):
                r.read(2 ** 56)
        finally:
            r.close()
            a.close()
            q.close()


if __name__ == "__main__":
    unittest.main()
