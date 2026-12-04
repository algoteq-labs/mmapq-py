"""0.2.1 PERMANENT-NOT-TRANSIENT: a permanent failure is never MMAPQ_ETIMEDOUT."""
import os
import shutil
import tempfile
import unittest

import mmapq
from mmapq import IndexedBatchQueue, IndexedQueue, MmapqError, QueueFileNotFoundError


class TestPermanentErrors(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp(suffix="_mmap_pe")

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_class_catchable_both_ways(self):
        self.assertIn("QueueFileNotFoundError", mmapq.__all__)
        self.assertTrue(issubclass(QueueFileNotFoundError, MmapqError))
        self.assertTrue(issubclass(QueueFileNotFoundError, FileNotFoundError))

    def test_missing_base_dir_is_enoent(self):
        base = os.path.join(self.test_dir, "absent")
        for cls in (IndexedQueue, IndexedBatchQueue):
            q = cls.create(base, "q")
            try:
                with self.assertRaises(QueueFileNotFoundError):
                    q.create_appender()
            finally:
                q.close()
            self.assertFalse(os.path.exists(base))

    def test_path_through_a_file_is_eio(self):
        base = os.path.join(self.test_dir, "file")
        with open(base, "wb"):
            pass
        q = IndexedQueue.create(base, "q")
        try:
            with self.assertRaises(MmapqError) as cm:
                q.create_appender()
            self.assertNotIsInstance(cm.exception, FileNotFoundError)
            self.assertIn("I/O error", str(cm.exception))
        finally:
            q.close()

    def _break_meta(self):
        meta = os.path.join(self.test_dir, "q", "meta")
        saved = meta + ".saved"
        os.rename(meta, saved)
        os.symlink("meta", meta)   # opening it fails with ELOOP -> MMAPQ_EIO

        def restore():
            os.unlink(meta)
            os.rename(saved, meta)
        return restore

    def test_archivable_eio_is_retryable(self):
        """0.2.2: an EIO while the meta cannot be opened is not final — once
        the cause is fixed the same archiver answers (before: EIO for good)."""
        for cls in (IndexedQueue, IndexedBatchQueue):
            shutil.rmtree(os.path.join(self.test_dir, "q"), ignore_errors=True)
            q = cls.create(self.test_dir, "q", archivable=True)
            try:
                a = q.create_appender()
                arch = q.create_archiver()
                restore = self._break_meta()
                for _ in range(2):
                    with self.assertRaises(MmapqError) as cm:
                        arch.archivable()
                    self.assertIn("I/O error", str(cm.exception))
                restore()
                self.assertTrue(arch.archivable())   # same archiver
                arch.close()
                a.close()
            finally:
                q.close()


if __name__ == "__main__":
    unittest.main()
