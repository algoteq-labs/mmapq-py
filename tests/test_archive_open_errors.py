"""0.2.1: archive_up_to_index reports why it cannot open the queue.

Before 0.2.1 the C call returned MMAPQ_EINVAL when the queue could not be
opened (e.g. not created yet), which raised a plain ValueError. It now
returns the open's own code; Python raises an ArchiveOpenError subclass that
is also the code's usual class and a ValueError, so ``except ValueError``
still catches it. A failure after the open (e.g. a missing appender meta)
raises the usual class only, as before.
"""
import os
import shutil
import tempfile
import unittest

import mmapq
from mmapq import (
    ArchiveOpenCorruptError,
    ArchiveOpenError,
    ArchiveOpenFailedError,
    ArchiveOpenNotFoundError,
    ArchiveOpenNotReadyError,
    ArchiveOpenOutOfMemoryError,
    ArchiveOpenSchemaMismatchError,
    IndexedBatchQueue,
    IndexedQueue,
    MmapOutOfMemoryError,
    MmapqError,
    QueueCorruptError,
    QueueFileNotFoundError,
    QueueNotReadyError,
    SchemaMismatchError,
)
from mmapq._errors import raise_archive_open

CLASSES = {
    "ArchiveOpenTimeoutError": (mmapq.ArchiveOpenTimeoutError, mmapq.QueueTimeoutError, (-1,)),
    "ArchiveOpenIOError": (mmapq.ArchiveOpenIOError, mmapq.QueueIOError, (-10,)),
    "ArchiveOpenOutOfMemoryError": (ArchiveOpenOutOfMemoryError, MmapOutOfMemoryError, (-9,)),
    "ArchiveOpenCorruptError": (ArchiveOpenCorruptError, QueueCorruptError, (-4,)),
    "ArchiveOpenSchemaMismatchError": (ArchiveOpenSchemaMismatchError, SchemaMismatchError, (-5,)),
    "ArchiveOpenNotFoundError": (ArchiveOpenNotFoundError, QueueFileNotFoundError, (-7,)),
    "ArchiveOpenNotReadyError": (ArchiveOpenNotReadyError, QueueNotReadyError, (-11,)),
}


class TestArchiveOpenClasses(unittest.TestCase):
    def test_exported(self):
        for name in ["ArchiveOpenError", "ArchiveOpenFailedError", *CLASSES]:
            self.assertIn(name, mmapq.__all__)
        self.assertTrue(issubclass(ArchiveOpenError, ValueError))

    def test_each_class_is_the_usual_class_and_a_value_error(self):
        for name, (cls, usual, codes) in CLASSES.items():
            with self.subTest(name):
                self.assertTrue(issubclass(cls, usual))
                self.assertTrue(issubclass(cls, ArchiveOpenError))
                self.assertTrue(issubclass(cls, ValueError))
                self.assertTrue(issubclass(cls, MmapqError))
                for rc in codes:
                    with self.assertRaises(cls) as cm:
                        raise_archive_open(rc, "archive_up_to_index")
                    self.assertIs(type(cm.exception), cls)
                    self.assertTrue(str(cm.exception).endswith(f"(rc={rc})"))

    def test_timeout_and_io_error_are_still_the_one_class_they_were(self):
        for cls in (mmapq.ArchiveOpenTimeoutError, mmapq.ArchiveOpenIOError):
            self.assertTrue(issubclass(cls, ArchiveOpenFailedError))

    def test_not_found_is_still_a_file_not_found_error(self):
        self.assertTrue(issubclass(ArchiveOpenNotFoundError, FileNotFoundError))


class TestArchiveOpenErrors(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp(suffix="_mmap_aoe")

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def _fill_single(self, q, n=3):
        a = q.create_appender()
        try:
            for i in range(n):
                self.assertEqual(a.append(b"m"), i)
        finally:
            a.close()

    def _fill_batch(self, q, n=3):
        a = q.create_appender()
        try:
            for i in range(n):
                with a.start_batch() as w:
                    w.append(b"m")
                    self.assertEqual(w.commit(), i)
        finally:
            a.close()

    def _check_not_created_then_retry(self, q, fill):
        ar = q.create_archiver()
        try:
            with self.assertRaises(ArchiveOpenNotFoundError) as cm:
                ar.archive_up_to_index(1)
            e = cm.exception
            self.assertIsInstance(e, ValueError)           # was ValueError (EINVAL)
            self.assertIsInstance(e, QueueFileNotFoundError)
            self.assertTrue(str(e).endswith("(rc=-7)"))
            fill(q)
            ar.archive_up_to_index(1)                      # retryable, same archiver
            self.assertEqual(ar.start_index(), 1)
        finally:
            ar.close()
            q.close()

    def test_single_not_created_raises_not_found_then_succeeds(self):
        q = IndexedQueue.create(self.test_dir, "q", archivable=True)
        self._check_not_created_then_retry(q, self._fill_single)

    def test_batch_not_created_raises_not_found_then_succeeds(self):
        q = IndexedBatchQueue.create(self.test_dir, "q", archivable=True)
        self._check_not_created_then_retry(q, self._fill_batch)

    def test_single_queue_directory_without_meta_raises_not_found(self):
        os.makedirs(os.path.join(self.test_dir, "q"))
        q = IndexedQueue.create(self.test_dir, "q", archivable=True)
        ar = q.create_archiver()
        try:
            with self.assertRaises(ArchiveOpenNotFoundError):
                ar.archive_up_to_index(1)
        finally:
            ar.close()
            q.close()

    def test_batch_archiver_on_a_single_queue_raises_schema_mismatch(self):
        q = IndexedQueue.create(self.test_dir, "q", archivable=True)
        self._fill_single(q)
        q.close()
        bq = IndexedBatchQueue.create(self.test_dir, "q", archivable=True)
        ar = bq.create_archiver()
        try:
            with self.assertRaises(ArchiveOpenSchemaMismatchError) as cm:
                ar.archive_up_to_index(1)
            self.assertIsInstance(cm.exception, ValueError)
            self.assertIsInstance(cm.exception, SchemaMismatchError)
        finally:
            ar.close()
            bq.close()

    def test_out_of_range_index_is_reported_first(self):
        q = IndexedQueue.create(self.test_dir, "q", archivable=True)
        ar = q.create_archiver()                           # queue not created
        try:
            with self.assertRaises(ValueError) as cm:
                ar.archive_up_to_index(-1)
            self.assertNotIsInstance(cm.exception, ArchiveOpenError)
            self.assertTrue(str(cm.exception).endswith("(rc=-2)"))
        finally:
            ar.close()
            q.close()

    def test_failure_after_the_open_keeps_its_usual_class(self):
        # The queue opens; a lane's appender meta is missing (ECORRUPT from
        # the archive itself, not the open): QueueCorruptError, not a
        # ValueError — the same as before 0.2.1.
        q = IndexedQueue.create(self.test_dir, "q", archivable=True)
        self._fill_single(q)
        ar = q.create_archiver()
        try:
            self.assertTrue(ar.archivable())
            os.unlink(os.path.join(self.test_dir, "q", "appender_meta_0"))
            with self.assertRaises(QueueCorruptError) as cm:
                ar.archive_up_to_index(1)
            self.assertNotIsInstance(cm.exception, ValueError)
            self.assertNotIsInstance(cm.exception, ArchiveOpenError)
        finally:
            ar.close()
            q.close()


if __name__ == "__main__":
    unittest.main()
