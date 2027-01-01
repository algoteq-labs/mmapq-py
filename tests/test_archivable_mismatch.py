"""0.2.1: archiving a queue that was created non-archivable raises
NotArchivableError, a ValueError, with a message that says so. It used to
raise a plain ValueError with C's generic EINVAL text ("invalid argument
(NULL, zero length, etc.)"), which named no cause — most surprising when the
queue had been reopened with archivable=True, which a queue created
non-archivable ignores (the stored setting wins). ``except ValueError`` is
unaffected."""
import shutil
import tempfile
import unittest

import mmapq
from mmapq import IndexedBatchQueue, IndexedQueue, NotArchivableError

NOT_ARCHIVABLE = ("archive_up_to_index: the queue is not archivable — it was created "
                  "with archivable=False, and a queue keeps that setting when it is "
                  "reopened with archivable=True (rc=-14)")


class TestArchivableMismatch(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp(suffix="_mmap_am")

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_not_archivable_error_is_exported_and_a_value_error(self):
        self.assertIn("NotArchivableError", mmapq.__all__)
        self.assertTrue(issubclass(NotArchivableError, ValueError))

    def _single(self, archivable):
        return IndexedQueue.create(self.test_dir, "q", archivable=archivable)

    def _single_with_entries(self):
        q = self._single(False)
        a = q.create_appender()
        try:
            for i in range(3):
                self.assertEqual(a.append(b"m"), i)
        finally:
            a.close()
        return q

    def test_single_archive_on_non_archivable_queue_says_so(self):
        q = self._single_with_entries()
        ar = q.create_archiver()
        try:
            with self.assertRaises(NotArchivableError) as cm:
                ar.archive_up_to_index(1)
            self.assertEqual(str(cm.exception), NOT_ARCHIVABLE)
        finally:
            ar.close()
            q.close()

    def test_single_reopened_with_archivable_true_still_says_so(self):
        self._single_with_entries().close()
        q = self._single(True)                 # the stored setting wins
        ar = q.create_archiver()
        try:
            self.assertFalse(ar.archivable())
            with self.assertRaises(NotArchivableError) as cm:
                ar.archive_up_to_index(1)
            self.assertEqual(str(cm.exception), NOT_ARCHIVABLE)
        finally:
            ar.close()
            q.close()

    def test_single_out_of_range_index_keeps_the_generic_text(self):
        q = IndexedQueue.create(self.test_dir, "q", archivable=True)
        a = q.create_appender()
        a.append(b"m")
        a.close()
        ar = q.create_archiver()
        try:
            with self.assertRaises(ValueError) as cm:
                ar.archive_up_to_index(-1)
            self.assertNotIsInstance(cm.exception, NotArchivableError)
            self.assertNotEqual(str(cm.exception), NOT_ARCHIVABLE)
            self.assertIn("(rc=-2)", str(cm.exception))
        finally:
            ar.close()
            q.close()

    def test_batch_archive_on_non_archivable_queue_says_so(self):
        q = IndexedBatchQueue.create(self.test_dir, "q", archivable=False)
        a = q.create_appender()
        try:
            for i in range(3):
                with a.start_batch() as w:
                    w.append(b"m")
                    self.assertEqual(w.commit(), i)
        finally:
            a.close()
        ar = q.create_archiver()
        try:
            with self.assertRaises(NotArchivableError) as cm:
                ar.archive_up_to_index(1)
            self.assertEqual(str(cm.exception), NOT_ARCHIVABLE)
        finally:
            ar.close()
            q.close()


if __name__ == "__main__":
    unittest.main()
