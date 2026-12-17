"""mmapq.admin: inspect appender IDs and release the ID of a dead writer.

The restart test runs the real case: a child process holds appender ID 7
with an uncommitted message and is killed with SIGKILL. Its ID stays taken
(AppenderIdConflictError) until release_dead_appender_id releases it; then
the same ID rejoins, finds the uncommitted message, and commits it.
"""
import datetime
import errno
import io
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from importlib import metadata

import mmapq
from mmapq import AppenderIdConflictError, IndexedQueue, NextMove, PollResult
from mmapq.admin import (
    APPENDER_ID_COUNT,
    AppenderIdReleaseError,
    inspect_appender_ids,
    main,
    release_dead_appender_id,
)

CHILD = """
import sys, time, mmapq
q = mmapq.IndexedQueue.create(sys.argv[1], "q")
a = q.create_appender_with_id(7)
a.append(b"committed")
a.append_uncommitted(b"left over")
print("READY", flush=True)
time.sleep(60)
"""


def run_child_and_kill(directory):
    child = subprocess.Popen([sys.executable, "-c", CHILD, directory],
                             stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == "READY", "child never reported READY"
    finally:
        child.kill()  # SIGKILL
        child.wait()
        child.stdout.close()
    assert child.returncode < 0, "child must die by the signal"


class TestAdmin(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp(suffix="_mmap_admin")

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_killed_writer_id_released_then_rejoined(self):
        run_child_and_kill(self.test_dir)
        q = IndexedQueue.create(self.test_dir, "q")
        try:
            with self.assertRaises(AppenderIdConflictError):
                q.create_appender_with_id(7)

            facts = inspect_appender_ids(self.test_dir, "q")
            self.assertEqual(len(facts), APPENDER_ID_COUNT)
            self.assertEqual(facts[7].id, 7)
            self.assertTrue(facts[7].taken and facts[7].has_meta)
            self.assertGreaterEqual(facts[7].payload_files, 1)
            self.assertIsNotNone(facts[7].latest_mtime)
            self.assertEqual(sum(f.taken for f in facts), 1)

            self.assertTrue(release_dead_appender_id(self.test_dir, "q", 7))
            self.assertFalse(inspect_appender_ids(self.test_dir, "q")[7].taken)
            self.assertFalse(release_dead_appender_id(self.test_dir, "q", 7))

            # The same lane rejoins; the dead run's uncommitted message is
            # found (the join commits nothing) and the application commits it.
            a = q.create_appender_with_id(7)
            left = list(a.uncommitted())
            self.assertEqual([data for _, data in left], [b"left over"])
            self.assertEqual(a.commit(left[0][0]), 1)

            seen = []
            p = q.create_poller()

            def handler(index, appender_id, data):
                seen.append(bytes(data))
                return NextMove.ADVANCE
            while p.poll(handler) == PollResult.ADVANCED:
                pass
            self.assertEqual(seen, [b"committed", b"left over"])
            p.close()
            a.close()
        finally:
            q.close()

    def test_errors_carry_the_errno(self):
        with self.assertRaises(FileNotFoundError):
            inspect_appender_ids(self.test_dir, "absent")
        with self.assertRaises(OSError) as cm:
            inspect_appender_ids(self.test_dir, "a/b")
        self.assertEqual(cm.exception.errno, errno.EINVAL)
        with self.assertRaises(AppenderIdReleaseError) as cm:
            release_dead_appender_id(self.test_dir, "absent", 3)
        self.assertFalse(cm.exception.bit_cleared)
        self.assertEqual(cm.exception.errno, errno.ENOENT)
        self.assertIsInstance(cm.exception, OSError)
        with self.assertRaises(ValueError):
            release_dead_appender_id(self.test_dir, "q", 256)
        with self.assertRaises(ValueError):
            inspect_appender_ids(self.test_dir, "nul\0name")

    def test_command_long_id(self):
        run_child_and_kill(self.test_dir)
        for text, expected in [("9" * 5000, 2), ("0" * 5000 + "255", 1),
                               ("0" * 5000 + "256", 2), ("０", 2)]:
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as err:
                self.assertEqual(main([self.test_dir, "q", "--unset", text]), expected)
            if expected == 2:
                self.assertIn("expected an appender ID", err.getvalue())

    def test_command_lists_and_releases(self):
        run_child_and_kill(self.test_dir)
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            self.assertEqual(main([self.test_dir, "q"]), 0)
        self.assertIn("1/256 IDs taken", out.getvalue())
        self.assertRegex(out.getvalue(), r"\n7 +yes +yes ")

        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            self.assertEqual(main([self.test_dir, "q", "--unset", "7"]), 0)
        self.assertEqual(out.getvalue(), "ID 7: released (was taken)\n")
        self.assertIn("does not verify ownership", err.getvalue())

        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            self.assertEqual(main([self.test_dir, "q", "--unset", "7"]), 1)
            self.assertEqual(main([self.test_dir, "q", "--unset", "256"]), 2)
            self.assertEqual(main([self.test_dir, "absent"]), 2)
            self.assertEqual(main([self.test_dir]), 2)
        self.assertEqual(out.getvalue(), "ID 7: not taken (no-op)\n")

    def test_command_runs_as_a_module_and_is_installed(self):
        r = subprocess.run([sys.executable, "-m", "mmapq.admin", self.test_dir, "absent"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 2)
        self.assertIn("inspection failed", r.stderr)
        scripts = [e for e in metadata.entry_points(group="console_scripts")
                   if e.name == "mmapq-ids"]
        self.assertEqual([e.value for e in scripts], ["mmapq.admin:main"])

    def test_not_in_the_top_level_namespace(self):
        # Kept out of `import mmapq`'s names on purpose: releasing an ID is an
        # operator action, reached as mmapq.admin.
        self.assertNotIn("release_dead_appender_id", mmapq.__all__)

    def test_mtime_outside_datetime_range(self):
        # A filesystem with wide timestamps can hold a time datetime cannot
        # (after 9999 or before year 1). The API reports None; the command
        # prints what the C tool prints (gmtime + strftime, else
        # "unrepresentable") instead of failing.
        from mmapq.admin import _format_mtime, _mtime_datetime
        self.assertEqual(_mtime_datetime(1733270400),
                         datetime.datetime(2024, 12, 4, tzinfo=datetime.timezone.utc))
        for seconds in (253402300800, 10**12, -62135596801, 2**63 - 1, -2**63):
            self.assertIsNone(_mtime_datetime(seconds))
        self.assertEqual(_format_mtime(1733270400), "2024-12-04T00:00:00Z")
        self.assertEqual(_format_mtime(253402300800), "10000-01-01T00:00:00Z")
        self.assertEqual(_format_mtime(10**12), "33658-09-27T01:46:40Z")
        self.assertEqual(_format_mtime(2**63 - 1), "unrepresentable")
        self.assertEqual(_format_mtime(-2**63), "unrepresentable")


if __name__ == "__main__":
    unittest.main()
