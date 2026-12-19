# mmapq-py 0.2.2 release notes

**Do not run an older mmapq and 0.2.2 against the same live queue.**
Stop all processes using the queue, upgrade every application that
embeds mmapq, then restart. A stopped 0.2.1 queue needs no migration.

Every earlier release has a file-growth race. Two appenders growing
the same file concurrently could shrink it, causing SIGBUS or silent
loss of committed messages. Later appends could reuse the lost indices.
Version 0.2.2 locks the file and rechecks its length before extending
it. An older writer bypasses that lock. The fix cannot recover lost
messages. Check application sequence numbers against an independent
source if available, even when queue indices show no gaps.

The C repository's `doc/RELEASE-NOTES-0.2.2.md` describes the race,
archive permissions and performance measurements in detail.

## Writer recovery in Python

The package now installs `mmapq-ids`. Use `mmapq-ids /data orders` to
inspect writer IDs for the `orders` queue under `/data`. The same command
is available through `python -m mmapq.admin`. Invalid IDs, including very
long decimal inputs, are rejected.

The new `mmapq.admin` module exposes `inspect_appender_ids` and
`release_dead_appender_id`. A clean close frees one of the queue's 256
IDs. A crash leaves the ID claimed. Inspection cannot prove a writer
has died. Confirm its exit and prevent a concurrent restart before
releasing the ID. Releasing a live writer's ID can corrupt its lane.

The release function returns `True` if it cleared the ID and `False` if
the ID was already free. If it raises `AppenderIdReleaseError`, inspect
`bit_cleared` before retrying. See `examples/restart.py` in the repository
for ordered recovery and replacement of an interrupted batch. A staged
record can have a complete length field and an incomplete payload.

## Archive and reader behaviour

- After a metadata I/O error, fix the cause and retry on the same handle.
- Forward archiving and the scans for `archivable_files()` and
  `reclaim_files()` use a fixed tail bound. A failed directory read
  raises `MmapqError` instead of returning an incomplete listing.
  Successful reclamation returns a count of deleted files.
  Listing matches queue file names without checking each target, so a
  dangling symbolic link with a queue file name is listed. A queue path
  longer than 4095 bytes also raises `MmapqError`; before, it could read
  as an empty queue.
- A fresh reader can return `-1` from `last_index()` after full archiving.
  An existing reader can retain its cached tail below `start_index()`.
  Discovery failure can also produce `-1`. The Python wrapper does
  not expose the C reader's `last_error` accessor. Even with
  `start_index()`, a return value of `-1` alone cannot distinguish
  a failed lookup from an empty live range.

## Builds and measurements

Source builds now recompile the extension even when only a header has
changed. Distribution checks cover the administration command and the
C sources needed to build it.

The 18 December 2026 round-trip measurements cover C and Rust only.
For context, the C candidate `8e5736c` measured 269.5 ns single and
279 ns batch with external asynchronous mapping (median P50 over six
runs, 64-byte messages, Intel Core i7-11800H). These figures exclude
Python interpreter and binding overhead. No Python latency was measured.
