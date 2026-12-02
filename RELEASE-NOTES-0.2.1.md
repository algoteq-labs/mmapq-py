# mmapq-py 0.2.1 release notes

**The C library's notes (`doc/RELEASE-NOTES-0.2.1.md` in the mmapq
repository, installed with the C library under `share/doc/mmapq/`) are
authoritative for the error-code corrections, the fixes and the queue
format, which is unchanged: 0.2.0 and 0.2.1 open each other's queues.**
This file carries only the binding-specific entries.

## Packaging (Python)

- **Wheels.** `pip install mmapq` now gets a prebuilt wheel on Linux
  x86-64 and ARM64 (glibc 2.28 or newer, `manylinux_2_28`) for CPython
  3.10 to 3.15, and needs no C compiler. Other systems install the
  source distribution, which is still published and still needs a C
  compiler.
- The Python 3.14 and 3.15 classifiers are added.

## Exceptions (Python)

New classes. Each is also the class an existing `except` clause catches,
so existing handlers keep working:

- `QueueFileNotFoundError(MmapqError, FileNotFoundError)` for
  `MMAPQ_ENOENT`. A missing base directory raised plain `MmapqError`.
- `NotArchivableError(ValueError)`: `archive_up_to_index` on a queue
  created with `archivable=False` (the stored setting wins over a reopen
  with `archivable=True`). It raised a plain `ValueError` with a generic
  message.
- `ArchiveOpenError(ValueError)`: `archive_up_to_index` could not open
  the queue (it raised `ValueError`, for example before the queue was
  created). The subclass raised is also the class the same code raises
  elsewhere: `ArchiveOpenFailedError` (`MmapqError`),
  `ArchiveOpenOutOfMemoryError`, `ArchiveOpenCorruptError`,
  `ArchiveOpenSchemaMismatchError`, `ArchiveOpenNotFoundError` (also
  `QueueFileNotFoundError` and `FileNotFoundError`) and
  `ArchiveOpenNotReadyError`.

**Three narrowings.** These now raise `MmapqError` (with the code shown)
instead of `QueueCorruptError`: `except MmapqError` still catches them,
`except QueueCorruptError` no longer does.

- A poller or reader that reaches a payload file it cannot read
  (`MMAPQ_EIO`).
- An appender whose rejoin meets a payload file it cannot read
  (`MMAPQ_EIO`).
- During archiving, an appender meta that cannot be opened (the open's
  code, for example `MMAPQ_EIO`).

Other corrected codes keep their class: a permanent file error on the
write side raises `MmapqError` with `MMAPQ_EIO` at once instead of the
timeout code after the mapping timeout, and a header file a poller or
reader cannot read raises `MmapqError` (`MMAPQ_EIO`) instead of
returning end of stream.

## Fixed (Python)

- `start_index` on an existing queue no longer makes the next append
  land past empty slots (the C notes, "Fixed").
- The batch latency examples encode their header little-endian (`"<HI"`),
  so the Python, C and Rust benchmarks produce the same bytes.

## Documentation (Python)

- Every cursor method of both pollers has a docstring: what it returns,
  and that a failed move leaves the cursor where it was. `copy_queue` and
  `copy_batch_queue` say what `preserve=True` keeps.
- `uncommitted()`, `join_completed_open_batch()` and the README state the
  framing-only crash contract and that a rejoin never commits.

## Platforms (Python)

- The tests and the package checks run on Linux ARM64 in CI as well as
  x86-64.

## Known limitations (Python)

- `BatchWriter.append_remaining_from` needs a source batch iterator that
  the Python API does not expose yet; see its docstring.
- The C library's known limitations apply (C notes, "Known limitations").
