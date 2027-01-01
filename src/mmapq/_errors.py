"""Error types and return-code mapping for mmapq operations.

Message text is the single source of truth in C (src/mmapq_strerror.c).
_RC_ERRORS maps return codes to exception types only; the message string
comes from mmapq_strerror via cffi, so it can never diverge from C by
construction.
"""

from __future__ import annotations

from . import _cffi as _cffi_mod

_ffi = _cffi_mod.ffi
_lib = _cffi_mod.lib


class MmapqError(RuntimeError):
    """Base exception for all mmapq errors."""


class QueueClosedError(MmapqError):
    """The queue or participant has been closed."""


class QueueCorruptError(MmapqError):
    """On-disk corruption detected (e.g., committed zero-length message)."""


class SchemaMismatchError(MmapqError):
    """Schema version or queue type mismatch on open, or on-disk geometry
    not supported by this build/host (pre-CAND-38-rule geometry, or a
    page-size mismatch: a queue is portable only to hosts whose page size
    divides its region_size)."""


class QueueTimeoutError(MmapqError):
    """A region was not mapped in time, or a passing condition of the system
    lasted that long (MMAPQ_ETIMEDOUT, -1). Repeating the call may succeed, but
    some calls have done a part of their work by then: an append, an import, a
    copy or an archive. The error code reference says for each call what to do:
    https://github.com/algoteq-labs/mmapq/blob/main/doc/reference/error-codes.md
    Before 0.3.0, -1 raised MmapqError."""


class QueueIOError(MmapqError):
    """A queue file or directory cannot be read or written (MMAPQ_EIO, -10):
    permission denied, a read-only or full filesystem. Fix the cause before you
    repeat the call. Before 0.3.0, -10 raised MmapqError."""


class QueueNotReadyError(MmapqError):
    """The queue metadata is not yet ready (absent, incomplete, or a
    mapping timeout). Transient — retry the same handle later."""


class QueueExistsError(MmapqError):
    """The destination queue already exists and allow_append was not set."""

class AppenderIdConflictError(MmapqError):
    """The mapped appender ID is already in use by the destination queue."""


class MmapOutOfMemoryError(MmapqError):
    """Internal allocation failure (calloc, strdup, etc.). Back off, do not retry hot-loop."""


class MessageTooLongError(ValueError):
    """The message is longer than a region allows, region_size - 4 bytes
    (MMAPQ_EMSGSIZE, -13). Subclasses ValueError, the class raised for it
    before 0.3.0."""


class OvertakenError(ValueError):
    """An uncommitted message was committed too late: archiving has passed it
    (MMAPQ_EOVERTAKEN, -15). Raised once, a second commit of the same offset is
    a plain ValueError. Append the message again from your own copy; it gets a
    new index. Subclasses ValueError, the class raised for it before 0.3.0."""


class NotArchivableError(ValueError):
    """archive_up_to_index on a queue that is not archivable
    (MMAPQ_ENOTARCHIVABLE, -14; -2 before 0.3.0).

    The queue was created with archivable=False; a queue keeps that setting
    when it is reopened with archivable=True. Subclasses ValueError, the
    class MMAPQ_EINVAL raises, so ``except ValueError`` still catches it.
    Added in 0.2.1.
    """


class QueueFileNotFoundError(MmapqError, FileNotFoundError):
    """A queue file or directory does not exist (MMAPQ_ENOENT, -7).

    Subclasses both MmapqError and the builtin FileNotFoundError, so
    ``except MmapqError`` and ``except FileNotFoundError`` both catch it.
    Before 0.2.1, -7 raised the builtin FileNotFoundError, and a missing
    base directory raised MmapqError (it was reported as -1).
    """


class ArchivedError(MmapqError, LookupError):
    """A reader's read resolved to an index below the queue's start index.

    ``index`` is the index the read resolved to. An archived index stays
    unreadable unless an archiver undo lowers the start index again; an
    index that is merely not yet written reads as None instead. ARCHIVED is
    an entry status in C, not a return code, so this class has no
    _RC_ERRORS entry.
    """

    def __init__(self, index: int, message: str | None = None):
        super().__init__(message if message is not None
                         else f"index {index} is archived (below the queue's start index)")
        self.index = index


class ArchiveOpenError(ValueError):
    """archive_up_to_index could not open the queue (added in 0.2.1).

    Never raised itself: each ArchiveOpen* class below subclasses it and the
    class the same code raises everywhere else. Before 0.2.1 the C call
    returned MMAPQ_EINVAL for these cases, which raised ValueError; the
    ValueError base keeps ``except ValueError`` catching them, and the other
    base gives the cause. ``except ArchiveOpenError`` catches all of them.
    """


class ArchiveOpenFailedError(MmapqError, ArchiveOpenError):
    """The queue could not be opened for archiving. Raised as one of its two
    subclasses: ArchiveOpenTimeoutError or ArchiveOpenIOError."""


class ArchiveOpenTimeoutError(ArchiveOpenFailedError, QueueTimeoutError):
    """Opening the queue for archiving timed out (MMAPQ_ETIMEDOUT, -1).
    Retryable on the same archiver."""


class ArchiveOpenIOError(ArchiveOpenFailedError, QueueIOError):
    """A queue file cannot be read (MMAPQ_EIO, -10). Retryable on the same
    archiver once the cause is fixed."""


class ArchiveOpenOutOfMemoryError(MmapOutOfMemoryError, ArchiveOpenError):
    """An allocation failed while opening the queue for archiving
    (MMAPQ_ENOMEM, -9). Retryable on the same archiver."""


class ArchiveOpenCorruptError(QueueCorruptError, ArchiveOpenError):
    """The queue's metadata is corrupt (MMAPQ_ECORRUPT, -4)."""


class ArchiveOpenSchemaMismatchError(SchemaMismatchError, ArchiveOpenError):
    """The queue's schema or type does not match (MMAPQ_ESCHEMA, -5)."""


class ArchiveOpenNotFoundError(QueueFileNotFoundError, ArchiveOpenError):
    """The queue is not created yet: no queue directory or no meta file
    (MMAPQ_ENOENT, -7). Retryable on the same archiver."""


class ArchiveOpenNotReadyError(QueueNotReadyError, ArchiveOpenError):
    """The queue's metadata is not fully written yet (MMAPQ_ENOTREADY, -11).
    Retryable on the same archiver."""


_ARCHIVE_OPEN_ERRORS = {
    -1: ArchiveOpenTimeoutError,
    -10: ArchiveOpenIOError,
    -9: ArchiveOpenOutOfMemoryError,
    -4: ArchiveOpenCorruptError,
    -5: ArchiveOpenSchemaMismatchError,
    -7: ArchiveOpenNotFoundError,
    -11: ArchiveOpenNotReadyError,
}


_RC_ERRORS = {
    -15: OvertakenError,
    -14: NotArchivableError,
    -13: MessageTooLongError,
    -12: MmapqError,
    -11: QueueNotReadyError,
    -10: QueueIOError,
    -9: MmapOutOfMemoryError,
    -8: AppenderIdConflictError,
    -7: QueueFileNotFoundError,
    -6: QueueExistsError,
    -5: SchemaMismatchError,
    -4: QueueCorruptError,
    -3: QueueClosedError,
    -2: ValueError,
    -1: QueueTimeoutError,
}


def _c_message(rc: int) -> str:
    """Return the human-readable message for an MMAPQ_* error code from C."""
    ptr = _lib.mmapq_strerror(rc)
    if ptr == _ffi.NULL:
        return "unknown error"
    # ffi.string() returns bytes; decode to str for exception messages.
    return _ffi.string(ptr).decode("utf-8", errors="replace")


def check_rc(rc: int, label: str = "operation") -> int:
    """Check a C return code and raise the appropriate exception if negative.

    Returns ``rc`` unchanged on success (``rc >= 0``). The exception message
    is the C library's own text (mmapq_strerror.c).
    """
    if rc >= 0:
        return rc
    exc = _RC_ERRORS.get(rc, MmapqError)
    raise exc(f"{label}: {_c_message(rc)} (rc={rc})")


def check_yes(answer: int, last_error: int, label: str) -> bool:
    """The answer of a C call that returns 1 (yes), or 0 for both "no" and
    "could not find out": ``last_error``, read right after the call, tells them
    apart. Raises the exception for it."""
    if answer == 0:
        check_rc(last_error, label)
    return answer != 0


def check_index(index: int, last_error: int, label: str) -> int:
    """The answer of a C call that returns an index, or -1 with ``last_error``
    set if it failed. -1 without an error is an answer ("no message")."""
    if index < 0:
        check_rc(last_error, label)
    return index


def raise_archive_open(rc: int, label: str) -> None:
    """Raise the ArchiveOpen* class for a failed queue open (rc < 0).

    A code with no ArchiveOpen* class (none is expected) raises
    ArchiveOpenFailedError, so it is still a ValueError.
    """
    exc = _ARCHIVE_OPEN_ERRORS.get(rc, ArchiveOpenFailedError)
    raise exc(f"{label}: {_c_message(rc)} (rc={rc})")
