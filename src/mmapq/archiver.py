"""IndexedArchiver — manage archiving of queue entries."""

from __future__ import annotations

import weakref

from . import _cffi as _cffi_mod
from ._cdata import require_cdata, require_open
from ._errors import NotArchivableError, check_rc, raise_archive_open

ffi = _cffi_mod.ffi
lib = _cffi_mod.lib


def _destroy_archiver(inner):
    if inner is not None:
        lib.mmapq_indexed_archiver_close(inner)


_NOT_ARCHIVABLE = ("archive_up_to_index: the queue is not archivable — it was created "
                   "with archivable=False, and a queue keeps that setting when it is "
                   "reopened with archivable=True (rc=-14)")


_INDEX_MAX = (1 << 56) - 1


def _archive_up_to_index(inner, checked_fn, archive_fn, index) -> None:
    """Shared body of both archivers' archive_up_to_index.

    C returns MMAPQ_EINVAL (-2) for an out-of-range index,
    MMAPQ_ENOTARCHIVABLE (-14) for a non-archivable queue, and the open's
    own code when the queue cannot be opened. archivable_checked runs the same open first:
    the meta stays cached once open, so a failure there is exactly the
    open failure and raises an ArchiveOpen* class (also a ValueError, as
    the EINVAL it replaces), while a failure of the archive call itself
    raises the usual class. An out-of-range index goes straight to C, so
    it is reported first, as before. NotArchivableError gets a text
    that says how a queue comes to be not archivable.
    """
    try:
        in_range = 0 <= index <= _INDEX_MAX
    except TypeError:
        in_range = False
    if in_range:
        out = ffi.new("int *")
        rc = checked_fn(inner, out)
        if rc < 0:
            raise_archive_open(rc, "archive_up_to_index")
    rc = archive_fn(inner, index)
    if rc == -14:
        raise NotArchivableError(_NOT_ARCHIVABLE)
    check_rc(rc, "archive_up_to_index")


class IndexedArchiver:
    """Archiver for a single-message indexed queue.

    Advances the queue's start index so that old entries become
    inaccessible and their backing files can be safely deleted.
    Thread-confined. One per consumer/archiver thread.
    """

    def __init__(self, inner):
        require_cdata(inner, "struct MmapqIndexedArchiver *", "IndexedArchiver")
        self._inner = inner
        self._finalizer = weakref.finalize(self, _destroy_archiver, inner)

    @classmethod
    def create(cls, directory: str, queue_name: str, *,
               ring_size: int = 4,
               runtime=None) -> IndexedArchiver:
        """Create an archiver for the named queue.

        directory:   path to the queue data directory
        queue_name:  logical queue name
        ring_size:   number of simultaneously mapped regions
        runtime:     optional Runtime for async region mapping (keyword-only)

        The archiver can be created at any time. Until the queue's first
        appender has written its files, archivable() raises a retryable
        error — retry on this archiver.
        """
        rt = require_open(runtime._inner) if runtime is not None else ffi.NULL
        ptr = ffi.new("MmapqIndexedArchiver **")
        rc = lib.mmapq_indexed_archiver_create(
            directory.encode(), queue_name.encode(),
            ring_size, rt, ptr,
        )
        check_rc(rc, "mmapq_indexed_archiver_create")
        return cls(ptr[0])

    def archivable(self) -> bool:
        """Return True if the queue was created with archivable=True.

        Raises while the queue's metadata is not determinable yet; the
        call is retryable on this same archiver — do not recreate it. The
        retryable exceptions are FileNotFoundError (MMAPQ_ENOENT),
        QueueNotReadyError (MMAPQ_ENOTREADY), QueueTimeoutError
        (MMAPQ_ETIMEDOUT), QueueIOError (MMAPQ_EIO, e.g. permission denied;
        fix the cause first) and
        MmapOutOfMemoryError (MMAPQ_ENOMEM). Only SchemaMismatchError
        (MMAPQ_ESCHEMA) and QueueCorruptError (MMAPQ_ECORRUPT) are terminal:
        they are raised again on every later call.
        """
        out = ffi.new("int *")
        rc = lib.mmapq_indexed_archiver_archivable_checked(
            require_open(self._inner), out)
        check_rc(rc, "archivable")
        return bool(out[0])

    def archive_up_to_index(self, index: int) -> None:
        """Archive all entries up to (but not including) the given index.

        Advances start_index so that entries below it are inaccessible.
        Raises NotArchivableError (a ValueError) if the queue is not
        archivable, ValueError if index is out of range, and an
        ArchiveOpenError subclass (also a ValueError) if the queue cannot
        be opened — e.g. ArchiveOpenNotFoundError before it is created.

        After any other error the start index may have moved already, so
        keep the snapshot for ``index`` and read the start index again. If
        it moved, repeating the call does nothing; the next archive further
        on makes the files reclaimable.
        """
        _archive_up_to_index(require_open(self._inner),
                             lib.mmapq_indexed_archiver_archivable_checked,
                             lib.mmapq_indexed_archiver_archive_up_to_index, index)

    def archivable_files(self) -> list[str]:
        """Return paths to files fully covered by the archive boundary.

        Files no live entry can need at the time of the call. The listing is
        complete: a full result is re-listed with a larger array until it
        fits. Delete them with reclaim_files() (always safe). If you delete,
        move or compress them yourself, they are safe provided no undo
        (archive_up_to_index below the current start_index) runs between
        this call and your last unlink. An undo that ran before this call
        is harmless, because the listing already reflects it
        (see doc/design/archiving-design.md).

        A lock or directory scan failure raises QueueIOError (MMAPQ_EIO).
        Correct the cause and retry on this archiver. The listing matches
        directory entry names without validating symlink targets.
        """
        # C fills at most max_paths slots and does not say whether more
        # files qualify, so a full result is re-listed with a larger array
        # until it comes back short: the returned listing is complete.
        max_paths = 1024
        while True:
            arr = ffi.new("char *[]", max_paths)
            n = lib.mmapq_indexed_archiver_archivable_files(
                require_open(self._inner), arr, max_paths)
            check_rc(n, "archivable_files")
            result = []
            for i in range(n):
                result.append(ffi.string(arr[i]).decode())
                # Each path is a malloc'd string C allocated (strdup); the
                # binding copies it and returns the memory immediately.
                lib.free(arr[i])
            if n < max_paths:
                return result
            max_paths *= 2

    def reclaim_files(self, marked) -> int:
        """Delete the files in ``marked`` that a fresh listing still reports as
        archivable; return how many this call deleted.

        Pass paths exactly as archivable_files() returned them (exact string
        match). The re-list and the deletion happen in one shared hold of the
        queue's archive.lock, so an undo cannot run in between: a mark a fresh
        listing no longer reports (live again after an undo, or already
        deleted) is skipped, never deleted. Raises TypeError if an element is
        not a str, ValueError if one contains a NUL character (nothing is
        deleted), QueueClosedError on a closed archiver; C errors through
        check_rc. A lock or directory scan failure raises MmapqError
        (MMAPQ_EIO) before deletion. An unlink error leaves earlier
        deletions in effect. Correct the cause and retry on this archiver.
        A retry re-lists and skips files already deleted.
        """
        items = list(marked)
        # Validate every element before any FFI call: the C release build
        # will not save us from a bad pointer or a truncated length.
        encoded = []
        for item in items:
            if not isinstance(item, str):
                raise TypeError(
                    f"marked paths must be str, got {type(item).__name__}")
            if "\x00" in item:
                raise ValueError("marked path contains a NUL character")
            encoded.append(ffi.new("char[]", item.encode()))
        if encoded:
            arr = ffi.new("char *[]", encoded)
        else:
            arr = ffi.NULL
        n = lib.mmapq_indexed_archiver_reclaim_files(
            require_open(self._inner), arr, len(items))
        check_rc(n, "reclaim_files")
        return n

    def start_index(self) -> int:
        """Return the current start index (first unarchived entry)."""
        return lib.mmapq_indexed_archiver_start_index(require_open(self._inner))

    def close(self) -> None:
        """Close the archiver. Idempotent."""
        self._finalizer.detach()
        _destroy_archiver(self._inner)
        self._inner = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False


def _destroy_batch_archiver(inner):
    if inner is not None:
        lib.mmapq_indexed_batch_archiver_close(inner)


class IndexedBatchArchiver:
    """Archiver for an indexed batch queue.

    Advances the queue's start index so that old batches become
    inaccessible and their backing files can be safely deleted.
    Thread-confined. One per consumer/archiver thread.
    """

    def __init__(self, inner):
        require_cdata(inner, "struct MmapqIndexedBatchArchiver *", "IndexedBatchArchiver")
        self._inner = inner
        self._finalizer = weakref.finalize(self, _destroy_batch_archiver, inner)

    def archivable(self) -> bool:
        """Return True if the queue was created with archivable=True.

        Raises while the queue's metadata is not determinable yet; the
        call is retryable on this same archiver — do not recreate it. The
        retryable exceptions are FileNotFoundError (MMAPQ_ENOENT),
        QueueNotReadyError (MMAPQ_ENOTREADY), QueueTimeoutError
        (MMAPQ_ETIMEDOUT), QueueIOError (MMAPQ_EIO, e.g. permission denied;
        fix the cause first) and
        MmapOutOfMemoryError (MMAPQ_ENOMEM). Only SchemaMismatchError
        (MMAPQ_ESCHEMA) and QueueCorruptError (MMAPQ_ECORRUPT) are terminal:
        they are raised again on every later call.
        """
        out = ffi.new("int *")
        rc = lib.mmapq_indexed_batch_archiver_archivable_checked(
            require_open(self._inner), out)
        check_rc(rc, "archivable")
        return bool(out[0])

    def archive_up_to_index(self, index: int) -> None:
        """Archive all batches up to (but not including) the given index.

        Raises NotArchivableError (a ValueError) if the queue is not
        archivable, ValueError if index is out of range, and an
        ArchiveOpenError subclass (also a ValueError) if the queue cannot
        be opened — e.g. ArchiveOpenNotFoundError before it is created.

        After any other error the start index may have moved already, so
        keep the snapshot for ``index`` and read the start index again. If
        it moved, repeating the call does nothing; the next archive further
        on makes the files reclaimable.
        """
        _archive_up_to_index(require_open(self._inner),
                             lib.mmapq_indexed_batch_archiver_archivable_checked,
                             lib.mmapq_indexed_batch_archiver_archive_up_to_index, index)

    def archivable_files(self) -> list[str]:
        """Return paths to files fully covered by the archive boundary (the complete listing).

        A lock or directory scan failure raises QueueIOError (MMAPQ_EIO).
        Correct the cause and retry on this archiver. The listing matches
        directory entry names without validating symlink targets.
        """
        # C fills at most max_paths slots and does not say whether more
        # files qualify, so a full result is re-listed with a larger array
        # until it comes back short: the returned listing is complete.
        max_paths = 1024
        while True:
            arr = ffi.new("char *[]", max_paths)
            n = lib.mmapq_indexed_batch_archiver_archivable_files(
                require_open(self._inner), arr, max_paths)
            check_rc(n, "archivable_files")
            result = []
            for i in range(n):
                result.append(ffi.string(arr[i]).decode())
                # Each path is a malloc'd string C allocated (strdup); the
                # binding copies it and returns the memory immediately.
                lib.free(arr[i])
            if n < max_paths:
                return result
            max_paths *= 2

    def reclaim_files(self, marked) -> int:
        """Delete the files in ``marked`` that a fresh listing still reports as
        archivable; return how many this call deleted.

        Pass paths exactly as archivable_files() returned them (exact string
        match). The re-list and the deletion happen in one shared hold of the
        queue's archive.lock, so an undo cannot run in between: a mark a fresh
        listing no longer reports (live again after an undo, or already
        deleted) is skipped, never deleted. Raises TypeError if an element is
        not a str, ValueError if one contains a NUL character (nothing is
        deleted), QueueClosedError on a closed archiver; C errors through
        check_rc. A lock or directory scan failure raises MmapqError
        (MMAPQ_EIO) before deletion. An unlink error leaves earlier
        deletions in effect. Correct the cause and retry on this archiver.
        A retry re-lists and skips files already deleted.
        """
        items = list(marked)
        # Validate every element before any FFI call: the C release build
        # will not save us from a bad pointer or a truncated length.
        encoded = []
        for item in items:
            if not isinstance(item, str):
                raise TypeError(
                    f"marked paths must be str, got {type(item).__name__}")
            if "\x00" in item:
                raise ValueError("marked path contains a NUL character")
            encoded.append(ffi.new("char[]", item.encode()))
        if encoded:
            arr = ffi.new("char *[]", encoded)
        else:
            arr = ffi.NULL
        n = lib.mmapq_indexed_batch_archiver_reclaim_files(
            require_open(self._inner), arr, len(items))
        check_rc(n, "reclaim_files")
        return n

    def start_index(self) -> int:
        """Return the current start index (first unarchived batch)."""
        return lib.mmapq_indexed_batch_archiver_start_index(require_open(self._inner))

    def close(self) -> None:
        """Close the archiver. Idempotent."""
        self._finalizer.detach()
        _destroy_batch_archiver(self._inner)
        self._inner = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False
