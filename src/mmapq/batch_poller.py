"""IndexedBatchPoller — sequential batch consumer.

Each poll() delivers one batch. The handler receives the batch index and
a list of message payload bytes. The handler iterates over the messages
directly and returns a NextMove directive.

Note: messages are fully materialized into Python bytes before the handler
runs. For batches with thousands of large payloads, this doubles memory
(mapped C memory + Python copies). The old CData-based handler could
stream messages lazily — if you need that, fall back to raw FFI calls.
"""

from __future__ import annotations

import weakref
from typing import Callable

from . import _cffi as _cffi_mod
from ._cdata import require_cdata, require_open

ffi = _cffi_mod.ffi
lib = _cffi_mod.lib
from .types import NextMove, PollResult
from ._errors import MmapqError, QueueCorruptError, check_index, check_rc, check_yes


def iter_batch_messages(ctx: "CData") -> list[bytes]:
    """Iterate over messages in a MmapqBatchReadingContext.

    Returns a list of payload bytes for each message in the batch.
    The inner batch_iterator starts before message 0 — this function
    advances through all messages and returns their payloads.

    ctx: a cffi MmapqBatchReadingContext CData pointer
    Returns: list[bytes]
    """
    messages = []
    it_ptr = ctx.iterator
    data = ffi.new("const void **")
    length = ffi.new("int32_t *")
    while True:
        rc = lib.mmapq_batch_iterator_next(it_ptr, data, length)
        if rc == 0:
            return messages
        if rc < 0:
            # A mid-batch timeout/corruption must never surface as a
            # silently truncated message list (CAND-51a).
            check_rc(rc, "iter_batch_messages")
        messages.append(bytes(ffi.buffer(data[0], length[0])))


def _destroy_batch_poller(inner):
    if inner is not None:
        lib.mmapq_indexed_batch_poller_close(inner)


@ffi.callback("MmapqNextMove(int64_t, MmapqBatchReadingContext*, void*)",
              error=NextMove.STOP)
def _c_trampoline(batch_index, ctx_ptr, user_data):
    """Called from C — dispatches to the poller's current handler."""
    poller = ffi.from_handle(user_data)
    handler = poller._current_handler
    if handler is None:
        return NextMove.STOP
    try:
        messages = iter_batch_messages(ctx_ptr)
        if len(messages) != ctx_ptr.message_count:
            # Unreachable once the loop above is checked — raise, never
            # stall silently (CAND-51a).
            raise QueueCorruptError(
                f"batch {batch_index}: iterated {len(messages)} of "
                f"{ctx_ptr.message_count} messages without an error")
        return NextMove(handler(batch_index, messages))
    except BaseException as e:
        poller._pending_exc = e
        return NextMove.STOP


class IndexedBatchPoller:
    """Sequential batch consumer.

    Thread-confined. One per consumer thread.
    """

    def __init__(self, inner):
        require_cdata(inner, "struct MmapqIndexedBatchPoller *", "IndexedBatchPoller")
        self._inner = inner
        self._runtime = None
        self._handle = ffi.new_handle(self)
        self._current_handler = None
        self._pending_exc = None
        self._finalizer = weakref.finalize(self, _destroy_batch_poller, inner)

    def poll(self, handler):
        """Poll the next batch, delivering it to the handler.

        The handler receives (batch_index, messages) where messages is
        a list[bytes] of the batch's payloads. The handler iterates
        over the messages and returns a NextMove directive.

        Returns a PollResult describing what happened.
        Raises the handler's exception if one was raised during delivery.
        """
        require_open(self._inner)
        if self._current_handler is not None:
            raise MmapqError("poll is already active")
        if not callable(handler):
            raise TypeError("handler must be callable")
        self._current_handler = handler
        self._pending_exc = None
        try:
            result = lib.mmapq_indexed_batch_poller_poll(
                require_open(self._inner),
                _c_trampoline,
                self._handle,
            )
            if self._pending_exc is not None:
                exc = self._pending_exc
                self._pending_exc = None
                raise exc
            if result == PollResult.ERROR:
                check_rc(lib.mmapq_indexed_batch_poller_last_error(require_open(self._inner)), "mmapq_indexed_batch_poller_poll")
            if result == PollResult.CORRUPT:
                raise QueueCorruptError("batch poll: committed batch payload is corrupt")
            return PollResult(result)
        finally:
            self._current_handler = None

    def move_to_index(self, index: int) -> bool:
        """Move the cursor to ``index``; return whether it moved.

        ``True`` if ``start_index() <= index <= last committed index + 1``
        (one past the end is valid: the next poll waits for that batch).
        ``False`` if ``index`` is archived (below ``start_index()``), further
        ahead than one past the end, or outside ``[0, 2**56 - 1]``. On
        ``False`` the cursor does not move. If ``index`` itself cannot be read
        but the batch before it can, the position is valid and the next poll
        raises the error.

        A queue that does not exist yet is empty, so moving to index 0
        succeeds. The position holds: if batches are written and archived before
        the first poll, that poll returns ``PollResult.ARCHIVED``.

        If the queue cannot be read, this raises the exception for the cause
        (``QueueTimeoutError``, ``QueueIOError``, ...) and the cursor stays where
        it was. Do not poll as if it had moved; repeat the call. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_batch_poller_move_to_index(inner, index)
        return check_yes(answer, lib.mmapq_indexed_batch_poller_last_error(inner), "move_to_index")

    def move_to_end(self) -> bool:
        """Move the cursor to one past the last committed batch.

        After this, ``poll()`` returns ``PollResult.END_OF_STREAM`` until a
        new batch is committed. Returns ``True``.

        If the queue cannot be read, this raises the exception for the cause
        (``QueueTimeoutError``, ``QueueIOError``, ...) and the cursor stays where
        it was. Do not poll as if it had moved; repeat the call. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_batch_poller_move_to_end(inner)
        return check_yes(answer, lib.mmapq_indexed_batch_poller_last_error(inner), "move_to_end")

    def move_to_last_existing_batch(self) -> bool:
        """Move the cursor to the last committed batch.

        Returns ``True`` if one exists, ``False`` if the queue is empty (the
        cursor does not move).

        If the queue cannot be read, this raises the exception for the cause
        (``QueueTimeoutError``, ``QueueIOError``, ...) and the cursor stays where
        it was. Do not poll as if it had moved; repeat the call. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_batch_poller_move_to_last_existing_batch(inner)
        return check_yes(answer, lib.mmapq_indexed_batch_poller_last_error(inner), "move_to_last_existing_batch")

    def move_to_start(self) -> bool:
        """Move the cursor to the earliest unarchived batch,
        ``start_index()``. Returns ``True``.

        If the queue cannot be read, this raises the exception for the cause
        (``QueueTimeoutError``, ``QueueIOError``, ...) and the cursor stays where
        it was. Do not poll as if it had moved; repeat the call. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_batch_poller_move_to_start(inner)
        return check_yes(answer, lib.mmapq_indexed_batch_poller_last_error(inner), "move_to_start")

    def current_batch_index(self) -> int:
        """The batch index the next poll will read.

        After a poll that delivered batch i and advanced, it is i + 1;
        after a successful move to i, it is i. Inside the poll handler it is
        still the delivered batch: a snapshot taken there, after applying
        it, is identified by that index + 1. Raises ``QueueClosedError`` if
        the poller is closed.
        """
        return lib.mmapq_indexed_batch_poller_current_batch_index(require_open(self._inner))

    def start_index(self) -> int:
        """The lowest readable index: batches below it are archived.

        It is 0 for a new queue and for one that does not exist yet, can be
        non-zero from creation (a ``start_index`` argument, or a preserving
        transfer), and on an archivable queue it rises as archiving passes
        batches.

        If the queue cannot be read, this raises the exception for the cause.
        Do not take that for a new queue. Raises ``QueueClosedError`` if the
        poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_batch_poller_start_index(inner)
        return check_index(answer, lib.mmapq_indexed_batch_poller_last_error(inner), "start_index")

    def exists(self, batch_index: int) -> bool:
        """Whether a committed batch exists at the index (``False`` outside
        ``[0, 2**56 - 1]``). Does not move the cursor. If the batch cannot be
        read, this raises the exception for the cause. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_batch_poller_exists(inner, batch_index)
        return check_yes(answer, lib.mmapq_indexed_batch_poller_last_error(inner), "exists")

    def close(self):
        if self._current_handler is not None:
            raise MmapqError("cannot close a poller during its handler")
        if self._inner is not None:
            self._finalizer.detach()
            lib.mmapq_indexed_batch_poller_close(self._inner)
            self._inner = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False
