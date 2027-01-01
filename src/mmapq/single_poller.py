"""IndexedPoller — sequential single-message consumer.

Each poll() delivers one message. The handler receives the index, appender_id,
and message data as bytes, then returns a NextMove directive.
"""

from __future__ import annotations

import weakref

from . import _cffi as _cffi_mod
from ._cdata import require_cdata, require_open

ffi = _cffi_mod.ffi
lib = _cffi_mod.lib
from .types import NextMove, PollResult
from ._errors import MmapqError, QueueCorruptError, check_index, check_rc, check_yes


def _destroy_poller(inner):
    if inner is not None:
        lib.mmapq_indexed_poller_close(inner)


@ffi.callback("MmapqNextMove(int64_t, uint8_t, const void*, int32_t, void*)",
              error=NextMove.STOP)
def _c_trampoline(index, appender_id, data_ptr, length, user_data):
    """Called from C — dispatches to the poller's current handler."""
    poller = ffi.from_handle(user_data)
    handler = poller._current_handler
    if handler is None:
        return NextMove.STOP
    try:
        data = bytes(ffi.buffer(data_ptr, length))
        return NextMove(handler(index, appender_id, data))
    except BaseException as e:
        poller._pending_exc = e
        return NextMove.STOP


class IndexedPoller:
    """Sequential single-message consumer.

    Thread-confined. One per consumer thread.
    """

    def __init__(self, inner):
        require_cdata(inner, "struct MmapqIndexedPoller *", "IndexedPoller")
        self._inner = inner
        self._runtime = None
        self._handle = ffi.new_handle(self)
        self._current_handler = None
        self._pending_exc = None
        self._finalizer = weakref.finalize(self, _destroy_poller, inner)

    def poll(self, handler):
        """Poll for the next message, delivering it to the handler.

        The handler receives (index: int, appender_id: int, data: bytes)
        and must return a NextMove directive.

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
            result = lib.mmapq_indexed_poller_poll(
                require_open(self._inner),
                _c_trampoline,
                self._handle,
            )
            if self._pending_exc is not None:
                exc = self._pending_exc
                self._pending_exc = None
                raise exc
            if result == PollResult.ERROR:
                check_rc(lib.mmapq_indexed_poller_last_error(require_open(self._inner)), "mmapq_indexed_poller_poll")
            if result == PollResult.CORRUPT:
                raise QueueCorruptError("poll: committed payload data is corrupt")
            return PollResult(result)
        finally:
            self._current_handler = None

    def move_to_index(self, index: int) -> bool:
        """Move the cursor to ``index``; return whether it moved.

        ``True`` if ``start_index() <= index <= last committed index + 1``
        (one past the end is valid: the next poll waits for that message).
        ``False`` if ``index`` is archived (below ``start_index()``), further
        ahead than one past the end, or outside ``[0, 2**56 - 1]``. On
        ``False`` the cursor does not move. If ``index`` itself cannot be read
        but the message before it can, the position is valid and the next poll
        raises the error.

        A queue that does not exist yet is empty, so moving to index 0
        succeeds. The position holds: if messages are written and archived before
        the first poll, that poll returns ``PollResult.ARCHIVED``.

        If the queue cannot be read, this raises the exception for the cause
        (``QueueTimeoutError``, ``QueueIOError``, ...) and the cursor stays where
        it was. Do not poll as if it had moved; repeat the call. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_poller_move_to_index(inner, index)
        return check_yes(answer, lib.mmapq_indexed_poller_last_error(inner), "move_to_index")

    def move_to_end(self) -> bool:
        """Move the cursor to one past the last committed message.

        After this, ``poll()`` returns ``PollResult.END_OF_STREAM`` until a
        new message is committed. Returns ``True``.

        If the queue cannot be read, this raises the exception for the cause
        (``QueueTimeoutError``, ``QueueIOError``, ...) and the cursor stays where
        it was. Do not poll as if it had moved; repeat the call. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_poller_move_to_end(inner)
        return check_yes(answer, lib.mmapq_indexed_poller_last_error(inner), "move_to_end")

    def move_to_last(self) -> bool:
        """Move the cursor to the last committed message.

        Returns ``True`` if one exists, ``False`` if the queue is empty (the
        cursor does not move).

        If the queue cannot be read, this raises the exception for the cause
        (``QueueTimeoutError``, ``QueueIOError``, ...) and the cursor stays where
        it was. Do not poll as if it had moved; repeat the call. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_poller_move_to_last(inner)
        return check_yes(answer, lib.mmapq_indexed_poller_last_error(inner), "move_to_last")

    def move_to_start(self) -> bool:
        """Move the cursor to the earliest unarchived message,
        ``start_index()``. Returns ``True``.

        If the queue cannot be read, this raises the exception for the cause
        (``QueueTimeoutError``, ``QueueIOError``, ...) and the cursor stays where
        it was. Do not poll as if it had moved; repeat the call. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_poller_move_to_start(inner)
        return check_yes(answer, lib.mmapq_indexed_poller_last_error(inner), "move_to_start")

    def current_index(self) -> int:
        """The index the next poll will read.

        After a poll that delivered index i and advanced, it is i + 1;
        after a successful move to index i, it is i. A poller that has
        neither polled nor moved yet reports 0; its first poll positions
        it at ``start_index()``.

        Inside the poll handler it is still the delivered index: the
        cursor moves after the handler returns. A snapshot taken there,
        after applying the delivered entry, is identified by that
        index + 1.
        """
        return lib.mmapq_indexed_poller_current_index(require_open(self._inner))

    def start_index(self) -> int:
        """The lowest readable index: messages below it are archived.

        It is 0 for a new queue and for one that does not exist yet, can be
        non-zero from creation (a ``start_index`` argument, or a preserving
        transfer), and on an archivable queue it rises as archiving passes
        messages.

        If the queue cannot be read, this raises the exception for the cause.
        Do not take that for a new queue. Raises ``QueueClosedError`` if the
        poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_poller_start_index(inner)
        return check_index(answer, lib.mmapq_indexed_poller_last_error(inner), "start_index")

    def exists(self, index: int) -> bool:
        """Whether a committed message exists at the index (``False`` outside
        ``[0, 2**56 - 1]``). Does not move the cursor. If the message cannot be
        read, this raises the exception for the cause. Raises
        ``QueueClosedError`` if the poller is closed.
        """
        inner = require_open(self._inner)
        answer = lib.mmapq_indexed_poller_exists(inner, index)
        return check_yes(answer, lib.mmapq_indexed_poller_last_error(inner), "exists")

    def close(self):
        if self._current_handler is not None:
            raise MmapqError("cannot close a poller during its handler")
        if self._inner is not None:
            self._finalizer.detach()
            lib.mmapq_indexed_poller_close(self._inner)
            self._inner = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False
