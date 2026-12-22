"""Runtime — async region mapper for background mapping."""

from __future__ import annotations

import weakref

from . import _cffi as _cffi_mod
from ._cdata import require_cdata
from ._errors import check_rc

ffi = _cffi_mod.ffi
lib = _cffi_mod.lib


class Runtime:
    """Async region mapper runtime.

    Pass to queue factories to enable background region mapping.
    Default (None) uses synchronous mapping on the hot path.
    """

    def __init__(self, inner):
        require_cdata(inner, "struct MmapqRuntime *", "Runtime")
        self._inner = inner
        self._finalizer = weakref.finalize(self, _destroy, inner)

    @classmethod
    def region_mapper(cls) -> Runtime:
        """Create the process-wide shared mapper runtime.

        The queue and its participants hold a reference to the runtime;
        it will not be finalized while they are alive.

        Every queue in the process that uses it shares one mapping thread.
        That thread does file I/O while mapping a region and, every few
        milliseconds while a writer is busy, while keeping the pages ahead
        of the writer writable. On a disk filesystem either can wait several
        milliseconds for a journal commit, and the other queues wait with
        it. The Python package cannot create a separate runtime. A queue
        that must not share that thread can map synchronously (no runtime
        passed to the queue), which puts the mapping cost, and any fault
        after writeback, on the calling thread.

        A wait while mapping a newly extended region can also hold up every
        other thread of the process that maps or unmaps memory, so a queue
        that maps synchronously too. Only a separate process rules that
        out.
        """
        ptr = ffi.new("MmapqRuntime **")
        rc = lib.mmapq_runtime_region_mapper(ptr)
        check_rc(rc, "mmapq_runtime_region_mapper")
        return cls(ptr[0])

    def close(self) -> None:
        """Close the runtime, stopping background mapping. Idempotent."""
        if self._inner is not None:
            self._finalizer.detach()
            _destroy(self._inner)
            self._inner = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False


def _destroy(inner):
    if inner is not None:
        lib.mmapq_runtime_destroy(inner)
