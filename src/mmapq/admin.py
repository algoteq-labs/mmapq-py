"""Appender-ID administration: inspect a queue's appender IDs and release the
ID of a writer that is dead.

A writer killed with SIGKILL never releases its appender ID: the lane's bit
stays set in the queue's ``appender_id_pool`` file, and creating an appender
with that ID raises ``AppenderIdConflictError`` until the ID is released.
``release_dead_appender_id`` does that release. It is the C module of the
``mmapq-ids`` operator tool (guide chapter 5, "The --unset restart
procedure"), compiled into this package; it links no queue code and never
opens queue metadata, so it works when a damaged meta file would stop the
queue from opening. The same tool is installed as the ``mmapq-ids`` command
(also ``python -m mmapq.admin``), with the C tool's arguments, output and
exit codes.

**It does not check ownership or liveness.** Call it only when the process
that held the ID is known to be dead (reaped, or a supervisor knows it
exited) and nothing can restart that writer while you do it. Releasing the
ID of a live process — one that is merely stopped or slow counts as live —
lets two writers into one lane and corrupts the queue.

After the release, restart the writer with
``queue.create_appender_with_id(id)`` on the same ID; the join finds the end
of its lane and commits nothing.

Example::

    from mmapq.admin import release_dead_appender_id

    # The writer that held ID 7 was SIGKILLed and has been reaped.
    if release_dead_appender_id("/data", "orders", 7):
        print("ID 7 released")
    else:
        print("ID 7 was not taken")
"""
import datetime
import os
import sys
import time
from dataclasses import dataclass
from typing import List, Optional

from . import _cffi as _cffi_mod

ffi = _cffi_mod.ffi
lib = _cffi_mod.lib

__all__ = [
    "APPENDER_ID_COUNT",
    "AppenderIdFacts",
    "AppenderIdReleaseError",
    "inspect_appender_ids",
    "release_dead_appender_id",
    "main",
]

APPENDER_ID_COUNT = 256
"""Number of appender IDs a queue has (0-255)."""


@dataclass(frozen=True)
class AppenderIdFacts:
    """What ``inspect_appender_ids`` saw for one appender ID.

    These are observations of files, not a coherent snapshot and not proof of
    ownership: an old modification time does not mean the writer is dead
    (writes through a mapping need not update it).
    """

    id: int
    """The appender ID (0-255)."""
    taken: bool
    """The ID's bit is set: some appender holds it, or held it and died."""
    has_meta: bool
    """The lane's ``appender_meta_<id>`` file exists."""
    payload_files: int
    """Number of the lane's payload files."""
    payload_bytes: int
    """Total size in bytes of the lane's payload files."""
    latest_mtime: Optional[datetime.datetime]
    """Latest modification time of the lane's files (UTC), or None — also None
    when the time is outside what ``datetime`` can hold (before year 1 or
    after 9999, possible only on a filesystem with wide timestamps)."""


class AppenderIdReleaseError(OSError):
    """``release_dead_appender_id`` failed.

    ``bit_cleared`` tells whether the ID was released before the failure: the
    bit is cleared first and written back after, so a writeback failure can
    follow a successful release. Do not retry blindly when it is True —
    another appender may already have taken the ID.
    """

    def __init__(self, errno_value: int, bit_cleared: bool):
        message = os.strerror(errno_value)
        if bit_cleared:
            message = ("appender ID released, but writeback or cleanup failed: "
                       + message)
        else:
            message = "appender ID not released: " + message
        super().__init__(errno_value, message)
        self.bit_cleared = bit_cleared


def _c_text(value, what: str) -> bytes:
    data = os.fsencode(value)
    if b"\0" in data:
        raise ValueError(f"{what} contains a NUL byte")
    return data


def _mtime_datetime(seconds: int) -> Optional[datetime.datetime]:
    """UTC datetime for a file time, or None if datetime cannot hold it."""
    try:
        return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc)
    except (OverflowError, ValueError, OSError):
        return None


def _format_mtime(seconds: int) -> str:
    """The C tool's rendering of a file time: gmtime + strftime, and
    "unrepresentable" where gmtime cannot convert it."""
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(seconds))
    except (OverflowError, ValueError, OSError):
        return "unrepresentable"


def _inspect_raw(directory, queue: str):
    facts = ffi.new("MmapqAppenderIdFacts[]", APPENDER_ID_COUNT)
    error = lib.mmapq_appender_id_admin_inspect(
        _c_text(directory, "directory"), _c_text(queue, "queue name"), facts)
    if error != 0:
        raise OSError(error, os.strerror(error))
    # Plain values, copied out while `facts` is alive:
    # (id, taken, has_meta, payload_files, payload_bytes, mtime seconds or None)
    return [(i, bool(f.taken), bool(f.has_meta), int(f.payload_files), int(f.payload_bytes),
             int(f.latest_mtime) if f.has_mtime else None)
            for i, f in ((i, facts[i]) for i in range(APPENDER_ID_COUNT))]


def inspect_appender_ids(directory, queue: str) -> List[AppenderIdFacts]:
    """List what is on disk for every appender ID of a queue.

    ``directory`` is the queue's base directory and ``queue`` its name (one
    path component). Works for single-message and batch queues and never
    changes a file. Returns the 256 IDs in order.

    Raises OSError carrying the errno, e.g. FileNotFoundError when the queue
    or its pool file does not exist, or EINVAL for an invalid queue name or a
    malformed pool file.
    """
    return [AppenderIdFacts(
                id=i, taken=taken, has_meta=has_meta,
                payload_files=files, payload_bytes=size,
                latest_mtime=None if seconds is None else _mtime_datetime(seconds))
            for i, taken, has_meta, files, size, seconds in _inspect_raw(directory, queue)]


def release_dead_appender_id(directory, queue: str, appender_id: int) -> bool:
    """Release the appender ID of a writer that is **dead**.

    Clears the ID's bit in the queue's ``appender_id_pool`` (a compare-and-swap
    that keeps every other bit) and writes it back synchronously. Returns True
    when the ID was taken and is now free, False when it was already free
    (nothing is written then).

    This does not verify that the holder is dead — see the module
    documentation. The caller must know the process exited and must stop it
    from being restarted until this returns.

    Raises ValueError for an ID outside 0-255, and AppenderIdReleaseError (an
    OSError) on failure; check its ``bit_cleared`` before doing anything else.
    """
    if not isinstance(appender_id, int) or not 0 <= appender_id < APPENDER_ID_COUNT:
        raise ValueError("appender_id must be an int from 0 to 255")
    released = ffi.new("int *", 0)
    error = lib.mmapq_appender_id_admin_release(
        _c_text(directory, "directory"), _c_text(queue, "queue name"),
        appender_id, released)
    if error != 0:
        raise AppenderIdReleaseError(error, bool(released[0]))
    return bool(released[0])


# ── the mmapq-ids command: the C tool's arguments, output and exit codes ──

_RESPONSIBILITY = (
    "This tool does not verify ownership or process liveness. The operator must\n"
    "ensure the ID is unused and prevent acquisition/restart during release.\n"
    "Prefer stopped producers with automatic restarts disabled. Clearing an\n"
    "active ID can allow two writers into one lane and corrupt the queue.\n")


def _usage(program: str) -> None:
    sys.stderr.write(
        f"usage: {program} <directory> <queue-name>\n"
        f"       {program} <directory> <queue-name> --unset <id>\n"
        f"\n{_RESPONSIBILITY}\n"
        "exit codes: 0 = inspected/released, 1 = already free, 2 = error\n")


def _list(directory: str, queue: str) -> int:
    try:
        facts = _inspect_raw(directory, queue)
    except OSError as e:
        sys.stderr.write(f"inspection failed: {os.strerror(e.errno)} (errno={e.errno})\n")
        return 2
    out = [f"pool: {directory}/{queue}/appender_id_pool", "",
           f"{'ID':<4} {'taken':<6} {'meta':<6} {'payloads':<9} {'bytes':<14} latest-mtime (UTC)"]
    taken = shown = 0
    for i, is_taken, has_meta, files, size, seconds in facts:
        taken += is_taken
        if not is_taken and not has_meta and not files:
            continue
        shown += 1
        when = "-" if seconds is None else _format_mtime(seconds)
        out.append(f"{i:<4} {'yes' if is_taken else 'no':<6} {'yes' if has_meta else 'no':<6} "
                   f"{files:<9} {size:<14} {when}")
    if not shown:
        out.append("(no IDs taken, no appender files on disk)")
    out += ["", f"{taken}/{APPENDER_ID_COUNT} IDs taken",
            "Observations are not a coherent snapshot. File mtimes do not reliably\n"
            "indicate mmap write activity. Old mtimes are not evidence of dead writers."]
    try:
        sys.stdout.write("\n".join(out) + "\n")
        sys.stdout.flush()
    except OSError:
        sys.stderr.write("error: inspection output failed\n")
        return 2
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    """Run the ``mmapq-ids`` command; returns its exit code.

    ``mmapq-ids <directory> <queue>`` lists the appender IDs;
    ``mmapq-ids <directory> <queue> --unset <id>`` releases one (only for a
    dead writer — see the module documentation). Exit codes: 0 inspected or
    released, 1 already free, 2 error.
    """
    args = sys.argv if argv is None else [sys.argv[0] if sys.argv else "mmapq-ids", *argv]
    program = args[0] or "mmapq-ids"
    if len(args) == 2 and args[1] == "--help":
        _usage(program)
        return 0
    if len(args) == 3:
        return _list(args[1], args[2])
    if len(args) != 5 or args[3] != "--unset":
        _usage(program)
        return 2
    text = args[4]
    digits = text.lstrip("0") or "0"
    if (not text or not text.isascii() or not text.isdigit()
            or len(digits) > 3 or int(digits) >= APPENDER_ID_COUNT):
        sys.stderr.write("error: expected an appender ID from 0 to 255\n")
        return 2
    appender_id = int(digits)
    # The warning marks an actual release: a no-op --unset on a free ID stays
    # quiet so the warning keeps its meaning.
    try:
        if inspect_appender_ids(args[1], args[2])[appender_id].taken:
            sys.stderr.write(_RESPONSIBILITY)
    except OSError:
        pass
    try:
        released = release_dead_appender_id(args[1], args[2], appender_id)
    except AppenderIdReleaseError as e:
        sys.stderr.write(f"release failed: {os.strerror(e.errno)} (errno={e.errno})\n")
        if e.bit_cleared:
            sys.stderr.write("The bit WAS cleared; writeback or cleanup failed. Do not blindly retry.\n")
        return 2
    except ValueError as e:
        sys.stderr.write(f"error: {e}\n")
        return 2
    try:
        sys.stdout.write(f"ID {appender_id}: "
                         f"{'released (was taken)' if released else 'not taken (no-op)'}\n")
        sys.stdout.flush()
    except OSError:
        sys.stderr.write("error: output failed; the release operation has already completed\n")
        return 2
    return 0 if released else 1


if __name__ == "__main__":
    sys.exit(main())
