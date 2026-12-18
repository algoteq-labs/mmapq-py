"""Restart an ordered writer and an interrupted batch in private queues."""
from __future__ import annotations

import multiprocessing
import os
import signal
import tempfile
from pathlib import Path

from mmapq import IndexedBatchQueue, IndexedQueue
from mmapq.admin import release_dead_appender_id

LANE = 7
# A tiny authoritative input log for comparing every byte on recovery.
RECORDS = [b"0:open", b"1:trade", b"2:close"]
GROUP = [b"1:debit", b"1:credit"]


def producer(directory: str) -> None:
    """Die with two staged records and only half a group written."""
    with IndexedQueue.create(directory, "single") as q:
        with q.create_appender_with_id(LANE) as a:
            a.append(RECORDS[0])
            a.append_uncommitted(RECORDS[2])
            a.append_uncommitted(RECORDS[1])
            with IndexedBatchQueue.create(directory, "batch") as batches:
                with batches.create_appender_with_id(LANE) as b:
                    with b.start_batch() as first:
                        first.append(b"0:opening")
                        first.commit()
                    with b.start_batch() as partial:
                        partial.append(GROUP[0])
                        os.kill(os.getpid(), signal.SIGKILL)


def recover_single(directory: str) -> None:
    """Resume from a known prefix in a one-lane, non-archivable queue."""
    with IndexedQueue.create(directory, "single") as q:
        with q.create_appender_with_id(LANE) as a, q.create_reader() as r:
            if r.last_index() != 0 or r.read(0) != RECORDS[0]:
                raise RuntimeError("unexpected committed prefix")
            pending = list(a.uncommitted())
            # Physical order is 2, 1. Publish only the next expected record.
            for index, data in enumerate(RECORDS[1:], start=1):
                offset = next((off for off, raw in pending if raw == data), None)
                if offset is None:
                    raise RuntimeError("gap or invalid payload, recover from the source")
                if a.commit(offset) != index or r.read(index) != data:
                    raise RuntimeError("unexpected sequence")
            if r.last_index() != 2:
                raise RuntimeError("unexpected tail")


def recover_batch(directory: str) -> None:
    """Validate the entire next group, including its message count and order."""
    with IndexedBatchQueue.create(directory, "batch") as q:
        with q.create_appender_with_id(LANE) as a:
            interrupted = a.join_completed_open_batch()
            if interrupted is None:
                raise RuntimeError("expected the interrupted group")
            # This offset is reported only once. Record it before resuming.
            with (Path(directory) / "interrupted").open("x") as journal:
                print(interrupted, file=journal, flush=True)
                os.fsync(journal.fileno())
            with q.create_reader() as r:
                if r.last_index() != 0 or r.read(0) != [b"0:opening"]:
                    raise RuntimeError("unexpected batch prefix")
                pending = dict(a.uncommitted_batches())
                if interrupted not in pending:
                    raise RuntimeError("missing interrupted group")
                # Skipped stages can return on later walks. Check all of them.
                complete = next((off for off, msgs in pending.items() if msgs == GROUP), None)
                if complete is None:
                    with a.start_batch() as w:
                        for data in GROUP:
                            w.append(data)
                        index = w.commit()
                else:
                    index = a.commit_batch(complete)
                if index != 1 or r.read(index) != GROUP or r.last_index() != 1:
                    raise RuntimeError("expected one complete group")


def main() -> None:
    """Release only after reaping the sole writer with no automatic restart."""
    with tempfile.TemporaryDirectory() as directory:
        child = multiprocessing.get_context("spawn").Process(target=producer, args=(directory,))
        child.start()
        child.join()
        if child.exitcode != -signal.SIGKILL:
            raise RuntimeError("producer did not reach the simulated crash")
        for name in ("single", "batch"):
            if not release_dead_appender_id(directory, name, LANE):
                raise RuntimeError("expected a reserved lane")
        recover_single(directory)
        recover_batch(directory)
        print("PASS restart: ordered records and complete group")


if __name__ == "__main__":
    main()
