# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Account for hospital writes across workers on the same artifact volume."""

from __future__ import annotations

import fcntl
import uuid
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import BinaryIO, Iterator


@contextmanager
def _locked(mutex: BinaryIO) -> Iterator[None]:
    fcntl.flock(mutex, fcntl.LOCK_EX)
    try:
        yield
    finally:
        fcntl.flock(mutex, fcntl.LOCK_UN)


class SharedDiskActivity:
    """Read live worker records and filesystem free space under one short lock."""

    def __init__(self, directory: Path, mutex: BinaryIO, record: BinaryIO):
        self.directory, self.mutex, self.record = directory, mutex, record

    @classmethod
    @contextmanager
    def open(cls, root: Path) -> Iterator[SharedDiskActivity]:
        """Register a lock held by this run and retire stale records before joining."""
        directory = root / ".hospital-price-activity"
        directory.mkdir(exist_ok=True)
        record_path = directory / f"{uuid.uuid4().hex}.run"
        with (directory / "records.lock").open("a+b") as mutex, ExitStack() as files:
            with _locked(mutex):
                _live_totals(directory)
                record = files.enter_context(record_path.open("x+b", buffering=0))
                fcntl.flock(record, fcntl.LOCK_EX | fcntl.LOCK_NB)
                record.write(b"0 0")
            try:
                yield cls(directory, mutex, record)
            finally:
                with _locked(mutex):
                    record_path.unlink(missing_ok=True)

    def update(self, byte_count: int, writers: int) -> None:
        """Publish the local totals before a writer starts or its files are released."""
        payload = f"{byte_count} {writers}".encode("ascii")
        try:
            with _locked(self.mutex):
                self.record.seek(0)
                if self.record.write(payload) != len(payload):
                    raise OSError("hospital disk accounting write was incomplete")
                self.record.truncate()
        except OSError:
            self.record.close()
            raise

    @contextmanager
    def snapshot(self) -> Iterator[tuple[int, int]]:
        """Hold credits stable through the capacity check and discard dead owners."""
        with _locked(self.mutex):
            yield _live_totals(self.directory)


def _live_totals(directory: Path) -> tuple[int, int]:
    credited_bytes = writers = 0
    for path in directory.glob("*.run"):
        with path.open("rb") as record:
            try:
                fcntl.flock(record, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                byte_count, active = map(int, record.read(64).split())
                credited_bytes += byte_count
                writers += active
            else:
                path.unlink()
    return credited_bytes, writers
