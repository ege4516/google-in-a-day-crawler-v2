"""
indexer/rwlock.py

Writer-preference readers-writer lock built on threading.Condition.

Multiple concurrent readers are allowed; writers get exclusive access.
New readers block while a writer is waiting (writer preference), which
prevents writer starvation on a read-heavy workload.
"""

import threading
from contextlib import contextmanager
from typing import Generator


class RWLock:
    """
    Multiple concurrent readers, exclusive writer.

    Writer blocks until all active readers finish.
    New readers block while a writer is waiting or writing (writer-preference).

    Why threading.Condition instead of two Locks:
        Condition.wait() atomically releases the underlying lock and sleeps,
        eliminating the race between "check readers == 0" and "go to sleep".
        Two separate Lock objects cannot do this atomically.
    """

    def __init__(self) -> None:
        self._cond: threading.Condition = threading.Condition(threading.Lock())
        self._readers: int = 0
        self._writer_waiting: bool = False
        self._writing: bool = False

    # ── Reader side ──────────────────────────────────────────────────────────

    def acquire_read(self) -> None:
        """Block until no writer is waiting or writing, then increment reader count."""
        with self._cond:
            # Writer preference: block if a writer is waiting or actively writing.
            while self._writer_waiting or self._writing:
                self._cond.wait()
            self._readers += 1

    def release_read(self) -> None:
        """Decrement reader count; notify waiting writers when count reaches zero."""
        with self._cond:
            self._readers -= 1
            if self._readers == 0:
                self._cond.notify_all()  # wake waiting writers

    # ── Writer side ──────────────────────────────────────────────────────────

    def acquire_write(self) -> None:
        """Signal intent to write, then block until all readers finish and no other writer holds the lock."""
        with self._cond:
            self._writer_waiting = True
            while self._readers > 0 or self._writing:
                self._cond.wait()
            self._writer_waiting = False
            self._writing = True

    def release_write(self) -> None:
        """Release write lock; wake all waiting readers and the next waiting writer."""
        with self._cond:
            self._writing = False
            self._cond.notify_all()  # wake all readers and next writer

    # ── Context managers ─────────────────────────────────────────────────────

    @contextmanager
    def read_locked(self) -> Generator[None, None, None]:
        """Context manager for read access.

        Usage::

            with rwlock.read_locked():
                value = shared_data[key]
        """
        self.acquire_read()
        try:
            yield
        finally:
            self.release_read()

    @contextmanager
    def write_locked(self) -> Generator[None, None, None]:
        """Context manager for write access.

        Usage::

            with rwlock.write_locked():
                shared_data[key] = value
        """
        self.acquire_write()
        try:
            yield
        finally:
            self.release_write()
