"""
dashboard/metrics.py

Thread-safe metrics store for the crawler dashboard.

MetricsStore is updated by asyncio tasks (coordinator, indexer) and read
by Flask threads via the /api/metrics endpoint.  A single threading.RLock
guards the entire Metrics object.

Design notes
------------
- asyncio tasks call metrics.increment() / metrics.set() — these are
  non-blocking short critical sections that acquire the RLock.
- Flask threads call metrics.snapshot() which copies the Metrics object
  under the lock then computes derived fields (back_pressure, uptime)
  outside the lock.
- Using threading.RLock (re-entrant) so the same asyncio-pool thread can
  call increment() multiple times without deadlocking.
"""

from __future__ import annotations

import copy
import dataclasses
import threading
import time
from dataclasses import dataclass, field


@dataclass
class Metrics:
    """In-memory aggregate metrics for all active crawl sessions."""

    pages_processed:  int   = 0     # total pages fetched successfully
    pages_queued:     int   = 0     # total URLs enqueued ever
    pages_errored:    int   = 0     # fetch or parse errors
    queue_depth:      int   = 0     # current taskQueue.qsize()
    overflow_size:    int   = 0     # current len(overflow)
    active_workers:   int   = 0     # workers currently fetching
    indexed_docs:     int   = 0     # unique URLs in InvertedIndex
    back_pressure:    bool  = False  # True when overflow_size > 0
    crawl_done:       bool  = False
    stop_reason:      str   = ""
    start_time:       float = 0.0   # time.time() when crawl started
    uptime_seconds:   float = 0.0   # computed on read


class MetricsStore:
    """
    Thread-safe wrapper around :class:`Metrics`.

    All mutations go through :meth:`increment` / :meth:`set`.
    Reads are done via :meth:`snapshot` which returns a plain dict.
    """

    def __init__(self) -> None:
        self._lock: threading.RLock = threading.RLock()
        self._m: Metrics = Metrics()

    # ------------------------------------------------------------------
    # Write side (called from asyncio coroutines / thread-pool threads)
    # ------------------------------------------------------------------

    def increment(self, field: str, delta: int = 1) -> None:
        """Atomically add *delta* to the numeric field *field*.

        Args:
            field: Attribute name on :class:`Metrics` (must be ``int``).
            delta: Amount to add (may be negative to decrement).
        """
        with self._lock:
            current = getattr(self._m, field, None)
            if isinstance(current, int):
                setattr(self._m, field, current + delta)
            else:
                raise AttributeError(
                    f"MetricsStore.increment: field {field!r} is not an int"
                )

    def set(self, field: str, value: object) -> None:
        """Atomically set *field* to *value*.

        Args:
            field: Attribute name on :class:`Metrics`.
            value: New value.
        """
        with self._lock:
            if not hasattr(self._m, field):
                raise AttributeError(
                    f"MetricsStore.set: unknown field {field!r}"
                )
            setattr(self._m, field, value)

    def reset(self) -> None:
        """Reset all metrics to their default values (used between crawl sessions)."""
        with self._lock:
            self._m = Metrics()

    # ------------------------------------------------------------------
    # Read side (called from Flask threads)
    # ------------------------------------------------------------------

    def snapshot(self) -> dict:
        """Return a dict snapshot of the current metrics.

        Derived fields (back_pressure, uptime_seconds) are computed *outside*
        the lock to keep the critical section short.

        Returns:
            dict with all :class:`Metrics` fields plus computed derived fields.
        """
        with self._lock:
            m: Metrics = copy.copy(self._m)
        # Compute derived fields outside the lock
        m.back_pressure  = m.overflow_size > 0
        m.uptime_seconds = (time.time() - m.start_time) if m.start_time else 0.0
        return dataclasses.asdict(m)
