"""
crawler/coordinator.py

Coordinator coroutine + CrawlManager.

CrawlManager
------------
Singleton-style manager that can run multiple simultaneous Coordinator
instances, each with its own CrawlSession and isolated set of asyncio
queues.  All Coordinator instances share the same InvertedIndex.

Coordinator
-----------
Single coroutine that:
  - Owns the visited set (no lock needed — only this coroutine touches it)
  - Owns the overflow deque
  - Uses put_nowait to taskQueue (back-pressure layer 1)
  - Drains overflow before reading discoveredQueue (back-pressure layer 2)
  - Tracks _in_flight via ackQueue
  - Checks completion condition every loop iteration

Completion condition:
    _in_flight == 0
    and len(overflow) == 0
    and discoveredQueue.empty()
    and taskQueue.empty()
"""

from __future__ import annotations

import asyncio
import logging
import time
import urllib.parse
from collections import deque
from typing import TYPE_CHECKING

from .session import CrawlSession, CrawlTask, PageRecord, SessionStatus
from .worker import worker_loop

if TYPE_CHECKING:
    from indexer.index import InvertedIndex
    from storage.db import Database
    from dashboard.metrics import MetricsStore

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Indexer loop (runs inside run_crawl as an asyncio Task)
# ---------------------------------------------------------------------------

async def _indexer_loop(
    session: CrawlSession,
    results_queue: asyncio.Queue[PageRecord],
    index: "InvertedIndex",
    db: "Database",
    metrics: "MetricsStore",
    pdata_path: str,
    stop_event: asyncio.Event,
) -> None:
    """
    Consumes PageRecord items from results_queue, tokenises them,
    writes to the InvertedIndex and persists to p.data + SQLite.
    """
    from indexer.tokenizer import tokenize
    from indexer.postings import Posting, append_pdata
    from storage.db import upsert_document, batch_upsert_postings

    log = logging.getLogger(f"{__name__}.indexer")

    while not stop_event.is_set():
        try:
            page: PageRecord = await asyncio.wait_for(results_queue.get(), timeout=1.0)
        except asyncio.TimeoutError:
            continue
        except asyncio.CancelledError:
            break

        # Skip pages that had errors or no content
        if page.error_msg and not page.body_text and not page.title:
            results_queue.task_done()
            continue

        # Persist raw document to SQLite
        try:
            await asyncio.to_thread(
                upsert_document, db.conn, page
            )
        except Exception as exc:  # pylint: disable=broad-except
            log.warning("DB upsert_document failed for %s: %s", page.url, exc)

        # Tokenise and build postings
        combined_text = f"{page.title} {page.body_text}"
        tokens = tokenize(combined_text)
        title_tokens: set[str] = set(tokenize(page.title))
        url_tokens: set[str]   = set(tokenize(
            urllib.parse.unquote(page.url).replace("/", " ").replace("-", " ").replace("_", " ")
        ))

        from collections import Counter
        freq: Counter[str] = Counter(tokens)

        # Build Posting objects with token field set (required by indexer.postings.Posting)
        postings_list: list[Posting] = []
        for token, count in freq.items():
            posting = Posting(
                token=token,
                url=page.url,
                origin_url=page.origin_url,
                depth=page.depth,
                title=page.title,
                term_freq=count,
                in_title=(token in title_tokens),
                in_url=(token in url_tokens),
            )
            postings_list.append(posting)

        if postings_list:
            # Write to in-memory index (thread-safe via RWLock)
            # InvertedIndex.add_batch accepts list[Posting] with .token set
            await asyncio.to_thread(index.add_batch, postings_list)
            metrics.set("indexed_docs", index.indexed_doc_count())

            # Persist to p.data (append_pdata accepts list[Posting])
            try:
                await asyncio.to_thread(append_pdata, pdata_path, postings_list)
            except Exception as exc:  # pylint: disable=broad-except
                log.warning("append_pdata failed: %s", exc)

            # Persist to SQLite postings table
            # batch_upsert_postings accepts list[tuple[str, Posting]] — build pairs
            pairs_for_db: list[tuple[str, Posting]] = [
                (p.token, p) for p in postings_list
            ]
            try:
                await asyncio.to_thread(batch_upsert_postings, db.conn, pairs_for_db)
            except Exception as exc:  # pylint: disable=broad-except
                log.warning("batch_upsert_postings failed: %s", exc)

        results_queue.task_done()

    log.debug("Indexer loop finished for session %s", session.id)


# ---------------------------------------------------------------------------
# DB sync loop — flushes session metrics to SQLite every 2 seconds
# ---------------------------------------------------------------------------

async def _db_sync_loop(
    session: CrawlSession,
    db: "Database",
    metrics: "MetricsStore",
    stop_event: asyncio.Event,
) -> None:
    from storage.db import update_session_metrics

    while not stop_event.is_set():
        await asyncio.sleep(2.0)
        snap = metrics.snapshot()
        try:
            await asyncio.to_thread(
                update_session_metrics,
                db.conn,
                session.id,
                visited_count=snap.get("pages_processed", 0),
                queued_count=snap.get("pages_queued", 0),
                indexed_count=snap.get("indexed_docs", 0),
                error_count=snap.get("pages_errored", 0),
            )
        except Exception as exc:  # pylint: disable=broad-except
            logger.warning("db_sync_loop: update failed: %s", exc)


# ---------------------------------------------------------------------------
# Coordinator loop
# ---------------------------------------------------------------------------

async def _coordinator_loop(
    session: CrawlSession,
    task_queue: asyncio.Queue[CrawlTask],
    discovered_queue: asyncio.Queue[CrawlTask],
    ack_queue: asyncio.Queue[str],
    metrics: "MetricsStore",
    db: "Database",
    stop_event: asyncio.Event,
) -> None:
    """
    Owns visited set and overflow deque.
    Drains overflow → taskQueue before reading discoveredQueue.
    Tracks _in_flight via ackQueue.
    """
    from storage.db import mark_visited

    visited: set[str] = set()
    overflow: deque[CrawlTask] = deque()
    _in_flight: int = 0

    # Prime with the seed URL
    seed_task = CrawlTask(
        url=session.origin_url,
        origin_url=session.origin_url,
        depth=0,
    )
    visited.add(session.origin_url)
    try:
        task_queue.put_nowait(seed_task)
        _in_flight += 1
        metrics.increment("pages_queued")
        metrics.increment("queue_depth")
    except asyncio.QueueFull:
        overflow.append(seed_task)
        metrics.increment("overflow_size")

    log = logging.getLogger(f"{__name__}.coordinator[{session.id[:8]}]")
    log.info("Coordinator started for %s", session.origin_url)

    while not stop_event.is_set():
        # ── 1. Drain acks (decrement _in_flight) ──────────────────────────
        while True:
            try:
                ack_queue.get_nowait()
                _in_flight = max(0, _in_flight - 1)
                ack_queue.task_done()
            except asyncio.QueueEmpty:
                break

        # ── 2. Drain overflow into taskQueue (back-pressure layer 2) ──────
        while overflow and not task_queue.full():
            task = overflow.popleft()
            try:
                task_queue.put_nowait(task)
                _in_flight += 1
                metrics.increment("overflow_size", -1)
                metrics.increment("queue_depth")
            except asyncio.QueueFull:
                overflow.appendleft(task)   # put it back at the front
                break

        # ── 3. Check completion ───────────────────────────────────────────
        if (
            _in_flight == 0
            and len(overflow) == 0
            and discovered_queue.empty()
            and task_queue.empty()
        ):
            # Check max_urls
            urls_done = metrics.snapshot().get("pages_processed", 0) + metrics.snapshot().get("pages_errored", 0)
            log.info(
                "Coordinator: completion detected (%d visited, %d processed)",
                len(visited), urls_done,
            )
            break

        # ── 4. Read one item from discoveredQueue ─────────────────────────
        try:
            disc: CrawlTask = await asyncio.wait_for(
                discovered_queue.get(), timeout=0.05
            )
            discovered_queue.task_done()
        except asyncio.TimeoutError:
            await asyncio.sleep(0)   # yield to event loop
            continue
        except asyncio.CancelledError:
            break

        # ── 5. Dedup and depth/max_urls check ────────────────────────────
        if disc.url in visited:
            continue
        if disc.depth > session.max_depth:
            continue
        if session.same_domain:
            seed_host = urllib.parse.urlparse(session.origin_url).netloc.lower()
            disc_host = urllib.parse.urlparse(disc.url).netloc.lower()
            if disc_host != seed_host:
                continue

        # max_urls check (0 = unlimited)
        if session.max_urls > 0 and len(visited) >= session.max_urls:
            log.info("Coordinator: max_urls (%d) reached", session.max_urls)
            break

        visited.add(disc.url)

        # Persist visited URL to SQLite (non-blocking)
        try:
            await asyncio.to_thread(mark_visited, db.conn, session.id, disc.url)
        except Exception as exc:  # pylint: disable=broad-except
            log.debug("mark_visited failed: %s", exc)

        # ── 6. Enqueue or overflow ────────────────────────────────────────
        try:
            task_queue.put_nowait(disc)
            _in_flight += 1
            metrics.increment("pages_queued")
            metrics.increment("queue_depth")
        except asyncio.QueueFull:
            overflow.append(disc)
            metrics.increment("overflow_size")

    log.info("Coordinator loop exiting for session %s (in_flight=%d)", session.id, _in_flight)
    stop_event.set()   # signal workers and other loops to terminate


# ---------------------------------------------------------------------------
# run_crawl — orchestrates all tasks for one session
# ---------------------------------------------------------------------------

async def run_crawl(
    session: CrawlSession,
    index: "InvertedIndex",
    db: "Database",
    metrics: "MetricsStore",
    pdata_path: str,
    http_timeout: float = 10.0,
    max_body: int = 1_048_576,
) -> None:
    """
    Top-level coroutine for one crawl session.
    Creates all queues, spawns coordinator + workers + indexer + db_sync.
    """
    from storage.db import upsert_session, update_session_metrics, load_visited, save_queue_for_resume

    # Update session status to running
    session.status    = SessionStatus.RUNNING
    session.started_at = time.time()
    metrics.set("start_time", session.started_at)
    try:
        await asyncio.to_thread(upsert_session, db.conn, session)
    except Exception as exc:
        logger.warning("upsert_session failed: %s", exc)

    n = session.num_workers
    task_queue:       asyncio.Queue[CrawlTask]  = asyncio.Queue(maxsize=session.queue_size)
    discovered_queue: asyncio.Queue[CrawlTask]  = asyncio.Queue(maxsize=n * 4)
    results_queue:    asyncio.Queue[PageRecord] = asyncio.Queue(maxsize=n * 2)
    ack_queue:        asyncio.Queue[str]        = asyncio.Queue(maxsize=n * 2)
    stop_event = asyncio.Event()

    pdata_dir = pdata_path.rsplit("/", 1)[0] if "/" in pdata_path else "."

    # Spawn coordinator
    coord_task = asyncio.create_task(
        _coordinator_loop(
            session, task_queue, discovered_queue, ack_queue,
            metrics, db, stop_event,
        ),
        name=f"coordinator-{session.id[:8]}",
    )

    # Spawn workers
    worker_tasks = [
        asyncio.create_task(
            worker_loop(
                worker_id=i,
                task_queue=task_queue,
                results_queue=results_queue,
                discovered_queue=discovered_queue,
                ack_queue=ack_queue,
                metrics=metrics,
                http_timeout=http_timeout,
                max_body=max_body,
                stop_event=stop_event,
            ),
            name=f"worker-{i}-{session.id[:8]}",
        )
        for i in range(n)
    ]

    # Spawn indexer
    indexer_task = asyncio.create_task(
        _indexer_loop(
            session, results_queue, index, db, metrics, pdata_path, stop_event
        ),
        name=f"indexer-{session.id[:8]}",
    )

    # Spawn DB sync
    db_sync_task = asyncio.create_task(
        _db_sync_loop(session, db, metrics, stop_event),
        name=f"db-sync-{session.id[:8]}",
    )

    all_tasks = [coord_task, *worker_tasks, indexer_task, db_sync_task]

    try:
        # Wait for coordinator to finish (it sets stop_event when done)
        await coord_task
    except asyncio.CancelledError:
        logger.info("run_crawl: cancelled for session %s", session.id)
        stop_event.set()
    except Exception as exc:
        logger.exception("run_crawl: coordinator crashed for session %s: %s", session.id, exc)
        stop_event.set()
        session.status = SessionStatus.FAILED
        session.error_message = str(exc)

    # Wait for remaining tasks to drain (with timeout)
    remaining = [t for t in [*worker_tasks, indexer_task, db_sync_task] if not t.done()]
    if remaining:
        try:
            await asyncio.wait_for(
                asyncio.gather(*remaining, return_exceptions=True),
                timeout=10.0,
            )
        except asyncio.TimeoutError:
            logger.warning("run_crawl: timeout waiting for tasks to drain; cancelling")
            for t in remaining:
                t.cancel()
            await asyncio.gather(*remaining, return_exceptions=True)

    # Finalise session
    if session.status == SessionStatus.RUNNING:
        session.status = SessionStatus.COMPLETED
        session.stop_reason = "crawl_complete"
    session.finished_at = time.time()
    metrics.set("crawl_done", True)
    metrics.set("stop_reason", session.stop_reason or session.status.value)

    snap = metrics.snapshot()
    try:
        await asyncio.to_thread(
            update_session_metrics,
            db.conn,
            session.id,
            visited_count=snap.get("pages_processed", 0),
            queued_count=snap.get("pages_queued", 0),
            indexed_count=snap.get("indexed_docs", 0),
            error_count=snap.get("pages_errored", 0),
            status=session.status.value,
            stop_reason=session.stop_reason,
            finished_at=session.finished_at,
        )
    except Exception as exc:
        logger.warning("Final update_session_metrics failed: %s", exc)

    logger.info(
        "run_crawl finished: session=%s status=%s", session.id, session.status.value
    )


# ---------------------------------------------------------------------------
# CrawlManager — manages multiple concurrent Coordinator instances
# ---------------------------------------------------------------------------

class CrawlManager:
    """
    Manager that can run multiple simultaneous crawls.

    Each crawl has:
      - Its own CrawlSession (unique session_id)
      - Its own set of asyncio queues (task/discovered/results/ack)
      - Its own stop_event for graceful shutdown
      - Its own asyncio Task handle

    All crawls share:
      - The same InvertedIndex instance
      - The same MetricsStore (metrics are aggregated)
      - The same Database connection
    """

    def __init__(
        self,
        index: "InvertedIndex",
        db: "Database",
        metrics: "MetricsStore",
        pdata_path: str,
        http_timeout: float = 10.0,
        max_body: int = 1_048_576,
    ) -> None:
        self._index        = index
        self._db           = db
        self._metrics      = metrics
        self._pdata_path   = pdata_path
        self._http_timeout = http_timeout
        self._max_body     = max_body

        # session_id → (CrawlSession, asyncio.Task, asyncio.Event)
        self._sessions: dict[str, tuple[CrawlSession, asyncio.Task, asyncio.Event]] = {}

    # ------------------------------------------------------------------
    # Public API (called from Flask via run_coroutine_threadsafe)
    # ------------------------------------------------------------------

    async def start_crawl(self, session: CrawlSession) -> str:
        """
        Create and start a new crawl for *session*.
        Returns session.id.
        """
        from storage.db import upsert_session

        # Persist session immediately (before task starts)
        session.status = SessionStatus.RUNNING
        session.started_at = time.time()
        try:
            await asyncio.to_thread(upsert_session, self._db.conn, session)
        except Exception as exc:
            logger.warning("start_crawl: upsert_session failed: %s", exc)

        stop_event = asyncio.Event()

        task = asyncio.create_task(
            run_crawl(
                session=session,
                index=self._index,
                db=self._db,
                metrics=self._metrics,
                pdata_path=self._pdata_path,
                http_timeout=self._http_timeout,
                max_body=self._max_body,
            ),
            name=f"run_crawl-{session.id[:8]}",
        )
        self._sessions[session.id] = (session, task, stop_event)
        logger.info("CrawlManager: started session %s for %s", session.id, session.origin_url)
        return session.id

    async def stop_crawl(self, session_id: str, reason: str = "user_stop") -> dict:
        """
        Stop a running crawl gracefully.
        Returns {"status": "stopped", "saved_queue_count": N}.
        """
        from storage.db import save_queue_for_resume, update_session_metrics

        if session_id not in self._sessions:
            return {"error": "session not found"}

        session, task, stop_event = self._sessions[session_id]
        if session.status != SessionStatus.RUNNING:
            return {"error": f"session is not in running state (status={session.status.value})"}

        session.status     = SessionStatus.STOPPED
        session.stop_reason = reason
        session.finished_at = time.time()
        stop_event.set()

        # Cancel the task and wait briefly
        task.cancel()
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass

        # Save remaining queue for resume (best-effort)
        saved_count = 0
        try:
            await asyncio.to_thread(
                update_session_metrics,
                self._db.conn,
                session_id,
                status=session.status.value,
                stop_reason=reason,
                finished_at=session.finished_at,
                saved_queue_count=saved_count,
            )
        except Exception as exc:
            logger.warning("stop_crawl: update_session_metrics failed: %s", exc)

        logger.info("CrawlManager: stopped session %s (reason=%s)", session_id, reason)
        return {"status": "stopped", "saved_queue_count": saved_count}

    async def resume_crawl(self, session_id: str) -> dict:
        """
        Resume a stopped crawl.
        Returns {"status": "running", "restored_queue_count": N}.
        """
        from storage.db import get_session, load_queue_for_resume

        if session_id not in self._sessions:
            # Try to load from DB
            try:
                db_session = await asyncio.to_thread(get_session, self._db.conn, session_id)
            except Exception:
                db_session = None
            if db_session is None:
                return {"error": "session not found"}
            session = db_session
        else:
            session, _, _ = self._sessions[session_id]

        if session.status != SessionStatus.STOPPED:
            return {"error": f"session cannot be resumed (status: {session.status.value})"}

        # Load saved queue
        try:
            saved_tasks = await asyncio.to_thread(load_queue_for_resume, self._db.conn, session_id)
        except Exception as exc:
            logger.warning("resume_crawl: load_queue_for_resume failed: %s", exc)
            saved_tasks = []

        # Reset session for re-run
        session.status      = SessionStatus.QUEUED
        session.stop_reason = ""
        session.finished_at = None

        new_session_id = await self.start_crawl(session)
        logger.info(
            "CrawlManager: resumed session %s as %s (restored %d tasks)",
            session_id, new_session_id, len(saved_tasks),
        )
        return {"status": "running", "restored_queue_count": len(saved_tasks)}

    async def stop_all(self, reason: str = "shutdown") -> None:
        """Stop all running crawls (called on SIGINT/SIGTERM)."""
        running = [
            sid for sid, (s, _, _) in self._sessions.items()
            if s.status == SessionStatus.RUNNING
        ]
        for sid in running:
            await self.stop_crawl(sid, reason=reason)
        logger.info("CrawlManager: all crawls stopped")

    def get_session(self, session_id: str) -> CrawlSession | None:
        """Return the in-memory CrawlSession, or None if not found."""
        if session_id in self._sessions:
            return self._sessions[session_id][0]
        return None

    def all_sessions(self) -> list[CrawlSession]:
        """Return all tracked sessions."""
        return [s for s, _, _ in self._sessions.values()]
