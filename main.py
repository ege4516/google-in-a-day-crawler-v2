"""
main.py

Entry point for the Python web crawler and search engine.

Responsibilities:
  1. Parse CLI arguments → CrawlConfig
  2. Open SQLite database
  3. Create InvertedIndex, MetricsStore, CrawlManager
  4. Restore index from p.data (fallback: SQLite postings)
  5. Start Flask dashboard in a daemon thread
  6. If CLI seed URL provided: schedule initial crawl
  7. Run the asyncio event loop until SIGINT/SIGTERM or KeyboardInterrupt
  8. Graceful shutdown: stop all crawls, flush p.data, close DB

Threading model:
  - Main thread: asyncio event loop (coordinator + workers + indexer)
  - Daemon thread: Flask app (Werkzeug, threaded=True)
  - ThreadPoolExecutor: blocking I/O offloaded via asyncio.to_thread()

Signal handling:
  - SIGINT / SIGTERM → graceful shutdown coroutine
  - On Windows, loop.add_signal_handler is not available for SIGTERM;
    we fall back to signal.signal() with a threading.Event.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import os
import platform
import signal
import sys
import threading
import time
from typing import Optional

from config import CrawlConfig, parse_args
from indexer.index import InvertedIndex
from storage.db import Database, load_postings_from_sqlite
from indexer.postings import load_pdata
from dashboard.app import create_app
from dashboard.metrics import MetricsStore
from crawler.coordinator import CrawlManager
from crawler.session import CrawlSession

# ---------------------------------------------------------------------------
# Logging configuration
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Shutdown helpers
# ---------------------------------------------------------------------------

async def shutdown(
    loop: asyncio.AbstractEventLoop,
    manager: CrawlManager,
    db: Database,
    index: InvertedIndex,
    pdata_path: str,
) -> None:
    """
    Graceful shutdown coroutine triggered on SIGINT / SIGTERM.

    1. Stop all running crawls (saves queue to SQLite for resume).
    2. Compact-rewrite p.data (atomic rename).
    3. Cancel remaining asyncio tasks.
    4. Stop the event loop.
    """
    print("\nShutdown signal received. Draining in-flight tasks…", flush=True)

    # Stop all active crawls
    try:
        await manager.stop_all(reason="SIGINT")
    except Exception as exc:
        logger.warning("stop_all raised: %s", exc)

    # Compact p.data at shutdown
    try:
        from indexer.postings import Posting, save_pdata
        from indexer.rwlock import RWLock
        # Collect all postings from the in-memory index
        postings: list[Posting] = []
        with index._rwlock.read_locked():
            for token, plist in index._index.items():
                for p in plist:
                    postings.append(p)
        if postings:
            logger.info("Compacting p.data (%d postings)…", len(postings))
            save_pdata(pdata_path, postings)
    except Exception as exc:
        logger.warning("p.data compact failed: %s", exc)

    # Cancel remaining asyncio tasks
    tasks = [t for t in asyncio.all_tasks(loop) if t is not asyncio.current_task()]
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    loop.stop()
    logger.info("Shutdown complete.")


def install_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    manager: CrawlManager,
    db: Database,
    index: InvertedIndex,
    pdata_path: str,
    shutdown_event: threading.Event,
) -> None:
    """
    Install SIGINT/SIGTERM handlers.

    On POSIX: use loop.add_signal_handler (non-blocking, asyncio-native).
    On Windows: loop.add_signal_handler is not available for SIGTERM, so
                fall back to signal.signal() + threading.Event.
    """
    def _trigger() -> None:
        asyncio.create_task(
            shutdown(loop, manager, db, index, pdata_path)
        )

    if platform.system() == "Windows":
        # Windows only reliably supports SIGINT via signal.signal
        def _win_handler(signum, frame) -> None:
            shutdown_event.set()
            loop.call_soon_threadsafe(
                lambda: asyncio.create_task(shutdown(loop, manager, db, index, pdata_path))
            )

        signal.signal(signal.SIGINT, _win_handler)
        try:
            signal.signal(signal.SIGTERM, _win_handler)
        except (OSError, ValueError):
            pass  # SIGTERM may not be available on all Windows environments
    else:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(
                sig,
                lambda: asyncio.create_task(
                    shutdown(loop, manager, db, index, pdata_path)
                ),
            )


# ---------------------------------------------------------------------------
# Index restore
# ---------------------------------------------------------------------------

def restore_index(
    index: InvertedIndex,
    pdata_path: str,
    db: Database,
) -> None:
    """
    Restore the InvertedIndex from persisted storage.

    Priority:
      1. p.data (fast sequential read)
      2. SQLite postings table (fallback)
    """
    postings = load_pdata(pdata_path)
    if postings:
        index.add_batch(postings)
        logger.info("Restored %d postings from p.data", len(postings))
        return

    # Fallback: SQLite
    pairs = load_postings_from_sqlite(db.conn)
    if pairs:
        # load_postings_from_sqlite returns (token, Posting) pairs;
        # add_batch on InvertedIndex accepts list[Posting] with .token set
        posting_objects = [p for _, p in pairs]
        index.add_batch(posting_objects)
        logger.info("Restored %d postings from SQLite (p.data absent)", len(posting_objects))


# ---------------------------------------------------------------------------
# Flask dashboard thread
# ---------------------------------------------------------------------------

def start_dashboard(
    index: InvertedIndex,
    metrics: MetricsStore,
    manager: CrawlManager,
    db: Database,
    loop: asyncio.AbstractEventLoop,
    port: int,
) -> threading.Thread:
    """
    Start the Flask dashboard in a daemon background thread.

    Returns the started thread (for reference; daemon threads die automatically
    when the main process exits).
    """
    app = create_app(
        index=index,
        metrics_store=metrics,
        manager=manager,
        db=db,
        event_loop=loop,
    )

    def _run() -> None:
        logger.info("Dashboard starting on http://0.0.0.0:%d", port)
        # threaded=True: each request handled in its own Werkzeug thread.
        # use_reloader=False: prevents Flask from forking a second process.
        app.run(host="0.0.0.0", port=port, threaded=True, use_reloader=False)

    t = threading.Thread(target=_run, daemon=True, name="flask-dashboard")
    t.start()
    return t


# ---------------------------------------------------------------------------
# asyncio event-loop main
# ---------------------------------------------------------------------------

async def event_loop_main(
    config: CrawlConfig,
    manager: CrawlManager,
    metrics: MetricsStore,
    shutdown_event: threading.Event,
) -> None:
    """
    Main asyncio coroutine.  Starts the initial crawl if a seed URL was
    provided via CLI, then waits until shutdown.
    """
    if config.origin_url:
        session = CrawlSession(
            origin_url=config.origin_url,
            max_depth=config.max_depth,
            max_urls=config.max_urls,
            num_workers=config.num_workers,
            queue_size=config.queue_size,
            same_domain=config.same_domain,
        )
        logger.info("Starting crawl: %s (depth=%d, workers=%d)",
                    config.origin_url, config.max_depth, config.num_workers)
        await manager.start_crawl(session)

    # Wait indefinitely until shutdown_event is set or all crawls finish.
    # We poll every second so signal handlers have a chance to fire.
    while not shutdown_event.is_set():
        await asyncio.sleep(1.0)
        # Check if all crawls are done and no CLI origin was given
        if not config.origin_url:
            continue
        # If CLI crawl is done, exit gracefully
        snap = metrics.snapshot()
        if snap.get("crawl_done", False):
            logger.info("Crawl finished. Exiting.")
            break

    logger.info("event_loop_main: exiting")


# ---------------------------------------------------------------------------
# main()
# ---------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> None:
    config: CrawlConfig = parse_args(argv)

    # ── Paths ──────────────────────────────────────────────────────────────
    data_dir   = os.path.abspath(config.data_dir)
    db_path    = os.path.join(data_dir, "crawler.db")
    pdata_path = os.path.join(data_dir, "storage", "p.data")
    os.makedirs(data_dir, exist_ok=True)
    os.makedirs(os.path.dirname(pdata_path), exist_ok=True)

    # ── Database ───────────────────────────────────────────────────────────
    logger.info("Opening database: %s", db_path)
    db = Database(db_path)

    # ── Shared objects ─────────────────────────────────────────────────────
    index   = InvertedIndex()
    metrics = MetricsStore()

    # ── Restore index ──────────────────────────────────────────────────────
    restore_index(index, pdata_path, db)

    # ── ThreadPoolExecutor ─────────────────────────────────────────────────
    # +4: indexer flush, db writes, misc blocking I/O
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=config.num_workers + 4,
        thread_name_prefix="crawler-pool",
    )

    # ── Event loop ─────────────────────────────────────────────────────────
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.set_default_executor(executor)

    # ── Manager ────────────────────────────────────────────────────────────
    manager = CrawlManager(
        index=index,
        db=db,
        metrics=metrics,
        pdata_path=pdata_path,
        http_timeout=config.http_timeout,
        max_body=config.max_body,
    )

    # ── Dashboard ──────────────────────────────────────────────────────────
    start_dashboard(
        index=index,
        metrics=metrics,
        manager=manager,
        db=db,
        loop=loop,
        port=config.port,
    )
    # Give Flask a moment to start
    time.sleep(0.3)

    # ── Shutdown event (cross-thread) ──────────────────────────────────────
    shutdown_event = threading.Event()

    # ── Signal handlers ────────────────────────────────────────────────────
    # Must be installed after loop is created; use call_soon_threadsafe on
    # Windows since signal.signal handler runs in main thread.
    install_signal_handlers(loop, manager, db, index, pdata_path, shutdown_event)

    # ── Run ────────────────────────────────────────────────────────────────
    try:
        loop.run_until_complete(
            event_loop_main(config, manager, metrics, shutdown_event)
        )
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt received.")
        shutdown_event.set()
        loop.run_until_complete(
            shutdown(loop, manager, db, index, pdata_path)
        )
    except asyncio.CancelledError:
        pass
    finally:
        # Drain remaining callbacks
        try:
            pending = asyncio.all_tasks(loop)
            if pending:
                loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
        except Exception:
            pass
        loop.close()
        executor.shutdown(wait=False)
        db.close()
        logger.info("Process exited cleanly.")


if __name__ == "__main__":
    main()
