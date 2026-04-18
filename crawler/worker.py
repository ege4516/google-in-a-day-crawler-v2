"""
crawler/worker.py

Async worker coroutine.

Each worker:
  1. Pulls a CrawlTask from taskQueue.
  2. Calls asyncio.to_thread(fetch_url, ...) — runs urllib in a thread pool.
  3. Parses HTML with HTMLLinkParser (cheap CPU work, done in the async context).
  4. Puts PageRecord on resultsQueue.
  5. Puts the raw list of discovered URLs onto discoveredQueue.
  6. Puts an ack token on ackQueue.
  7. Decrements metrics.active_workers when idle.

Error handling:
  - Connection timeout     → PageRecord with error_msg, status_code=0
  - SSL errors             → PageRecord with error_msg, status_code=0
  - Non-HTML content-type  → PageRecord with empty title/body, no links
  - Any other exception    → logged and PageRecord with error_msg

The worker NEVER crashes; it always puts an ack so the coordinator can
track in-flight counts correctly.
"""

from __future__ import annotations

import asyncio
import logging
import ssl
import time
import urllib.error
import urllib.request
from typing import TYPE_CHECKING

from .parser import HTMLLinkParser
from .session import CrawlTask, PageRecord

if TYPE_CHECKING:
    from dashboard.metrics import MetricsStore

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration constants (can be overridden via config if needed)
# ---------------------------------------------------------------------------

_DEFAULT_TIMEOUT: float = 10.0          # seconds
_DEFAULT_MAX_BODY: int  = 1_048_576     # 1 MB
_USER_AGENT: str = (
    "Mozilla/5.0 (compatible; PythonCrawler/1.0; +https://github.com/crawler)"
)


# ---------------------------------------------------------------------------
# Blocking HTTP fetch (runs inside a thread via asyncio.to_thread)
# ---------------------------------------------------------------------------

def fetch_url(
    url: str,
    timeout: float = _DEFAULT_TIMEOUT,
    max_body: int  = _DEFAULT_MAX_BODY,
) -> tuple[int, str, str, str]:
    """
    Fetch *url* using urllib.request.

    Returns:
        (status_code, content_type, html_body, error_msg)

    Never raises — all exceptions are caught and returned as error_msg.
    """
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": _USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.5",
        },
    )
    try:
        # Create a default SSL context that verifies certificates but
        # falls back gracefully on failures via the except clause below.
        ctx = ssl.create_default_context()
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:  # type: ignore[arg-type]
            status_code: int  = resp.status
            content_type: str = resp.headers.get("Content-Type", "")
            # Only read HTML responses
            if "text/html" not in content_type and "application/xhtml" not in content_type:
                return status_code, content_type, "", ""
            raw = resp.read(max_body)
            # Try to detect encoding from Content-Type header
            charset = "utf-8"
            if "charset=" in content_type:
                charset = content_type.split("charset=")[-1].strip().split(";")[0].strip()
            try:
                html = raw.decode(charset, errors="replace")
            except (LookupError, UnicodeDecodeError):
                html = raw.decode("utf-8", errors="replace")
            return status_code, content_type, html, ""

    except urllib.error.HTTPError as exc:
        return exc.code, "", "", f"HTTPError {exc.code}: {exc.reason}"
    except urllib.error.URLError as exc:
        return 0, "", "", f"URLError: {exc.reason}"
    except ssl.SSLError as exc:
        return 0, "", "", f"SSLError: {exc}"
    except TimeoutError as exc:
        return 0, "", "", f"Timeout: {exc}"
    except OSError as exc:
        return 0, "", "", f"OSError: {exc}"
    except Exception as exc:  # pylint: disable=broad-except
        return 0, "", "", f"Unexpected error: {type(exc).__name__}: {exc}"


# ---------------------------------------------------------------------------
# Async worker coroutine
# ---------------------------------------------------------------------------

async def worker_loop(
    worker_id: int,
    task_queue: asyncio.Queue[CrawlTask],
    results_queue: asyncio.Queue[PageRecord],
    discovered_queue: asyncio.Queue[CrawlTask],
    ack_queue: asyncio.Queue[str],
    metrics: "MetricsStore",
    http_timeout: float = _DEFAULT_TIMEOUT,
    max_body: int       = _DEFAULT_MAX_BODY,
    stop_event: asyncio.Event | None = None,
) -> None:
    """
    Long-running worker coroutine.  Processes tasks until a sentinel
    ``CrawlTask(url="", origin_url="", depth=-1)`` is received or
    the *stop_event* is set.
    """
    log = logging.getLogger(f"{__name__}.worker-{worker_id}")
    log.debug("Worker %d started", worker_id)

    while True:
        # Check for stop signal
        if stop_event is not None and stop_event.is_set():
            log.debug("Worker %d: stop event set, exiting", worker_id)
            break

        try:
            task: CrawlTask = await asyncio.wait_for(task_queue.get(), timeout=1.0)
        except asyncio.TimeoutError:
            continue
        except asyncio.CancelledError:
            log.debug("Worker %d cancelled", worker_id)
            break

        # Sentinel check
        if task.depth < 0:
            log.debug("Worker %d received sentinel, exiting", worker_id)
            task_queue.task_done()
            break

        log.debug("Worker %d fetching depth=%d url=%s", worker_id, task.depth, task.url)
        metrics.increment("active_workers")

        page: PageRecord
        try:
            status_code, content_type, html, error_msg = await asyncio.to_thread(
                fetch_url, task.url, http_timeout, max_body
            )

            if error_msg:
                # Fetch-level error
                metrics.increment("pages_errored")
                page = PageRecord(
                    url=task.url,
                    origin_url=task.origin_url,
                    depth=task.depth,
                    title="",
                    body_text="",
                    links=[],
                    status_code=status_code,
                    error_msg=error_msg,
                )
                log.warning("Fetch error [%s]: %s", task.url, error_msg)
            elif not html:
                # Non-HTML content
                page = PageRecord(
                    url=task.url,
                    origin_url=task.origin_url,
                    depth=task.depth,
                    title="",
                    body_text="",
                    links=[],
                    status_code=status_code,
                    error_msg=f"Skipped non-HTML content-type: {content_type}",
                )
            else:
                # Parse HTML
                parser = HTMLLinkParser(base_url=task.url)
                parser.feed(html)
                page = PageRecord(
                    url=task.url,
                    origin_url=task.origin_url,
                    depth=task.depth,
                    title=parser.title.strip(),
                    body_text=parser.body_text,
                    links=parser.links,
                    status_code=status_code,
                    error_msg="",
                )
                metrics.increment("pages_processed")

        except Exception as exc:  # pylint: disable=broad-except
            # Never crash — wrap unexpected errors
            log.exception("Unexpected error processing %s: %s", task.url, exc)
            metrics.increment("pages_errored")
            page = PageRecord(
                url=task.url,
                origin_url=task.origin_url,
                depth=task.depth,
                title="",
                body_text="",
                links=[],
                status_code=0,
                error_msg=f"Unexpected: {type(exc).__name__}: {exc}",
            )
        finally:
            metrics.increment("active_workers", -1)

        # Put result for the indexer
        try:
            await asyncio.wait_for(results_queue.put(page), timeout=5.0)
        except asyncio.TimeoutError:
            log.warning("Worker %d: results_queue full (timeout), dropping result for %s",
                        worker_id, task.url)

        # Put discovered links for the coordinator
        if page.links and task.depth >= 0:
            for link in page.links:
                discovered_task = CrawlTask(
                    url=link,
                    origin_url=task.origin_url,
                    depth=task.depth + 1,
                )
                try:
                    discovered_queue.put_nowait(discovered_task)
                except asyncio.QueueFull:
                    # Coordinator overflow buffer will handle this via discoveredQueue
                    # but if discoveredQueue is also full we just drop — back-pressure
                    log.debug("Worker %d: discoveredQueue full, dropping link %s", worker_id, link)

        # Ack to coordinator for in-flight tracking
        try:
            ack_queue.put_nowait(task.url)
        except asyncio.QueueFull:
            # ackQueue should never be full (maxsize = workers * 2), but handle anyway
            await ack_queue.put(task.url)

        task_queue.task_done()

    log.debug("Worker %d finished", worker_id)
