"""
crawler package

Exports the public API surface used by main.py and dashboard routes.
"""

from .session import CrawlSession, CrawlTask, PageRecord, SessionStatus
from .coordinator import CrawlManager, run_crawl
from .parser import HTMLLinkParser, normalise_url
from .worker import worker_loop, fetch_url

__all__ = [
    "CrawlSession",
    "CrawlTask",
    "PageRecord",
    "SessionStatus",
    "CrawlManager",
    "run_crawl",
    "HTMLLinkParser",
    "normalise_url",
    "worker_loop",
    "fetch_url",
]
