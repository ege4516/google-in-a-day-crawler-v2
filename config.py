"""
config.py

CrawlConfig dataclass with all fields and defaults.
Also provides parse_args() which reads from argparse CLI arguments.

Fields:
    origin_url    — seed URL for the crawl (required if running from CLI)
    max_depth     — maximum crawl depth from seed (default 3)
    max_urls      — maximum total URLs to crawl (0 = unlimited)
    num_workers   — number of concurrent async worker coroutines (default 5)
    queue_size    — asyncio.Queue maxsize for taskQueue (default 10_000)
    same_domain   — restrict crawl to seed domain (default True)
    http_timeout  — per-request HTTP timeout in seconds (default 10.0)
    max_body      — maximum response body bytes read (default 1 MB)
    data_dir      — directory for crawler.db and p.data (default "data")
    port          — Flask dashboard port (default 5000)
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field


@dataclass
class CrawlConfig:
    origin_url:   str   = ""
    max_depth:    int   = 3
    max_urls:     int   = 0           # 0 = unlimited
    num_workers:  int   = 5
    queue_size:   int   = 10_000
    same_domain:  bool  = True
    http_timeout: float = 10.0        # seconds
    max_body:     int   = 1_048_576   # 1 MB
    data_dir:     str   = "data"
    port:         int   = 5000


def parse_args(argv: list[str] | None = None) -> CrawlConfig:
    """
    Parse command-line arguments and return a populated CrawlConfig.

    Example usage:
        python main.py --origin https://example.com --depth 4 --workers 10
    """
    parser = argparse.ArgumentParser(
        prog="crawler",
        description="Python web crawler and search engine",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument(
        "--origin", "--origin-url",
        dest="origin_url",
        default="",
        metavar="URL",
        help="Seed URL to start crawling from (leave empty to only start the dashboard)",
    )
    parser.add_argument(
        "--depth", "--max-depth",
        dest="max_depth",
        type=int,
        default=3,
        metavar="N",
        help="Maximum crawl depth from the seed URL",
    )
    parser.add_argument(
        "--max-urls",
        dest="max_urls",
        type=int,
        default=0,
        metavar="N",
        help="Maximum number of URLs to crawl (0 = unlimited)",
    )
    parser.add_argument(
        "--workers", "--num-workers",
        dest="num_workers",
        type=int,
        default=5,
        metavar="N",
        help="Number of concurrent async worker coroutines",
    )
    parser.add_argument(
        "--queue-size",
        dest="queue_size",
        type=int,
        default=10_000,
        metavar="N",
        help="asyncio.Queue maxsize for the task queue (back-pressure layer 1)",
    )
    parser.add_argument(
        "--same-domain",
        dest="same_domain",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Restrict crawl to the seed domain (--no-same-domain to disable)",
    )
    parser.add_argument(
        "--timeout",
        dest="http_timeout",
        type=float,
        default=10.0,
        metavar="SECONDS",
        help="Per-request HTTP timeout in seconds",
    )
    parser.add_argument(
        "--max-body",
        dest="max_body",
        type=int,
        default=1_048_576,
        metavar="BYTES",
        help="Maximum response body to read in bytes (default 1 MB)",
    )
    parser.add_argument(
        "--data-dir",
        dest="data_dir",
        default="data",
        metavar="PATH",
        help="Directory for crawler.db and p.data storage files",
    )
    parser.add_argument(
        "--port",
        dest="port",
        type=int,
        default=5000,
        metavar="PORT",
        help="Port for the Flask dashboard",
    )

    ns = parser.parse_args(argv)
    return CrawlConfig(
        origin_url=ns.origin_url,
        max_depth=ns.max_depth,
        max_urls=ns.max_urls,
        num_workers=ns.num_workers,
        queue_size=ns.queue_size,
        same_domain=ns.same_domain,
        http_timeout=ns.http_timeout,
        max_body=ns.max_body,
        data_dir=ns.data_dir,
        port=ns.port,
    )
