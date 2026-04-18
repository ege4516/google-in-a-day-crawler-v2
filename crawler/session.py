"""
crawler/session.py

CrawlSession dataclass and SessionStatus enum.
Also exports CrawlTask and PageRecord (referenced throughout the crawler package).
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import Enum


class SessionStatus(str, Enum):
    QUEUED    = "queued"
    RUNNING   = "running"
    COMPLETED = "completed"
    STOPPED   = "stopped"
    FAILED    = "failed"


@dataclass
class CrawlSession:
    id:                str           = field(default_factory=lambda: str(uuid.uuid4()))
    origin_url:        str           = ""
    max_depth:         int           = 3
    max_urls:          int           = 0        # 0 = unlimited
    num_workers:       int           = 5
    queue_size:        int           = 10_000
    same_domain:       bool          = True
    status:            SessionStatus = SessionStatus.QUEUED
    visited_count:     int           = 0
    queued_count:      int           = 0
    indexed_count:     int           = 0
    error_count:       int           = 0
    stop_reason:       str           = ""
    error_message:     str           = ""
    started_at:        float         = field(default_factory=time.time)
    finished_at:       float | None  = None
    saved_queue_count: int           = 0


@dataclass
class CrawlTask:
    """A single URL to be fetched."""
    url:        str
    origin_url: str
    depth:      int


@dataclass
class PageRecord:
    """Result of a successful (or failed) fetch + parse."""
    url:         str
    origin_url:  str
    depth:       int
    title:       str
    body_text:   str
    links:       list[str]
    status_code: int
    error_msg:   str = ""
