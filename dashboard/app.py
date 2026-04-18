"""
dashboard/app.py

Flask application factory.

Creates a Flask app and registers all routes with the shared application
objects (InvertedIndex, MetricsStore, CrawlManager, Database, event_loop).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from flask import Flask

from .routes import register_routes

if TYPE_CHECKING:
    from indexer.index import InvertedIndex
    from dashboard.metrics import MetricsStore
    from crawler.coordinator import CrawlManager
    from storage.db import Database


def create_app(
    index: "InvertedIndex",
    metrics_store: "MetricsStore",
    manager: "CrawlManager",
    db: "Database",
    event_loop: asyncio.AbstractEventLoop | None = None,
) -> Flask:
    """
    Create and configure the Flask dashboard application.

    Args:
        index:        Shared InvertedIndex instance (read-lock protected).
        metrics_store: Shared MetricsStore (RLock protected).
        manager:      CrawlManager for start/stop/resume operations.
        db:           Database wrapper (shared SQLite connection).
        event_loop:   The running asyncio event loop (for cross-thread calls
                      from Flask handlers to manager coroutines).

    Returns:
        Configured Flask application instance (not yet running).
    """
    app = Flask(__name__, template_folder="templates")

    # Store shared objects in app.config so route handlers can access them
    # via current_app.config without global variables.
    app.config["index"]        = index
    app.config["metrics"]      = metrics_store
    app.config["manager"]      = manager
    app.config["db"]           = db
    app.config["event_loop"]   = event_loop  # set (or updated) in main.py

    # Disable JSON key sorting for readability in API responses
    app.config["JSON_SORT_KEYS"] = False

    register_routes(app)
    return app
