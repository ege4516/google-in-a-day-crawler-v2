"""
tests/test_api.py

Tests for Flask dashboard API endpoints (dashboard/routes.py).

Uses Flask's built-in test client to exercise routes without starting a real
HTTP server.  Asyncio operations (manager coroutines) are mocked out so the
tests are synchronous and fast.
"""
import asyncio
import dataclasses
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from flask import Flask

from crawler.session import CrawlSession, SessionStatus
from dashboard.app import create_app
from dashboard.metrics import MetricsStore
from indexer.index import InvertedIndex
from storage.db import Database, open_db


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_session(
    session_id: str = "test-session-1",
    origin_url: str = "https://example.com",
    status: SessionStatus = SessionStatus.RUNNING,
    max_depth: int = 3,
) -> CrawlSession:
    s = CrawlSession(
        origin_url=origin_url,
        max_depth=max_depth,
        status=status,
    )
    s.id = session_id
    return s


def _make_app(
    sessions: list[CrawlSession] | None = None,
    manager_start_side_effect=None,
    manager_stop_side_effect=None,
) -> tuple[Flask, MagicMock, MetricsStore, InvertedIndex, Database]:
    """
    Build a Flask test app with mocked manager and a real in-memory DB.
    """
    # In-memory SQLite DB
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    from storage.db import _create_schema
    _create_schema(conn)

    class _FakeDB:
        pass
    db = _FakeDB()
    db.conn = conn

    # Seed sessions into DB
    if sessions:
        from storage.db import upsert_session
        for s in sessions:
            upsert_session(conn, s)

    index   = InvertedIndex()
    metrics = MetricsStore()

    # Event loop running in a daemon thread so run_coroutine_threadsafe works
    loop = asyncio.new_event_loop()
    import threading
    t = threading.Thread(target=loop.run_forever, daemon=True)
    t.start()

    # Mock CrawlManager
    manager = MagicMock()

    # Default start_crawl: returns the session id
    default_start = AsyncMock(return_value="new-session-id")
    manager.start_crawl = default_start if manager_start_side_effect is None else manager_start_side_effect

    default_stop = AsyncMock(return_value={"status": "stopped", "saved_queue_count": 0})
    manager.stop_crawl = default_stop if manager_stop_side_effect is None else manager_stop_side_effect

    manager.resume_crawl = AsyncMock(return_value={"status": "running", "restored_queue_count": 0})

    app = create_app(
        index=index,
        metrics_store=metrics,
        manager=manager,
        db=db,
        event_loop=loop,
    )
    app.config["TESTING"] = True

    return app, manager, metrics, index, db


# ---------------------------------------------------------------------------
# GET /api/health  (not in spec but a common pattern; test /api/metrics instead)
# ---------------------------------------------------------------------------

class TestAPIHealth(unittest.TestCase):
    """GET /api/metrics returns 200 (acts as a health check)."""

    def setUp(self):
        app, *_ = _make_app()
        self.client = app.test_client()

    def test_metrics_returns_200(self):
        resp = self.client.get("/api/metrics")
        self.assertEqual(resp.status_code, 200)

    def test_metrics_returns_json(self):
        resp = self.client.get("/api/metrics")
        data = resp.get_json()
        self.assertIsNotNone(data)

    def test_metrics_has_expected_keys(self):
        resp = self.client.get("/api/metrics")
        data = resp.get_json()
        expected_keys = {
            "pages_processed", "pages_queued", "pages_errored",
            "queue_depth", "overflow_size", "active_workers",
            "indexed_docs", "back_pressure", "crawl_done",
            "stop_reason", "start_time", "uptime_seconds",
        }
        for key in expected_keys:
            self.assertIn(key, data, f"Missing key: {key}")


# ---------------------------------------------------------------------------
# GET /api/metrics
# ---------------------------------------------------------------------------

class TestAPIMetrics(unittest.TestCase):
    def setUp(self):
        app, _, metrics, *_ = _make_app()
        metrics.increment("pages_processed", 10)
        metrics.increment("pages_queued", 50)
        self.client = app.test_client()

    def test_metrics_reflects_current_state(self):
        resp = self.client.get("/api/metrics")
        data = resp.get_json()
        self.assertEqual(data["pages_processed"], 10)
        self.assertEqual(data["pages_queued"], 50)

    def test_back_pressure_false_when_no_overflow(self):
        resp = self.client.get("/api/metrics")
        data = resp.get_json()
        self.assertFalse(data["back_pressure"])


# ---------------------------------------------------------------------------
# POST /api/crawls — create a session
# ---------------------------------------------------------------------------

class TestAPICreateCrawl(unittest.TestCase):
    def setUp(self):
        self.app, self.manager, *_ = _make_app()
        self.client = self.app.test_client()

    def test_create_crawl_returns_201(self):
        resp = self.client.post(
            "/api/crawls",
            json={"origin_url": "https://example.com"},
        )
        self.assertEqual(resp.status_code, 201)

    def test_create_crawl_returns_id_and_status(self):
        resp = self.client.post(
            "/api/crawls",
            json={"origin_url": "https://example.com"},
        )
        data = resp.get_json()
        self.assertIn("id", data)
        self.assertEqual(data["status"], "running")

    def test_create_crawl_missing_origin_url_returns_400(self):
        resp = self.client.post("/api/crawls", json={})
        self.assertEqual(resp.status_code, 400)
        data = resp.get_json()
        self.assertIn("error", data)

    def test_create_crawl_invalid_url_returns_400(self):
        resp = self.client.post(
            "/api/crawls",
            json={"origin_url": "not-a-url"},
        )
        self.assertEqual(resp.status_code, 400)

    def test_create_crawl_non_http_scheme_returns_400(self):
        resp = self.client.post(
            "/api/crawls",
            json={"origin_url": "ftp://example.com"},
        )
        self.assertEqual(resp.status_code, 400)

    def test_create_crawl_calls_manager(self):
        self.client.post(
            "/api/crawls",
            json={"origin_url": "https://example.com"},
        )
        self.manager.start_crawl.assert_called_once()


# ---------------------------------------------------------------------------
# GET /api/crawls — list sessions
# ---------------------------------------------------------------------------

class TestAPIListCrawls(unittest.TestCase):
    def setUp(self):
        sessions = [
            _make_session("sess-1", status=SessionStatus.RUNNING),
            _make_session("sess-2", status=SessionStatus.COMPLETED),
        ]
        app, *_ = _make_app(sessions=sessions)
        self.client = app.test_client()

    def test_list_crawls_returns_200(self):
        resp = self.client.get("/api/crawls")
        self.assertEqual(resp.status_code, 200)

    def test_list_crawls_returns_sessions_key(self):
        resp = self.client.get("/api/crawls")
        data = resp.get_json()
        self.assertIn("sessions", data)
        self.assertIsInstance(data["sessions"], list)

    def test_list_crawls_contains_seeded_sessions(self):
        resp = self.client.get("/api/crawls")
        data = resp.get_json()
        ids = [s["id"] for s in data["sessions"]]
        self.assertIn("sess-1", ids)
        self.assertIn("sess-2", ids)


# ---------------------------------------------------------------------------
# POST /api/crawls/{id}/stop — stop a running crawl
# ---------------------------------------------------------------------------

class TestAPIStopCrawl(unittest.TestCase):
    def setUp(self):
        self.running_session = _make_session("run-1", status=SessionStatus.RUNNING)
        self.stopped_session = _make_session("stop-1", status=SessionStatus.STOPPED)
        app, self.manager, *_ = _make_app(
            sessions=[self.running_session, self.stopped_session]
        )
        self.client = app.test_client()

    def test_stop_running_session_returns_200(self):
        resp = self.client.post("/api/crawls/run-1/stop")
        self.assertEqual(resp.status_code, 200)

    def test_stop_running_session_returns_stopped_status(self):
        resp = self.client.post("/api/crawls/run-1/stop")
        data = resp.get_json()
        self.assertEqual(data["status"], "stopped")

    def test_stop_nonrunning_session_returns_409(self):
        """Trying to stop a session that isn't running returns 409."""
        resp = self.client.post("/api/crawls/stop-1/stop")
        self.assertEqual(resp.status_code, 409)
        data = resp.get_json()
        self.assertIn("error", data)

    def test_stop_nonexistent_session_returns_404(self):
        resp = self.client.post("/api/crawls/does-not-exist/stop")
        self.assertEqual(resp.status_code, 404)

    def test_stop_calls_manager_stop_crawl(self):
        self.client.post("/api/crawls/run-1/stop")
        self.manager.stop_crawl.assert_called_once()


# ---------------------------------------------------------------------------
# Additional edge-case tests
# ---------------------------------------------------------------------------

class TestAPISearchEndpoint(unittest.TestCase):
    """GET /api/search returns correct responses."""

    def setUp(self):
        app, _, _, index, _ = _make_app()
        # Add a document to the index so searches can return results
        index.add_document(
            url="https://example.com/python",
            origin_url="https://example.com",
            depth=0,
            title="Python Guide",
            body_text="python programming language crawler indexer",
        )
        self.client = app.test_client()

    def test_search_without_query_returns_400(self):
        resp = self.client.get("/api/search")
        self.assertEqual(resp.status_code, 400)
        data = resp.get_json()
        self.assertIn("error", data)

    def test_search_returns_200_with_query(self):
        resp = self.client.get("/api/search?q=python")
        self.assertEqual(resp.status_code, 200)

    def test_search_returns_results_structure(self):
        resp = self.client.get("/api/search?q=python")
        data = resp.get_json()
        self.assertIn("query", data)
        self.assertIn("results", data)
        self.assertIn("count", data)

    def test_search_finds_indexed_doc(self):
        resp = self.client.get("/api/search?q=python")
        data = resp.get_json()
        urls = [r["url"] for r in data["results"]]
        self.assertIn("https://example.com/python", urls)

    def test_search_empty_query_returns_400(self):
        resp = self.client.get("/api/search?q=")
        self.assertEqual(resp.status_code, 400)


if __name__ == "__main__":
    unittest.main()
