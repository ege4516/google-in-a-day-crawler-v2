"""
dashboard/routes.py

All Flask route handler functions for the crawler dashboard.

Routes:
    GET  /                            → serve index.html
    GET  /api/metrics                 → global metrics snapshot
    GET  /api/search                  → search the inverted index
    GET  /api/crawls                  → list all sessions
    POST /api/crawls                  → create and start a new crawl
    GET  /api/crawls/<id>             → get single session detail
    POST /api/crawls/<id>/stop        → stop a running crawl
    POST /api/crawls/<id>/resume      → resume a stopped crawl
    DELETE /api/crawls/completed      → delete completed session rows

Cross-thread call pattern:
    Flask route handlers run in Werkzeug threads.  To trigger asyncio
    operations they use asyncio.run_coroutine_threadsafe() with the event
    loop stored in app.config["event_loop"].
"""

from __future__ import annotations

import asyncio
import dataclasses
import urllib.parse
from typing import Any

from flask import Flask, current_app, jsonify, render_template, request


# ---------------------------------------------------------------------------
# Helper: call an async coroutine from a Flask (Werkzeug) thread
# ---------------------------------------------------------------------------

def _run_async(coro) -> Any:
    """
    Submit *coro* to the asyncio event loop and block until it completes.

    Used by Flask route handlers to call CrawlManager methods.
    """
    loop: asyncio.AbstractEventLoop = current_app.config["event_loop"]
    future = asyncio.run_coroutine_threadsafe(coro, loop)
    return future.result(timeout=10.0)


def _session_to_dict(session: Any) -> dict:
    """Convert a CrawlSession dataclass to a JSON-serialisable dict."""
    d = dataclasses.asdict(session) if dataclasses.is_dataclass(session) else dict(session)
    # Ensure status is the string value
    if hasattr(session, "status") and hasattr(session.status, "value"):
        d["status"] = session.status.value
    return d


# ---------------------------------------------------------------------------
# Route registration
# ---------------------------------------------------------------------------

def register_routes(app: Flask) -> None:
    """Attach all route handler functions to *app*."""

    # ── Dashboard HTML ────────────────────────────────────────────────────

    @app.route("/")
    def index():
        return render_template("index.html")

    # ── Metrics ──────────────────────────────────────────────────────────

    @app.route("/api/metrics", methods=["GET"])
    def get_metrics():
        metrics_store = current_app.config["metrics"]
        snap = metrics_store.snapshot()
        return jsonify(snap), 200

    # ── Search ───────────────────────────────────────────────────────────

    @app.route("/api/search", methods=["GET"])
    def search():
        q: str = request.args.get("q", "").strip()
        if not q:
            return jsonify({"error": "query parameter 'q' is required"}), 400

        k_raw = request.args.get("k", "20")
        try:
            k = max(1, int(k_raw))
        except ValueError:
            k = 20

        sort_by: str = request.args.get("sort", "relevance")
        if sort_by not in ("relevance", "depth", "frequency"):
            sort_by = "relevance"

        index = current_app.config["index"]
        results = index.search(q, top_k=k, sort_by=sort_by)

        return jsonify({
            "query": q,
            "results": [
                {
                    "url":        r.url,
                    "origin_url": r.origin_url,
                    "depth":      r.depth,
                    "title":      r.title,
                    "score":      r.score,
                    "term_freq":  r.term_freq,
                }
                for r in results
            ],
            "count": len(results),
        }), 200

    # ── List crawls ───────────────────────────────────────────────────────

    @app.route("/api/crawls", methods=["GET"])
    def list_crawls():
        from storage.db import list_sessions

        db = current_app.config["db"]
        sessions = list_sessions(db.conn)
        return jsonify({"sessions": [_session_to_dict(s) for s in sessions]}), 200

    # ── Create crawl ──────────────────────────────────────────────────────

    @app.route("/api/crawls", methods=["POST"])
    def create_crawl():
        from crawler.session import CrawlSession
        from config import CrawlConfig

        body: dict = request.get_json(silent=True) or {}
        origin_url: str = body.get("origin_url", "").strip()

        if not origin_url:
            return jsonify({"error": "origin_url is required and must be a valid http/https URL"}), 400

        parsed = urllib.parse.urlparse(origin_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            return jsonify({"error": "origin_url is required and must be a valid http/https URL"}), 400

        session = CrawlSession(
            origin_url=origin_url,
            max_depth=int(body.get("max_depth", 3)),
            max_urls=int(body.get("max_urls", 0)),
            num_workers=int(body.get("num_workers", 5)),
            queue_size=int(body.get("queue_size", 10_000)),
            same_domain=bool(body.get("same_domain", True)),
        )

        manager = current_app.config["manager"]
        try:
            session_id = _run_async(manager.start_crawl(session))
        except Exception as exc:
            return jsonify({"error": f"Failed to start crawl: {exc}"}), 500

        return jsonify({"id": session_id, "status": "running"}), 201

    # ── Get single crawl ──────────────────────────────────────────────────

    @app.route("/api/crawls/<session_id>", methods=["GET"])
    def get_crawl(session_id: str):
        from storage.db import get_session

        db = current_app.config["db"]
        session = get_session(db.conn, session_id)
        if session is None:
            return jsonify({"error": "session not found"}), 404
        return jsonify(_session_to_dict(session)), 200

    # ── Stop crawl ────────────────────────────────────────────────────────

    @app.route("/api/crawls/<session_id>/stop", methods=["POST"])
    def stop_crawl(session_id: str):
        from storage.db import get_session
        from crawler.session import SessionStatus

        db = current_app.config["db"]
        session = get_session(db.conn, session_id)
        if session is None:
            return jsonify({"error": "session not found"}), 404
        if session.status != SessionStatus.RUNNING:
            return jsonify({"error": "session is not in running state"}), 409

        manager = current_app.config["manager"]
        try:
            result = _run_async(manager.stop_crawl(session_id, reason="user_stop"))
        except Exception as exc:
            return jsonify({"error": f"Failed to stop crawl: {exc}"}), 500

        if "error" in result:
            return jsonify(result), 409
        return jsonify(result), 200

    # ── Resume crawl ──────────────────────────────────────────────────────

    @app.route("/api/crawls/<session_id>/resume", methods=["POST"])
    def resume_crawl(session_id: str):
        from storage.db import get_session
        from crawler.session import SessionStatus

        db = current_app.config["db"]
        session = get_session(db.conn, session_id)
        if session is None:
            return jsonify({"error": "session not found"}), 404
        if session.status != SessionStatus.STOPPED:
            return jsonify({"error": f"session cannot be resumed (status: {session.status.value})"}), 409

        manager = current_app.config["manager"]
        try:
            result = _run_async(manager.resume_crawl(session_id))
        except Exception as exc:
            return jsonify({"error": f"Failed to resume crawl: {exc}"}), 500

        if "error" in result:
            return jsonify(result), 409
        return jsonify(result), 200

    # ── Delete completed ──────────────────────────────────────────────────

    @app.route("/api/crawls/completed", methods=["DELETE"])
    def delete_completed():
        from storage.db import delete_completed_sessions

        db = current_app.config["db"]
        count = delete_completed_sessions(db.conn)
        return jsonify({"deleted": count}), 200
