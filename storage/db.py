"""
storage/db.py

SQLite persistence layer for the web crawler.

All public helper functions accept a ``sqlite3.Connection`` as their first
argument.  The connection is created once (via :func:`open_db`) and shared
across the process with ``check_same_thread=False``.  WAL journal mode and a
5-second busy timeout are set at connection time.

Write helpers are designed to be called via ``asyncio.to_thread()`` from the
coordinator/indexer coroutines.  Flask route handlers that perform reads call
the helpers directly from their Werkzeug threads.

Schema tables
-------------
crawl_sessions         – session metadata and aggregate counters
session_visited_urls   – per-session visited URL set (for resume)
queue                  – persisted task queue (for resume)
documents              – crawled page records (title, body text, status)
postings               – inverted index postings mirror (restore backup)
"""

import logging
import sqlite3
import time
from typing import Any

logger: logging.Logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

_DDL: str = """
-- Session metadata ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS crawl_sessions (
    id                  TEXT    PRIMARY KEY,
    origin_url          TEXT    NOT NULL,
    max_depth           INTEGER NOT NULL DEFAULT 3,
    max_urls            INTEGER NOT NULL DEFAULT 0,
    num_workers         INTEGER NOT NULL DEFAULT 5,
    queue_size          INTEGER NOT NULL DEFAULT 10000,
    same_domain         INTEGER NOT NULL DEFAULT 1,
    status              TEXT    NOT NULL DEFAULT 'queued',
    visited_count       INTEGER NOT NULL DEFAULT 0,
    queued_count        INTEGER NOT NULL DEFAULT 0,
    indexed_count       INTEGER NOT NULL DEFAULT 0,
    error_count         INTEGER NOT NULL DEFAULT 0,
    stop_reason         TEXT    NOT NULL DEFAULT '',
    error_message       TEXT    NOT NULL DEFAULT '',
    started_at          REAL,
    finished_at         REAL,
    saved_queue_count   INTEGER NOT NULL DEFAULT 0
);

-- Per-session visited URL set (for resume) ----------------------------------
CREATE TABLE IF NOT EXISTS session_visited_urls (
    session_id  TEXT    NOT NULL REFERENCES crawl_sessions(id) ON DELETE CASCADE,
    url         TEXT    NOT NULL,
    PRIMARY KEY (session_id, url)
);

-- Persisted task queue (for resume) -----------------------------------------
CREATE TABLE IF NOT EXISTS queue (
    session_id  TEXT    NOT NULL REFERENCES crawl_sessions(id) ON DELETE CASCADE,
    url         TEXT    NOT NULL,
    origin_url  TEXT    NOT NULL,
    depth       INTEGER NOT NULL,
    PRIMARY KEY (session_id, url)
);

-- Crawled page records -------------------------------------------------------
CREATE TABLE IF NOT EXISTS documents (
    url         TEXT    PRIMARY KEY,
    origin_url  TEXT    NOT NULL,
    depth       INTEGER NOT NULL,
    title       TEXT    NOT NULL DEFAULT '',
    body_text   TEXT    NOT NULL DEFAULT '',
    status_code INTEGER NOT NULL DEFAULT 0,
    error_msg   TEXT    NOT NULL DEFAULT '',
    crawled_at  REAL    NOT NULL
);

-- Inverted index postings (mirror of p.data; used for restore) ---------------
CREATE TABLE IF NOT EXISTS postings (
    token       TEXT    NOT NULL,
    url         TEXT    NOT NULL,
    origin_url  TEXT    NOT NULL,
    depth       INTEGER NOT NULL,
    term_freq   INTEGER NOT NULL,
    in_title    INTEGER NOT NULL DEFAULT 0,
    in_url      INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (token, url)
);
CREATE INDEX IF NOT EXISTS idx_postings_token ON postings(token);
"""


# ---------------------------------------------------------------------------
# Connection factory
# ---------------------------------------------------------------------------

def open_db(path: str) -> sqlite3.Connection:
    """Open (or create) the SQLite database at *path* and return the connection.

    Settings applied:
    - WAL journal mode for improved concurrent read/write performance.
    - Busy timeout of 5 000 ms so threads wait rather than raising immediately.
    - Foreign key enforcement enabled.
    - ``row_factory = sqlite3.Row`` so rows support column-name access.
    - Full schema is created (IF NOT EXISTS) on every open — safe to call on
      an existing database.

    Args:
        path: File-system path to the ``.db`` file.  Parent directory must
              exist (call ``os.makedirs(parent, exist_ok=True)`` first).

    Returns:
        An open :class:`sqlite3.Connection`.
    """
    conn: sqlite3.Connection = sqlite3.connect(
        path, check_same_thread=False, timeout=5.0
    )
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.row_factory = sqlite3.Row
    _create_schema(conn)
    return conn


def _create_schema(conn: sqlite3.Connection) -> None:
    """Execute the full DDL against *conn*.  Idempotent (IF NOT EXISTS guards)."""
    try:
        with conn:
            conn.executescript(_DDL)
    except sqlite3.Error as exc:
        logger.error("Schema creation failed: %s", exc)
        raise


# ---------------------------------------------------------------------------
# Database class (stateful wrapper)
# ---------------------------------------------------------------------------

class Database:
    """Stateful wrapper around a SQLite connection with all CRUD helpers.

    Instantiate once in ``main.py`` and pass to the coordinator, indexer,
    and Flask app factory.

    All *write* methods are safe to call from ``asyncio.to_thread``.
    All *read* methods are safe to call from any thread (Flask or asyncio pool).
    """

    def __init__(self, path: str) -> None:
        import os
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._conn: sqlite3.Connection = open_db(path)
        self._path: str = path

    @property
    def conn(self) -> sqlite3.Connection:
        """Underlying SQLite connection (use sparingly; prefer the helpers)."""
        return self._conn

    def close(self) -> None:
        """Close the underlying database connection."""
        try:
            self._conn.close()
        except sqlite3.Error as exc:
            logger.warning("Error closing database: %s", exc)

    # ── Session helpers ───────────────────────────────────────────────────

    def create_session(self, session: Any) -> None:
        """Insert *session* into ``crawl_sessions``.

        Args:
            session: A ``CrawlSession`` dataclass (or any object with the
                     required fields).  Uses INSERT OR REPLACE so callers can
                     also use this for upserts.
        """
        sql = """
            INSERT OR REPLACE INTO crawl_sessions (
                id, origin_url, max_depth, max_urls, num_workers, queue_size,
                same_domain, status, visited_count, queued_count, indexed_count,
                error_count, stop_reason, error_message, started_at, finished_at,
                saved_queue_count
            ) VALUES (
                :id, :origin_url, :max_depth, :max_urls, :num_workers, :queue_size,
                :same_domain, :status, :visited_count, :queued_count, :indexed_count,
                :error_count, :stop_reason, :error_message, :started_at, :finished_at,
                :saved_queue_count
            )
        """
        params: dict[str, Any] = {
            "id": session.id,
            "origin_url": session.origin_url,
            "max_depth": session.max_depth,
            "max_urls": session.max_urls,
            "num_workers": session.num_workers,
            "queue_size": session.queue_size,
            "same_domain": int(session.same_domain),
            "status": str(session.status.value) if hasattr(session.status, "value") else str(session.status),
            "visited_count": session.visited_count,
            "queued_count": session.queued_count,
            "indexed_count": session.indexed_count,
            "error_count": session.error_count,
            "stop_reason": session.stop_reason,
            "error_message": session.error_message,
            "started_at": session.started_at,
            "finished_at": session.finished_at,
            "saved_queue_count": session.saved_queue_count,
        }
        try:
            with self._conn:
                self._conn.execute(sql, params)
        except sqlite3.Error as exc:
            logger.error("create_session failed for %s: %s", session.id, exc)
            raise

    def get_session(self, session_id: str) -> sqlite3.Row | None:
        """Return the ``crawl_sessions`` row for *session_id*, or ``None``."""
        try:
            row = self._conn.execute(
                "SELECT * FROM crawl_sessions WHERE id = ?", (session_id,)
            ).fetchone()
            return row
        except sqlite3.Error as exc:
            logger.error("get_session(%s) failed: %s", session_id, exc)
            return None

    def list_sessions(self) -> list[sqlite3.Row]:
        """Return all rows from ``crawl_sessions``, newest first."""
        try:
            return self._conn.execute(
                "SELECT * FROM crawl_sessions ORDER BY started_at DESC"
            ).fetchall()
        except sqlite3.Error as exc:
            logger.error("list_sessions failed: %s", exc)
            return []

    def update_session_status(self, session_id: str, status: str, **kwargs: Any) -> None:
        """Update the ``status`` column (and any additional *kwargs* columns) for *session_id*.

        Args:
            session_id: UUID string of the session to update.
            status:     New status string (e.g. ``"running"``, ``"stopped"``).
            **kwargs:   Additional column=value pairs to update atomically.
        """
        set_parts: list[str] = ["status = ?"]
        values: list[Any] = [status]
        allowed_columns: frozenset[str] = frozenset({
            "visited_count", "queued_count", "indexed_count", "error_count",
            "stop_reason", "error_message", "started_at", "finished_at",
            "saved_queue_count",
        })
        for col, val in kwargs.items():
            if col in allowed_columns:
                set_parts.append(f"{col} = ?")
                values.append(val)
            else:
                logger.warning("update_session_status: ignoring unknown column %r", col)
        values.append(session_id)
        sql = f"UPDATE crawl_sessions SET {', '.join(set_parts)} WHERE id = ?"
        try:
            with self._conn:
                self._conn.execute(sql, values)
        except sqlite3.Error as exc:
            logger.error("update_session_status(%s) failed: %s", session_id, exc)
            raise

    def update_session_metrics(self, session_id: str, **kwargs: Any) -> None:
        """Update arbitrary metric columns for *session_id*.

        Convenience wrapper around ``update_session_status`` that does not
        require a status argument.
        """
        allowed_columns: frozenset[str] = frozenset({
            "status", "visited_count", "queued_count", "indexed_count",
            "error_count", "stop_reason", "error_message", "started_at",
            "finished_at", "saved_queue_count",
        })
        set_parts: list[str] = []
        values: list[Any] = []
        for col, val in kwargs.items():
            if col in allowed_columns:
                set_parts.append(f"{col} = ?")
                values.append(val)
            else:
                logger.warning(
                    "update_session_metrics: ignoring unknown column %r", col
                )
        if not set_parts:
            return
        values.append(session_id)
        sql = f"UPDATE crawl_sessions SET {', '.join(set_parts)} WHERE id = ?"
        try:
            with self._conn:
                self._conn.execute(sql, values)
        except sqlite3.Error as exc:
            logger.error("update_session_metrics(%s) failed: %s", session_id, exc)
            raise

    def delete_completed_sessions(self) -> int:
        """Delete all sessions with status ``"completed"`` and return count deleted."""
        try:
            with self._conn:
                cur = self._conn.execute(
                    "DELETE FROM crawl_sessions WHERE status = 'completed'"
                )
                return cur.rowcount
        except sqlite3.Error as exc:
            logger.error("delete_completed_sessions failed: %s", exc)
            raise

    # ── Visited URLs ──────────────────────────────────────────────────────

    def save_visited_urls(self, session_id: str, urls: set[str]) -> None:
        """Bulk-insert *urls* into ``session_visited_urls`` for *session_id*.

        Uses INSERT OR IGNORE to handle duplicates gracefully (idempotent).
        """
        if not urls:
            return
        rows: list[tuple[str, str]] = [(session_id, url) for url in urls]
        try:
            with self._conn:
                self._conn.executemany(
                    "INSERT OR IGNORE INTO session_visited_urls (session_id, url) VALUES (?, ?)",
                    rows,
                )
        except sqlite3.Error as exc:
            logger.error(
                "save_visited_urls(session=%s, count=%d) failed: %s",
                session_id, len(urls), exc,
            )
            raise

    def load_visited_urls(self, session_id: str) -> set[str]:
        """Return the set of visited URLs for *session_id*."""
        try:
            rows = self._conn.execute(
                "SELECT url FROM session_visited_urls WHERE session_id = ?",
                (session_id,),
            ).fetchall()
            return {row["url"] for row in rows}
        except sqlite3.Error as exc:
            logger.error("load_visited_urls(%s) failed: %s", session_id, exc)
            return set()

    def mark_visited(self, session_id: str, url: str) -> None:
        """Insert a single *url* as visited for *session_id* (INSERT OR IGNORE)."""
        try:
            with self._conn:
                self._conn.execute(
                    "INSERT OR IGNORE INTO session_visited_urls (session_id, url) VALUES (?, ?)",
                    (session_id, url),
                )
        except sqlite3.Error as exc:
            logger.error("mark_visited(%s, %s) failed: %s", session_id, url, exc)
            raise

    # ── Task queue (resume) ───────────────────────────────────────────────

    def save_queue(self, session_id: str, tasks: list[Any]) -> None:
        """Persist *tasks* to the ``queue`` table for later resume.

        Replaces all existing queue rows for *session_id*.

        Args:
            session_id: UUID of the crawl session.
            tasks:      List of ``CrawlTask``-like objects with
                        ``url``, ``origin_url``, ``depth`` attributes.
        """
        rows: list[tuple[str, str, str, int]] = [
            (session_id, t.url, t.origin_url, t.depth) for t in tasks
        ]
        try:
            with self._conn:
                self._conn.execute(
                    "DELETE FROM queue WHERE session_id = ?", (session_id,)
                )
                if rows:
                    self._conn.executemany(
                        "INSERT INTO queue (session_id, url, origin_url, depth) "
                        "VALUES (?, ?, ?, ?)",
                        rows,
                    )
        except sqlite3.Error as exc:
            logger.error(
                "save_queue(session=%s, count=%d) failed: %s",
                session_id, len(tasks), exc,
            )
            raise

    def load_queue(self, session_id: str) -> list[sqlite3.Row]:
        """Return all queue rows for *session_id* as a list of ``sqlite3.Row``."""
        try:
            return self._conn.execute(
                "SELECT url, origin_url, depth FROM queue WHERE session_id = ?",
                (session_id,),
            ).fetchall()
        except sqlite3.Error as exc:
            logger.error("load_queue(%s) failed: %s", session_id, exc)
            return []

    def clear_queue(self, session_id: str) -> None:
        """Delete all saved queue rows for *session_id*."""
        try:
            with self._conn:
                self._conn.execute(
                    "DELETE FROM queue WHERE session_id = ?", (session_id,)
                )
        except sqlite3.Error as exc:
            logger.error("clear_queue(%s) failed: %s", session_id, exc)
            raise

    # ── Documents ────────────────────────────────────────────────────────

    def upsert_document(self, doc: Any) -> None:
        """Insert or replace a crawled page record in ``documents``.

        Args:
            doc: A ``PageRecord``-like object with fields:
                 ``url``, ``origin_url``, ``depth``, ``title``,
                 ``body_text``, ``status_code``, ``error_msg``.
        """
        sql = """
            INSERT OR REPLACE INTO documents
                (url, origin_url, depth, title, body_text, status_code, error_msg, crawled_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """
        try:
            with self._conn:
                self._conn.execute(sql, (
                    doc.url,
                    doc.origin_url,
                    doc.depth,
                    doc.title,
                    doc.body_text,
                    doc.status_code,
                    getattr(doc, "error_msg", ""),
                    time.time(),
                ))
        except sqlite3.Error as exc:
            logger.error("upsert_document(%s) failed: %s", doc.url, exc)
            raise

    def get_document(self, url: str) -> sqlite3.Row | None:
        """Return the ``documents`` row for *url*, or ``None``."""
        try:
            return self._conn.execute(
                "SELECT * FROM documents WHERE url = ?", (url,)
            ).fetchone()
        except sqlite3.Error as exc:
            logger.error("get_document(%s) failed: %s", url, exc)
            return None

    # ── Postings ─────────────────────────────────────────────────────────

    def save_postings(self, postings: list[Any]) -> None:
        """Bulk-upsert *postings* into the ``postings`` table.

        Accepts :class:`~indexer.postings.Posting` objects.  Uses
        INSERT OR REPLACE so re-crawling a URL updates its entry.
        """
        if not postings:
            return
        rows: list[tuple] = [
            (
                p.token,
                p.url,
                p.origin_url,
                p.depth,
                p.term_freq,
                int(p.in_title),
                int(p.in_url),
            )
            for p in postings
        ]
        sql = """
            INSERT OR REPLACE INTO postings
                (token, url, origin_url, depth, term_freq, in_title, in_url)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """
        try:
            with self._conn:
                self._conn.executemany(sql, rows)
        except sqlite3.Error as exc:
            logger.error("save_postings(count=%d) failed: %s", len(postings), exc)
            raise

    def load_postings(self) -> list[sqlite3.Row]:
        """Return all rows from ``postings`` table (used for cold-start restore).

        Returns raw ``sqlite3.Row`` objects; callers convert them to
        :class:`~indexer.postings.Posting` objects as needed.
        """
        try:
            return self._conn.execute("SELECT * FROM postings").fetchall()
        except sqlite3.Error as exc:
            logger.error("load_postings failed: %s", exc)
            return []

    def load_postings_as_objects(self) -> list[Any]:
        """Load all postings and return them as :class:`~indexer.postings.Posting` objects.

        Convenience wrapper that handles the import and conversion so callers
        can pass the result directly to ``InvertedIndex.add_batch()``.
        """
        from indexer.postings import Posting  # local import to avoid circular dep

        rows = self.load_postings()
        result: list[Any] = []
        for row in rows:
            try:
                result.append(Posting(
                    token=row["token"],
                    url=row["url"],
                    origin_url=row["origin_url"],
                    depth=row["depth"],
                    term_freq=row["term_freq"],
                    in_title=bool(row["in_title"]),
                    in_url=bool(row["in_url"]),
                    title="",  # not stored in postings table
                ))
            except (KeyError, TypeError) as exc:
                logger.warning("Skipping malformed postings row: %s", exc)
        return result

    def batch_upsert_postings(self, postings: list[Any]) -> None:
        """Alias for :meth:`save_postings` matching the spec interface."""
        self.save_postings(postings)

    # ── Session lifecycle helpers (clear) ────────────────────────────────

    def clear_session(self, session_id: str) -> None:
        """Delete the session and all associated rows (CASCADE handles children).

        Args:
            session_id: UUID of the session to remove.
        """
        try:
            with self._conn:
                self._conn.execute(
                    "DELETE FROM crawl_sessions WHERE id = ?", (session_id,)
                )
        except sqlite3.Error as exc:
            logger.error("clear_session(%s) failed: %s", session_id, exc)
            raise


# ---------------------------------------------------------------------------
# Module-level helper functions (used by coordinator.py via direct import)
# These delegate to the class methods above for consistency.
# ---------------------------------------------------------------------------

def upsert_session(conn: sqlite3.Connection, session: Any) -> None:
    """Insert or replace a CrawlSession row in ``crawl_sessions``.

    Module-level convenience used by coordinator coroutines.
    """
    sql = """
        INSERT OR REPLACE INTO crawl_sessions (
            id, origin_url, max_depth, max_urls, num_workers, queue_size,
            same_domain, status, visited_count, queued_count, indexed_count,
            error_count, stop_reason, error_message, started_at, finished_at,
            saved_queue_count
        ) VALUES (
            :id, :origin_url, :max_depth, :max_urls, :num_workers, :queue_size,
            :same_domain, :status, :visited_count, :queued_count, :indexed_count,
            :error_count, :stop_reason, :error_message, :started_at, :finished_at,
            :saved_queue_count
        )
    """
    params: dict[str, Any] = {
        "id": session.id,
        "origin_url": session.origin_url,
        "max_depth": session.max_depth,
        "max_urls": session.max_urls,
        "num_workers": session.num_workers,
        "queue_size": session.queue_size,
        "same_domain": int(session.same_domain),
        "status": str(session.status.value) if hasattr(session.status, "value") else str(session.status),
        "visited_count": session.visited_count,
        "queued_count": session.queued_count,
        "indexed_count": session.indexed_count,
        "error_count": session.error_count,
        "stop_reason": session.stop_reason,
        "error_message": session.error_message,
        "started_at": session.started_at,
        "finished_at": session.finished_at,
        "saved_queue_count": session.saved_queue_count,
    }
    try:
        with conn:
            conn.execute(sql, params)
    except sqlite3.Error as exc:
        logger.error("upsert_session failed for %s: %s", session.id, exc)
        raise


def update_session_metrics(conn: sqlite3.Connection, session_id: str, **kwargs: Any) -> None:
    """Update arbitrary metric columns for *session_id*.

    Module-level convenience used by coordinator coroutines.
    Only recognised column names are applied; unknown keys are silently skipped.
    """
    _allowed: frozenset[str] = frozenset({
        "status", "visited_count", "queued_count", "indexed_count",
        "error_count", "stop_reason", "error_message", "started_at",
        "finished_at", "saved_queue_count",
    })
    set_parts: list[str] = []
    values: list[Any] = []
    for col, val in kwargs.items():
        if col in _allowed:
            set_parts.append(f"{col} = ?")
            values.append(val)
        else:
            logger.debug("update_session_metrics: ignoring unknown column %r", col)
    if not set_parts:
        return
    values.append(session_id)
    sql = f"UPDATE crawl_sessions SET {', '.join(set_parts)} WHERE id = ?"
    try:
        with conn:
            conn.execute(sql, values)
    except sqlite3.Error as exc:
        logger.error("update_session_metrics(%s) failed: %s", session_id, exc)
        raise


def get_session(conn: sqlite3.Connection, session_id: str) -> Any | None:
    """Return a CrawlSession for *session_id*, or None if not found.

    Module-level convenience used by coordinator coroutines.
    """
    from crawler.session import CrawlSession, SessionStatus  # local to avoid circular

    try:
        row = conn.execute(
            "SELECT * FROM crawl_sessions WHERE id = ?", (session_id,)
        ).fetchone()
    except sqlite3.Error as exc:
        logger.error("get_session(%s) failed: %s", session_id, exc)
        return None
    if row is None:
        return None
    try:
        status = SessionStatus(row["status"])
    except ValueError:
        status = SessionStatus.FAILED
    return CrawlSession(
        id=row["id"],
        origin_url=row["origin_url"],
        max_depth=row["max_depth"],
        max_urls=row["max_urls"],
        num_workers=row["num_workers"],
        queue_size=row["queue_size"],
        same_domain=bool(row["same_domain"]),
        status=status,
        visited_count=row["visited_count"],
        queued_count=row["queued_count"],
        indexed_count=row["indexed_count"],
        error_count=row["error_count"],
        stop_reason=row["stop_reason"] or "",
        error_message=row["error_message"] or "",
        started_at=row["started_at"] or 0.0,
        finished_at=row["finished_at"],
        saved_queue_count=row["saved_queue_count"],
    )


def list_sessions(conn: sqlite3.Connection) -> list[Any]:
    """Return all CrawlSession rows, newest first.

    Module-level convenience used by Flask route handlers.
    """
    from crawler.session import CrawlSession, SessionStatus

    try:
        rows = conn.execute(
            "SELECT * FROM crawl_sessions ORDER BY started_at DESC"
        ).fetchall()
    except sqlite3.Error as exc:
        logger.error("list_sessions failed: %s", exc)
        return []
    result: list[Any] = []
    for row in rows:
        try:
            status = SessionStatus(row["status"])
        except ValueError:
            status = SessionStatus.FAILED
        result.append(CrawlSession(
            id=row["id"],
            origin_url=row["origin_url"],
            max_depth=row["max_depth"],
            max_urls=row["max_urls"],
            num_workers=row["num_workers"],
            queue_size=row["queue_size"],
            same_domain=bool(row["same_domain"]),
            status=status,
            visited_count=row["visited_count"],
            queued_count=row["queued_count"],
            indexed_count=row["indexed_count"],
            error_count=row["error_count"],
            stop_reason=row["stop_reason"] or "",
            error_message=row["error_message"] or "",
            started_at=row["started_at"] or 0.0,
            finished_at=row["finished_at"],
            saved_queue_count=row["saved_queue_count"],
        ))
    return result


def mark_visited(conn: sqlite3.Connection, session_id: str, url: str) -> None:
    """Insert *url* as visited for *session_id* (INSERT OR IGNORE)."""
    try:
        with conn:
            conn.execute(
                "INSERT OR IGNORE INTO session_visited_urls (session_id, url) VALUES (?, ?)",
                (session_id, url),
            )
    except sqlite3.Error as exc:
        logger.error("mark_visited(%s, %s) failed: %s", session_id, url, exc)
        raise


def load_visited(conn: sqlite3.Connection, session_id: str) -> set[str]:
    """Return the set of visited URLs for *session_id*."""
    try:
        rows = conn.execute(
            "SELECT url FROM session_visited_urls WHERE session_id = ?",
            (session_id,),
        ).fetchall()
        return {row["url"] for row in rows}
    except sqlite3.Error as exc:
        logger.error("load_visited(%s) failed: %s", session_id, exc)
        return set()


def upsert_document(conn: sqlite3.Connection, doc: Any) -> None:
    """Insert or replace a PageRecord in ``documents``.

    Module-level convenience used by the indexer coroutine.
    """
    sql = """
        INSERT OR REPLACE INTO documents
            (url, origin_url, depth, title, body_text, status_code, error_msg, crawled_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """
    try:
        with conn:
            conn.execute(sql, (
                doc.url,
                doc.origin_url,
                doc.depth,
                doc.title,
                doc.body_text,
                doc.status_code,
                getattr(doc, "error_msg", ""),
                time.time(),
            ))
    except sqlite3.Error as exc:
        logger.error("upsert_document(%s) failed: %s", doc.url, exc)
        raise


def batch_upsert_postings(conn: sqlite3.Connection, pairs: list[Any]) -> None:
    """Bulk-upsert (token, Posting) pairs into ``postings``.

    Module-level convenience used by the indexer coroutine.

    Args:
        conn:  Open SQLite connection.
        pairs: List of (token_str, Posting) tuples.
    """
    if not pairs:
        return
    sql = """
        INSERT OR REPLACE INTO postings
            (token, url, origin_url, depth, term_freq, in_title, in_url)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """
    try:
        with conn:
            conn.executemany(sql, [
                (
                    token,
                    p.url,
                    p.origin_url,
                    p.depth,
                    p.term_freq,
                    int(p.in_title),
                    int(p.in_url),
                )
                for token, p in pairs
            ])
    except sqlite3.Error as exc:
        logger.error("batch_upsert_postings(count=%d) failed: %s", len(pairs), exc)
        raise


def load_postings_from_sqlite(conn: sqlite3.Connection) -> list[tuple[str, Any]]:
    """Load all postings from ``postings`` table as (token, Posting) pairs.

    Used as fallback restore when p.data is absent.
    """
    from indexer.postings import Posting

    try:
        rows = conn.execute(
            "SELECT token, url, origin_url, depth, term_freq, in_title, in_url FROM postings"
        ).fetchall()
    except sqlite3.Error as exc:
        logger.error("load_postings_from_sqlite failed: %s", exc)
        return []
    result: list[tuple[str, Any]] = []
    for row in rows:
        try:
            result.append((
                row["token"],
                Posting(
                    token=row["token"],
                    url=row["url"],
                    origin_url=row["origin_url"],
                    depth=row["depth"],
                    term_freq=row["term_freq"],
                    in_title=bool(row["in_title"]),
                    in_url=bool(row["in_url"]),
                    title="",
                ),
            ))
        except (KeyError, TypeError) as exc:
            logger.warning("Skipping malformed postings row: %s", exc)
    return result


def save_queue_for_resume(
    conn: sqlite3.Connection,
    session_id: str,
    tasks: list[Any],
) -> None:
    """Persist *tasks* to ``queue`` table for later resume.

    Module-level convenience used by coordinator.
    """
    try:
        with conn:
            conn.execute("DELETE FROM queue WHERE session_id = ?", (session_id,))
            if tasks:
                conn.executemany(
                    "INSERT INTO queue (session_id, url, origin_url, depth) VALUES (?, ?, ?, ?)",
                    [(session_id, t.url, t.origin_url, t.depth) for t in tasks],
                )
            conn.execute(
                "UPDATE crawl_sessions SET saved_queue_count = ? WHERE id = ?",
                (len(tasks), session_id),
            )
    except sqlite3.Error as exc:
        logger.error("save_queue_for_resume(%s) failed: %s", session_id, exc)
        raise


def load_queue_for_resume(conn: sqlite3.Connection, session_id: str) -> list[Any]:
    """Load saved CrawlTask objects from ``queue`` table.

    Module-level convenience used by coordinator.
    """
    from crawler.session import CrawlTask  # local to avoid circular

    try:
        rows = conn.execute(
            "SELECT url, origin_url, depth FROM queue WHERE session_id = ?",
            (session_id,),
        ).fetchall()
    except sqlite3.Error as exc:
        logger.error("load_queue_for_resume(%s) failed: %s", session_id, exc)
        return []
    return [CrawlTask(url=r["url"], origin_url=r["origin_url"], depth=r["depth"]) for r in rows]


def delete_completed_sessions(conn: sqlite3.Connection) -> int:
    """Delete all sessions with status 'completed' and return row count.

    Module-level convenience used by Flask route handlers.
    """
    try:
        with conn:
            cur = conn.execute(
                "DELETE FROM crawl_sessions WHERE status = 'completed'"
            )
            return cur.rowcount
    except sqlite3.Error as exc:
        logger.error("delete_completed_sessions failed: %s", exc)
        raise
