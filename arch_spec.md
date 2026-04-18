# Architecture Specification: Python Web Crawler & Search Engine

**Version:** 1.0
**Target Language:** Python 3.11+
**Purpose:** Implementation guide for agents writing code directly from this spec

---

## 1. Directory / File Structure

```
crawler-v2/
├── arch_spec.md                  ← this file
├── main.py                       ← entry point: CLI flags, signal handling, wires everything together
├── config.py                     ← CrawlConfig dataclass, defaults, CLI arg parsing (argparse)
│
├── crawler/
│   ├── __init__.py
│   ├── coordinator.py            ← async Coordinator: owns visited set, taskQueue, overflow buffer
│   ├── worker.py                 ← async worker: HTTP fetch via asyncio.to_thread(urllib), HTML parse
│   ├── parser.py                 ← HTMLLinkParser (html.parser subclass), text extraction, URL normalise
│   └── session.py                ← CrawlSession dataclass, SessionStatus enum
│
├── indexer/
│   ├── __init__.py
│   ├── index.py                  ← InvertedIndex class: dict + RWLock, add/search/restore
│   ├── tokenizer.py              ← tokenize(), STOP_WORDS frozenset
│   ├── postings.py               ← Posting dataclass, load_pdata(), save_pdata(), append_pdata()
│   └── rwlock.py                 ← RWLock implementation using threading primitives
│
├── storage/
│   ├── __init__.py
│   ├── db.py                     ← SQLite connection factory, schema creation, all DB helpers
│   └── p.data                    ← flat-file postings store (created at runtime, not in git)
│
├── dashboard/
│   ├── __init__.py
│   ├── app.py                    ← Flask application factory, all route registrations
│   ├── routes.py                 ← all Flask route handler functions
│   ├── metrics.py                ← Metrics dataclass, atomic-safe MetricsStore
│   └── templates/
│       └── index.html            ← single-page dashboard (Search / Create Crawler / Crawler Status tabs)
│
├── tests/
│   ├── test_tokenizer.py
│   ├── test_parser.py
│   ├── test_index.py
│   ├── test_rwlock.py
│   ├── test_coordinator.py
│   └── test_api.py
│
└── data/
    └── crawler.db                ← SQLite database (created at runtime)
```

**Rules enforced across all files:**
- No file imports `requests`, `aiohttp`, `scrapy`, `bs4`, `elasticsearch`, or `whoosh`.
- `urllib.request`, `urllib.parse`, `html.parser`, `sqlite3`, `asyncio`, `threading` are the only networking/parsing/storage primitives.
- Flask is used **only** as an HTTP server/router for the dashboard — no Flask extensions that provide crawler or search functionality.

---

## 2. Concurrency Model

### 2.1 Overview

The system runs a single OS process with one asyncio event loop on the main thread. Blocking I/O (HTTP fetch, file write, SQLite writes from the indexer) is offloaded to a `ThreadPoolExecutor` via `asyncio.to_thread()`. The Flask dashboard runs in a separate daemon thread.

```
Main Thread (asyncio event loop)
│
├── asyncio.Task: Coordinator coroutine
│     ├── drains taskQueue → dispatches to workers
│     ├── owns visited: set[str]  (only this coroutine touches it — no lock needed)
│     └── owns overflow: list[CrawlTask]
│
├── asyncio.Task × N: Worker coroutines
│     ├── await taskQueue.get()
│     ├── asyncio.to_thread(urllib_fetch)  → ThreadPoolExecutor thread
│     ├── parse HTML in same thread (cpu-light, ok to do in async)
│     └── await resultsQueue.put(PageRecord)
│
├── asyncio.Task: Indexer coroutine
│     ├── await resultsQueue.get()
│     ├── tokenize (pure Python, no I/O, done inline)
│     ├── index.add(token, posting)         ← acquires write lock
│     └── asyncio.to_thread(flush_to_disk)  → ThreadPoolExecutor thread
│
└── Background daemon Thread: Flask app
      └── serves HTTP on port 5000
            ├── reads MetricsStore (lock-free reads via threading.RLock)
            └── calls index.search(query)  ← acquires read lock
```

### 2.2 ThreadPoolExecutor sizing

```python
# in main.py
import concurrent.futures, asyncio

executor = concurrent.futures.ThreadPoolExecutor(
    max_workers=config.num_workers + 4,   # +4: indexer flush, db writes, misc
    thread_name_prefix="crawler-pool"
)
loop = asyncio.get_event_loop()
loop.set_default_executor(executor)
```

`asyncio.to_thread()` calls this executor automatically. No explicit `loop.run_in_executor()` needed anywhere.

### 2.3 Coordinator ↔ Worker ↔ Indexer channel layout

```
Coordinator
  │  taskQueue: asyncio.Queue[CrawlTask]     maxsize=config.queue_size   (back-pressure layer 1)
  │
  ▼
Worker × N
  │  resultsQueue: asyncio.Queue[PageRecord] maxsize=config.num_workers * 2
  ▼
Indexer goroutine
  │  writes → InvertedIndex (RWLock protected)
  │  writes → p.data (append mode, via asyncio.to_thread)
  └  writes → SQLite postings table (batched, via asyncio.to_thread)
```

The Coordinator is the **only writer** to `taskQueue`. Workers never put tasks back on `taskQueue` directly; they put discovered URLs into `discoveredQueue` which the Coordinator reads. This prevents the cycle `worker → taskQueue → worker` that would cause deadlock.

```
discoveredQueue: asyncio.Queue[CrawlTask]   maxsize=config.num_workers * 4
```

Coordinator select-style loop (pseudocode — see coordinator.py section for real code):
```
while crawl_active:
    drain overflow → taskQueue (non-blocking)
    process one item from discoveredQueue (with timeout=0.05 s)
    check completion
```

### 2.4 Completion detection

Coordinator holds an integer `_in_flight: int = 0`.
- Incremented when a task is sent to `taskQueue`.
- Decremented when worker puts result on `resultsQueue` (via a separate ack queue or by counting results).

Actually, to avoid extra coupling: workers put an explicit `sentinel` token on `ackQueue: asyncio.Queue[str]` after processing each task. Coordinator decrements `_in_flight` on each ack.

Completion condition (checked every iteration):
```python
done = (
    _in_flight == 0
    and len(overflow) == 0
    and discoveredQueue.empty()
    and taskQueue.empty()
)
```

---

## 3. Back-Pressure Design

### 3.1 Layer 1 — Bounded asyncio.Queue

```python
taskQueue: asyncio.Queue[CrawlTask] = asyncio.Queue(maxsize=config.queue_size)
# default config.queue_size = 10_000
```

The Coordinator **never** does `await taskQueue.put(task)` because that would block the coordinator coroutine indefinitely if the queue is full, stalling all overflow draining and completion detection.

Instead, the Coordinator uses a non-blocking try:

```python
try:
    taskQueue.put_nowait(task)
    metrics.queue_depth += 1
except asyncio.QueueFull:
    overflow.append(task)
    metrics.overflow_size += 1
```

### 3.2 Layer 2 — Overflow Buffer

```python
overflow: list[CrawlTask] = []   # local to Coordinator, no lock needed
```

Drain loop runs every coordinator iteration **before** reading from `discoveredQueue`:

```python
while overflow and not taskQueue.full():
    task = overflow.pop(0)
    taskQueue.put_nowait(task)
    metrics.overflow_size -= 1
    metrics.queue_depth += 1
```

**Memory trim heuristic** (prevents indefinite capacity growth):
```python
if len(overflow) > 0 and cap := sys.getsizeof(overflow) > 0:
    if len(overflow) < len(overflow) // 4 and len(overflow) > 256:
        overflow = overflow[:]   # copy to release backing array
```

More practically in Python, use a `collections.deque` with no maxlen for O(1) popleft:
```python
from collections import deque
overflow: deque[CrawlTask] = deque()
```

### 3.3 Metrics to expose

```python
@dataclass
class Metrics:
    pages_processed:  int = 0    # total pages fetched successfully
    pages_queued:     int = 0    # total URLs enqueued ever
    pages_errored:    int = 0    # fetch or parse errors
    queue_depth:      int = 0    # current taskQueue.qsize()
    overflow_size:    int = 0    # current len(overflow)
    active_workers:   int = 0    # workers currently fetching
    indexed_docs:     int = 0    # unique URLs in InvertedIndex
    back_pressure:    bool = False  # True when overflow_size > 0
    crawl_done:       bool = False
    stop_reason:      str = ""
    start_time:       float = 0.0  # time.time()
    uptime_seconds:   float = 0.0  # computed on read
```

`back_pressure = overflow_size > 0` is computed fresh every time metrics are read, not stored.

`queue_depth` should be read directly from `taskQueue.qsize()` at serialization time; the stored int is kept for the delta tracker only.

### 3.4 MetricsStore thread-safety

The asyncio tasks update `Metrics` fields. Flask reads them from a different thread. Use a single `threading.RLock` to guard the entire `Metrics` object:

```python
class MetricsStore:
    def __init__(self):
        self._lock = threading.RLock()
        self._m = Metrics()

    def snapshot(self) -> dict:
        with self._lock:
            m = copy.copy(self._m)
        m.back_pressure = m.overflow_size > 0
        m.uptime_seconds = time.time() - m.start_time if m.start_time else 0
        return dataclasses.asdict(m)

    def increment(self, field: str, delta: int = 1) -> None:
        with self._lock:
            setattr(self._m, field, getattr(self._m, field) + delta)

    def set(self, field: str, value) -> None:
        with self._lock:
            setattr(self._m, field, value)
```

---

## 4. RWLock Implementation

**File:** `indexer/rwlock.py`

The standard library does not provide a readers-writer lock. We build one from `threading.Condition` (which wraps a `threading.Lock`).

### 4.1 Exact Implementation

```python
import threading

class RWLock:
    """
    Multiple concurrent readers, exclusive writer.
    Writer blocks until all active readers finish.
    New readers block while a writer is waiting (writer-preference).
    """

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._readers: int = 0          # count of active readers
        self._writer_waiting: bool = False
        self._writing: bool = False

    # ── Reader side ─────────────────────────────────────────────────────────

    def acquire_read(self) -> None:
        with self._cond:
            # Block if a writer is waiting or actively writing (writer preference)
            while self._writer_waiting or self._writing:
                self._cond.wait()
            self._readers += 1

    def release_read(self) -> None:
        with self._cond:
            self._readers -= 1
            if self._readers == 0:
                self._cond.notify_all()   # wake waiting writers

    # ── Writer side ─────────────────────────────────────────────────────────

    def acquire_write(self) -> None:
        with self._cond:
            self._writer_waiting = True
            while self._readers > 0 or self._writing:
                self._cond.wait()
            self._writer_waiting = False
            self._writing = True

    def release_write(self) -> None:
        with self._cond:
            self._writing = False
            self._cond.notify_all()       # wake all readers and next writer

    # ── Context managers ────────────────────────────────────────────────────

    def read_locked(self):
        """Use as: with rwlock.read_locked(): ..."""
        return _RLockCtx(self)

    def write_locked(self):
        """Use as: with rwlock.write_locked(): ..."""
        return _WLockCtx(self)


class _RLockCtx:
    def __init__(self, lock: RWLock): self._l = lock
    def __enter__(self): self._l.acquire_read(); return self
    def __exit__(self, *_): self._l.release_read()

class _WLockCtx:
    def __init__(self, lock: RWLock): self._l = lock
    def __enter__(self): self._l.acquire_write(); return self
    def __exit__(self, *_): self._l.release_write()
```

### 4.2 Usage pattern in InvertedIndex

```python
# Search (called from Flask thread — blocking OK):
with self._rwlock.read_locked():
    postings = self._index.get(token, [])

# Add posting (called from asyncio Indexer via asyncio.to_thread):
with self._rwlock.write_locked():
    self._index[token].append(posting)
```

**Why `threading.Condition` instead of two `threading.Lock` objects:**
A `Condition` atomically releases its underlying lock and puts the thread to sleep in `wait()`, which eliminates the race between "check readers == 0" and "sleep". Two separate locks cannot do this atomically.

**Why not `threading.RLock` alone:**
`RLock` is a *reentrant* mutex (same thread can acquire multiple times). It does not allow multiple *different* threads to hold a read lock simultaneously. Only a readers-writer lock allows that.

---

## 5. Inverted Index Data Structure

**File:** `indexer/index.py`

### 5.1 Posting dataclass

```python
from dataclasses import dataclass, field

@dataclass
class Posting:
    url:        str           # the page URL where this token appears
    origin_url: str           # seed URL that initiated the crawl reaching this page
    depth:      int           # crawl depth of this page (0 = seed)
    title:      str           # <title> text of the page (empty string if none)
    term_freq:  int           # count of this token in the page body + title
    in_title:   bool          # True if token appears in <title>
    in_url:     bool          # True if token appears (lowercased) in the URL path
```

### 5.2 InvertedIndex class

```python
from collections import defaultdict
from typing import DefaultDict

class InvertedIndex:
    def __init__(self) -> None:
        self._index: DefaultDict[str, list[Posting]] = defaultdict(list)
        self._rwlock: RWLock = RWLock()
        # URL dedup: track which URLs are already in the index (for indexed_docs metric)
        self._indexed_urls: set[str] = set()

    def add(self, token: str, posting: Posting) -> None:
        """Called from Indexer coroutine via asyncio.to_thread — runs in thread pool."""
        with self._rwlock.write_locked():
            self._index[token].append(posting)
            self._indexed_urls.add(posting.url)

    def add_batch(self, pairs: list[tuple[str, Posting]]) -> None:
        """Add many (token, posting) pairs under a single write lock acquisition."""
        with self._rwlock.write_locked():
            for token, posting in pairs:
                self._index[token].append(posting)
                self._indexed_urls.add(posting.url)

    def search(self, tokens: list[str]) -> list[Posting]:
        """Called from Flask thread — acquires read lock, returns copy of relevant postings."""
        seen_urls: set[str] = set()
        results: dict[str, tuple[Posting, float]] = {}   # url → (posting, score)

        with self._rwlock.read_locked():
            for token in tokens:
                for posting in self._index.get(token, []):
                    score = _score(posting, token)
                    if posting.url not in results or score > results[posting.url][1]:
                        results[posting.url] = (posting, score)

        # Return sorted by score descending; no lock needed (results is local)
        return [p for p, _ in sorted(results.values(), key=lambda x: -x[1])]

    def indexed_doc_count(self) -> int:
        with self._rwlock.read_locked():
            return len(self._indexed_urls)

    def token_count(self) -> int:
        with self._rwlock.read_locked():
            return len(self._index)
```

**Exact Python types:**
- `_index`: `collections.defaultdict[str, list[Posting]]`
  - Key: lowercased token string
  - Value: list of Posting objects (one per (token, url) occurrence; a URL can appear multiple times for different crawl sessions, kept for generality)
- `_indexed_urls`: `set[str]` — tracked under write lock, used only for `indexed_doc_count()`

**Why `defaultdict` over plain `dict`:** Eliminates the `if token not in index: index[token] = []` check inside the write lock, reducing critical section code.

**Why list instead of set for postings:** Preserves insertion order and allows duplicate postings from different crawl origins (different `origin_url` values). Dedup by URL is done at search time.

---

## 6. p.data Format

**File:** `storage/p.data`
**File path at runtime:** `data/storage/p.data` (relative to CWD, or absolute path from `--data-dir` flag)

### 6.1 Line format

Each line is exactly 6 whitespace-separated fields, terminated by `\n`. **No blank lines. No header line.**

```
<token> <url> <origin_url> <depth> <term_freq> <flags>
```

| Field | Type | Example | Notes |
|---|---|---|---|
| `token` | str | `python` | Lowercased, no spaces, URL-safe characters only. Tokens containing spaces MUST NOT appear (tokenizer guarantees this). |
| `url` | str | `https://example.com/page` | Exact URL of the page |
| `origin_url` | str | `https://example.com` | Seed URL for this crawl |
| `depth` | int | `2` | Decimal integer, ≥ 0 |
| `term_freq` | int | `7` | Decimal integer, ≥ 1 |
| `flags` | str | `10` | Two-character string: char 0 = `in_title` (1/0), char 1 = `in_url` (1/0) |

**Example lines:**
```
python https://docs.python.org/3/tutorial/ https://docs.python.org 0 14 10
asyncio https://docs.python.org/3/library/asyncio.html https://docs.python.org 1 23 11
queue https://docs.python.org/3/library/asyncio-queue.html https://docs.python.org 2 8 01
```

URLs must not contain spaces. If a crawled URL somehow contains a space, it must be percent-encoded before writing (`urllib.parse.quote`).

`title` is **not** stored in p.data (title is in the SQLite `documents` table). On restore from p.data, `Posting.title` is set to `""`.

### 6.2 Load logic (`load_pdata`)

```python
def load_pdata(path: str) -> list[tuple[str, Posting]]:
    """
    Read p.data and return list of (token, Posting) pairs.
    Skips malformed lines silently (log a warning).
    """
    results: list[tuple[str, Posting]] = []
    try:
        with open(path, "r", encoding="utf-8") as f:
            for lineno, raw in enumerate(f, 1):
                line = raw.strip()
                if not line:
                    continue
                parts = line.split(" ", 5)    # split into at most 6 fields
                if len(parts) != 6:
                    logger.warning("p.data line %d malformed (expected 6 fields): %r", lineno, line)
                    continue
                token, url, origin_url, depth_s, freq_s, flags = parts
                try:
                    depth    = int(depth_s)
                    term_freq = int(freq_s)
                    in_title = flags[0] == "1"
                    in_url   = flags[1] == "1"
                except (ValueError, IndexError):
                    logger.warning("p.data line %d parse error: %r", lineno, line)
                    continue
                results.append((token, Posting(
                    url=url, origin_url=origin_url, depth=depth,
                    title="", term_freq=term_freq,
                    in_title=in_title, in_url=in_url,
                )))
    except FileNotFoundError:
        pass   # first run, no file yet
    return results
```

### 6.3 Append logic (`append_pdata`)

The indexer **appends** new postings rather than rewriting the file, to avoid full-file rewrites during a crawl. A full compact rewrite can be triggered at shutdown.

```python
def append_pdata(path: str, pairs: list[tuple[str, Posting]]) -> None:
    """
    Append (token, Posting) pairs to p.data.
    Called from asyncio.to_thread — blocking I/O is OK here.
    The caller holds NO lock; file-level serialisation is ensured by
    the Indexer coroutine (single writer) via asyncio.to_thread sequential dispatch.
    """
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        for token, p in pairs:
            url       = urllib.parse.quote(p.url, safe=":/?#[]@!$&'()*+,;=")
            origin    = urllib.parse.quote(p.origin_url, safe=":/?#[]@!$&'()*+,;=")
            in_title  = "1" if p.in_title else "0"
            in_url    = "1" if p.in_url   else "0"
            f.write(f"{token} {url} {origin} {p.depth} {p.term_freq} {in_title}{in_url}\n")
```

### 6.4 Save logic (full rewrite at shutdown)

```python
def save_pdata(path: str, pairs: list[tuple[str, Posting]]) -> None:
    """Full atomic rewrite: write to .tmp then rename."""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        for token, p in pairs:
            ...  # same format as append_pdata
    os.replace(tmp, path)    # atomic on POSIX; best-effort on Windows
```

### 6.5 Restore sequence (startup)

```python
# in main.py, before starting crawl
pairs = load_pdata(pdata_path)
if pairs:
    index.add_batch(pairs)
    logger.info("Restored %d postings from p.data", len(pairs))
else:
    # Fall back to SQLite postings table
    pairs = db.load_postings_from_sqlite()
    if pairs:
        index.add_batch(pairs)
```

---

## 7. SQLite Schema

**File:** `storage/db.py`
**Database file:** `data/crawler.db`

All tables are created with `IF NOT EXISTS`. WAL journal mode is set on connection open. Busy timeout is 5000 ms.

### 7.1 Connection factory

```python
import sqlite3

def open_db(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, check_same_thread=False, timeout=5.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.row_factory = sqlite3.Row
    _create_schema(conn)
    return conn
```

`check_same_thread=False` is required because the Flask thread and asyncio threads both access the DB. All multi-step writes must use explicit `BEGIN`/`COMMIT` via `conn.execute("BEGIN")` to prevent partial writes; alternatively, use the `with conn:` context manager which auto-commits or rolls back.

### 7.2 Table definitions

```sql
-- Session metadata
CREATE TABLE IF NOT EXISTS crawl_sessions (
    id             TEXT    PRIMARY KEY,          -- UUID4 string
    origin_url     TEXT    NOT NULL,
    max_depth      INTEGER NOT NULL DEFAULT 3,
    max_urls       INTEGER NOT NULL DEFAULT 0,   -- 0 = unlimited
    num_workers    INTEGER NOT NULL DEFAULT 5,
    queue_size     INTEGER NOT NULL DEFAULT 10000,
    same_domain    INTEGER NOT NULL DEFAULT 1,   -- boolean: 0/1
    status         TEXT    NOT NULL DEFAULT 'queued',
    visited_count  INTEGER NOT NULL DEFAULT 0,
    queued_count   INTEGER NOT NULL DEFAULT 0,
    indexed_count  INTEGER NOT NULL DEFAULT 0,
    error_count    INTEGER NOT NULL DEFAULT 0,
    stop_reason    TEXT    NOT NULL DEFAULT '',
    error_message  TEXT    NOT NULL DEFAULT '',
    started_at     REAL,                          -- UNIX timestamp (time.time())
    finished_at    REAL,
    saved_queue_count INTEGER NOT NULL DEFAULT 0  -- tasks saved on stop for resume
);

-- Per-session visited URL set (for resume)
CREATE TABLE IF NOT EXISTS session_visited_urls (
    session_id  TEXT    NOT NULL REFERENCES crawl_sessions(id) ON DELETE CASCADE,
    url         TEXT    NOT NULL,
    PRIMARY KEY (session_id, url)
);

-- Persisted task queue (for resume)
CREATE TABLE IF NOT EXISTS queue (
    session_id  TEXT    NOT NULL REFERENCES crawl_sessions(id) ON DELETE CASCADE,
    url         TEXT    NOT NULL,
    origin_url  TEXT    NOT NULL,
    depth       INTEGER NOT NULL,
    PRIMARY KEY (session_id, url)
);

-- Crawled page records (for dashboard / snippet retrieval)
CREATE TABLE IF NOT EXISTS documents (
    url         TEXT    PRIMARY KEY,
    origin_url  TEXT    NOT NULL,
    depth       INTEGER NOT NULL,
    title       TEXT    NOT NULL DEFAULT '',
    body_text   TEXT    NOT NULL DEFAULT '',
    status_code INTEGER NOT NULL DEFAULT 0,
    error_msg   TEXT    NOT NULL DEFAULT '',
    crawled_at  REAL    NOT NULL             -- UNIX timestamp
);

-- Inverted index postings (mirrors p.data; used for restore when p.data absent)
CREATE TABLE IF NOT EXISTS postings (
    token       TEXT    NOT NULL,
    url         TEXT    NOT NULL,
    origin_url  TEXT    NOT NULL,
    depth       INTEGER NOT NULL,
    term_freq   INTEGER NOT NULL,
    in_title    INTEGER NOT NULL DEFAULT 0,  -- boolean: 0/1
    in_url      INTEGER NOT NULL DEFAULT 0,  -- boolean: 0/1
    PRIMARY KEY (token, url)
);
CREATE INDEX IF NOT EXISTS idx_postings_token ON postings(token);
```

### 7.3 Key DB helper signatures (all in `storage/db.py`)

```python
def upsert_session(conn, session: CrawlSession) -> None: ...
def update_session_metrics(conn, session_id: str, **kwargs) -> None: ...
def get_session(conn, session_id: str) -> CrawlSession | None: ...
def list_sessions(conn) -> list[CrawlSession]: ...

def mark_visited(conn, session_id: str, url: str) -> None: ...
def load_visited(conn, session_id: str) -> set[str]: ...

def save_queue_for_resume(conn, session_id: str, tasks: list[CrawlTask]) -> None: ...
def load_queue_for_resume(conn, session_id: str) -> list[CrawlTask]: ...

def upsert_document(conn, doc: PageRecord) -> None: ...

def upsert_posting(conn, token: str, posting: Posting) -> None: ...
def batch_upsert_postings(conn, pairs: list[tuple[str, Posting]]) -> None: ...
def load_postings_from_sqlite(conn) -> list[tuple[str, Posting]]: ...
```

---

## 8. Flask REST API Endpoints

**File:** `dashboard/routes.py`
**Application factory:** `dashboard/app.py`

The Flask app is created with `app = Flask(__name__)` and started with `app.run(host="0.0.0.0", port=5000, threaded=True)` in a `threading.Thread(daemon=True)`.

`threaded=True` tells Flask/Werkzeug to handle each request in its own thread. This is required because `index.search()` acquires a blocking `threading.Condition` wait; with `threaded=False` a slow search would block the entire dashboard.

### 8.1 Route table

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/` | none | Serve `index.html` dashboard |
| `GET` | `/api/metrics` | none | Global metrics snapshot (JSON) |
| `GET` | `/api/search` | none | Search the index |
| `GET` | `/api/crawls` | none | List all crawl sessions |
| `POST` | `/api/crawls` | none | Create and start a new crawl |
| `GET` | `/api/crawls/<id>` | none | Get single session detail |
| `POST` | `/api/crawls/<id>/stop` | none | Stop a running crawl |
| `POST` | `/api/crawls/<id>/resume` | none | Resume a stopped crawl |
| `DELETE` | `/api/crawls/completed` | none | Delete completed session rows |

### 8.2 Request / Response formats

**GET /api/metrics**

Response `200 OK`:
```json
{
  "pages_processed": 142,
  "pages_queued": 380,
  "pages_errored": 3,
  "queue_depth": 238,
  "overflow_size": 0,
  "active_workers": 5,
  "indexed_docs": 139,
  "back_pressure": false,
  "crawl_done": false,
  "stop_reason": "",
  "start_time": 1713400000.0,
  "uptime_seconds": 47.3
}
```

**GET /api/search?q=\<query\>&k=\<int\>&sort=\<relevance|depth|frequency\>**

Query params:
- `q` (required): URL-encoded search query string
- `k` (optional, default 20): max results to return
- `sort` (optional, default `relevance`): `relevance` | `depth` | `frequency`

Response `200 OK`:
```json
{
  "query": "python asyncio",
  "results": [
    {
      "url": "https://docs.python.org/3/library/asyncio.html",
      "origin_url": "https://docs.python.org",
      "depth": 1,
      "title": "asyncio — Asynchronous I/O — Python 3.11 docs",
      "score": 1060.0,
      "term_freq": 6
    }
  ],
  "count": 1
}
```

Sort behavior:
- `relevance`: `score` descending (default)
- `depth`: `depth` ascending, then `score` descending
- `frequency`: `term_freq` descending, then `score` descending

Error `400 Bad Request` if `q` is missing or empty:
```json
{"error": "query parameter 'q' is required"}
```

**GET /api/crawls**

Response `200 OK`:
```json
{
  "sessions": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440000",
      "origin_url": "https://example.com",
      "max_depth": 3,
      "max_urls": 0,
      "num_workers": 5,
      "queue_size": 10000,
      "same_domain": true,
      "status": "running",
      "visited_count": 142,
      "queued_count": 380,
      "indexed_count": 139,
      "error_count": 3,
      "stop_reason": "",
      "started_at": 1713400000.0,
      "finished_at": null
    }
  ]
}
```

**POST /api/crawls**

Request body (JSON):
```json
{
  "origin_url": "https://example.com",
  "max_depth": 3,
  "max_urls": 500,
  "num_workers": 5,
  "queue_size": 10000,
  "same_domain": true
}
```

All fields except `origin_url` are optional (defaults apply).

Response `201 Created`:
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "running"
}
```

Error `400 Bad Request` if `origin_url` missing or invalid:
```json
{"error": "origin_url is required and must be a valid http/https URL"}
```

**GET /api/crawls/\<id\>**

Response `200 OK`: same shape as a single element from `/api/crawls`

Response `404 Not Found`:
```json
{"error": "session not found"}
```

**POST /api/crawls/\<id\>/stop**

Response `200 OK`:
```json
{"status": "stopped", "saved_queue_count": 238}
```

Response `409 Conflict` if session is not running:
```json
{"error": "session is not in running state"}
```

**POST /api/crawls/\<id\>/resume**

Response `200 OK`:
```json
{"status": "running", "restored_queue_count": 238}
```

Response `409 Conflict` if session is not stopped:
```json
{"error": "session cannot be resumed (status: completed)"}
```

**DELETE /api/crawls/completed**

Response `200 OK`:
```json
{"deleted": 4}
```

### 8.3 Flask app factory

```python
# dashboard/app.py
from flask import Flask
from .routes import register_routes

def create_app(index, metrics_store, manager, db_conn) -> Flask:
    app = Flask(__name__, template_folder="templates")
    app.config["index"]         = index
    app.config["metrics"]       = metrics_store
    app.config["manager"]       = manager
    app.config["db"]            = db_conn
    register_routes(app)
    return app
```

The `manager` object is the `CrawlManager` (see §9 data flow) that can `start_crawl()`, `stop_crawl()`, `resume_crawl()`.

---

## 9. Data Flow

### 9.1 Full ASCII diagram

```
  ┌──────────────────────────────────────────────────────────────────────────┐
  │  main.py (startup)                                                        │
  │                                                                           │
  │  1. parse CLI args → CrawlConfig                                          │
  │  2. open SQLite → db_conn                                                 │
  │  3. create InvertedIndex, MetricsStore, CrawlManager                     │
  │  4. restore_index(db_conn, pdata_path) → index.add_batch(...)            │
  │  5. start Flask thread → dashboard                                        │
  │  6. if CLI seed: manager.start_crawl(config)                             │
  │  7. asyncio.run(event_loop_main())                                        │
  └─────────────────────────────┬────────────────────────────────────────────┘
                                 │
                                 ▼
  ┌──────────────────────────────────────────────────────────────────────────┐
  │  CrawlManager (coordinator.py)                                            │
  │                                                                           │
  │  manager.start_crawl(config)                                              │
  │    → creates CrawlSession(id=uuid4(), status=running)                    │
  │    → upsert_session(db_conn, session)                                     │
  │    → asyncio.create_task(run_crawl(session, config))                     │
  └─────────────────────────────┬────────────────────────────────────────────┘
                                 │
                                 ▼
  ┌──────────────────────────────────────────────────────────────────────────┐
  │  run_crawl(session, config)  [async coroutine]                            │
  │                                                                           │
  │  Creates:                                                                 │
  │    taskQueue     asyncio.Queue[CrawlTask]   maxsize=config.queue_size    │
  │    discoveredQ   asyncio.Queue[CrawlTask]   maxsize=workers*4            │
  │    resultsQ      asyncio.Queue[PageRecord]  maxsize=workers*2            │
  │    ackQ          asyncio.Queue[str]         maxsize=workers*2            │
  │    overflow      collections.deque[CrawlTask]                            │
  │                                                                           │
  │  Spawns:                                                                  │
  │    asyncio.create_task(coordinator_loop(...))                             │
  │    asyncio.create_task(worker_loop(...))   × config.num_workers          │
  │    asyncio.create_task(indexer_loop(...))                                 │
  │    asyncio.create_task(db_sync_loop(...))  ← metrics flush every 2s     │
  └──┬──────────────────────┬────────────────────────┬────────────────────────┘
     │                      │                        │
     ▼                      ▼                        ▼
  ┌──────────┐        ┌──────────────┐        ┌──────────────┐
  │Coordinator│       │ Worker × N   │        │   Indexer    │
  │           │       │              │        │              │
  │ owns:     │       │ await        │        │ await        │
  │  visited  │       │  taskQ.get() │        │  resultsQ    │
  │  overflow │       │              │        │  .get()      │
  │           │ ←──── │ puts URL on  │        │              │
  │ drains    │  disc │  discoveredQ │        │ tokenize()   │
  │ overflow  │  ovrd │              │        │              │
  │ → taskQ   │       │ to_thread(   │        │ index        │
  │           │       │  fetch_url)  │        │ .add_batch() │
  │ dedup     │       │  [urllib]    │        │              │
  │ visited   │       │              │        │ to_thread(   │
  │ → taskQ   │       │ parse_html() │        │  append_     │
  │           │       │  [html.     │        │  pdata)      │
  │ tracks    │       │   parser]    │        │              │
  │ in_flight │       │              │        │ to_thread(   │
  │           │       │ puts result  │        │  batch_      │
  │ checks    │       │  on resultsQ │        │  upsert_     │
  │ done      │       │              │        │  postings)   │
  │           │       │ puts ack     │        │              │
  │           │       │  on ackQ     │        └──────┬───────┘
  └──────────┘        └──────────────┘               │
       │  ▲                                           │
       │  └───────────────────────────────────────────┘
       │              writes to InvertedIndex
       │
       ▼
  ┌──────────────────────────────────────────────────────────────────────────┐
  │  InvertedIndex                                                            │
  │  _index: defaultdict[str, list[Posting]]   ← RWLock protected           │
  │  _indexed_urls: set[str]                   ← RWLock protected           │
  └──────────────────────────────┬───────────────────────────────────────────┘
                                  │  read lock
                                  ▼
  ┌──────────────────────────────────────────────────────────────────────────┐
  │  Flask Dashboard (daemon thread)                                          │
  │                                                                           │
  │  GET /api/search     → index.search(tokens) [read lock]                  │
  │  GET /api/metrics    → metrics_store.snapshot() [RLock]                  │
  │  POST /api/crawls    → manager.start_crawl() [thread-safe via asyncio    │
  │                         loop.call_soon_threadsafe()]                      │
  │  POST /api/crawls/id/stop   → manager.stop_crawl(id)                    │
  │  POST /api/crawls/id/resume → manager.resume_crawl(id)                  │
  └──────────────────────────────────────────────────────────────────────────┘
```

### 9.2 Cross-thread call pattern for Flask → asyncio

Flask route handlers run in Werkzeug's thread pool. To trigger asyncio operations (start/stop crawl) they must cross into the event loop thread:

```python
import asyncio

# In Flask route handler (worker thread):
future = asyncio.run_coroutine_threadsafe(
    manager.start_crawl(config),
    loop=app.config["event_loop"]
)
result = future.result(timeout=5.0)   # blocks the Flask thread until done
```

`app.config["event_loop"]` is the running event loop, passed in at app-factory time. The main.py stores `loop = asyncio.get_event_loop()` before calling `asyncio.run()`.

For read-only operations (`index.search`, `metrics_store.snapshot`), Flask threads call them directly — they are protected by `threading` locks, not asyncio locks.

---

## 10. Scoring Formula

**File:** `indexer/index.py`, function `_score(posting: Posting, token: str) -> float`

### 10.1 Per-token score

For each matching token in the query, a per-token score is computed for a given posting:

```
token_score = (term_freq × 10) + MATCH_BONUS − (depth × DEPTH_PENALTY)
```

With constants:
```python
MATCH_BONUS    = 1000   # flat bonus for any match
DEPTH_PENALTY  = 5      # subtract per depth level to prefer shallow pages
TITLE_BONUS    = 200    # added if in_title is True
URL_BONUS      = 50     # added if in_url is True
```

Full formula:
```python
def _score(posting: Posting, token: str) -> float:
    score  = (posting.term_freq * 10)
    score += MATCH_BONUS
    score -= (posting.depth * DEPTH_PENALTY)
    if posting.in_title:
        score += TITLE_BONUS
    if posting.in_url:
        score += URL_BONUS
    return float(score)
```

### 10.2 Multi-token aggregation

For a multi-token query, each URL accumulates scores across all matching tokens:

```python
# In InvertedIndex.search():
url_scores: dict[str, float] = defaultdict(float)
url_postings: dict[str, Posting] = {}

with self._rwlock.read_locked():
    for token in tokens:
        for posting in self._index.get(token, []):
            s = _score(posting, token)
            url_scores[posting.url] += s
            if posting.url not in url_postings or s > _score(url_postings[posting.url], token):
                url_postings[posting.url] = posting
```

### 10.3 SearchResult dataclass

```python
@dataclass
class SearchResult:
    url:        str
    origin_url: str
    depth:      int
    title:      str
    score:      float
    term_freq:  int     # max term_freq across all matched tokens for this URL
    snippet:    str = ""  # reserved, not populated
```

---

## 11. Key Design Decisions

### 11.1 asyncio + ThreadPoolExecutor instead of threads-only

**Decision:** Use a single asyncio event loop for the coordinator and worker coroutines; offload blocking I/O to `asyncio.to_thread()`.

**Rationale:**
- With N=5-20 workers, thread-per-worker is feasible, but coordination between workers (dedup, back-pressure) requires locks on the visited set and queue. With asyncio, the coordinator coroutine is the sole writer to `visited` and `overflow` — no locks needed there. This eliminates an entire class of bugs.
- `asyncio.Queue` provides built-in back-pressure via `put_nowait` / `QueueFull` without any explicit mutex.
- The GIL means Python threads cannot run CPU code truly in parallel anyway. asyncio cooperative scheduling gives the same concurrency for I/O-bound work with lower overhead (no OS thread context switch between coroutines on the same event loop).
- Blocking calls (urllib, file I/O) must still go to `to_thread()` to avoid blocking the event loop.

### 11.2 asyncio.Queue maxsize for back-pressure instead of semaphore

**Decision:** `asyncio.Queue(maxsize=N)` + overflow deque.

**Rationale:**
- A semaphore would limit concurrent workers but not bound the memory of the pending task list.
- A bounded queue naturally limits how many tasks are materialized in memory at once.
- The overflow deque separates "discovered but not yet queued" from "actively queued", allowing the coordinator to expose the `overflow_size` metric which specifically signals back-pressure (workers cannot keep up with discovery).

### 11.3 Coordinator owns visited set (no lock needed)

**Decision:** Only the coordinator coroutine reads from and writes to `visited: set[str]`.

**Rationale:**
- All URL deduplication is funneled through the coordinator via `discoveredQueue`. Workers never write to `visited` directly.
- In asyncio, only one coroutine runs at a time within the event loop. Since the coordinator holds `visited` locally and only touches it synchronously (no `await` between check and set), there is no concurrent access within the event loop thread. No lock is needed.
- This mirrors the Go coordinator pattern where a single goroutine owns the map.

### 11.4 RWLock instead of threading.Lock for the inverted index

**Decision:** Custom `RWLock` from `threading.Condition`.

**Rationale:**
- The dashboard handles concurrent search requests (`/api/search`). With a plain `Lock`, every search would block every other search — even though searches are purely read-only.
- `RWLock` allows arbitrarily many concurrent Flask threads to search simultaneously.
- The only writer is the Indexer coroutine, which runs `asyncio.to_thread(index.add_batch, ...)` — so the write lock is acquired from a thread pool thread, which is fully compatible with `threading.Condition`.
- `threading.RLock` would not solve this: it is a *reentrant* lock (same thread re-entry), not a readers-writer lock.

### 11.5 Flask in a daemon thread instead of an ASGI framework

**Decision:** Run Flask with `threaded=True` in a `threading.Thread(daemon=True)`.

**Rationale:**
- FastAPI/Starlette would require running a second asyncio event loop or sharing the main loop, significantly complicating the threading model.
- Flask with `threaded=True` spawns a thread per request — fine for dashboard traffic (low QPS).
- Flask is explicitly permitted by the assignment and is simpler to wire up alongside asyncio than any ASGI framework.
- `daemon=True` means the Flask thread dies automatically when the main process exits.

### 11.6 p.data as append-only flat file + SQLite for reliability

**Decision:** Write postings to both p.data (append) and SQLite during crawl; restore from p.data on startup, fall back to SQLite.

**Rationale:**
- p.data is fast to append (sequential write) and human-readable for debugging.
- SQLite with `(token, url)` primary key provides deduplication and efficient token-based lookup for bulk restore.
- Restoring from p.data is O(lines) with no SQL overhead — faster for large datasets.
- If p.data is corrupt or missing, SQLite acts as backup.
- This dual-write approach satisfies the assignment's requirement for p.data AND provides crash-recovery via SQLite.

### 11.7 html.parser subclass for link and text extraction

**Decision:** Subclass `html.parser.HTMLParser`, override `handle_starttag`, `handle_data`, `handle_endtag`.

**Rationale:**
- The assignment explicitly requires `html.parser` (stdlib) and forbids BeautifulSoup.
- A subclass approach is idiomatic Python and lets us maintain state (current tag, skip-list for script/style/noscript) cleanly across the callback-style parser API.
- We run the parse once and collect both links and text in a single pass.

### 11.8 Atomic session metrics flush every 2 seconds

**Decision:** A `db_sync_loop` coroutine wakes every 2 seconds and calls `asyncio.to_thread(update_session_metrics, ...)` to flush in-memory metrics to SQLite.

**Rationale:**
- Writing to SQLite on every page would serialize workers through the DB lock.
- 2-second flush interval means the dashboard is at most 2 seconds stale — acceptable for a progress monitor.
- The in-memory `MetricsStore` is always up-to-date for `/api/metrics`; only `crawl_sessions` table lags by up to 2 seconds.

---

## Appendix A: CrawlConfig and CrawlTask dataclasses

```python
# config.py
from dataclasses import dataclass, field

@dataclass
class CrawlConfig:
    origin_url:   str
    max_depth:    int   = 3
    max_urls:     int   = 0          # 0 = unlimited
    num_workers:  int   = 5
    queue_size:   int   = 10_000
    same_domain:  bool  = True
    http_timeout: float = 10.0       # seconds
    max_body:     int   = 1_048_576  # 1 MB
    data_dir:     str   = "data"
    port:         int   = 5000
```

```python
# crawler/session.py
import uuid, time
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
    id:               str   = field(default_factory=lambda: str(uuid.uuid4()))
    origin_url:       str   = ""
    max_depth:        int   = 3
    max_urls:         int   = 0
    num_workers:      int   = 5
    queue_size:       int   = 10_000
    same_domain:      bool  = True
    status:           SessionStatus = SessionStatus.QUEUED
    visited_count:    int   = 0
    queued_count:     int   = 0
    indexed_count:    int   = 0
    error_count:      int   = 0
    stop_reason:      str   = ""
    error_message:    str   = ""
    started_at:       float = field(default_factory=time.time)
    finished_at:      float | None = None
    saved_queue_count: int  = 0

@dataclass
class CrawlTask:
    url:        str
    origin_url: str
    depth:      int

@dataclass
class PageRecord:
    url:         str
    origin_url:  str
    depth:       int
    title:       str
    body_text:   str
    links:       list[str]
    status_code: int
    error_msg:   str = ""
```

---

## Appendix B: Tokenizer specification

```python
# indexer/tokenizer.py
import re

STOP_WORDS: frozenset[str] = frozenset({
    "a","about","above","after","again","against","all","am","an","and","any","are",
    "aren't","as","at","be","because","been","before","being","below","between",
    "both","but","by","can't","cannot","could","couldn't","did","didn't","do","does",
    "doesn't","doing","don't","down","during","each","few","for","from","further",
    "get","got","had","hadn't","has","hasn't","have","haven't","having","he","he'd",
    "he'll","he's","her","here","here's","hers","herself","him","himself","his","how",
    "how's","i","i'd","i'll","i'm","i've","if","in","into","is","isn't","it","it's",
    "its","itself","let's","me","more","most","mustn't","my","myself","no","nor","not",
    "of","off","on","once","only","or","other","ought","our","ours","ourselves","out",
    "over","own","same","shan't","she","she'd","she'll","she's","should","shouldn't",
    "so","some","such","than","that","that's","the","their","theirs","them","themselves",
    "then","there","there's","these","they","they'd","they'll","they're","they've",
    "this","those","through","to","too","under","until","up","very","was","wasn't",
    "we","we'd","we'll","we're","we've","were","weren't","what","what's","when",
    "when's","where","where's","which","while","who","who's","whom","why","why's",
    "will","with","won't","would","wouldn't","you","you'd","you'll","you're","you've",
    "your","yours","yourself","yourselves",
})

_TOKEN_RE = re.compile(r"[^a-z0-9]+")

def tokenize(text: str) -> list[str]:
    """
    Lowercase, split on non-alphanumeric, remove tokens < 2 chars, remove stop words.
    Returns list of tokens (may contain duplicates; use Counter for frequencies).
    """
    lowered = text.lower()
    raw = _TOKEN_RE.split(lowered)
    return [t for t in raw if len(t) >= 2 and t not in STOP_WORDS]
```

---

## Appendix C: HTMLLinkParser specification

```python
# crawler/parser.py
from html.parser import HTMLParser
from urllib.parse import urljoin, urlparse, urlunparse
import re

_SKIP_TAGS = frozenset({"script", "style", "noscript", "head"})
_BINARY_EXTS = frozenset({
    ".pdf",".jpg",".jpeg",".png",".gif",".svg",".webp",".ico",
    ".mp4",".mp3",".avi",".mov",".zip",".tar",".gz",".exe",".dmg",
    ".css",".js",".woff",".woff2",".ttf",".eot",
})

class HTMLLinkParser(HTMLParser):
    def __init__(self, base_url: str):
        super().__init__()
        self.base_url  = base_url
        self.links:    list[str] = []
        self.title:    str = ""
        self.text_parts: list[str] = []
        self._in_title  = False
        self._skip_depth = 0     # incremented on entering skip tag, decremented on exit

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        if tag in _SKIP_TAGS:
            self._skip_depth += 1
            return
        if tag == "title":
            self._in_title = True
            return
        if tag == "a" and self._skip_depth == 0:
            attr_dict = dict(attrs)
            href = attr_dict.get("href") or attr_dict.get("HREF", "")
            if href:
                full = normalise_url(urljoin(self.base_url, href))
                if full:
                    self.links.append(full)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in _SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
        if tag == "title":
            self._in_title = False

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title += data
        elif self._skip_depth == 0:
            stripped = data.strip()
            if stripped:
                self.text_parts.append(stripped)

    @property
    def body_text(self) -> str:
        return " ".join(self.text_parts)


def normalise_url(url: str) -> str:
    """
    Lowercase scheme and host, strip fragment, strip trailing slash from path,
    reject non-http(s) schemes and binary extensions.
    Returns empty string if URL should be rejected.
    """
    try:
        p = urlparse(url)
    except Exception:
        return ""
    if p.scheme not in ("http", "https"):
        return ""
    path = p.path.rstrip("/") or "/"
    ext = path.rsplit(".", 1)[-1].lower() if "." in path.split("/")[-1] else ""
    if f".{ext}" in _BINARY_EXTS:
        return ""
    normalised = urlunparse((
        p.scheme.lower(),
        p.netloc.lower(),
        path,
        p.params,
        p.query,
        "",       # strip fragment
    ))
    return normalised
```

---

## Appendix D: Signal handling and graceful shutdown

```python
# main.py (signal section)
import signal, asyncio

async def shutdown(loop: asyncio.AbstractEventLoop, manager: CrawlManager) -> None:
    """Called on SIGINT or SIGTERM."""
    print("\nShutdown signal received. Draining in-flight tasks...")
    await manager.stop_all(reason="SIGINT")     # sets all sessions to stopped, flushes queue to SQLite
    # Cancel remaining tasks
    tasks = [t for t in asyncio.all_tasks(loop) if t is not asyncio.current_task()]
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    loop.stop()

def install_signal_handlers(loop: asyncio.AbstractEventLoop, manager: CrawlManager) -> None:
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(
            sig,
            lambda: asyncio.create_task(shutdown(loop, manager))
        )
```

On Windows, `loop.add_signal_handler` is not available for `SIGTERM`. Use `signal.signal(signal.SIGTERM, handler)` with a threading event as fallback, and catch `KeyboardInterrupt` in the `asyncio.run()` call.

---

*End of Architecture Specification*
