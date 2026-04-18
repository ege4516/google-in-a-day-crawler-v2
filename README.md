# Python Web Crawler and Search Engine

A concurrent web crawler and real-time search engine built entirely with the Python standard library. Uses a single asyncio event loop, a coordinator pattern for back-pressure and deduplication, a writer-preference `RWLock` for concurrent search during indexing, and a Flask dashboard served from a daemon thread.

Python 3.11+ required. No third-party crawler or search libraries are used — only `urllib`, `html.parser`, `sqlite3`, `asyncio`, and `threading`.

---

## Architecture

### Concurrency Model

```
Main Thread (asyncio event loop)
│
├── asyncio.Task: Coordinator
│     ├── Owns visited: set[str]     (sole writer — no lock needed)
│     ├── Owns overflow: deque[CrawlTask]
│     ├── Drains overflow → taskQueue (put_nowait, non-blocking)
│     └── Reads discoveredQueue, deduplicates, enqueues
│
├── asyncio.Task × N: Worker coroutines
│     ├── await taskQueue.get()
│     ├── asyncio.to_thread(fetch_url)   → ThreadPoolExecutor thread
│     ├── parse HTML with HTMLLinkParser  (cpu-light, done in async)
│     ├── await resultsQueue.put(PageRecord)
│     └── put_nowait(url) onto discoveredQueue and ackQueue
│
├── asyncio.Task: Indexer
│     ├── await resultsQueue.get()
│     ├── tokenize() — pure Python, no I/O
│     ├── asyncio.to_thread(index.add_batch)   → acquires write lock
│     ├── asyncio.to_thread(append_pdata)      → sequential file append
│     └── asyncio.to_thread(batch_upsert_postings)
│
├── asyncio.Task: DB sync (every 2 s)
│     └── asyncio.to_thread(update_session_metrics)
│
└── Background daemon Thread: Flask dashboard
      ├── GET /api/search  → index.search()   [acquires read lock]
      └── GET /api/metrics → metrics_store.snapshot()  [RLock]
```

### Queue Topology and Back-Pressure

```
Coordinator
  │  taskQueue:      asyncio.Queue[CrawlTask]   maxsize=config.queue_size (default 10 000)
  │                  ← back-pressure layer 1
  │
  ▼
Workers × N
  │  resultsQueue:   asyncio.Queue[PageRecord]  maxsize=num_workers × 2
  ▼
Indexer
  │  writes → InvertedIndex  (RWLock protected)
  │  writes → data/storage/p.data  (append, thread-safe by single-writer discipline)
  └  writes → data/crawler.db      (SQLite WAL, batched)

discoveredQueue:  asyncio.Queue[CrawlTask]      maxsize=num_workers × 4
ackQueue:         asyncio.Queue[str]            maxsize=num_workers × 2

overflow:         collections.deque[CrawlTask]  ← back-pressure layer 2
                  (unbounded, local to coordinator; drained into taskQueue opportunistically)
```

### Key Design Decisions

**Coordinator pattern — no lock on `visited`**
Only the coordinator coroutine reads from and writes to `visited: set[str]`. Workers never touch `visited` directly; they send all discovered URLs to `discoveredQueue`, and the coordinator deduplicates. Because asyncio cooperative scheduling guarantees that only one coroutine runs at a time within the event loop thread, and the coordinator never `await`s between checking and setting `visited`, no lock is needed. This mirrors the single-goroutine-owns-the-map pattern common in Go.

**asyncio + ThreadPoolExecutor instead of threads-only**
With N=5-20 workers, thread-per-worker is feasible, but coordination (dedup, back-pressure) requires locks on `visited` and `queue`. With asyncio, the coordinator owns those structures exclusively — no locks, no deadlocks. The GIL means Python threads cannot run CPU code truly in parallel anyway; asyncio cooperative scheduling gives equivalent I/O concurrency with lower overhead. Blocking calls (`urllib`, file I/O) are offloaded via `asyncio.to_thread()`.

**Two-layer back-pressure**
Layer 1: `asyncio.Queue(maxsize=queue_size)`. The coordinator uses `put_nowait` and catches `QueueFull` — it never blocks on `await put()`. Layer 2: an `overflow: deque`. Tasks that cannot enter `taskQueue` wait in the deque and are drained at the top of every coordinator iteration, before reading from `discoveredQueue`. When `overflow_size > 0`, the `/api/metrics` `back_pressure` field is `true`.

**Design Note: Concurrent Search During Indexing**

The in-memory inverted index is guarded by a writer-preference `RWLock` built from `threading.Condition`. The `RWLock` allows arbitrarily many concurrent Flask threads to call `index.search()` at the same time (each acquires a read lock), while the indexer coroutine acquires the write lock only during `index.add_batch()`. A plain `threading.Lock` would serialize all search requests against each other; `threading.RLock` is reentrant-same-thread, not multi-reader. Only a true readers-writer lock enables "search while indexing" without serialization.

```
Flask thread 1 ──► index.search()  [acquire_read]  ─┐
Flask thread 2 ──► index.search()  [acquire_read]  ─┤── run concurrently
Flask thread 3 ──► index.search()  [acquire_read]  ─┘

Indexer coroutine ──► index.add_batch()  [acquire_write]  ── blocks until all readers done
                                                            ── new readers block while writer waits
```

---

## Project Structure

```
crawler-v2/
├── main.py                    Entry point: CLI, signal handling, wires all components
├── config.py                  CrawlConfig dataclass + argparse-based parse_args()
├── arch_spec.md               Architecture specification (source of truth)
│
├── crawler/
│   ├── coordinator.py         CrawlManager + _coordinator_loop + _indexer_loop + run_crawl
│   ├── worker.py              worker_loop + fetch_url (urllib, thread-safe)
│   ├── parser.py              HTMLLinkParser + normalise_url
│   └── session.py             CrawlSession, CrawlTask, PageRecord, SessionStatus
│
├── indexer/
│   ├── index.py               InvertedIndex (RWLock, add_batch, search, restore_from_pdata)
│   ├── tokenizer.py           tokenize() + STOP_WORDS frozenset
│   ├── postings.py            Posting dataclass + load_pdata / append_pdata / save_pdata
│   └── rwlock.py              RWLock from threading.Condition (writer-preference)
│
├── storage/
│   ├── db.py                  Database class + module-level helpers + SQLite schema DDL
│   └── p.data                 Flat-file postings store (created at runtime)
│
├── dashboard/
│   ├── app.py                 Flask application factory (create_app)
│   ├── routes.py              All Flask route handlers (register_routes)
│   ├── metrics.py             Metrics dataclass + MetricsStore (threading.RLock)
│   └── templates/
│       └── index.html         Single-page dashboard (Search / Create / Status tabs)
│
├── tests/
│   ├── test_tokenizer.py
│   ├── test_parser.py
│   ├── test_index.py
│   ├── test_rwlock.py
│   ├── test_coordinator.py
│   └── test_api.py
│
└── data/                      Created at runtime
    ├── crawler.db             SQLite database
    └── storage/
        └── p.data             Flat-file postings
```

---

## How to Run

### Requirements

```
Python 3.11+
Flask
```

### Install

```bash
pip install flask
```

### Help

```bash
python main.py --help
```

```
usage: crawler [--origin URL] [--depth N] [--max-urls N] [--workers N]
               [--queue-size N] [--same-domain | --no-same-domain]
               [--timeout SECONDS] [--max-body BYTES]
               [--data-dir PATH] [--port PORT]

Python web crawler and search engine

options:
  --origin URL        Seed URL to start crawling from (leave empty for dashboard only)
  --depth N           Maximum crawl depth from seed URL (default: 3)
  --max-urls N        Maximum URLs to crawl, 0 = unlimited (default: 0)
  --workers N         Number of concurrent async worker coroutines (default: 5)
  --queue-size N      asyncio.Queue maxsize for task queue (default: 10000)
  --same-domain       Restrict crawl to seed domain (default: True)
  --no-same-domain    Allow cross-domain crawling
  --timeout SECONDS   Per-request HTTP timeout in seconds (default: 10.0)
  --max-body BYTES    Maximum response body to read (default: 1048576)
  --data-dir PATH     Directory for crawler.db and p.data (default: data)
  --port PORT         Port for Flask dashboard (default: 5000)
```

### Example Commands

Start the dashboard only (no initial crawl):
```bash
python main.py
```

Crawl a site to depth 3 with 10 workers:
```bash
python main.py --origin https://example.com --depth 3 --workers 10
```

Crawl to depth 5, cap at 1000 URLs, cross-domain allowed:
```bash
python main.py --origin https://docs.python.org --depth 5 --max-urls 1000 --no-same-domain
```

Use a custom data directory and port:
```bash
python main.py --origin https://example.com --data-dir /tmp/crawl --port 8080
```

Then open `http://localhost:5000` (or your chosen port) in a browser.

---

## API Reference

All endpoints return `Content-Type: application/json`. No authentication is required.

---

### GET /

Returns the HTML dashboard (`dashboard/templates/index.html`). Tabs: Search, Create Crawler, Crawler Status.

---

### GET /api/metrics

Returns a snapshot of the global metrics for all active crawl sessions.

**Response 200:**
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

`back_pressure` is `true` when `overflow_size > 0` (workers cannot keep up with URL discovery). `uptime_seconds` is computed on read as `time.time() - start_time`.

---

### GET /api/search

Search the inverted index.

**Query parameters:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `q` | string | required | URL-encoded search query |
| `k` | int | 20 | Maximum results to return |
| `sort` | string | `relevance` | Sort order: `relevance`, `depth`, or `frequency` |

**Sort modes:**
- `relevance`: score descending (default)
- `depth`: depth ascending, then score descending
- `frequency`: `term_freq` descending, then score descending

**Scoring formula** (per token per URL, accumulated across all query tokens):
```
score = (term_freq × 10) + 1000 - (depth × 5) + 200 (if in_title) + 50 (if in_url)
```

**Response 200:**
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

**Response 400** (missing or empty `q`):
```json
{"error": "query parameter 'q' is required"}
```

---

### GET /api/crawls

List all crawl sessions, newest first.

**Response 200:**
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
      "finished_at": null,
      "saved_queue_count": 0
    }
  ]
}
```

**Session status values:** `queued`, `running`, `completed`, `stopped`, `failed`

---

### POST /api/crawls

Create and start a new crawl session.

**Request body (JSON):**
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

Only `origin_url` is required. All other fields default to their `CrawlConfig` values.

**Response 201:**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "running"
}
```

**Response 400** (missing or invalid `origin_url`):
```json
{"error": "origin_url is required and must be a valid http/https URL"}
```

---

### GET /api/crawls/\<id\>

Get a single session by UUID.

**Response 200:** Same shape as a single element in the `sessions` array above.

**Response 404:**
```json
{"error": "session not found"}
```

---

### POST /api/crawls/\<id\>/stop

Stop a running crawl. The coordinator drains in-flight work and saves the pending queue to SQLite for resume.

**Response 200:**
```json
{"status": "stopped", "saved_queue_count": 238}
```

**Response 404:** `{"error": "session not found"}`

**Response 409** (session not in `running` state):
```json
{"error": "session is not in running state"}
```

---

### POST /api/crawls/\<id\>/resume

Resume a stopped crawl. Creates a new session, restores the saved queue from SQLite, and starts crawling.

**Response 200:**
```json
{"status": "running", "restored_queue_count": 238}
```

**Response 404:** `{"error": "session not found"}`

**Response 409** (session not in `stopped` state):
```json
{"error": "session cannot be resumed (status: completed)"}
```

---

### DELETE /api/crawls/completed

Delete all sessions with status `completed` from the database. Cascades to `session_visited_urls` and `queue` tables.

**Response 200:**
```json
{"deleted": 4}
```

---

## p.data Format

The flat-file postings store (`data/storage/p.data`) uses one line per token-URL pair:

```
<token> <url> <origin_url> <depth> <term_freq> <flags>
```

| Field | Type | Example |
|-------|------|---------|
| `token` | str | `asyncio` |
| `url` | str | `https://docs.python.org/3/library/asyncio.html` |
| `origin_url` | str | `https://docs.python.org` |
| `depth` | int | `1` |
| `term_freq` | int | `23` |
| `flags` | str | `11` (char 0 = `in_title`, char 1 = `in_url`; `1`=true, `0`=false) |

Example lines:
```
python https://docs.python.org/3/tutorial/ https://docs.python.org 0 14 10
asyncio https://docs.python.org/3/library/asyncio.html https://docs.python.org 1 23 11
queue https://docs.python.org/3/library/asyncio-queue.html https://docs.python.org 2 8 01
```

On startup, `p.data` is read first; if absent, the `postings` SQLite table is used as fallback. At shutdown, `p.data` is compacted with an atomic rename (`save_pdata` writes to `.tmp` then `os.replace`).

---

## SQLite Schema

Database at `data/crawler.db`. WAL mode, 5000 ms busy timeout, foreign keys enabled.

| Table | Purpose |
|-------|---------|
| `crawl_sessions` | Session metadata and aggregate counters |
| `session_visited_urls` | Per-session visited URL set (for resume) |
| `queue` | Persisted task queue (for resume) |
| `documents` | Crawled page records (title, body text, status code) |
| `postings` | Inverted index mirror (restore fallback when p.data absent) |

---

## How to Run Tests

```bash
python -m pytest tests/ -v
```

Individual test modules:
```bash
python -m pytest tests/test_tokenizer.py -v
python -m pytest tests/test_parser.py -v
python -m pytest tests/test_index.py -v
python -m pytest tests/test_rwlock.py -v
python -m pytest tests/test_coordinator.py -v
python -m pytest tests/test_api.py -v
```

---

## Known Limitations

- **No `robots.txt` compliance.** The crawler does not fetch or respect `robots.txt`. Do not crawl sites without permission.
- **No JavaScript rendering.** Pages that render content via JavaScript are crawled as their raw HTML only. Dynamic content is not visible to the crawler or indexer.
- **Single-process only.** The coordinator, workers, and indexer all run in one OS process. Horizontal scaling requires a distributed task queue (see `recommendation.md`).
- **No rate limiting.** The crawler sends requests as fast as workers can process them. There is no per-domain request throttling or delay.
- **In-memory index.** The inverted index lives entirely in RAM. For large crawls, this may exceed available memory. There is no automatic eviction or disk spill.
- **No snippet generation.** `SearchResult.snippet` is always an empty string. Snippet extraction from `documents.body_text` is not implemented.
- **No content deduplication.** The crawler deduplicates by URL only. Two URLs with identical content are both indexed separately.
- **No SSL certificate verification bypass toggle.** The default SSL context is used; sites with self-signed certificates will fail with `SSLError`.
- **Title not stored in p.data.** On restore from `p.data`, `Posting.title` is set to `""`. The title is available in the `documents` SQLite table but is not re-populated in the restored index.
