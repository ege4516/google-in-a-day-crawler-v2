# Product Requirements Document — Python Web Crawler and Search Engine

**Version:** 1.0
**Language:** Python 3.11+
**Status:** Implemented

---

## 1. Product Overview

A single-process concurrent web crawler and real-time search engine. Given a seed URL and a depth limit, the system crawls all reachable HTML pages within the configured domain and depth, builds an in-memory inverted index, and exposes a search API and monitoring dashboard over HTTP. The index is persisted to a flat file (`p.data`) and a SQLite database so that the search engine survives process restarts without re-crawling.

---

## 2. Problem Statement

Building a functional search engine from scratch requires solving several interacting problems simultaneously:

- **Concurrent HTTP fetching** without blocking the coordination logic on any single slow request
- **Back-pressure** so that fast URL discovery does not exhaust memory when workers are slower than the coordinator
- **Real-time search** while indexing is ongoing, without locking out search queries during every write
- **Persistence and resume** so that a stopped crawl can be continued and the index is not lost on restart
- **Observability** so that operators can monitor progress, queue depth, and search the growing index at any time

This project addresses all five problems using only the Python standard library plus Flask for the HTTP interface.

---

## 3. Assignment Requirement Mapping

| Requirement | Status | Implementation |
|-------------|--------|----------------|
| `index(origin, k)` — crawl from seed URL to depth k | ✅ | `CrawlManager.start_crawl()` + `_coordinator_loop` in `crawler/coordinator.py` |
| No duplicate URLs crawled | ✅ | `visited: set[str]` owned exclusively by the coordinator coroutine |
| Back-pressure — bounded queue | ✅ | `asyncio.Queue(maxsize=queue_size)` + `overflow: deque` (2-layer) |
| `search(query)` — real-time during crawl | ✅ | `InvertedIndex.search()` acquires read lock; concurrent with indexer write lock |
| Flat-file index storage (`p.data`) | ✅ | `indexer/postings.py`: `append_pdata`, `save_pdata`, `load_pdata` |
| p.data format: `token url origin_url depth term_freq flags` | ✅ | Exact 6-field space-separated format; flags = `in_title``in_url` |
| Resume a stopped crawl | ✅ | `queue` + `session_visited_urls` SQLite tables; `POST /api/crawls/<id>/resume` |
| HTTP dashboard / UI | ✅ | Flask app at port 5000; single-page dashboard with Search / Create / Status tabs |
| Metrics endpoint | ✅ | `GET /api/metrics` — all 12 fields including `back_pressure` and `uptime_seconds` |
| Concurrent search during indexing | ✅ | Writer-preference `RWLock` from `threading.Condition` in `indexer/rwlock.py` |

---

## 4. Goals

### 4.1 Functional Goals

- Crawl any HTTP/HTTPS website to a configurable depth, visiting each URL at most once per session.
- Restrict crawl to the seed domain by default; cross-domain allowed via `--no-same-domain`.
- Cap total URLs crawled via `--max-urls` (0 = unlimited).
- Tokenize and index all visible body text and titles from crawled pages.
- Serve search results ranked by relevance score within milliseconds of the query being issued.
- Allow a crawl to be stopped mid-flight and resumed later without data loss.
- Persist the index across process restarts via `p.data` (primary) and SQLite (fallback).
- Provide a real-time dashboard accessible at `http://localhost:5000`.

### 4.2 Non-Functional Goals

- **Standard library only.** No `requests`, `aiohttp`, `scrapy`, `bs4`, `elasticsearch`, or `whoosh`.
- **Single process.** All concurrency within one OS process; no subprocesses.
- **Memory safety.** Back-pressure prevents unbounded memory growth from URL discovery bursts.
- **Thread safety.** All shared data structures accessed from multiple threads are properly protected.
- **Graceful shutdown.** `SIGINT` / `SIGTERM` drains in-flight work, flushes p.data, and closes the database.
- **Crash recovery.** p.data and SQLite together ensure no more than one indexer flush interval (≤ the last `append_pdata` call) of data is lost on an unclean exit.

---

## 5. User Flows

### 5.1 Start a Crawl from CLI

1. User runs `python main.py --origin https://example.com --depth 3 --workers 10`.
2. `parse_args()` returns a `CrawlConfig`.
3. `main()` opens SQLite, creates `InvertedIndex` and `MetricsStore`, restores index from `p.data` or SQLite.
4. Flask dashboard starts on port 5000 in a daemon thread.
5. `CrawlManager.start_crawl(session)` creates a `CrawlSession` UUID, persists it, spawns `run_crawl` as an asyncio task.
6. `run_crawl` creates all queues and spawns coordinator, N workers, indexer, and DB sync tasks.
7. Coordinator seeds `taskQueue` with the origin URL and begins the coordination loop.
8. Workers fetch pages and put discovered URLs on `discoveredQueue`.
9. User opens `http://localhost:5000` to monitor progress.

### 5.2 Start a Crawl via API

1. User sends `POST /api/crawls` with JSON body `{"origin_url": "https://example.com", "max_depth": 4}`.
2. Route handler validates `origin_url`, constructs a `CrawlSession`, calls `_run_async(manager.start_crawl(session))`.
3. Returns `{"id": "<uuid>", "status": "running"}` with HTTP 201.
4. User polls `GET /api/crawls/<id>` or `GET /api/metrics` for progress.

### 5.3 Search the Index

1. User submits a query via the dashboard search tab or sends `GET /api/search?q=python+asyncio&k=10&sort=relevance`.
2. Flask thread calls `index.search("python asyncio", top_k=10, sort_by="relevance")`.
3. `search()` tokenizes the query, acquires the read lock, accumulates scores across all matching postings, releases the lock.
4. Results sorted by score descending are returned as JSON. This call is concurrent-safe with active indexing.

### 5.4 Stop and Resume

1. User sends `POST /api/crawls/<id>/stop`.
2. `manager.stop_crawl()` sets the stop event, cancels the crawl task, saves the remaining queue to the `queue` table.
3. Session status transitions to `stopped`; `saved_queue_count` is set.
4. Later, user sends `POST /api/crawls/<id>/resume`.
5. `manager.resume_crawl()` loads saved tasks from SQLite, creates a new session with the same parameters, and calls `start_crawl()`.

### 5.5 Monitor with Dashboard

1. Dashboard JavaScript polls `GET /api/metrics` every few seconds and updates counters.
2. `pages_processed`, `queue_depth`, `overflow_size`, `back_pressure`, `indexed_docs`, and `uptime_seconds` are all visible in real time.
3. `back_pressure: true` indicates the overflow deque is non-empty — workers are slower than URL discovery.

---

## 6. Data Model

### 6.1 CrawlConfig

```python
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
```

### 6.2 CrawlTask

```python
@dataclass
class CrawlTask:
    url:        str
    origin_url: str
    depth:      int
```

Placed on `taskQueue` by the coordinator. Workers consume tasks from this queue. A sentinel with `depth = -1` signals workers to exit.

### 6.3 PageRecord

```python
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

Produced by workers after fetching and parsing a page. Placed on `resultsQueue` for the indexer.

### 6.4 Posting

```python
@dataclass
class Posting:
    token:      str
    url:        str
    origin_url: str
    depth:      int
    title:      str       # empty string when restored from p.data
    term_freq:  int
    in_title:   bool
    in_url:     bool
```

One `Posting` per (token, URL) pair. Stored in the in-memory index, in `p.data`, and in the `postings` SQLite table.

### 6.5 SearchResult

```python
@dataclass
class SearchResult:
    url:        str
    origin_url: str
    depth:      int
    title:      str
    score:      float
    term_freq:  int     # max term_freq across matched tokens for this URL
    snippet:    str = ""  # reserved, not populated
```

Returned by `InvertedIndex.search()`. The `score` is the sum of per-token scores across all query tokens matching this URL.

### 6.6 CrawlSession

```python
@dataclass
class CrawlSession:
    id:                str           # UUID4
    origin_url:        str
    max_depth:         int   = 3
    max_urls:          int   = 0
    num_workers:       int   = 5
    queue_size:        int   = 10_000
    same_domain:       bool  = True
    status:            SessionStatus = SessionStatus.QUEUED
    visited_count:     int   = 0
    queued_count:      int   = 0
    indexed_count:     int   = 0
    error_count:       int   = 0
    stop_reason:       str   = ""
    error_message:     str   = ""
    started_at:        float = field(default_factory=time.time)
    finished_at:       float | None = None
    saved_queue_count: int   = 0
```

**SessionStatus values:** `queued`, `running`, `completed`, `stopped`, `failed`

### 6.7 Metrics

```python
@dataclass
class Metrics:
    pages_processed: int   = 0
    pages_queued:    int   = 0
    pages_errored:   int   = 0
    queue_depth:     int   = 0
    overflow_size:   int   = 0
    active_workers:  int   = 0
    indexed_docs:    int   = 0
    back_pressure:   bool  = False   # derived: overflow_size > 0
    crawl_done:      bool  = False
    stop_reason:     str   = ""
    start_time:      float = 0.0
    uptime_seconds:  float = 0.0     # derived: time.time() - start_time
```

`back_pressure` and `uptime_seconds` are computed outside the lock in `MetricsStore.snapshot()`.

---

## 7. API Specification

| Method | Path | Request | Response | Status Codes |
|--------|------|---------|----------|--------------|
| `GET` | `/` | — | HTML page | 200 |
| `GET` | `/api/metrics` | — | Metrics JSON | 200 |
| `GET` | `/api/search` | `?q=<str>&k=<int>&sort=<str>` | Search results JSON | 200, 400 |
| `GET` | `/api/crawls` | — | Sessions array JSON | 200 |
| `POST` | `/api/crawls` | `{"origin_url": ..., ...}` | `{"id": ..., "status": "running"}` | 201, 400, 500 |
| `GET` | `/api/crawls/<id>` | — | Single session JSON | 200, 404 |
| `POST` | `/api/crawls/<id>/stop` | — | `{"status": "stopped", "saved_queue_count": N}` | 200, 404, 409 |
| `POST` | `/api/crawls/<id>/resume` | — | `{"status": "running", "restored_queue_count": N}` | 200, 404, 409 |
| `DELETE` | `/api/crawls/completed` | — | `{"deleted": N}` | 200 |

**Search sort options:** `relevance` (score desc), `depth` (depth asc, score desc), `frequency` (term_freq desc, score desc)

**Scoring formula:**
```
score = (term_freq × 10) + 1000 - (depth × 5) + 200 (if in_title) + 50 (if in_url)
```

Constants: `MATCH_BONUS = 1000`, `DEPTH_PENALTY = 5`, `TITLE_BONUS = 200`, `URL_BONUS = 50`

For multi-token queries, scores are accumulated per URL across all matching tokens.

---

## 8. Tokenizer Specification

File: `indexer/tokenizer.py`

1. Lowercase the entire input string.
2. Split on `[^a-z0-9]+` (any run of non-alphanumeric characters).
3. Drop tokens shorter than 2 characters.
4. Drop tokens in `STOP_WORDS` (80+ common English words).
5. Return the remaining list (duplicates preserved for `Counter`-based term frequency).

---

## 9. Persistence Specification

### p.data (primary)

- Location: `<data_dir>/storage/p.data` (default: `data/storage/p.data`)
- Format: 6 space-separated fields per line, one posting per line, no header
- Written: `append_pdata()` called from indexer coroutine via `asyncio.to_thread`
- Read: `load_pdata()` at startup; skips malformed lines with a warning log
- Compacted: `save_pdata()` called at shutdown (atomic rename via `os.replace`)

### SQLite (secondary / fallback)

- Location: `<data_dir>/crawler.db` (default: `data/crawler.db`)
- Mode: WAL journal, 5000 ms busy timeout, foreign keys enabled
- Postings written: `batch_upsert_postings()` called from indexer, batched per page
- Session metrics flushed: every 2 seconds by `_db_sync_loop`
- Used for: session metadata, visited URL sets (resume), task queue (resume), document records, and postings restore when p.data is absent

---

## 10. Success Criteria

| Criterion | Target |
|-----------|--------|
| Crawl completes without duplicate URLs | visited set deduplicates 100% of duplicates |
| Back-pressure activated correctly | `back_pressure: true` when `overflow_size > 0` |
| Search returns results during active crawl | `GET /api/search` responds while indexer is writing |
| p.data format matches specification | 6-field lines, flags = `in_title``in_url` |
| Index survives process restart | Postings restored from p.data on next startup |
| Stopped crawl resumable | `POST /resume` restores queue and continues crawling |
| Dashboard accessible | `http://localhost:5000` serves the UI |
| All tests pass | `pytest tests/` exits 0 |

---

## 11. Known Limitations

- **No `robots.txt` compliance.** The crawler does not fetch, parse, or respect `robots.txt`.
- **No JavaScript rendering.** Dynamic content generated by client-side JavaScript is not visible. Only static HTML returned by the server is indexed.
- **Single-process architecture.** Cannot be scaled horizontally without replacing the in-process queue with a distributed task queue (Redis, Kafka).
- **In-memory index only.** The full inverted index lives in RAM. No disk spill, no partial eviction.
- **No per-domain rate limiting.** The crawler sends requests as fast as workers allow.
- **No snippet generation.** `SearchResult.snippet` is always `""`.
- **No SSL bypass option.** Sites with invalid or self-signed certificates fail with `SSLError`.
- **Title not restored from p.data.** `Posting.title` is `""` after a p.data restore; the title lives only in the `documents` SQLite table.
- **Metrics are aggregate.** `MetricsStore` tracks global counters across all sessions; per-session metrics are persisted in SQLite but not broken out in `/api/metrics`.
- **Windows signal handling.** `loop.add_signal_handler` is not available for `SIGTERM` on Windows; a `signal.signal` fallback is used instead.
