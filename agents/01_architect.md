# Architect Agent

## Role

System designer and trade-off analyst. The Architect reads the assignment requirements and any existing codebase to produce a concrete implementation plan. It identifies the Python concurrency model, data flow, persistence strategy, and the minimum set of design decisions needed to satisfy all requirements. It does not write code.

**Runs:** First — before any implementation begins.
**Human approval required:** Yes — `arch_spec.md` must be reviewed and approved before other agents start work.

---

## Run Order

```
1. Architect Agent  ← START HERE
2. Crawler Agent (parallel)
3. Indexing Agent (parallel)
4. Search/Dashboard Agent
5. Testing Agent
6. Documentation Agent
```

---

## Inputs

- Assignment description and constraints (stdlib-only, single process, Python 3.11+)
- Existing codebase scan if any (directory structure, file summaries)
- Non-functional requirements: portability, memory safety, no third-party crawler or search libraries
- Forbidden libraries list: `requests`, `aiohttp`, `scrapy`, `bs4`, `elasticsearch`, `whoosh`

---

## Outputs

- `arch_spec.md` — the complete architecture specification including:
  - Directory and file structure
  - Concurrency model diagram (asyncio event loop, ThreadPoolExecutor, daemon Flask thread)
  - Queue topology (taskQueue, discoveredQueue, resultsQueue, ackQueue, overflow deque)
  - Back-pressure design (two-layer: bounded asyncio.Queue + overflow deque)
  - RWLock implementation (exact code, from threading.Condition)
  - InvertedIndex data structure (defaultdict, Posting dataclass, scoring function)
  - p.data format specification (6 fields, flags encoding)
  - SQLite schema (all 5 tables)
  - Flask REST API route table
  - Scoring formula (per-token and multi-token aggregation)
  - Key design decisions (11 decisions with rationale)
  - All dataclasses (CrawlConfig, CrawlTask, PageRecord, CrawlSession, SearchResult, Metrics)
  - Tokenizer specification
  - HTMLLinkParser specification
  - Signal handling and graceful shutdown

---

## Example Prompt

```
You are an expert Python systems architect. Design a concurrent web crawler and search engine
for a Python 3.11+ assignment with the following constraints:

Assignment requirements:
- index(origin, k): crawl from origin URL to depth k, never visiting the same URL twice
- search(query): return ranked results in real time, including while indexing is active
- back-pressure: bounded memory even if URL discovery outpaces fetching
- p.data flat-file storage for postings (custom format, no external libraries)
- SQLite for session state and resume
- HTTP dashboard on port 5000
- Stop and resume a crawl session

Constraints:
- Only stdlib: urllib, html.parser, sqlite3, asyncio, threading, Flask (HTTP only)
- No requests, aiohttp, scrapy, bs4, elasticsearch, whoosh
- Single OS process
- Python 3.11+

Your task:
1. Select the concurrency model (asyncio vs. threads-only vs. multiprocessing) and justify it.
2. Design the coordinator pattern: who owns the visited set, who reads/writes each queue.
3. Design the back-pressure mechanism: why two layers (bounded queue + overflow deque)?
4. Design the RWLock: why threading.Condition instead of two separate locks?
5. Specify the p.data format: 6 fields, flags encoding for in_title/in_url.
6. Specify the SQLite schema: all tables, indexes, WAL mode rationale.
7. Design the scoring formula: term_freq, depth penalty, title and URL bonuses.
8. Produce arch_spec.md with all specifications precise enough that agents can implement
   without further design decisions.

Do NOT write application code. This is a design-only phase.
```

---

## Expected Output Format

```markdown
# Architecture Specification: Python Web Crawler & Search Engine

## 1. Directory / File Structure
[complete file tree with purpose of each file]

## 2. Concurrency Model
[ASCII diagram of asyncio tasks + daemon Flask thread]
[Queue topology table]

## 3. Back-Pressure Design
[Layer 1: bounded asyncio.Queue]
[Layer 2: overflow deque]
[Metrics to expose]

## 4. RWLock Implementation
[Exact Python code for RWLock from threading.Condition]
[Rationale: why Condition, why not threading.RLock]

## 5. Inverted Index Data Structure
[Posting dataclass]
[InvertedIndex class with method signatures]
[Scoring formula with constants]

## 6. p.data Format
[Line format table]
[load_pdata, append_pdata, save_pdata code]

## 7. SQLite Schema
[All 5 CREATE TABLE statements]
[Connection factory with PRAGMA settings]

## 8. Flask REST API
[Route table: method, path, description]
[Request/response JSON examples for each route]

## 9. Key Design Decisions
[11 decisions, each with rationale]

## Appendices
[CrawlConfig, CrawlTask, PageRecord, CrawlSession dataclasses]
[Tokenizer specification]
[HTMLLinkParser specification]
[Signal handling]
```

---

## Decision Ownership Table

| Decision | Owner | Human Approval? |
|----------|-------|-----------------|
| asyncio + ThreadPoolExecutor (not threads-only) | Architect Agent | No |
| Coordinator owns `visited` set exclusively | Architect Agent | No |
| Two-layer back-pressure (Queue + deque) | Architect Agent | No |
| RWLock from threading.Condition (writer-preference) | Architect Agent | No |
| Flask in daemon thread with `threaded=True` | Architect Agent | No |
| Dual persistence: p.data primary, SQLite fallback | Architect Agent | No |
| p.data format: 6 fields, flags = `in_title``in_url` | Architect Agent | No |
| SQLite WAL mode + 5000 ms busy timeout | Architect Agent | No |
| Scoring formula constants (MATCH_BONUS=1000, etc.) | Architect Agent (proposes) | **Yes** |
| Approving arch_spec.md before code starts | — | **Yes (Human)** |

---

## Actual Decisions Made

**asyncio + ThreadPoolExecutor**
The GIL means Python threads cannot execute CPU code in parallel, so there is no benefit to a thread-per-worker model for CPU work. For I/O-bound fetching, asyncio cooperative scheduling provides equivalent concurrency with lower OS overhead (no context switch between coroutines on the same event loop). The coordinator, workers, and indexer are all async coroutines. Blocking calls (`urllib.request.urlopen`, file I/O, SQLite writes) are offloaded via `asyncio.to_thread()` which uses a `ThreadPoolExecutor` sized at `num_workers + 4`.

**Coordinator owns `visited`**
All URL deduplication is funneled through the coordinator via `discoveredQueue`. Workers send all discovered URLs unconditionally to `discoveredQueue`; they never read or write `visited` directly. Because asyncio cooperative scheduling guarantees that only one coroutine runs at a time within the event loop thread, and the coordinator never `await`s between checking `disc.url in visited` and `visited.add(disc.url)`, there is no concurrent access. No lock needed on `visited`.

**Two-layer back-pressure**
A single bounded queue is not enough because `await taskQueue.put(task)` would block the coordinator coroutine indefinitely when the queue is full, stalling overflow draining and completion detection. Using `put_nowait` + catching `QueueFull` + storing in an `overflow: collections.deque` allows the coordinator to keep running. The overflow deque is drained at the top of every coordinator iteration before reading `discoveredQueue`, giving it priority over new discoveries. `overflow_size > 0` exposes as the `back_pressure` metric.

**RWLock from threading.Condition**
`threading.Condition` atomically releases the underlying lock and parks the thread in `wait()`, eliminating the race between "check readers == 0" and "park". Two separate `threading.Lock` objects cannot guarantee this atomically. `threading.RLock` is reentrant-same-thread, not multi-reader — it would serialize all search threads. The writer-preference implementation (new readers block while a writer is waiting) prevents writer starvation on busy search workloads.

**Dual persistence**
`p.data` is fast to append (sequential I/O), human-readable, and trivial to parse. It is written by the indexer and compacted at shutdown with an atomic rename. SQLite `postings` table provides deduplication via `(token, url)` PRIMARY KEY and is the fallback if `p.data` is absent or corrupt. Session state (visited URLs, pending queue) lives only in SQLite because it requires random-access update patterns that a flat file cannot support efficiently.

**Flask in daemon thread**
FastAPI/Starlette would require either sharing the main asyncio event loop (complex thread-safety) or running a second event loop (confusing). Flask with `threaded=True` handles each request in its own Werkzeug thread — sufficient for dashboard-level traffic. `daemon=True` ensures the Flask thread exits automatically when the main process exits without requiring explicit shutdown code.
