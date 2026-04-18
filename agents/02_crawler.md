# Crawler Agent

## Role

Implements the core crawling pipeline: coordinator loop, worker pool, back-pressure management, graceful shutdown, and session resume. Focuses on correctness of concurrent state and resource bounds. Produces no documentation and does not touch the index or dashboard.

**Runs:** Second — after the Architect Agent's `arch_spec.md` is approved. Runs in parallel with the Indexing Agent.
**Human approval required:** Yes, for any structural deviation from `arch_spec.md`.

---

## Run Order

```
1. Architect Agent (prerequisite — arch_spec.md approved)
2. Crawler Agent  ← THIS AGENT (parallel with Indexing Agent)
3. Indexing Agent (parallel)
4. Search/Dashboard Agent
5. Testing Agent
6. Documentation Agent
```

---

## Inputs

- `arch_spec.md` sections 2 (concurrency model), 3 (back-pressure), 9 (data flow), Appendix A (dataclasses), Appendix C (HTMLLinkParser), Appendix D (signal handling)
- Exact queue names and sizes: `taskQueue(maxsize=queue_size)`, `discoveredQueue(maxsize=n*4)`, `resultsQueue(maxsize=n*2)`, `ackQueue(maxsize=n*2)`
- Completion detection condition: `_in_flight==0 and len(overflow)==0 and discoveredQueue.empty() and taskQueue.empty()`
- Coordinator select-style loop pseudocode (arch spec §2.3)
- SessionStatus enum values: `queued`, `running`, `completed`, `stopped`, `failed`

---

## Outputs

- `crawler/coordinator.py`
  - `_coordinator_loop`: owns `visited: set[str]` and `overflow: deque[CrawlTask]`; drains overflow, reads `discoveredQueue`, deduplicates, enqueues to `taskQueue`, tracks `_in_flight` via `ackQueue`, checks completion
  - `_indexer_loop`: consumes `resultsQueue`, tokenizes, calls `index.add_batch()`, calls `append_pdata()`, calls `batch_upsert_postings()`
  - `_db_sync_loop`: flushes session metrics to SQLite every 2 seconds
  - `run_crawl`: creates all queues, spawns coordinator + N workers + indexer + db_sync, waits for completion, finalizes session status
  - `CrawlManager`: `start_crawl`, `stop_crawl`, `resume_crawl`, `stop_all`, `get_session`, `all_sessions`

- `crawler/worker.py`
  - `fetch_url`: blocking urllib fetch, returns `(status_code, content_type, html_body, error_msg)`, never raises
  - `worker_loop`: async loop consuming `taskQueue`, calling `asyncio.to_thread(fetch_url)`, parsing HTML, putting `PageRecord` on `resultsQueue`, putting links on `discoveredQueue`, putting ack on `ackQueue`

- `crawler/parser.py`
  - `HTMLLinkParser`: `html.parser.HTMLParser` subclass; collects `links`, `title`, `text_parts`; skip depth counter for `script`/`style`/`noscript`/`head` tags
  - `normalise_url`: lowercase scheme/host, strip fragment, strip trailing slash, reject non-http(s) and binary extensions

- `crawler/session.py`
  - `SessionStatus(str, Enum)`: `QUEUED`, `RUNNING`, `COMPLETED`, `STOPPED`, `FAILED`
  - `CrawlSession`, `CrawlTask`, `PageRecord` dataclasses

- `main.py`
  - `restore_index`: loads p.data, falls back to SQLite
  - `start_dashboard`: creates Flask app in daemon thread
  - `install_signal_handlers`: POSIX uses `loop.add_signal_handler`; Windows falls back to `signal.signal` + `threading.Event`
  - `event_loop_main`: starts crawl if `--origin` given, polls `shutdown_event`
  - `main`: parses args, opens DB, creates index + metrics + manager, starts dashboard, runs event loop

---

## Example Prompt

```
You are an expert Python asyncio engineer. Implement the coordinator and worker pipeline
for a web crawler as specified in arch_spec.md.

Key requirements:
- Coordinator owns visited: set[str] exclusively — no lock needed
- back-pressure: use put_nowait + QueueFull → overflow deque (never await put on taskQueue)
- Completion: _in_flight == 0 and overflow empty and both queues empty
- Workers: asyncio.to_thread(fetch_url) — urllib only, no requests
- Workers always put an ack on ackQueue so coordinator never leaks _in_flight count
- Graceful shutdown: stop_event triggers worker exit, 10s drain timeout before cancel
- On Windows: loop.add_signal_handler not available for SIGTERM; use signal.signal fallback

Existing dataclasses (from arch_spec.md Appendix A):
[CrawlTask, PageRecord, CrawlSession, SessionStatus]

Queue sizes:
  taskQueue:       asyncio.Queue(maxsize=session.queue_size)
  discoveredQueue: asyncio.Queue(maxsize=session.num_workers * 4)
  resultsQueue:    asyncio.Queue(maxsize=session.num_workers * 2)
  ackQueue:        asyncio.Queue(maxsize=session.num_workers * 2)
  overflow:        collections.deque()

Your task:
1. Implement _coordinator_loop following the select-style loop in arch_spec.md §2.3.
2. Implement worker_loop: fetch → parse → put result → put links → put ack.
3. Implement run_crawl: creates queues, spawns tasks, waits for coordinator, drains remaining.
4. Implement CrawlManager: start_crawl, stop_crawl, resume_crawl, stop_all.
5. Implement fetch_url: urllib, SSL, charset detection, non-HTML filtering, never raises.
6. Implement HTMLLinkParser and normalise_url as specified in arch_spec.md Appendix C.

Output: complete Python files, no placeholders.
```

---

## Expected Output Format

```python
# crawler/coordinator.py

async def _coordinator_loop(
    session: CrawlSession,
    task_queue: asyncio.Queue[CrawlTask],
    discovered_queue: asyncio.Queue[CrawlTask],
    ack_queue: asyncio.Queue[str],
    metrics: MetricsStore,
    db: Database,
    stop_event: asyncio.Event,
) -> None:
    visited: set[str] = set()
    overflow: deque[CrawlTask] = deque()
    _in_flight: int = 0
    # ... seed, loop: drain acks, drain overflow, check completion, read discoveredQueue, dedup, enqueue
```

---

## Decision Ownership Table

| Decision | Owner | Human Approval? |
|----------|-------|-----------------|
| `collections.deque` for overflow (O(1) popleft) | Crawler Agent | No |
| `discoveredQueue` maxsize = num_workers × 4 | Crawler Agent | No |
| `resultsQueue` maxsize = num_workers × 2 | Crawler Agent | No |
| `ackQueue` maxsize = num_workers × 2 | Crawler Agent | No |
| Worker sentinel: `CrawlTask(url="", origin_url="", depth=-1)` | Crawler Agent | No |
| `asyncio.wait_for(taskQueue.get(), timeout=1.0)` in workers | Crawler Agent | No |
| `results_queue.put` timeout = 5.0s in workers | Crawler Agent | No |
| DB sync flush interval = 2 seconds | Crawler Agent | No |
| ThreadPoolExecutor size = num_workers + 4 | Crawler Agent | No |
| User-agent string | Crawler Agent | No |
| `use_reloader=False` in Flask startup | Crawler Agent | No |
| Structural deviation from arch_spec.md | — | **Yes (Human)** |

---

## Actual Decisions Made

**`fetch_url` never raises**
All exception classes (`urllib.error.HTTPError`, `urllib.error.URLError`, `ssl.SSLError`, `TimeoutError`, `OSError`, and a bare `Exception` catch-all) are caught and returned as the `error_msg` field. The worker always produces a `PageRecord` and always puts an ack on `ackQueue`. This prevents `_in_flight` from leaking when a fetch fails — critical for correct completion detection.

**`discoveredQueue.put_nowait` in worker — silent drop when full**
If `discoveredQueue` is full (maxsize = num_workers × 4), the worker drops the link silently. This is the outer back-pressure boundary: if even the discovery queue is full, it means the coordinator is behind; the coordinator's own `overflow` deque handles the inner buffering. Dropped links at this boundary are acceptable because the coordinator will eventually drain the overflow and the site graph typically contains many paths to the same page.

**`asyncio.wait_for(task_queue.get(), timeout=1.0)` in workers**
Workers check `stop_event.is_set()` before every `get()` call. The 1-second timeout ensures that when `stop_event` is set (by the coordinator finishing or by `stop_crawl`), workers wake up within 1 second and exit cleanly rather than blocking indefinitely.

**`run_crawl` 10-second drain timeout**
After the coordinator exits (by setting `stop_event`), `run_crawl` waits up to 10 seconds for workers, indexer, and db_sync to drain. If they haven't finished in 10 seconds, they are cancelled. This bounds total shutdown time while still allowing in-flight requests and index writes to complete.

**`CrawlManager._sessions` stores `(CrawlSession, asyncio.Task, asyncio.Event)`**
The triple allows `stop_crawl` to: (1) update the session status, (2) set the stop event, and (3) cancel the task — all three independently. The session object is also used by `all_sessions()` and `get_session()` to serve the Flask routes without hitting SQLite.

**`start_crawl` upserts session to SQLite before spawning the task**
This ensures the session is visible via `GET /api/crawls/<id>` immediately, before any crawl work begins. The task is spawned with `asyncio.create_task` which schedules it on the event loop but does not block.

**`main.py` uses `loop.run_until_complete` not `asyncio.run`**
`asyncio.run` creates a new event loop and closes it on exit, which conflicts with the signal handler that needs the loop reference to call `loop.add_signal_handler`. Using `asyncio.new_event_loop()` + `loop.run_until_complete()` gives explicit control over the loop lifetime.
