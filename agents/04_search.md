# Search/Dashboard Agent

## Role

Implements the HTTP API, Flask application factory, route handlers, metrics store, and CLI argument parsing. Connects the `InvertedIndex` and `CrawlManager` to the user-facing interface. Ensures all routes cross the asyncio/Flask thread boundary correctly using `asyncio.run_coroutine_threadsafe`.

**Runs:** Third — after the Crawler and Indexing agents have produced working code.
**Human approval required:** Yes, for the scoring formula constants (if deviating from arch_spec.md).

---

## Run Order

```
1. Architect Agent (prerequisite)
2. Crawler Agent (prerequisite)
3. Indexing Agent (prerequisite)
4. Search/Dashboard Agent  ← THIS AGENT
5. Testing Agent
6. Documentation Agent
```

---

## Inputs

- `InvertedIndex.search(query, top_k, sort_by) -> list[SearchResult]` signature
- `CrawlManager` public API: `start_crawl(session)`, `stop_crawl(id, reason)`, `resume_crawl(id)`, `stop_all(reason)`
- `arch_spec.md` section 8 (route table + request/response formats)
- `arch_spec.md` section 9.2 (cross-thread call pattern: `asyncio.run_coroutine_threadsafe`)
- `arch_spec.md` section 3.3–3.4 (MetricsStore design)
- `CrawlConfig` defaults from Appendix A
- `SessionStatus` enum values

---

## Outputs

- `dashboard/routes.py`
  - `_run_async(coro) -> Any`: submits coroutine to asyncio event loop via `run_coroutine_threadsafe`, blocks Flask thread with 10-second timeout
  - `_session_to_dict(session) -> dict`: converts `CrawlSession` dataclass to JSON-serializable dict
  - `register_routes(app)`: attaches all 9 route handlers to the Flask app

- `dashboard/metrics.py`
  - `Metrics` dataclass: 12 fields (`pages_processed`, `pages_queued`, `pages_errored`, `queue_depth`, `overflow_size`, `active_workers`, `indexed_docs`, `back_pressure`, `crawl_done`, `stop_reason`, `start_time`, `uptime_seconds`)
  - `MetricsStore`: `increment(field, delta)`, `set(field, value)`, `reset()`, `snapshot() -> dict`

- `dashboard/app.py`
  - `create_app(index, metrics_store, manager, db, event_loop) -> Flask`

- `config.py`
  - `CrawlConfig` dataclass with all 10 fields and defaults
  - `parse_args(argv) -> CrawlConfig` using `argparse.ArgumentDefaultsHelpFormatter`

---

## Example Prompt

```
You are a Python engineer implementing the HTTP API and dashboard for a web crawler.

The project uses:
- Flask (HTTP server only, in a daemon thread)
- asyncio event loop on the main thread (coordinator + workers + indexer)
- InvertedIndex with .search(query, top_k, sort_by) that returns list[SearchResult]
- CrawlManager with async methods: start_crawl, stop_crawl, resume_crawl, stop_all
- MetricsStore with increment(field), set(field, value), snapshot() -> dict

Cross-thread pattern: Flask Werkzeug threads call asyncio operations via:
    asyncio.run_coroutine_threadsafe(coro, app.config["event_loop"]).result(timeout=10.0)

Read operations (index.search, metrics.snapshot) are called directly — they use
threading.RLock / RWLock, not asyncio locks.

Route table (from arch_spec.md §8):
    GET  /                         → serve index.html
    GET  /api/metrics              → MetricsStore.snapshot()
    GET  /api/search?q=&k=&sort=   → InvertedIndex.search()
    GET  /api/crawls               → list_sessions(db.conn)
    POST /api/crawls               → CrawlManager.start_crawl()
    GET  /api/crawls/<id>          → get_session(db.conn, id)
    POST /api/crawls/<id>/stop     → CrawlManager.stop_crawl(id)
    POST /api/crawls/<id>/resume   → CrawlManager.resume_crawl(id)
    DELETE /api/crawls/completed   → delete_completed_sessions(db.conn)

Error responses:
    400: missing/invalid q or origin_url
    404: session not found
    409: wrong session state for stop/resume
    500: unexpected exception in _run_async

Your task:
1. Implement register_routes(app) with all 9 handlers.
2. Implement MetricsStore with increment, set, reset, snapshot.
3. Implement create_app factory.
4. Implement CrawlConfig dataclass and parse_args() with --origin, --depth, --max-urls,
   --workers, --queue-size, --same-domain/--no-same-domain, --timeout, --max-body,
   --data-dir, --port.

Output: complete Python files, no placeholders.
```

---

## Expected Output Format

```python
# dashboard/routes.py

def _run_async(coro) -> Any:
    loop: asyncio.AbstractEventLoop = current_app.config["event_loop"]
    future = asyncio.run_coroutine_threadsafe(coro, loop)
    return future.result(timeout=10.0)

@app.route("/api/search", methods=["GET"])
def search():
    q = request.args.get("q", "").strip()
    if not q:
        return jsonify({"error": "query parameter 'q' is required"}), 400
    k = max(1, int(request.args.get("k", "20")))
    sort_by = request.args.get("sort", "relevance")
    if sort_by not in ("relevance", "depth", "frequency"):
        sort_by = "relevance"
    results = current_app.config["index"].search(q, top_k=k, sort_by=sort_by)
    return jsonify({
        "query": q,
        "results": [{"url": r.url, "origin_url": r.origin_url, "depth": r.depth,
                     "title": r.title, "score": r.score, "term_freq": r.term_freq}
                    for r in results],
        "count": len(results),
    }), 200
```

---

## Decision Ownership Table

| Decision | Owner | Human Approval? |
|----------|-------|-----------------|
| `sort` options: `relevance`, `depth`, `frequency` | Search Agent | No |
| Default `k=20` results | Search Agent | No |
| `_run_async` timeout = 10.0 seconds | Search Agent | No |
| Invalid `sort` silently falls back to `relevance` | Search Agent | No |
| Invalid `k` silently falls back to 20 | Search Agent | No |
| `MetricsStore` uses `threading.RLock` (re-entrant) | Search Agent | No |
| `back_pressure` and `uptime_seconds` computed outside lock | Search Agent | No |
| `reset()` method on MetricsStore | Search Agent | No |
| CLI flags: `--origin`/`--origin-url`, `--depth`/`--max-depth` | Search Agent | No |
| Scoring formula constants | — | **Yes (Human)** |

---

## Actual Decisions Made

**`_run_async` timeout = 10 seconds**
Flask route handlers block the Werkzeug thread while waiting for the asyncio coroutine to complete. `stop_crawl` and `resume_crawl` involve task cancellation and SQLite writes that could take a few seconds. A 10-second timeout prevents indefinite blocking. On timeout, a `concurrent.futures.TimeoutError` propagates and is caught as a 500 response.

**Invalid `sort` silently falls back to `relevance`**
This prevents a 400 error on an unknown sort string, which would be confusing in a browser address bar. The fallback is logged at DEBUG level by the indexer's sort logic if needed.

**`MetricsStore.snapshot()` computes derived fields outside the lock**
`back_pressure = overflow_size > 0` and `uptime_seconds = time.time() - start_time` are computed on the `copy.copy(self._m)` after releasing the lock. This keeps the critical section (holding `threading.RLock`) as short as possible — just a shallow copy of 12 scalar fields.

**`MetricsStore.reset()`**
Replacing `self._m = Metrics()` under the lock is idiomatic and safe. Used between crawl sessions to clear counters. It avoids individual `set()` calls for each of the 12 fields.

**`_session_to_dict` uses `dataclasses.asdict`**
This handles nested dataclasses (if any) and converts `SessionStatus` enum values. The handler explicitly overwrites `d["status"]` with `session.status.value` to ensure the string enum value (not the enum object) is in the JSON response.

**`create_app` stores `event_loop` in `app.config`**
The Flask application factory receives the asyncio event loop as a parameter and stores it in `app.config["event_loop"]`. Route handlers access it via `current_app.config["event_loop"]`. This avoids a global variable and makes the dependency explicit and testable (tests can inject a test loop).

**`parse_args` supports both `--origin` and `--origin-url`**
Using `argparse`'s multi-name support (`--origin`, `--origin-url` both map to `dest="origin_url"`). Same for `--depth`/`--max-depth` and `--workers`/`--num-workers`. This provides a more forgiving CLI without requiring users to know the exact flag name.

**`--same-domain` / `--no-same-domain` via `BooleanOptionalAction`**
Python 3.9+ `argparse.BooleanOptionalAction` generates both `--same-domain` and `--no-same-domain` from a single declaration, with default `True`. This is more discoverable than `--allow-cross-domain` as a separate flag.
