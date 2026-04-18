# Testing Agent

## Role

Writes and runs the complete test suite. Verifies correctness of concurrent operations (RWLock, no data races), depth enforcement, URL deduplication, search-during-crawl, back-pressure behavior, p.data round-trip, and all API endpoints. Routes failures back to the responsible agent for fixes before advancing.

**Runs:** Fourth — after the Crawler, Indexing, and Search/Dashboard agents have produced working code.
**Human approval required:** Coverage threshold (what is acceptable).

---

## Run Order

```
1. Architect Agent (prerequisite)
2. Crawler Agent (prerequisite)
3. Indexing Agent (prerequisite)
4. Search/Dashboard Agent (prerequisite)
5. Testing Agent  ← THIS AGENT
6. Documentation Agent
```

---

## Inputs

- All source files in their final state
- `arch_spec.md` (expected behaviors, exact formulas, queue sizes)
- Bug reports from any manual testing during implementation

---

## Outputs

- `tests/test_tokenizer.py`
  - `test_lowercase`: tokens are lowercased
  - `test_stop_words`: stop words are removed
  - `test_min_length`: tokens < 2 chars are dropped
  - `test_duplicates_preserved`: duplicates in output allow `Counter` to compute term frequency
  - `test_empty_string`: returns empty list
  - `test_unicode_and_numbers`: alphanumeric tokens survive, others are split points

- `tests/test_parser.py`
  - `test_link_extraction`: `<a href>` links are collected and normalized
  - `test_title_extraction`: `<title>` content captured
  - `test_skip_tags`: text inside `<script>`, `<style>`, `<noscript>`, `<head>` not included in `body_text`
  - `test_normalise_url_binary_ext`: `.pdf`, `.jpg`, etc. rejected
  - `test_normalise_url_fragment_stripped`: `#fragment` stripped
  - `test_normalise_url_non_http`: `ftp://`, `mailto:` rejected
  - `test_normalise_url_trailing_slash`: path trailing slash removed

- `tests/test_index.py`
  - `test_add_and_search`: add postings, search returns correct URLs
  - `test_search_empty_index`: returns empty list
  - `test_multi_token_score_accumulation`: scores accumulate across tokens
  - `test_scoring_formula`: exact formula verification (`term_freq × 10 + 1000 - depth × 5 + 200 + 50`)
  - `test_sort_by_depth`: depth ascending sort
  - `test_sort_by_frequency`: term_freq descending sort
  - `test_concurrent_search_during_add`: N threads search while main thread calls add_batch; no exception, no deadlock
  - `test_restore_from_pdata`: write p.data, create new index, restore, verify search works
  - `test_doc_count`: `indexed_doc_count()` returns correct count after batch adds

- `tests/test_rwlock.py`
  - `test_multiple_concurrent_readers`: two reader threads hold read lock simultaneously (elapsed ≈ max(t1, t2), not t1+t2)
  - `test_writer_exclusion`: writer blocks while readers hold lock; readers release before writer proceeds
  - `test_writer_preference`: new readers block while writer is waiting; prevents writer starvation
  - `test_read_locked_context_manager`: `with rwlock.read_locked()` syntax works
  - `test_write_locked_context_manager`: `with rwlock.write_locked()` syntax works

- `tests/test_coordinator.py`
  - `test_dedup`: same URL enqueued N times into `discoveredQueue` produces only 1 visited entry
  - `test_depth_limit`: URLs beyond `max_depth` are not enqueued
  - `test_same_domain_filter`: cross-domain URLs rejected when `same_domain=True`
  - `test_max_urls_limit`: coordinator stops when `len(visited) >= max_urls`
  - `test_overflow_drains_to_taskqueue`: fill taskQueue, push to overflow, verify drain when space opens
  - `test_completion_detection`: all conditions met → coordinator exits

- `tests/test_api.py`
  - `test_metrics_shape`: `GET /api/metrics` returns all 12 fields
  - `test_search_requires_q`: `GET /api/search` without `q` returns 400
  - `test_search_returns_results`: after adding postings, search returns matching URLs
  - `test_create_crawl_missing_origin`: `POST /api/crawls` without `origin_url` returns 400
  - `test_create_crawl_invalid_url`: non-http `origin_url` returns 400
  - `test_get_crawl_not_found`: unknown session ID returns 404
  - `test_stop_not_running`: stop on non-running session returns 409
  - `test_resume_not_stopped`: resume on non-stopped session returns 409
  - `test_delete_completed`: creates completed session, DELETE removes it, count matches

---

## Example Prompt

```
You are a Python test engineer. Write the complete test suite for a web crawler
and search engine built with asyncio, Flask, and a custom RWLock.

Test constraints:
- No real network calls. Use unittest.mock or a simple in-memory fake HTTP server
  for any fetch tests.
- All tests must be runnable with: python -m pytest tests/ -v
- Concurrent tests must actually exercise concurrency (use threading.Thread, not
  sequential calls).

Key behaviors to verify:
1. Tokenizer: stop words, min length 2, duplicates preserved for Counter.
2. HTMLLinkParser: link extraction, title, skip tags (script/style/noscript/head),
   normalise_url rejections (binary ext, fragment, non-http).
3. InvertedIndex: scoring formula (term_freq×10 + 1000 - depth×5 + TITLE_BONUS + URL_BONUS),
   concurrent search-during-add (N reader threads + 1 writer thread, no exceptions).
4. RWLock: concurrent readers complete in parallel (not serialized), writer waits for all readers,
   writer preference (new readers block while writer waiting).
5. Coordinator: dedup, depth limit, same-domain filter, max_urls, overflow drain,
   completion detection.
6. API: all 9 routes, all error cases (400/404/409), metrics shape, search results shape.

For concurrent tests, spawn real threading.Thread instances. Measure elapsed time
or use threading.Barrier to synchronize entry points. Assert on correctness, not timing
(timing assertions are flaky in CI).

Output: complete pytest-compatible test files.
```

---

## Expected Output Format

```python
# tests/test_rwlock.py

import threading, time
from indexer.rwlock import RWLock

def test_multiple_concurrent_readers():
    """Two readers should hold the lock simultaneously."""
    lock = RWLock()
    results = []
    barrier = threading.Barrier(2)

    def reader():
        with lock.read_locked():
            barrier.wait()  # both threads reach this point while holding read lock
            time.sleep(0.05)
            results.append("done")

    t1 = threading.Thread(target=reader)
    t2 = threading.Thread(target=reader)
    t1.start(); t2.start()
    t1.join(); t2.join()
    assert len(results) == 2   # both completed — did not serialize
```

---

## Decision Ownership Table

| Decision | Owner | Human Approval? |
|----------|-------|-----------------|
| Test scenario design | Testing Agent | No |
| No real network in tests (mock/fake only) | Testing Agent | No |
| Threading.Barrier for synchronization in concurrent tests | Testing Agent | No |
| Bug routing: which agent receives each failure | Testing Agent | No |
| pytest as test runner (not unittest) | Testing Agent | No |
| Coverage threshold | Testing Agent recommends | **Yes (Human)** |

---

## Actual Decisions Made

**No timing assertions in concurrent tests**
Timing-based assertions (e.g., "elapsed < 0.5s") are inherently flaky in CI environments. Instead, concurrent correctness is verified structurally: use `threading.Barrier` to synchronize entry points and assert on the count of completions or the absence of exceptions.

**Scoring formula test uses exact constants**
`test_scoring_formula` in `test_index.py` imports `MATCH_BONUS`, `DEPTH_PENALTY`, `TITLE_BONUS`, `URL_BONUS` from `indexer.index` and computes the expected score algebraically. This means if the constants are changed, the test automatically updates its expectation — it tests the formula's structure, not a hardcoded number.

**`test_concurrent_search_during_add` uses threading.Barrier**
A `Barrier(N+1)` coordinates N reader threads and 1 writer thread to start simultaneously. All N reader threads call `index.search(query)` while the writer calls `index.add_batch(postings)`. Assertion: no thread raises an exception, and at least one search result is found after the writer completes. This directly validates the RWLock's multi-reader correctness.

**Coordinator tests use isolated queue instances**
Each coordinator test creates its own `asyncio.Queue` instances and a fresh `CrawlSession`. Tests run the coordinator coroutine with `asyncio.run()` using a minimal mock `MetricsStore` and mock `Database`. This avoids cross-test state pollution.

**API tests use Flask test client**
`tests/test_api.py` uses Flask's built-in `app.test_client()`. The `CrawlManager` is replaced with a mock that records calls. The `InvertedIndex` is a real instance pre-loaded with a few postings. This tests the route logic without requiring a running asyncio event loop.

---

## Bug Routing Protocol

When a test fails, the Testing Agent identifies the responsible component and routes the bug report with:

1. **Test name and file** that failed
2. **Expected vs. actual behavior**
3. **Root cause hypothesis** (which file/function/line is likely wrong)
4. **Which agent owns that file**

| Failing test file | Responsible Agent |
|-------------------|-------------------|
| `test_rwlock.py` | Indexing Agent |
| `test_index.py` | Indexing Agent |
| `test_tokenizer.py` | Indexing Agent |
| `test_parser.py` | Crawler Agent |
| `test_coordinator.py` | Crawler Agent |
| `test_api.py` | Search/Dashboard Agent |

After the responsible agent delivers a fix, the Testing Agent re-runs only the affected test module first (fast feedback), then the full suite (`pytest tests/ -v`) before declaring the fix complete.
