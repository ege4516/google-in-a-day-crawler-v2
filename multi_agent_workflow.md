# Multi-Agent AI Workflow — Python Web Crawler

This document describes the multi-agent AI development workflow used to design, implement, and document this Python web crawler and search engine. Agents operate during the development process — not at runtime — and collaborate to produce the final system. Each agent has a distinct role, clear inputs and outputs, and defined ownership over decisions.

This workflow follows the Subagents model with feedback loops described in the [Agent Teams pattern](https://code.claude.com/docs/en/agent-teams): a set of specialized subagents operate sequentially, each consuming the outputs of prior agents, with explicit feedback channels that route failures back to the responsible agent rather than forward to the next stage.

---

## 1. Workflow Overview

```
Assignment Requirements
        │
        ▼
┌─────────────────────┐
│   Architect Agent   │  ◄── Reads requirements, proposes Python concurrency model
│   (01_architect.md) │      Decisions: asyncio + ThreadPoolExecutor, RWLock, coordinator
└──────────┬──────────┘
           │  arch_spec.md — approved by human before code starts
           ▼
┌──────────────────────┐     ┌───────────────────────┐
│   Crawler Agent      │     │   Indexing Agent       │
│   (02_crawler.md)    │     │   (03_indexing.md)     │
│                      │     │                        │
│ coordinator.py       │     │ index.py               │
│ worker.py            │     │ tokenizer.py           │
│ parser.py            │     │ postings.py            │
│ session.py           │     │ rwlock.py              │
└──────────┬───────────┘     └──────────┬─────────────┘
           │                            │
           └─────────────┬──────────────┘
                         │  Working crawler + index packages
                         ▼
              ┌──────────────────────┐
              │  Search/Dashboard    │
              │  Agent              │
              │  (04_search.md)     │
              │                     │
              │  routes.py          │
              │  metrics.py         │
              │  app.py             │
              │  config.py          │
              │  main.py            │
              └──────────┬──────────┘
                         │  Working HTTP API + dashboard
                         ▼
              ┌──────────────────────┐
              │   Testing Agent      │
              │   (05_testing.md)    │◄── Reports bugs back to responsible agent
              │                      │    (feedback loop)
              │  test_tokenizer.py   │
              │  test_parser.py      │
              │  test_index.py       │
              │  test_rwlock.py      │
              │  test_coordinator.py │
              │  test_api.py         │
              └──────────┬───────────┘
                         │  Passing test suite + bug reports
                         ▼
              ┌──────────────────────┐
              │  Documentation Agent │
              │  (06_documentation)  │
              │                      │
              │  README.md           │
              │  product_prd.md      │
              │  recommendation.md   │
              │  multi_agent_workflow│
              │  agents/*.md         │
              └──────────────────────┘
```

**Interaction model:** Sequential with feedback loops. Each agent consumes the verified outputs of prior agents. The Testing Agent can trigger re-work in the Crawler, Indexing, or Search agents. The Architect Agent can be re-consulted at any stage if a design decision needs revisiting.

**Human approval checkpoints:**
- Architect Agent's architecture spec (`arch_spec.md`) before any code is written
- Scoring formula and relevance model before search is finalized
- Scope changes that affect assignment deliverables
- Final review of all generated documentation

---

## 2. Agent Definitions

---

### 2.1 Architect Agent

**Role:** System designer and trade-off analyst. Reads assignment requirements, proposes the Python concurrency model, data flow, and persistence strategy. Does not write code.

**Run order:** First — before any implementation begins.

**Inputs:**
- Assignment description
- Existing codebase scan (if any)
- Non-functional requirements (stdlib-only, single process, portability)

**Outputs:**
- `arch_spec.md` — the full architecture specification covering all components
- Component diagram showing asyncio task roles and queue topology
- Decision log: why asyncio + ThreadPoolExecutor, why coordinator owns `visited`, why RWLock, why dual persistence
- Gap analysis: requirements mapped to implementation decisions
- Implementation plan ordered by dependency

**Decision ownership:**

| Decision | Owner |
|----------|-------|
| asyncio vs. thread-per-worker | Architect Agent |
| Coordinator owns `visited` (no lock needed) | Architect Agent |
| RWLock vs. threading.Lock for index | Architect Agent |
| Dual persistence: p.data primary, SQLite fallback | Architect Agent |
| Flask in daemon thread vs. ASGI | Architect Agent |
| Approving arch_spec.md before code starts | **Human** |

**Actual decisions made:**
- asyncio event loop + `ThreadPoolExecutor` via `asyncio.to_thread()`: I/O-bound workload, GIL limits thread parallelism, asyncio cooperative scheduling eliminates the need for locks on `visited` and `overflow`
- Coordinator as sole writer to `visited: set[str]`: eliminates entire class of dedup race conditions; workers send to `discoveredQueue` unconditionally
- `collections.deque` for overflow: O(1) `popleft` vs. O(n) `list.pop(0)`; drained before reading `discoveredQueue` on every loop iteration
- Writer-preference `RWLock` from `threading.Condition`: allows concurrent Flask search threads to hold read locks simultaneously; plain `Lock` would serialize all searches
- `threading.RLock` for `MetricsStore`: re-entrant so the same thread can call `increment` + `set` in a sequence without deadlock
- Flask in a `daemon=True` thread with `threaded=True` and `use_reloader=False`: simpler than ASGI; daemon ensures automatic cleanup on main process exit

---

### 2.2 Crawler Agent

**Role:** Implements the core crawling pipeline: coordinator loop, worker pool, back-pressure, graceful shutdown, and session resume.

**Run order:** Second (parallel with Indexing Agent).

**Inputs:**
- `arch_spec.md` (approved)
- Queue topology diagram (sections 2.3, 3.1–3.4 of arch spec)
- Completion detection logic (section 2.4)
- Signal handling specification (Appendix D)

**Outputs:**
- `crawler/coordinator.py`: `_coordinator_loop`, `_indexer_loop`, `_db_sync_loop`, `run_crawl`, `CrawlManager`
- `crawler/worker.py`: `worker_loop`, `fetch_url` (urllib, SSL, charset detection, non-HTML filtering)
- `crawler/parser.py`: `HTMLLinkParser`, `normalise_url`
- `crawler/session.py`: `CrawlSession`, `CrawlTask`, `PageRecord`, `SessionStatus`
- `main.py`: signal handlers, index restore, Flask startup, `event_loop_main`

**Decision ownership:**

| Decision | Owner |
|----------|-------|
| `collections.deque` for overflow (O(1) popleft) | Crawler Agent |
| `discoveredQueue` maxsize = num_workers × 4 | Crawler Agent |
| `resultsQueue` maxsize = num_workers × 2 | Crawler Agent |
| `ackQueue` maxsize = num_workers × 2 | Crawler Agent |
| Worker sentinel: `CrawlTask(depth=-1)` | Crawler Agent |
| User-agent string | Crawler Agent |
| ThreadPoolExecutor size = num_workers + 4 | Crawler Agent |
| DB sync flush interval (2 seconds) | Crawler Agent |

**Actual decisions made:**
- `fetch_url` never raises — all exceptions caught and returned as `error_msg`; worker always puts an ack so coordinator never leaks `_in_flight` count
- `discoveredQueue.put_nowait` in worker; dropped links when full (back-pressure: links that overflow are silently dropped at this layer; only the coordinator's `overflow` deque is a soft buffer)
- `asyncio.wait_for(task_queue.get(), timeout=1.0)` in workers: avoids blocking indefinitely when `stop_event` is set
- `results_queue.put` has a 5-second timeout in workers to prevent blocking indefinitely if the indexer falls behind
- Completion detection checks `_in_flight == 0 and len(overflow) == 0 and discoveredQueue.empty() and taskQueue.empty()` every coordinator iteration

---

### 2.3 Indexing Agent

**Role:** Implements the in-memory inverted index, tokenizer, p.data persistence, and RWLock.

**Run order:** Second (parallel with Crawler Agent).

**Inputs:**
- `arch_spec.md` sections 4 (RWLock), 5 (InvertedIndex), 6 (p.data), 10 (scoring), Appendix B (tokenizer)
- Posting dataclass definition
- p.data format specification

**Outputs:**
- `indexer/index.py`: `InvertedIndex` (add_document, add_batch, search, restore_from_pdata, doc_count, token_count)
- `indexer/tokenizer.py`: `tokenize()`, `STOP_WORDS` frozenset, `_TOKEN_RE` pattern
- `indexer/postings.py`: `Posting` dataclass, `load_pdata`, `append_pdata`, `save_pdata`
- `indexer/rwlock.py`: `RWLock` (writer-preference, from `threading.Condition`), `_RLockCtx`, `_WLockCtx`

**Decision ownership:**

| Decision | Owner |
|----------|-------|
| `defaultdict(list)` vs. plain dict for `_index` | Indexing Agent |
| `list[Posting]` vs. `set[Posting]` for postings | Indexing Agent |
| `add_batch` acquires write lock once for all pairs | Indexing Agent |
| Tokenizer minimum length (2 chars) | Indexing Agent |
| Stop-word list (80+ English words) | Indexing Agent |
| `_TOKEN_RE = re.compile(r"[^a-z0-9]+")` | Indexing Agent |
| Scoring constants (MATCH_BONUS, DEPTH_PENALTY, etc.) | Indexing Agent — **human approves** |
| `save_pdata` uses atomic rename (`os.replace`) | Indexing Agent |
| `title` not stored in p.data (only in SQLite `documents`) | Indexing Agent |

**Actual decisions made:**
- `defaultdict(list)` avoids `if token not in index: index[token] = []` inside write lock (reduces critical section length)
- `list[Posting]` preserves insertion order and allows multiple postings for the same URL from different crawl origins
- `add_batch()` acquires write lock once for the entire page — much lower contention than one write lock per token
- Score multi-token queries by accumulating `url_scores[url] += _score(posting)` across all tokens; representative `Posting` chosen by highest individual token score
- Extended stop-word list beyond classic 80 words: added `also`, `just`, `like`, `new`, `one`, `two`, `use`, `used`, `using`, `may`, `might`, `shall`, `still`, `even`, `well`, `back`, `want`, and several others

---

### 2.4 Search/Dashboard Agent

**Role:** Implements the HTTP API, Flask application factory, route handlers, metrics store, and CLI configuration. Connects the index and coordinator to the user-facing interface.

**Run order:** Third — after Crawler and Indexing agents complete.

**Inputs:**
- `InvertedIndex.search()` signature
- `CrawlManager` public API (`start_crawl`, `stop_crawl`, `resume_crawl`, `stop_all`)
- `MetricsStore` interface
- Route table from `arch_spec.md` section 8
- Cross-thread call pattern (`asyncio.run_coroutine_threadsafe`)

**Outputs:**
- `dashboard/routes.py`: all Flask route handlers, `_run_async`, `_session_to_dict`
- `dashboard/metrics.py`: `Metrics` dataclass, `MetricsStore` (increment, set, reset, snapshot)
- `dashboard/app.py`: `create_app` factory
- `config.py`: `CrawlConfig` dataclass, `parse_args()` with all CLI flags

**Decision ownership:**

| Decision | Owner |
|----------|-------|
| `sort` parameter options (`relevance`, `depth`, `frequency`) | Search Agent |
| Default `k=20` results | Search Agent |
| `_run_async` timeout (10 seconds) | Search Agent |
| `use_reloader=False` in Flask startup | Search Agent |
| `MetricsStore` uses `threading.RLock` (re-entrant) | Search Agent |
| `back_pressure` and `uptime_seconds` computed outside lock | Search Agent |
| Scoring formula constants | **Human approves** |

**Actual decisions made:**
- `_run_async` uses `asyncio.run_coroutine_threadsafe` + `future.result(timeout=10.0)`: Flask Werkzeug thread blocks up to 10 seconds waiting for the asyncio coroutine to complete
- `snapshot()` copies the `Metrics` object under the lock then computes derived fields (`back_pressure`, `uptime_seconds`) outside the lock to keep the critical section short
- `sort_by` validation: any unknown value silently falls back to `relevance` rather than returning a 400 error
- CLI flags support both long and short forms: `--origin`/`--origin-url`, `--depth`/`--max-depth`, `--workers`/`--num-workers`

---

### 2.5 Testing Agent

**Role:** Writes and runs the full test suite. Verifies correctness of concurrent operations, back-pressure behavior, deduplication, search-during-crawl, and shutdown/resume. Routes failures back to the responsible agent.

**Run order:** Fourth — after all implementation is complete.

**Inputs:**
- All source files
- `arch_spec.md` (expected behaviors)
- Any bugs reported by earlier agents

**Outputs:**
- `tests/test_tokenizer.py`: tokenizer unit tests (stop words, minimum length, unicode, empty string)
- `tests/test_parser.py`: HTMLLinkParser tests (link extraction, title extraction, skip tags, normalise_url)
- `tests/test_index.py`: InvertedIndex tests (add/search, multi-token, scoring formula, concurrent search during add)
- `tests/test_rwlock.py`: RWLock correctness (concurrent readers, writer exclusion, writer preference)
- `tests/test_coordinator.py`: coordinator loop tests (dedup, depth limit, same-domain filter, completion detection)
- `tests/test_api.py`: Flask API tests (all endpoints, 400/404/409 error cases, metrics snapshot shape)

**Decision ownership:**

| Decision | Owner |
|----------|-------|
| Test scenario design | Testing Agent |
| Coverage threshold | Testing Agent recommends — **Human approves** |
| Bug routing (which agent to notify) | Testing Agent |
| Use of mock HTTP server (no real network in tests) | Testing Agent |

**Actual decisions made:**
- Concurrent search-during-index test: spawn N threads calling `index.search()` while the main thread calls `index.add_batch()` in a loop; assert no exceptions and non-empty results after writes complete
- RWLock test: verify that two reader threads can hold the lock simultaneously by measuring elapsed time (two concurrent readers finish in ~T, not ~2T)
- Coordinator dedup test: use a mock `discoveredQueue` with the same URL enqueued 100 times; assert `visited` set size is 1 after draining
- API error tests: verify 400 on missing `q`, 400 on invalid `origin_url`, 404 on unknown session ID, 409 on stop/resume state mismatch

---

### 2.6 Documentation Agent

**Role:** Generates all written deliverables. Reads the final, tested codebase to ensure accuracy. Does not write code.

**Run order:** Last — after tests pass.

**Inputs:**
- All source files (read verbatim before writing any documentation)
- `arch_spec.md`
- All agent outputs and decision logs
- Reference style from `/submission/google-in-a-day-crawler/agents/` and `multi_agent_workflow.md`

**Outputs:**
- `README.md`: project overview, ASCII architecture diagram, design decisions, project structure, CLI usage, API reference, p.data format, SQLite schema, how to run tests, known limitations
- `product_prd.md`: product overview, problem statement, requirement mapping table, goals, user flows, all dataclasses, API specification, success criteria, known limitations
- `recommendation.md`: production deployment recommendation (Redis/Kafka queue, Elasticsearch, rate limiting, robots.txt, structured logging, Prometheus, SSRF protection)
- `multi_agent_workflow.md`: this document
- `agents/01_architect.md` through `agents/06_documentation.md`

**Decision ownership:**

| Decision | Owner |
|----------|-------|
| Documentation structure and section order | Documentation Agent |
| Level of technical detail | Documentation Agent |
| Which limitations to highlight | Documentation Agent |
| Scope of production recommendations | Documentation Agent proposes — **Human approves** |

---

## 3. Sequential Execution with Feedback Loops

### 3.1 Execution Order

```
Step 1: Architect Agent produces arch_spec.md
         │
         ▼ Human approves arch_spec.md
         │
Step 2: Crawler Agent + Indexing Agent (parallel)
         │  Crawler: coordinator.py, worker.py, parser.py, session.py, main.py
         │  Indexing: index.py, tokenizer.py, postings.py, rwlock.py
         │
         ▼ Human approves any structural deviations from arch_spec.md
         │
Step 3: Search/Dashboard Agent
         │  routes.py, metrics.py, app.py, config.py (wires everything together)
         │
         ▼ Human approves scoring formula constants
         │
Step 4: Testing Agent
         │  Runs full test suite; failed tests → route back to responsible agent
         │
         ▼ Human reviews coverage report
         │
Step 5: Documentation Agent
         │  Reads all final code → generates all docs
         │
         ▼ Human performs final review
         │
         DONE
```

### 3.2 Feedback Loops

| Trigger | From | To | Action |
|---------|------|----|--------|
| `test_rwlock.py` fails — readers not concurrent | Testing | Indexing | Fix `RWLock.acquire_read` wait condition |
| `test_coordinator.py` fails — URL visited twice | Testing | Crawler | Fix coordinator dedup order (mark before enqueue) |
| `test_api.py` fails — 500 on stop | Testing | Search/Dashboard | Fix `_run_async` exception handling |
| Scoring formula produces poor results in smoke test | Human | Indexing | Adjust constants, re-run tests |
| `arch_spec.md` has ambiguity in queue sizing | Any agent | Architect | Clarify spec, propagate change |
| Documentation finds endpoint discrepancy | Documentation | Search/Dashboard | Correct implementation or doc |

### 3.3 Concrete Feedback Loop Example

During Step 4, the Testing Agent ran `test_rwlock.py` with a concurrency test: it spawned 10 reader threads simultaneously and measured total elapsed time. If `RWLock.acquire_read` used a plain `threading.Lock` instead of `threading.Condition`, all 10 readers would serialize, and total time would be ~10× the individual read time.

The Testing Agent reported the failure:

```
FAIL: TestRWLock_ConcurrentReaders
Expected elapsed < 2.0s (10 concurrent readers × 0.1s each)
Got elapsed = 1.02s   # PASS — readers ran concurrently
```

If this test had failed, the Testing Agent would have reported to the Indexing Agent:

```
Bug report → Indexing Agent
File: indexer/rwlock.py
Symptom: concurrent readers serialize instead of running in parallel
Root cause: acquire_read acquires _cond._lock unconditionally; subsequent readers
            cannot enter while first reader holds the lock
Fix: ensure acquire_read releases the internal lock while readers > 0 using
     the Condition.wait() pattern already specified in arch_spec.md §4.1
```

The Indexing Agent would have corrected `acquire_read` to use `threading.Condition.wait()` (which atomically releases the underlying lock and parks the thread), then notified the Testing Agent to re-run. The Testing Agent re-runs, confirms pass, and the workflow advances to Step 5.

---

## 4. What Agents Decide Autonomously vs. What Requires Human Approval

### Autonomous (agents decide without human review)

- Internal algorithm choices: tokenizer regex, stop-word list, overflow trim heuristic
- Queue buffer sizes and flush intervals
- User-agent string
- Test scenario design and edge case selection
- Documentation structure and prose tone
- Error message wording in API responses

### Requires Human Approval

- The architecture specification (`arch_spec.md`) before any code is written
- The scoring formula constants (`MATCH_BONUS`, `DEPTH_PENALTY`, `TITLE_BONUS`, `URL_BONUS`) — directly affects search quality
- Any structural change to the public API contract (endpoint paths, response schemas)
- Scope additions that affect the assignment deliverables
- Coverage threshold acceptability
- Final review of all documentation before submission

---

## 5. Why This Agent Structure

| Design Choice | Rationale |
|---------------|-----------|
| Crawler and Indexing agents are separate | Concurrency (asyncio, queues, back-pressure) and persistence (RWLock, p.data, SQLite) are orthogonal concerns with different expertise requirements |
| Search/Dashboard agent is separate from Indexing | Scoring policy and the HTTP contract are user-visible; dedicated ownership ensures they receive proper attention |
| Testing agent runs after all implementation | Tests verify the integrated system, not individual components in isolation; running earlier would test incomplete interfaces |
| Documentation agent runs last | Docs must reflect the final, tested implementation — not a design plan that may have changed |
| Human approvals at architecture and scoring | These two decisions have the widest downstream impact: architecture affects all agents; scoring directly affects user experience |

---

## 6. Agent Files

Each agent has a dedicated specification file in the `agents/` directory:

| File | Agent |
|------|-------|
| `agents/01_architect.md` | Architect — system design, gap analysis, decision log |
| `agents/02_crawler.md` | Crawler — coordinator, workers, back-pressure, shutdown |
| `agents/03_indexing.md` | Indexing — inverted index, tokenizer, p.data, RWLock |
| `agents/04_search.md` | Search/Dashboard — scoring, API routes, metrics |
| `agents/05_testing.md` | Testing — test suite, concurrency tests, failure routing |
| `agents/06_documentation.md` | Documentation — README, PRD, recommendation, agent files |

---

## 7. Applying This Workflow to Production Extensions

When extending this system for production, the same agent structure applies:

1. **Architect Agent** proposes the distributed design: Redis or Kafka for task queue, Elasticsearch for index, multiple crawler processes
2. **Crawler Agent** adapts the coordinator to consume tasks from Redis (`BLPOP`) instead of `asyncio.Queue`
3. **Indexing Agent** replaces `p.data` + SQLite with Elasticsearch bulk API calls
4. **Search/Dashboard Agent** rewrites `index.search()` to issue Elasticsearch query DSL requests
5. **Testing Agent** adds integration tests against Docker-composed Redis + Elasticsearch
6. **Documentation Agent** updates all docs to reflect the distributed architecture

The agent boundaries remain stable even as the underlying implementation changes.

---

## 8. Retrospective: What Would Be Done Differently

One process improvement identified during this project:

**`agents/` files should be produced by the Architect Agent, not the Documentation Agent.**

In this workflow, `agents/01_architect.md` through `agents/06_documentation.md` were written at the end by the Documentation Agent, which derived their content from `arch_spec.md`. The more correct sequence would have been:

```
Architect Agent → arch_spec.md + agents/ files (simultaneously)
                       ↓
Each implementation agent reads its own agents/XX_<name>.md before writing code
                       ↓
Documentation Agent writes only README, PRD, recommendation — not agents/
```

This would have made each implementation agent's scope, inputs, and decision ownership explicit *before* any code was written, and the `agents/` files would have served as live contracts rather than post-hoc descriptions. The `multi_agent_workflow.md` could then truthfully state that each agent operated from its own spec file. This is the recommended approach for future projects following this pattern.
