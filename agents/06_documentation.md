# Documentation Agent

## Role

Generates and maintains all written deliverables. Reads the final, tested codebase verbatim before writing anything — no details are invented or assumed. Does not write application code.

**Runs:** Last — after all tests pass and the codebase is finalized.
**Human approval required:** Final review of all documentation before submission.

---

## Run Order

```
1. Architect Agent
2. Crawler Agent (parallel)
3. Indexing Agent (parallel)
4. Search/Dashboard Agent
5. Testing Agent
6. Documentation Agent  ← THIS AGENT
```

---

## Inputs

- All source files read verbatim:
  - `arch_spec.md`, `main.py`, `config.py`
  - `crawler/coordinator.py`, `crawler/worker.py`, `crawler/parser.py`, `crawler/session.py`
  - `indexer/index.py`, `indexer/tokenizer.py`, `indexer/postings.py`, `indexer/rwlock.py`
  - `storage/db.py`
  - `dashboard/routes.py`, `dashboard/metrics.py`, `dashboard/app.py`
  - `tests/test_*.py`
- Assignment requirements text
- All agent decision logs (from `agents/01_architect.md` through `agents/05_testing.md`)
- Style/structure reference from prior project's `agents/` directory and `multi_agent_workflow.md`

---

## Outputs

- `README.md`
  - Project overview (stdlib-only, Python 3.11+, no third-party search libraries)
  - Architecture section with ASCII concurrency diagram (asyncio tasks + daemon Flask thread)
  - Queue topology and back-pressure diagram
  - Key design decisions: coordinator pattern, RWLock, asyncio + ThreadPoolExecutor, 2-layer back-pressure
  - Design Note: "Concurrent Search During Indexing" — how RWLock enables parallel search during indexing
  - Project structure (full file tree with per-file description)
  - How to run: `pip install flask`, `python main.py --help`, example commands
  - API reference (all 9 endpoints with exact request/response JSON)
  - p.data format table
  - SQLite schema table
  - How to run tests
  - Known limitations (robots.txt, JS, single-process, no rate limiting, in-memory index, no snippets)

- `product_prd.md`
  - Product overview
  - Problem statement (5 interacting problems: concurrency, back-pressure, real-time search, persistence, observability)
  - Assignment requirement mapping table (10 rows, all ✅)
  - Functional and non-functional goals
  - User flows: start from CLI, start via API, search, stop/resume, monitor dashboard
  - All data model dataclasses: `CrawlConfig`, `CrawlTask`, `PageRecord`, `Posting`, `SearchResult`, `CrawlSession`, `Metrics`
  - API specification table
  - Tokenizer specification
  - Persistence specification (p.data + SQLite)
  - Success criteria table
  - Known limitations

- `recommendation.md`
  - Paragraph 1: scaling beyond single process — Redis/Kafka for distributed task queue, rate limiting via Redis token bucket, `robots.txt` compliance via `RobotFileParser` + Redis TTL cache, SSRF protection
  - Paragraph 2: observability and reliability — structured JSON logging, Prometheus metrics (`pages_processed_total`, `pages_errored_total`, `queue_depth`, `overflow_size`, `active_workers`, `indexed_docs`), Elasticsearch replacing in-memory index + `p.data`, max redirects enforcement, session deadline

- `multi_agent_workflow.md`
  - Workflow ASCII diagram showing all 6 agents and information flow
  - Agent Teams / Subagents model reference
  - All 6 agent definitions with: role, run order, inputs, outputs, example prompt, expected output format, decision ownership, actual decisions
  - Sequential execution diagram with human approval checkpoints
  - Feedback loops table (trigger → from → to → action)
  - Concrete feedback loop example (RWLock concurrent readers test)
  - Autonomous vs. human-approval decision table
  - Why this agent structure (5-row rationale table)
  - Agent files index table

- `agents/01_architect.md` through `agents/06_documentation.md`
  - Each file follows the standard format (see below)

---

## Example Prompt

```
You are a technical writer and software architect. Generate professional documentation
for a Python web crawler and search engine project.

Target audience: software engineers evaluating the project for a course assignment.

Constraints:
- Read the actual source code first. Every metric name, API endpoint, file path, and
  formula in the docs must match what's in the code exactly.
- Do not overstate capabilities. Be honest about limitations.
- Use precise technical language appropriate for a Python systems engineer.
- README.md: comprehensive but skimmable — use headers, tables, and code blocks.
- product_prd.md: formal requirements document — tables for requirement mapping,
  data model, API spec, success criteria.
- recommendation.md: exactly 2 paragraphs, concrete and technical (name specific
  technologies: Redis, Kafka, Elasticsearch, Prometheus).
- multi_agent_workflow.md: describe the ACTUAL multi-agent process used to build
  this specific project — Python-specific, not the generic Go project reference.
- agents/*.md: follow the exact format: Role, Run Order, Inputs, Outputs, Example Prompt,
  Expected Output Format, Decision Ownership Table, Actual Decisions Made.

p.data format: token url origin_url depth term_freq flags (6 fields, flags="10"/"01"/"11"/"00")
Scoring formula: (term_freq × 10) + 1000 - (depth × 5) + 200 (in_title) + 50 (in_url)
Port default: 5000
Python version: 3.11+

Files to read before writing:
  arch_spec.md, main.py, config.py,
  crawler/coordinator.py, crawler/worker.py, crawler/parser.py,
  indexer/index.py, indexer/tokenizer.py,
  storage/db.py,
  dashboard/routes.py, dashboard/metrics.py

Your task: generate all documentation files listed above.
```

---

## Expected Output Format

```markdown
# Python Web Crawler and Search Engine

A concurrent web crawler and real-time search engine built entirely with
the Python standard library...

## Architecture

### Concurrency Model

[ASCII diagram]

### Key Design Decisions

**Coordinator pattern — no lock on `visited`**
...

## How to Run

pip install flask
python main.py --origin https://example.com --depth 3

## API Reference

### GET /api/search
...
```

---

## Decision Ownership Table

| Decision | Owner | Human Approval? |
|----------|-------|-----------------|
| Documentation structure and section order | Documentation Agent | No |
| Level of technical detail | Documentation Agent | No |
| Which limitations to highlight | Documentation Agent | No |
| ASCII diagram style | Documentation Agent | No |
| Scope of production recommendations | Documentation Agent (proposes) | **Yes (Human)** |
| Final review before submission | — | **Yes (Human)** |

---

## Actual Decisions Made

**Read all source files before writing a single line of documentation**
The Documentation Agent does not use `arch_spec.md` alone as the source of truth. It reads every source file and cross-checks actual implementations against the spec. Where the implementation diverges from the spec (e.g., `Posting.token` field added in `indexer/postings.py` but not in arch spec §5.1), the documentation reflects the actual code.

**README architecture section uses two diagrams**
One diagram for the asyncio task layout (who owns what) and one for the queue topology (data flow between tasks). Combining them into one ASCII diagram would be too dense to read.

**Design Note on concurrent search is a standalone section in README**
The RWLock / concurrent-search-during-indexing property is one of the most non-obvious aspects of the system. A dedicated callout section in README ensures it is not buried in the API reference or lost in the design decision list.

**product_prd.md uses tables for requirement mapping and data model**
Formal documents are easier to scan in table form. The requirement mapping table includes the exact function or file that satisfies each requirement — making it easy for a reviewer to verify compliance without reading the full codebase.

**recommendation.md is exactly 2 paragraphs**
The first paragraph addresses scaling (distributed task queue, rate limiting, robots.txt, SSRF). The second paragraph addresses observability and reliability (structured logging, Prometheus, Elasticsearch, session deadlines). This separation mirrors the two primary production concerns: "will it scale?" and "will it be operable?"

**agents/*.md Decision Ownership Table includes Human Approval column**
The table makes it explicit which decisions were autonomous (agents decide without human review) vs. which required human sign-off. This is important for reproducibility: another team using this workflow knows exactly where to insert checkpoints.

**Known limitations listed honestly and specifically**
Each limitation is stated with a concrete description of what is missing (not "limited functionality") and a reference to the specific gap: "no `robots.txt` compliance", "no JavaScript rendering", "no per-domain rate limiting". This gives reviewers a clear picture of what would need to be added for production use.
