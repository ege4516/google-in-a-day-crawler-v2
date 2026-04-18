# Indexing Agent

## Role

Implements the in-memory inverted index, tokenizer, p.data flat-file persistence, and the RWLock. Ensures the index supports concurrent read access during active crawling and can be restored on startup without re-crawling. Produces no coordinator, worker, or dashboard code.

**Runs:** Second — after `arch_spec.md` is approved. Runs in parallel with the Crawler Agent.
**Human approval required:** Yes, for the scoring formula constants.

---

## Run Order

```
1. Architect Agent (prerequisite — arch_spec.md approved)
2. Crawler Agent (parallel)
3. Indexing Agent  ← THIS AGENT (parallel with Crawler Agent)
4. Search/Dashboard Agent
5. Testing Agent
6. Documentation Agent
```

---

## Inputs

- `arch_spec.md` sections 4 (RWLock), 5 (InvertedIndex), 6 (p.data format), 10 (scoring formula), Appendix B (tokenizer)
- Exact scoring constants: `MATCH_BONUS=1000`, `DEPTH_PENALTY=5`, `TITLE_BONUS=200`, `URL_BONUS=50`
- p.data line format: `<token> <url> <origin_url> <depth> <term_freq> <flags>` (6 fields, `flags[0]=in_title`, `flags[1]=in_url`)
- SQLite `postings` schema: `(token TEXT, url TEXT, origin_url TEXT, depth INT, term_freq INT, in_title INT, in_url INT)` with PRIMARY KEY `(token, url)`

---

## Outputs

- `indexer/index.py`
  - `MATCH_BONUS`, `DEPTH_PENALTY`, `TITLE_BONUS`, `URL_BONUS` constants
  - `SearchResult` dataclass
  - `_score(posting: Posting) -> float` private function
  - `InvertedIndex` class: `add_document`, `add_batch`, `search`, `restore_from_pdata`, `doc_count` property, `token_count`, `indexed_doc_count`

- `indexer/tokenizer.py`
  - `STOP_WORDS: Final[frozenset[str]]` — 80+ English stop words
  - `_TOKEN_RE: re.Pattern[str] = re.compile(r"[^a-z0-9]+")`
  - `tokenize(text: str) -> list[str]` — lowercase, split, filter length < 2, filter stop words

- `indexer/postings.py`
  - `Posting` dataclass: `token`, `url`, `origin_url`, `depth`, `title`, `term_freq`, `in_title`, `in_url`
  - `load_pdata(path: str) -> list[Posting]` — reads p.data, skips malformed lines with warning
  - `append_pdata(path: str, postings: list[Posting]) -> None` — appends to p.data, percent-encodes URLs
  - `save_pdata(path: str, postings: list[Posting]) -> None` — atomic full rewrite via `.tmp` + `os.replace`

- `indexer/rwlock.py`
  - `RWLock` class: `acquire_read`, `release_read`, `acquire_write`, `release_write`, `read_locked()`, `write_locked()`
  - `_RLockCtx`, `_WLockCtx` context manager helpers
  - Writer-preference: new readers block while `_writer_waiting` or `_writing` is True

---

## Example Prompt

```
You are a Python engineer specializing in search index internals. Implement the inverted
index components as specified in arch_spec.md.

Requirements:
- InvertedIndex must support concurrent reads (multiple Flask threads calling search())
  while a single writer (indexer coroutine via asyncio.to_thread) calls add_batch().
- Use a writer-preference RWLock built from threading.Condition (not threading.Lock or RLock).
- add_batch() acquires the write lock exactly once for the entire list — minimize contention.
- search() acquires the read lock once, accumulates per-URL scores, releases before sorting.
- Tokenizer: lowercase, split on [^a-z0-9]+, drop len < 2, drop stop words.
- p.data format: 6 space-separated fields per line.
  Field 6 (flags): char 0 = in_title (1/0), char 1 = in_url (1/0).
- load_pdata: skip malformed lines with logger.warning, never raise.
- save_pdata: write to path+".tmp" then os.replace (atomic on POSIX, best-effort on Windows).

Scoring formula (from arch_spec.md §10):
  score = (term_freq × 10) + 1000 - (depth × 5)
  + 200 if in_title
  + 50  if in_url

Multi-token query: accumulate scores per URL across all matching tokens.
Representative Posting for a URL: the one with the highest individual token score.

Your task:
1. Implement RWLock from threading.Condition with writer preference.
2. Implement Posting dataclass (include token field — needed for add_batch and p.data).
3. Implement tokenize() with the exact stop-word list from arch_spec.md Appendix B.
4. Implement InvertedIndex with add_document, add_batch, search, restore_from_pdata.
5. Implement load_pdata, append_pdata, save_pdata.

Output: complete Python files, no placeholders.
```

---

## Expected Output Format

```python
# indexer/rwlock.py

class RWLock:
    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._readers: int = 0
        self._writer_waiting: bool = False
        self._writing: bool = False

    def acquire_read(self) -> None:
        with self._cond:
            while self._writer_waiting or self._writing:
                self._cond.wait()
            self._readers += 1

    def release_read(self) -> None:
        with self._cond:
            self._readers -= 1
            if self._readers == 0:
                self._cond.notify_all()

    # ... acquire_write, release_write, read_locked, write_locked
```

```python
# indexer/index.py

MATCH_BONUS:   Final[int] = 1000
DEPTH_PENALTY: Final[int] = 5
TITLE_BONUS:   Final[int] = 200
URL_BONUS:     Final[int] = 50

def _score(posting: Posting) -> float:
    score = float(posting.term_freq * 10)
    score += MATCH_BONUS
    score -= posting.depth * DEPTH_PENALTY
    if posting.in_title: score += TITLE_BONUS
    if posting.in_url:   score += URL_BONUS
    return score
```

---

## Decision Ownership Table

| Decision | Owner | Human Approval? |
|----------|-------|-----------------|
| `defaultdict(list)` vs. plain dict for `_index` | Indexing Agent | No |
| `list[Posting]` vs. `set[Posting]` per token | Indexing Agent | No |
| `add_batch` acquires write lock once for all pairs | Indexing Agent | No |
| `_indexed_urls: set[str]` under write lock for doc_count | Indexing Agent | No |
| Tokenizer minimum token length = 2 chars | Indexing Agent | No |
| Extended stop-word list (80+ words) | Indexing Agent | No |
| `title` not stored in p.data (only SQLite `documents`) | Indexing Agent | No |
| `save_pdata` uses `os.replace` (atomic rename) | Indexing Agent | No |
| URL percent-encoding in `append_pdata` | Indexing Agent | No |
| `MATCH_BONUS=1000`, `DEPTH_PENALTY=5`, `TITLE_BONUS=200`, `URL_BONUS=50` | Indexing Agent (proposes) | **Yes (Human)** |

---

## Actual Decisions Made

**`defaultdict(list)` for `_index`**
Eliminates the `if token not in index: index[token] = []` branch inside the write lock critical section. With `defaultdict`, a new token's list is created atomically on first access. This reduces the code in the hot path and slightly shrinks the critical section.

**`list[Posting]` (not `set[Posting]`)**
Preserves insertion order for reproducible search results. Also allows multiple `Posting` objects for the same URL from different crawl sessions or origins (different `origin_url` values). Deduplication at search time (by URL, keeping the highest-scoring Posting) is done outside the lock in local variables.

**`add_batch` single write-lock acquisition**
The coordinator's indexer loop builds all `(token, Posting)` pairs for a single page before calling `add_batch`. Acquiring the write lock once for the entire page's worth of postings means Flask search threads are blocked only once per page, not once per token. For a typical page with 200 unique tokens, this is a 200× reduction in write-lock acquisitions.

**`_indexed_urls` tracked under write lock**
`_indexed_urls: set[str]` is always modified within the same write lock as `_index`. This means `indexed_doc_count()` and `doc_count` can acquire only a read lock (not a write lock) to return an accurate count — consistent with the principle that reads are cheap and concurrent.

**`restore_from_pdata` delegates to `add_batch`**
On startup, `restore_from_pdata(path)` calls `load_pdata(path)` and passes the resulting list to `add_batch`. This means the restore acquires the write lock exactly once for all postings in the file, regardless of file size. For a file with 1 million postings, this is vastly faster than 1 million individual write-lock acquisitions.

**Extended stop-word list**
Beyond the classic 80 English stop words, added: `also`, `just`, `like`, `new`, `one`, `two`, `use`, `used`, `using`, `may`, `might`, `shall`, `still`, `even`, `well`, `back`, `want`, `without`, `within`, `whether`, `however`, `therefore`, `thus`. These are common on web pages but not informative for search — their presence would degrade ranking by adding noise to term-frequency counts.

**`title` not stored in p.data**
The p.data format specification (arch spec §6.1) explicitly excludes `title`. It is stored in the `documents` SQLite table. On restore from p.data, `Posting.title = ""`. This is a conscious trade-off: p.data stays compact (no arbitrary-length title strings that would require escaping), and the dashboard can retrieve titles from SQLite when rendering search results if needed.

**Scoring formula rationale**
- `term_freq × 10`: rewards pages that mention the query term more frequently (density signal)
- `+1000` (MATCH_BONUS): flat bonus ensuring any matching URL scores above 1000 regardless of depth, clearly separating matches from non-matches
- `-(depth × 5)` (DEPTH_PENALTY): pages closer to the seed URL are typically more central to the topic; depth 0 (seed) gets no penalty, depth 3 loses 15 points
- `+200` (TITLE_BONUS): a term in the `<title>` tag is a strong topical signal
- `+50` (URL_BONUS): a term appearing in the URL path is also a topical signal, but weaker than title
