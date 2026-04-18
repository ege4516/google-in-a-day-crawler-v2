"""
indexer/index.py

In-memory inverted index protected by a writer-preference RWLock.

Design notes
------------
* _index is a defaultdict[str, list[Posting]].  Using defaultdict avoids the
  ``if key not in d: d[key] = []`` pattern inside the critical write section.
* _indexed_urls is a set[str] used exclusively for the doc_count property.
  It is always modified under the write lock, same as _index.
* add_document() tokenizes the page, builds all (token, Posting) pairs, then
  acquires the write lock exactly once for the entire batch.
* search() acquires the read lock once, collects all matching postings across
  every query token, accumulates per-URL scores, then returns a sorted list of
  SearchResult objects.
* restore_from_pdata() is called at startup to rebuild the index from a p.data
  file written in a previous run.
"""

import collections
import logging
import urllib.parse
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import DefaultDict, Final

from .postings import Posting, load_pdata
from .rwlock import RWLock
from .tokenizer import tokenize

logger: logging.Logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Scoring constants (§10 of arch spec)
# ---------------------------------------------------------------------------

MATCH_BONUS: Final[int] = 1000
DEPTH_PENALTY: Final[int] = 5
TITLE_BONUS: Final[int] = 200
URL_BONUS: Final[int] = 50


# ---------------------------------------------------------------------------
# SearchResult dataclass
# ---------------------------------------------------------------------------

@dataclass
class SearchResult:
    """A single result entry returned by :meth:`InvertedIndex.search`."""

    url: str
    origin_url: str
    depth: int
    title: str
    score: float
    term_freq: int          # max term_freq across all matched tokens for this URL
    snippet: str = ""       # reserved — not populated by the current implementation


# ---------------------------------------------------------------------------
# Private scoring function
# ---------------------------------------------------------------------------

def _score(posting: Posting) -> float:
    """Compute the relevance score for a single *posting*.

    Formula (from §10.1):
        score = (term_freq × 10) + MATCH_BONUS − (depth × DEPTH_PENALTY)
              + TITLE_BONUS  (if in_title)
              + URL_BONUS    (if in_url)
    """
    score: float = float(posting.term_freq * 10)
    score += MATCH_BONUS
    score -= posting.depth * DEPTH_PENALTY
    if posting.in_title:
        score += TITLE_BONUS
    if posting.in_url:
        score += URL_BONUS
    return score


# ---------------------------------------------------------------------------
# InvertedIndex
# ---------------------------------------------------------------------------

class InvertedIndex:
    """Thread-safe in-memory inverted index.

    Writer threads (Indexer coroutine via ``asyncio.to_thread``) call
    :meth:`add_document` or :meth:`restore_from_pdata`.

    Reader threads (Flask worker threads) call :meth:`search`.

    All shared state is guarded by a writer-preference :class:`~.rwlock.RWLock`.
    """

    def __init__(self) -> None:
        # Main index: token → list of Posting objects.
        self._index: DefaultDict[str, list[Posting]] = defaultdict(list)
        # URL deduplication set (also tracks indexed_doc_count).
        self._indexed_urls: set[str] = set()
        # Writer-preference RWLock.
        self._rwlock: RWLock = RWLock()

    # ── Write side ───────────────────────────────────────────────────────────

    def add_document(
        self,
        url: str,
        origin_url: str,
        depth: int,
        title: str,
        body_text: str,
        in_title_tokens: set[str] | None = None,
    ) -> None:
        """Tokenize *body_text* and *title*, build Postings, add to index.

        Acquires the write lock exactly once for the entire batch, which
        minimises lock-contention compared to calling ``add`` per token.

        Args:
            url:             The page URL being indexed.
            origin_url:      The seed URL that initiated this crawl session.
            depth:           Crawl depth of this page (0 = seed).
            title:           The ``<title>`` text extracted from the page.
            body_text:       The visible body text extracted from the page.
            in_title_tokens: Optional pre-computed set of tokens that appear
                             in the title.  If None, derived by tokenizing
                             *title* here.
        """
        # Tokenize combined text (body + title for frequency counting).
        combined: str = f"{title} {body_text}" if title else body_text
        tokens: list[str] = tokenize(combined)
        if not tokens:
            return

        # Compute term frequencies.
        freq: Counter[str] = Counter(tokens)

        # Derive in-URL tokens (lowercased URL path/query).
        parsed_url = urllib.parse.urlparse(url.lower())
        url_text: str = f"{parsed_url.path} {parsed_url.query}"
        url_tokens: set[str] = set(tokenize(url_text))

        # Derive in-title tokens if not supplied.
        if in_title_tokens is None:
            in_title_tokens = set(tokenize(title)) if title else set()

        # Build (token, Posting) pairs.
        pairs: list[tuple[str, Posting]] = []
        for token, tf in freq.items():
            posting = Posting(
                token=token,
                url=url,
                origin_url=origin_url,
                depth=depth,
                term_freq=tf,
                in_title=(token in in_title_tokens),
                in_url=(token in url_tokens),
                title=title,
            )
            pairs.append((token, posting))

        # Single write-lock acquisition for the whole batch.
        with self._rwlock.write_locked():
            for token, posting in pairs:
                self._index[token].append(posting)
            self._indexed_urls.add(url)

    def add_batch(self, postings: list[Posting]) -> None:
        """Add a list of :class:`~.postings.Posting` objects under one write lock.

        Used by :meth:`restore_from_pdata` and by callers that have already
        constructed Posting objects (e.g. from SQLite restore).

        Each Posting must have its ``token`` field set.
        """
        if not postings:
            return
        with self._rwlock.write_locked():
            for p in postings:
                self._index[p.token].append(p)
                self._indexed_urls.add(p.url)

    # ── Read side ────────────────────────────────────────────────────────────

    def search(
        self,
        query: str,
        top_k: int = 20,
        sort_by: str = "relevance",
    ) -> list[SearchResult]:
        """Search the index for *query* and return up to *top_k* results.

        Tokenizes *query*, looks up each token, merges postings by URL,
        accumulates scores, and sorts according to *sort_by*.

        Args:
            query:   Raw query string (will be tokenized internally).
            top_k:   Maximum number of results to return (default 20).
            sort_by: One of ``"relevance"`` (score desc), ``"depth"``
                     (depth asc then score desc), ``"frequency"``
                     (term_freq desc then score desc).

        Returns:
            A list of :class:`SearchResult` objects, sorted and truncated.
        """
        tokens: list[str] = tokenize(query)
        if not tokens:
            return []

        # Accumulate per-URL scores and representative Posting objects.
        url_scores: DefaultDict[str, float] = defaultdict(float)
        url_postings: dict[str, Posting] = {}

        with self._rwlock.read_locked():
            for token in tokens:
                for posting in self._index.get(token, []):
                    s: float = _score(posting)
                    url_scores[posting.url] += s
                    # Keep the Posting with the highest individual token score
                    # as the representative (for title, depth, origin_url, etc.).
                    if posting.url not in url_postings or s > _score(url_postings[posting.url]):
                        url_postings[posting.url] = posting

        if not url_postings:
            return []

        # Build SearchResult list.
        results: list[SearchResult] = [
            SearchResult(
                url=url,
                origin_url=p.origin_url,
                depth=p.depth,
                title=p.title,
                score=url_scores[url],
                term_freq=p.term_freq,
            )
            for url, p in url_postings.items()
        ]

        # Sort according to sort_by parameter.
        if sort_by == "depth":
            results.sort(key=lambda r: (r.depth, -r.score))
        elif sort_by == "frequency":
            results.sort(key=lambda r: (-r.term_freq, -r.score))
        else:
            # Default: relevance (score descending).
            results.sort(key=lambda r: -r.score)

        return results[:top_k]

    # ── Restore ──────────────────────────────────────────────────────────────

    def restore_from_pdata(self, path: str) -> int:
        """Rebuild the index from a p.data file.

        Calls :func:`~.postings.load_pdata` to read the file, then bulk-adds
        all postings under a single write lock.

        Args:
            path: Path to the p.data file.

        Returns:
            Number of postings loaded (0 if file not found or empty).
        """
        postings: list[Posting] = load_pdata(path)
        if postings:
            self.add_batch(postings)
            logger.info(
                "InvertedIndex: restored %d postings from %r", len(postings), path
            )
        return len(postings)

    # ── Metrics ──────────────────────────────────────────────────────────────

    @property
    def doc_count(self) -> int:
        """Number of unique URLs currently in the index."""
        with self._rwlock.read_locked():
            return len(self._indexed_urls)

    def token_count(self) -> int:
        """Number of unique tokens currently in the index."""
        with self._rwlock.read_locked():
            return len(self._index)

    def indexed_doc_count(self) -> int:
        """Alias for :attr:`doc_count` (matches spec interface)."""
        return self.doc_count
