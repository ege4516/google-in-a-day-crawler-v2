"""
indexer/postings.py

Posting dataclass and flat-file I/O helpers for p.data.

p.data line format (6 space-separated fields, no blank lines, no header):
    <token> <url> <origin_url> <depth> <term_freq> <flags>

    flags: two characters, e.g. "10"
        char 0  → in_title  (1 = True, 0 = False)
        char 1  → in_url    (1 = True, 0 = False)

URLs are percent-encoded with urllib.parse.quote (safe=RFC-3986 reserved set)
so they never contain literal spaces.  Tokens are guaranteed space-free by the
tokenizer.

The `title` field is NOT stored in p.data; it is held in the SQLite `documents`
table.  On restore from p.data, Posting.title is set to "".
"""

import logging
import os
import urllib.parse
from dataclasses import dataclass
from typing import Final

logger: logging.Logger = logging.getLogger(__name__)

# RFC-3986 reserved characters that must remain un-encoded in URLs.
_URL_SAFE: Final[str] = ":/?#[]@!$&'()*+,;="


# ---------------------------------------------------------------------------
# Posting dataclass
# ---------------------------------------------------------------------------

@dataclass
class Posting:
    """A single posting entry mapping a token to a crawled page."""

    token: str       # the (lowercased) token this posting is for
    url: str         # the page URL where this token appears
    origin_url: str  # seed URL that initiated the crawl reaching this page
    depth: int       # crawl depth of this page (0 = seed)
    term_freq: int   # count of this token in the page body + title
    in_title: bool   # True if token appears in <title>
    in_url: bool     # True if token appears (lowercased) in the URL path
    title: str = ""  # <title> text of the page; empty on restore from p.data


# ---------------------------------------------------------------------------
# Helper: format one posting as a p.data line
# ---------------------------------------------------------------------------

def _format_line(token: str, p: Posting) -> str:
    """Return a single newline-terminated p.data line for *token* / *p*."""
    # Percent-encode token (handles any edge-cases; normally already safe).
    enc_token: str = urllib.parse.quote(token, safe="")
    enc_url: str = urllib.parse.quote(p.url, safe=_URL_SAFE)
    enc_origin: str = urllib.parse.quote(p.origin_url, safe=_URL_SAFE)
    flags: str = ("1" if p.in_title else "0") + ("1" if p.in_url else "0")
    return f"{enc_token} {enc_url} {enc_origin} {p.depth} {p.term_freq} {flags}\n"


# ---------------------------------------------------------------------------
# load_pdata
# ---------------------------------------------------------------------------

def load_pdata(path: str) -> list[Posting]:
    """Read *path* (a p.data file) and return a list of :class:`Posting` objects.

    Each ``Posting.token`` is populated from the first field of each line.

    Malformed lines are skipped with a WARNING log message.
    If the file does not exist (first run), returns an empty list silently.
    """
    results: list[Posting] = []
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for lineno, raw in enumerate(fh, 1):
                line: str = raw.strip()
                if not line:
                    continue
                # Split into at most 6 fields (the 6th may be the flags string).
                parts: list[str] = line.split(" ", 5)
                if len(parts) != 6:
                    logger.warning(
                        "p.data line %d malformed (expected 6 fields, got %d): %r",
                        lineno,
                        len(parts),
                        line,
                    )
                    continue
                token_raw, url_raw, origin_raw, depth_s, freq_s, flags = parts
                try:
                    token: str = urllib.parse.unquote(token_raw)
                    url: str = urllib.parse.unquote(url_raw)
                    origin_url: str = urllib.parse.unquote(origin_raw)
                    depth: int = int(depth_s)
                    term_freq: int = int(freq_s)
                    if len(flags) < 2:
                        raise ValueError(f"flags field too short: {flags!r}")
                    in_title: bool = flags[0] == "1"
                    in_url: bool = flags[1] == "1"
                except (ValueError, IndexError) as exc:
                    logger.warning(
                        "p.data line %d parse error (%s): %r", lineno, exc, line
                    )
                    continue
                results.append(
                    Posting(
                        token=token,
                        url=url,
                        origin_url=origin_url,
                        depth=depth,
                        term_freq=term_freq,
                        in_title=in_title,
                        in_url=in_url,
                        title="",  # title is not stored in p.data
                    )
                )
    except FileNotFoundError:
        # Expected on first run — no p.data file yet.
        pass
    except OSError as exc:
        logger.error("Failed to read p.data at %r: %s", path, exc)
    return results


# ---------------------------------------------------------------------------
# append_pdata
# ---------------------------------------------------------------------------

def append_pdata(path: str, postings: list[Posting]) -> None:
    """Append *postings* to the p.data file at *path*.

    Called from ``asyncio.to_thread`` — blocking I/O is acceptable here.
    The parent directory is created if it does not exist.
    File-level serialisation is guaranteed by the single Indexer coroutine
    which dispatches ``asyncio.to_thread`` calls sequentially.

    Args:
        path:     Absolute or relative path to the p.data file.
        postings: List of :class:`Posting` objects to append.
    """
    if not postings:
        return
    parent: str = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    try:
        with open(path, "a", encoding="utf-8") as fh:
            for p in postings:
                fh.write(_format_line(p.token, p))
    except OSError as exc:
        logger.error("Failed to append to p.data at %r: %s", path, exc)
        raise


# ---------------------------------------------------------------------------
# save_pdata  (atomic full rewrite)
# ---------------------------------------------------------------------------

def save_pdata(path: str, postings: list[Posting]) -> None:
    """Atomically rewrite *path* with *postings*.

    Writes to a temporary file (``path + ".tmp"``), then renames it over the
    destination with ``os.replace``.  On POSIX this is atomic; on Windows it
    is best-effort (``os.replace`` is documented as atomic only when source
    and destination are on the same filesystem and both exist).

    Args:
        path:     Absolute or relative path to the p.data file.
        postings: Full list of :class:`Posting` objects to persist.
    """
    parent: str = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp_path: str = path + ".tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as fh:
            for p in postings:
                fh.write(_format_line(p.token, p))
        os.replace(tmp_path, path)
    except OSError as exc:
        logger.error("Failed to save p.data at %r: %s", path, exc)
        # Clean up the temp file if it exists.
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise
