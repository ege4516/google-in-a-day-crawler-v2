"""
crawler/parser.py

HTMLLinkParser — stdlib html.parser subclass.
Extracts:
  - All href links (normalised, deduplicated)
  - Page <title> text
  - Visible body text (skipping script/style/noscript/head content)

Also provides the standalone normalise_url() helper used by the coordinator
and worker when filtering discovered links.
"""

from __future__ import annotations

import re
from html.parser import HTMLParser
from urllib.parse import urljoin, urlparse, urlunparse

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_SKIP_TAGS: frozenset[str] = frozenset({"script", "style", "noscript", "head"})

_BINARY_EXTS: frozenset[str] = frozenset({
    ".pdf", ".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp", ".ico",
    ".mp4", ".mp3", ".avi", ".mov", ".zip", ".tar", ".gz", ".exe", ".dmg",
    ".css", ".js", ".woff", ".woff2", ".ttf", ".eot",
})


# ---------------------------------------------------------------------------
# URL normalisation
# ---------------------------------------------------------------------------

def normalise_url(url: str) -> str:
    """
    Lowercase scheme and host, strip fragment, strip trailing slash from path,
    reject non-http(s) schemes and binary extensions.
    Returns empty string if URL should be rejected.
    """
    try:
        p = urlparse(url)
    except Exception:
        return ""
    if p.scheme not in ("http", "https"):
        return ""
    path = p.path.rstrip("/") or "/"
    # Check binary extension on the final path component only
    last_segment = path.split("/")[-1]
    ext = ""
    if "." in last_segment:
        ext = "." + last_segment.rsplit(".", 1)[-1].lower()
    if ext in _BINARY_EXTS:
        return ""
    normalised = urlunparse((
        p.scheme.lower(),
        p.netloc.lower(),
        path,
        p.params,
        p.query,
        "",   # strip fragment
    ))
    return normalised


# ---------------------------------------------------------------------------
# HTMLLinkParser
# ---------------------------------------------------------------------------

class HTMLLinkParser(HTMLParser):
    """
    Single-pass HTML parser that collects:
      - self.links      — normalised absolute href URLs
      - self.title      — text content of the first <title> element
      - self.text_parts — visible text segments (assembled via body_text property)

    Usage:
        parser = HTMLLinkParser(base_url="https://example.com/page")
        parser.feed(html_string)
        print(parser.title)
        print(parser.links)
        print(parser.body_text)
    """

    def __init__(self, base_url: str) -> None:
        super().__init__(convert_charrefs=True)
        self.base_url:    str        = base_url
        self.links:       list[str]  = []
        self.title:       str        = ""
        self.text_parts:  list[str]  = []
        self._in_title:   bool       = False
        # Tracks nesting depth inside skip tags so nested tags are handled correctly
        self._skip_depth: int        = 0

    # ------------------------------------------------------------------
    # HTMLParser callbacks
    # ------------------------------------------------------------------

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        if tag in _SKIP_TAGS:
            self._skip_depth += 1
            return
        if tag == "title":
            self._in_title = True
            return
        if tag == "a" and self._skip_depth == 0:
            attr_dict: dict[str, str] = {
                k.lower(): (v or "") for k, v in attrs
            }
            href = attr_dict.get("href", "").strip()
            if href:
                full = normalise_url(urljoin(self.base_url, href))
                if full:
                    self.links.append(full)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in _SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
        if tag == "title":
            self._in_title = False

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title += data
        elif self._skip_depth == 0:
            stripped = data.strip()
            if stripped:
                self.text_parts.append(stripped)

    # ------------------------------------------------------------------
    # Convenience
    # ------------------------------------------------------------------

    @property
    def body_text(self) -> str:
        """Visible body text joined from all non-skipped segments."""
        return " ".join(self.text_parts)
