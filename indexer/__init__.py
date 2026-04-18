"""
indexer package

Public re-exports for the indexer sub-package.

Typical usage::

    from indexer import InvertedIndex, SearchResult, Posting
    from indexer.tokenizer import tokenize
    from indexer.postings import load_pdata, append_pdata, save_pdata
    from indexer.rwlock import RWLock
"""

from .index import InvertedIndex, SearchResult
from .postings import Posting, append_pdata, load_pdata, save_pdata
from .rwlock import RWLock
from .tokenizer import STOP_WORDS, tokenize

__all__ = [
    "InvertedIndex",
    "SearchResult",
    "Posting",
    "load_pdata",
    "append_pdata",
    "save_pdata",
    "RWLock",
    "tokenize",
    "STOP_WORDS",
]
