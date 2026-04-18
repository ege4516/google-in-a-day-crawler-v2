"""
indexer/tokenizer.py

Text tokenization for the inverted index.

Rules:
  - Lowercase the entire input.
  - Split on any sequence of non-alphanumeric characters.
  - Drop tokens shorter than 2 characters.
  - Drop tokens in STOP_WORDS.
  - Return the remaining tokens as a list (preserving duplicates so callers
    can count term frequencies with collections.Counter).
"""

import re
from typing import Final

# ---------------------------------------------------------------------------
# Stop-word list (80+ common English stop words)
# ---------------------------------------------------------------------------

STOP_WORDS: Final[frozenset[str]] = frozenset({
    "a", "about", "above", "after", "again", "against", "all", "am", "an",
    "and", "any", "are", "aren't", "as", "at",
    "be", "because", "been", "before", "being", "below", "between", "both",
    "but", "by",
    "can't", "cannot", "could", "couldn't",
    "did", "didn't", "do", "does", "doesn't", "doing", "don't", "down",
    "during",
    "each",
    "few", "for", "from", "further",
    "get", "got",
    "had", "hadn't", "has", "hasn't", "have", "haven't", "having",
    "he", "he'd", "he'll", "he's",
    "her", "here", "here's", "hers", "herself",
    "him", "himself", "his",
    "how", "how's",
    "i", "i'd", "i'll", "i'm", "i've",
    "if", "in", "into", "is", "isn't",
    "it", "it's", "its", "itself",
    "let's",
    "me", "more", "most", "mustn't", "my", "myself",
    "no", "nor", "not",
    "of", "off", "on", "once", "only", "or", "other", "ought",
    "our", "ours", "ourselves", "out", "over", "own",
    "same", "shan't",
    "she", "she'd", "she'll", "she's",
    "should", "shouldn't", "so", "some", "such",
    "than", "that", "that's", "the",
    "their", "theirs", "them", "themselves", "then",
    "there", "there's", "these",
    "they", "they'd", "they'll", "they're", "they've",
    "this", "those", "through", "to", "too",
    "under", "until", "up",
    "very",
    "was", "wasn't",
    "we", "we'd", "we'll", "we're", "we've",
    "were", "weren't",
    "what", "what's", "when", "when's",
    "where", "where's", "which", "while",
    "who", "who's", "whom",
    "why", "why's",
    "will", "with", "won't", "would", "wouldn't",
    "you", "you'd", "you'll", "you're", "you've",
    "your", "yours", "yourself", "yourselves",
    # Extra common filler words beyond the classic 80
    "also", "just", "like", "new", "one", "two", "use", "used", "using",
    "may", "might", "shall", "still", "even", "well", "back", "want",
    "without", "within", "whether", "however", "therefore", "thus",
})

# Pre-compiled pattern: split on any run of non-alphanumeric characters.
_TOKEN_RE: re.Pattern[str] = re.compile(r"[^a-z0-9]+")


def tokenize(text: str) -> list[str]:
    """Tokenize *text* into a list of lower-case, filtered tokens.

    Steps:
      1. Lowercase the input.
      2. Split on every non-alphanumeric character (consecutive delimiters
         are treated as one split point thanks to ``re.split``).
      3. Drop tokens with fewer than 2 characters.
      4. Drop tokens that appear in :data:`STOP_WORDS`.

    Returns a list that may contain duplicates.  Use
    ``collections.Counter(tokenize(text))`` to obtain term frequencies.

    Examples::

        >>> tokenize("Hello, World!")
        ['hello', 'world']
        >>> tokenize("Python is great")
        ['python', 'great']
    """
    lowered: str = text.lower()
    raw_tokens: list[str] = _TOKEN_RE.split(lowered)
    return [t for t in raw_tokens if len(t) >= 2 and t not in STOP_WORDS]
