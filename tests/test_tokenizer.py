"""
tests/test_tokenizer.py

Tests for indexer/tokenizer.py — tokenize() function and STOP_WORDS.
"""
import unittest

from indexer.tokenizer import tokenize, STOP_WORDS


class TestTokenizeLowercase(unittest.TestCase):
    def test_uppercase_input_lowercased(self):
        tokens = tokenize("Hello World")
        self.assertIn("hello", tokens)
        self.assertIn("world", tokens)

    def test_mixed_case(self):
        tokens = tokenize("Python ASYNCIO Crawler")
        self.assertIn("python", tokens)
        self.assertIn("asyncio", tokens)
        self.assertIn("crawler", tokens)

    def test_all_uppercase_word(self):
        tokens = tokenize("NASA")
        self.assertIn("nasa", tokens)


class TestTokenizeMinLength(unittest.TestCase):
    def test_single_char_tokens_removed(self):
        tokens = tokenize("a b c d go")
        for t in tokens:
            self.assertGreaterEqual(len(t), 2, f"Token {t!r} is shorter than 2 chars")

    def test_two_char_token_kept(self):
        # "ok" is 2 chars and not a stop word — should survive
        tokens = tokenize("ok status")
        self.assertIn("ok", tokens)

    def test_numeric_single_char_removed(self):
        tokens = tokenize("1 22 333")
        self.assertNotIn("1", tokens)
        self.assertIn("22", tokens)
        self.assertIn("333", tokens)


class TestTokenizeStopWords(unittest.TestCase):
    def test_common_stop_words_removed(self):
        stop_samples = ["the", "is", "and", "of", "in", "to", "a", "an"]
        tokens = tokenize(" ".join(stop_samples))
        for sw in stop_samples:
            self.assertNotIn(sw, tokens, f"Stop word {sw!r} should be removed")

    def test_non_stop_words_kept(self):
        tokens = tokenize("python crawler indexer")
        self.assertIn("python", tokens)
        self.assertIn("crawler", tokens)
        self.assertIn("indexer", tokens)

    def test_stop_words_case_insensitive(self):
        """Stop words must be removed regardless of original case."""
        tokens = tokenize("THE quick brown fox")
        self.assertNotIn("the", tokens)

    def test_stop_words_frozenset_type(self):
        self.assertIsInstance(STOP_WORDS, frozenset)


class TestTokenizeSplitting(unittest.TestCase):
    def test_splits_on_punctuation(self):
        tokens = tokenize("hello,world")
        self.assertIn("hello", tokens)
        self.assertIn("world", tokens)

    def test_splits_on_hyphen(self):
        tokens = tokenize("web-crawler")
        self.assertIn("web", tokens)
        self.assertIn("crawler", tokens)

    def test_splits_on_multiple_non_alnum(self):
        tokens = tokenize("hello...world---test")
        self.assertIn("hello", tokens)
        self.assertIn("world", tokens)
        self.assertIn("test", tokens)

    def test_splits_on_slash(self):
        tokens = tokenize("path/to/file")
        self.assertIn("path", tokens)
        self.assertIn("file", tokens)

    def test_numbers_and_letters_together(self):
        tokens = tokenize("python3 asyncio3")
        self.assertIn("python3", tokens)
        self.assertIn("asyncio3", tokens)


class TestTokenizeDuplicates(unittest.TestCase):
    def test_returns_duplicates(self):
        """tokenize must preserve duplicates so callers can count term freq."""
        tokens = tokenize("python python python")
        self.assertEqual(tokens.count("python"), 3)

    def test_duplicates_with_mixed_words(self):
        tokens = tokenize("crawler web crawler web crawler")
        self.assertEqual(tokens.count("crawler"), 3)
        self.assertEqual(tokens.count("web"), 2)


class TestTokenizeEmptyInput(unittest.TestCase):
    def test_empty_string_returns_empty_list(self):
        self.assertEqual(tokenize(""), [])

    def test_whitespace_only_returns_empty_list(self):
        self.assertEqual(tokenize("   \t\n  "), [])

    def test_only_stop_words_returns_empty_list(self):
        self.assertEqual(tokenize("the a and is"), [])

    def test_only_single_chars_returns_empty_list(self):
        self.assertEqual(tokenize("a b c d e"), [])

    def test_return_type_is_list(self):
        self.assertIsInstance(tokenize("hello world"), list)


if __name__ == "__main__":
    unittest.main()
