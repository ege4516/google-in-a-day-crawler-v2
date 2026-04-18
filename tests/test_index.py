"""
tests/test_index.py

Tests for indexer/index.py — InvertedIndex class.
"""
import os
import tempfile
import threading
import unittest

from indexer.index import InvertedIndex, SearchResult
from indexer.postings import Posting


def _make_posting(
    token="python",
    url="https://example.com/page",
    origin_url="https://example.com",
    depth=0,
    term_freq=3,
    in_title=False,
    in_url=False,
    title="",
) -> Posting:
    return Posting(
        token=token,
        url=url,
        origin_url=origin_url,
        depth=depth,
        term_freq=term_freq,
        in_title=in_title,
        in_url=in_url,
        title=title,
    )


class TestAddDocumentAndSearch(unittest.TestCase):
    """add_document then search finds the document."""

    def setUp(self):
        self.index = InvertedIndex()

    def test_add_document_then_search_finds_it(self):
        self.index.add_document(
            url="https://example.com/python",
            origin_url="https://example.com",
            depth=0,
            title="Python Programming",
            body_text="Python is a great programming language for web crawlers",
        )
        results = self.index.search("python")
        urls = [r.url for r in results]
        self.assertIn("https://example.com/python", urls)

    def test_search_multiple_documents(self):
        self.index.add_document(
            url="https://example.com/page1",
            origin_url="https://example.com",
            depth=0,
            title="First Page",
            body_text="asyncio concurrency python",
        )
        self.index.add_document(
            url="https://example.com/page2",
            origin_url="https://example.com",
            depth=1,
            title="Second Page",
            body_text="web crawler python requests",
        )
        results = self.index.search("python")
        urls = [r.url for r in results]
        self.assertIn("https://example.com/page1", urls)
        self.assertIn("https://example.com/page2", urls)


class TestSearchResultFields(unittest.TestCase):
    """search returns SearchResult with correct url, origin_url, depth fields."""

    def setUp(self):
        self.index = InvertedIndex()
        self.index.add_document(
            url="https://example.com/deep",
            origin_url="https://example.com",
            depth=2,
            title="Deep Page",
            body_text="crawler indexer inverted",
        )

    def test_search_result_has_url(self):
        results = self.index.search("crawler")
        self.assertTrue(len(results) > 0)
        self.assertEqual(results[0].url, "https://example.com/deep")

    def test_search_result_has_origin_url(self):
        results = self.index.search("crawler")
        self.assertEqual(results[0].origin_url, "https://example.com")

    def test_search_result_has_depth(self):
        results = self.index.search("crawler")
        self.assertEqual(results[0].depth, 2)

    def test_search_result_is_searchresult_type(self):
        results = self.index.search("indexer")
        self.assertIsInstance(results[0], SearchResult)


class TestSearchThreadSafety(unittest.TestCase):
    """search during concurrent writes is thread-safe."""

    def test_concurrent_reads_and_writes(self):
        index = InvertedIndex()
        errors = []

        def writer(n):
            try:
                for i in range(10):
                    index.add_document(
                        url=f"https://example.com/page-{n}-{i}",
                        origin_url="https://example.com",
                        depth=0,
                        title=f"Page {n}-{i}",
                        body_text="python crawler concurrent threading test",
                    )
            except Exception as exc:
                errors.append(f"writer-{n}: {exc}")

        def reader():
            try:
                for _ in range(20):
                    results = index.search("python")
                    # results can be empty if no docs yet — that's fine
                    for r in results:
                        assert isinstance(r.url, str)
            except Exception as exc:
                errors.append(f"reader: {exc}")

        writer_threads = [threading.Thread(target=writer, args=(i,)) for i in range(5)]
        reader_threads = [threading.Thread(target=reader) for _ in range(5)]

        all_threads = writer_threads + reader_threads
        for t in all_threads:
            t.start()
        for t in all_threads:
            t.join(timeout=10.0)

        self.assertFalse(errors, f"Thread-safety errors: {errors}")


class TestSearchEmptyQuery(unittest.TestCase):
    """search with empty query returns empty list."""

    def setUp(self):
        self.index = InvertedIndex()
        self.index.add_document(
            url="https://example.com/page",
            origin_url="https://example.com",
            depth=0,
            title="Test",
            body_text="python crawler",
        )

    def test_empty_string_query(self):
        results = self.index.search("")
        self.assertEqual(results, [])

    def test_whitespace_query(self):
        results = self.index.search("   ")
        self.assertEqual(results, [])


class TestSearchStopWordsOnlyQuery(unittest.TestCase):
    """search with stop words only returns empty list."""

    def setUp(self):
        self.index = InvertedIndex()
        self.index.add_document(
            url="https://example.com/page",
            origin_url="https://example.com",
            depth=0,
            title="Test",
            body_text="python crawler indexer",
        )

    def test_stop_words_only_query(self):
        # "the", "and", "is" are all stop words
        results = self.index.search("the and is")
        self.assertEqual(results, [])

    def test_single_stop_word_query(self):
        results = self.index.search("the")
        self.assertEqual(results, [])


class TestSearchTopK(unittest.TestCase):
    """search topK limits results."""

    def setUp(self):
        self.index = InvertedIndex()
        for i in range(10):
            self.index.add_document(
                url=f"https://example.com/page{i}",
                origin_url="https://example.com",
                depth=i,
                title=f"Page {i}",
                body_text="python crawler indexer search",
            )

    def test_top_k_limits_results(self):
        results = self.index.search("python", top_k=3)
        self.assertLessEqual(len(results), 3)

    def test_top_k_one(self):
        results = self.index.search("python", top_k=1)
        self.assertEqual(len(results), 1)

    def test_top_k_default_is_20(self):
        # 10 docs added, default top_k=20, should return all 10
        results = self.index.search("python")
        self.assertEqual(len(results), 10)


class TestSearchSortByDepth(unittest.TestCase):
    """search sort_by depth works correctly."""

    def setUp(self):
        self.index = InvertedIndex()
        depths = [3, 0, 2, 1]
        for d in depths:
            self.index.add_document(
                url=f"https://example.com/depth{d}",
                origin_url="https://example.com",
                depth=d,
                title=f"Depth {d}",
                body_text="python crawler unique-term",
            )

    def test_sort_by_depth_ascending(self):
        results = self.index.search("python", sort_by="depth")
        depths = [r.depth for r in results]
        self.assertEqual(depths, sorted(depths),
                         f"Expected ascending depth order, got {depths}")

    def test_sort_by_relevance_default(self):
        results = self.index.search("python", sort_by="relevance")
        scores = [r.score for r in results]
        # Scores should be non-increasing
        for i in range(len(scores) - 1):
            self.assertGreaterEqual(scores[i], scores[i + 1])


class TestDocCount(unittest.TestCase):
    """doc_count increases after add_document."""

    def test_doc_count_starts_at_zero(self):
        index = InvertedIndex()
        self.assertEqual(index.doc_count, 0)

    def test_doc_count_increments(self):
        index = InvertedIndex()
        index.add_document(
            url="https://example.com/page1",
            origin_url="https://example.com",
            depth=0,
            title="",
            body_text="python crawler",
        )
        self.assertEqual(index.doc_count, 1)
        index.add_document(
            url="https://example.com/page2",
            origin_url="https://example.com",
            depth=0,
            title="",
            body_text="asyncio threading",
        )
        self.assertEqual(index.doc_count, 2)

    def test_doc_count_deduplicates_same_url(self):
        """Adding the same URL twice should only count as 1 document."""
        index = InvertedIndex()
        index.add_document(
            url="https://example.com/page",
            origin_url="https://example.com",
            depth=0,
            title="",
            body_text="python",
        )
        index.add_document(
            url="https://example.com/page",
            origin_url="https://example.com",
            depth=0,
            title="",
            body_text="python again",
        )
        self.assertEqual(index.doc_count, 1)

    def test_indexed_doc_count_alias(self):
        index = InvertedIndex()
        index.add_document(
            url="https://example.com/x",
            origin_url="https://example.com",
            depth=0,
            title="",
            body_text="test content here",
        )
        self.assertEqual(index.indexed_doc_count(), index.doc_count)


class TestRestoreFromPdata(unittest.TestCase):
    """restore_from_pdata rebuilds index correctly."""

    def test_restore_from_pdata_finds_documents(self):
        from indexer.postings import append_pdata

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".data", delete=False
        ) as fh:
            pdata_path = fh.name

        try:
            # Write postings to a p.data file
            postings = [
                _make_posting(
                    token="python",
                    url="https://example.com/py",
                    origin_url="https://example.com",
                    depth=0,
                    term_freq=5,
                    in_title=True,
                    in_url=True,
                ),
                _make_posting(
                    token="crawler",
                    url="https://example.com/py",
                    origin_url="https://example.com",
                    depth=0,
                    term_freq=2,
                ),
            ]
            append_pdata(pdata_path, postings)

            # Restore into a fresh index
            index = InvertedIndex()
            count = index.restore_from_pdata(pdata_path)

            self.assertEqual(count, 2, "Should restore 2 postings")
            results = index.search("python")
            urls = [r.url for r in results]
            self.assertIn("https://example.com/py", urls)

        finally:
            os.unlink(pdata_path)

    def test_restore_from_nonexistent_pdata(self):
        """restore_from_pdata on a missing file should return 0 and not raise."""
        index = InvertedIndex()
        count = index.restore_from_pdata("/nonexistent/path/p.data")
        self.assertEqual(count, 0)
        self.assertEqual(index.doc_count, 0)

    def test_restore_rebuilds_doc_count(self):
        from indexer.postings import append_pdata

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".data", delete=False
        ) as fh:
            pdata_path = fh.name

        try:
            postings = [
                _make_posting(token="asyncio", url="https://a.com/1"),
                _make_posting(token="threading", url="https://a.com/2"),
            ]
            append_pdata(pdata_path, postings)

            index = InvertedIndex()
            index.restore_from_pdata(pdata_path)
            self.assertEqual(index.doc_count, 2)

        finally:
            os.unlink(pdata_path)


if __name__ == "__main__":
    unittest.main()
