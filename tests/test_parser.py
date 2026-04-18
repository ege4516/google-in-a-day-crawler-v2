"""
tests/test_parser.py

Tests for crawler/parser.py — HTMLLinkParser and normalise_url().
"""
import unittest

from crawler.parser import HTMLLinkParser, normalise_url


# ---------------------------------------------------------------------------
# HTMLLinkParser tests
# ---------------------------------------------------------------------------

class TestHTMLLinkParserLinks(unittest.TestCase):
    """HTMLLinkParser extracts href links."""

    def _parse(self, html: str, base: str = "https://example.com/") -> HTMLLinkParser:
        p = HTMLLinkParser(base_url=base)
        p.feed(html)
        return p

    def test_extracts_absolute_href(self):
        html = '<a href="https://other.com/page">link</a>'
        p = self._parse(html)
        self.assertIn("https://other.com/page", p.links)

    def test_extracts_relative_href_resolved(self):
        html = '<a href="/about">About</a>'
        p = self._parse(html, base="https://example.com/")
        self.assertIn("https://example.com/about", p.links)

    def test_extracts_multiple_links(self):
        html = """
        <a href="/page1">1</a>
        <a href="/page2">2</a>
        <a href="/page3">3</a>
        """
        p = self._parse(html)
        self.assertEqual(len(p.links), 3)

    def test_ignores_links_inside_script(self):
        html = '<script><a href="/secret">x</a></script>'
        p = self._parse(html)
        self.assertNotIn("https://example.com/secret", p.links)

    def test_ignores_links_inside_style(self):
        html = '<style>a[href="/nope"] { color: red; }</style>'
        p = self._parse(html)
        self.assertEqual(p.links, [])

    def test_fragment_stripped(self):
        html = '<a href="/page#section">link</a>'
        p = self._parse(html)
        self.assertIn("https://example.com/page", p.links)
        for link in p.links:
            self.assertNotIn("#", link)

    def test_no_links_returns_empty_list(self):
        html = "<p>no links here</p>"
        p = self._parse(html)
        self.assertEqual(p.links, [])

    def test_rejects_binary_extension_links(self):
        html = '<a href="/image.png">img</a> <a href="/doc.pdf">doc</a>'
        p = self._parse(html)
        for link in p.links:
            self.assertFalse(link.endswith(".png") or link.endswith(".pdf"))

    def test_link_case_insensitive_href(self):
        """href attribute in any case should be picked up."""
        html = '<A HREF="/upper">link</A>'
        p = self._parse(html)
        self.assertIn("https://example.com/upper", p.links)


class TestHTMLLinkParserTitle(unittest.TestCase):
    """HTMLLinkParser extracts title."""

    def test_extracts_title(self):
        html = "<html><head><title>My Page</title></head><body></body></html>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertEqual(p.title, "My Page")

    def test_empty_title(self):
        html = "<html><head></head><body><p>no title</p></body></html>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertEqual(p.title, "")

    def test_title_not_included_in_body_text(self):
        html = "<html><head><title>Title Text</title></head><body><p>Body</p></body></html>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertNotIn("Title Text", p.body_text)
        self.assertIn("Body", p.body_text)


class TestHTMLLinkParserBodyText(unittest.TestCase):
    """HTMLLinkParser extracts body text, skipping script/style."""

    def test_extracts_visible_text(self):
        html = "<p>Hello world</p>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertIn("Hello world", p.body_text)

    def test_skips_script_content(self):
        html = "<p>visible</p><script>var x = 'hidden';</script>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertIn("visible", p.body_text)
        self.assertNotIn("hidden", p.body_text)

    def test_skips_style_content(self):
        html = "<p>visible</p><style>.hidden { color: red; }</style>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertIn("visible", p.body_text)
        self.assertNotIn(".hidden", p.body_text)

    def test_skips_noscript_content(self):
        html = "<p>real</p><noscript>no-js fallback</noscript>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertIn("real", p.body_text)
        self.assertNotIn("no-js fallback", p.body_text)

    def test_body_text_property(self):
        html = "<p>first</p><p>second</p>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertIn("first", p.body_text)
        self.assertIn("second", p.body_text)

    def test_nested_skip_tag(self):
        """Content nested inside a script tag must be skipped."""
        html = "<script><div><p>totally hidden</p></div></script><p>shown</p>"
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertNotIn("totally hidden", p.body_text)
        self.assertIn("shown", p.body_text)


class TestHTMLLinkParserMalformedHTML(unittest.TestCase):
    """HTMLLinkParser handles malformed HTML without raising."""

    def test_unclosed_tags(self):
        html = "<p>unclosed paragraph <a href='/link'>link"
        p = HTMLLinkParser(base_url="https://example.com/")
        # Should not raise
        p.feed(html)
        self.assertIn("https://example.com/link", p.links)

    def test_empty_string(self):
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed("")
        self.assertEqual(p.links, [])
        self.assertEqual(p.title, "")
        self.assertEqual(p.body_text, "")

    def test_no_href_attribute(self):
        html = '<a name="anchor">no href</a>'
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        self.assertEqual(p.links, [])

    def test_empty_href_ignored(self):
        html = '<a href="">empty</a>'
        p = HTMLLinkParser(base_url="https://example.com/")
        p.feed(html)
        # Empty href after normalise will be rejected
        self.assertEqual(p.links, [])


# ---------------------------------------------------------------------------
# normalise_url tests
# ---------------------------------------------------------------------------

class TestNormaliseURL(unittest.TestCase):
    """normalise_url handles absolute/relative URLs, strips fragments, rejects bad schemes."""

    def test_http_url_passes(self):
        result = normalise_url("http://example.com/page")
        self.assertEqual(result, "http://example.com/page")

    def test_https_url_passes(self):
        result = normalise_url("https://example.com/page")
        self.assertEqual(result, "https://example.com/page")

    def test_strips_fragment(self):
        result = normalise_url("https://example.com/page#section")
        self.assertNotIn("#", result)
        self.assertEqual(result, "https://example.com/page")

    def test_strips_trailing_slash(self):
        result = normalise_url("https://example.com/path/")
        self.assertEqual(result, "https://example.com/path")

    def test_root_path_not_stripped(self):
        result = normalise_url("https://example.com/")
        self.assertEqual(result, "https://example.com/")

    def test_rejects_mailto(self):
        result = normalise_url("mailto:user@example.com")
        self.assertEqual(result, "")

    def test_rejects_javascript(self):
        result = normalise_url("javascript:void(0)")
        self.assertEqual(result, "")

    def test_rejects_ftp(self):
        result = normalise_url("ftp://example.com/file")
        self.assertEqual(result, "")

    def test_rejects_pdf_extension(self):
        result = normalise_url("https://example.com/doc.pdf")
        self.assertEqual(result, "")

    def test_rejects_jpg_extension(self):
        result = normalise_url("https://example.com/img.jpg")
        self.assertEqual(result, "")

    def test_rejects_js_extension(self):
        result = normalise_url("https://example.com/script.js")
        self.assertEqual(result, "")

    def test_rejects_css_extension(self):
        result = normalise_url("https://example.com/style.css")
        self.assertEqual(result, "")

    def test_lowercases_scheme(self):
        result = normalise_url("HTTPS://example.com/page")
        self.assertTrue(result.startswith("https://"))

    def test_lowercases_host(self):
        result = normalise_url("https://EXAMPLE.COM/page")
        self.assertIn("example.com", result)

    def test_keeps_query_string(self):
        result = normalise_url("https://example.com/search?q=python")
        self.assertIn("q=python", result)

    def test_relative_url_without_base_rejects(self):
        """Relative URLs (no scheme) must be rejected."""
        result = normalise_url("/relative/path")
        self.assertEqual(result, "")

    def test_url_with_port(self):
        result = normalise_url("http://localhost:8080/page")
        self.assertEqual(result, "http://localhost:8080/page")


if __name__ == "__main__":
    unittest.main()
