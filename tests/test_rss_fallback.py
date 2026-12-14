import unittest
from pathlib import Path
from unittest.mock import Mock

from health_sources.adapters.rss import fetch
from health_sources.runner import load_config

NOW = "2026-12-15T00:00:00+00:00"


class TestFallback(unittest.TestCase):
    def setUp(self):
        cfg = load_config(Path(__file__).resolve().parents[1] / "sources.yaml")
        self.src = next(s for s in cfg["sources"] if s["id"] == "eurosurveillance")
        self.work = {"DOI": "10.2807/1560-7917.es.2026.31.49.2601007", "ISSN": ["1560-7917"],
                     "type": "journal-article", "published": {"date-parts": [[2026, 12, 10]]}, "title": ["Test"]}

    def call(self, items, total=1):
        http = Mock()
        response = Mock()
        response.json.return_value = {"message": {"items": items, "total-results": total}}
        http.get.side_effect = [RuntimeError("403"), response]
        return fetch(self.src, http, NOW)

    def test_fallback(self):
        article, = self.call([self.work])
        self.assertEqual(article["doi"], self.work["DOI"])
        self.assertEqual(article["url"], "https://www.eurosurveillance.org/content/" + self.work["DOI"])
        self.assertIn("403", self.src["_warnings"][0])
        self.assertIn("Crossref", self.src["_warnings"][1])

    def test_fail_closed(self):
        for items, count in [([], 0), ([self.work], 2), ([dict(self.work, ISSN=["other"])], 1),
                             ([dict(self.work, published={"date-parts": [[2026, 11, 28]]})], 1),
                             ([dict(self.work, published={"date-parts": [[2026, 12, 16]]})], 1)]:
            with self.subTest(items=items), self.assertRaisesRegex(RuntimeError, "403.*Crossref"):
                self.call(items, count)

    def test_primary_and_opt_in(self):
        http = Mock()
        http.get.return_value.content = b'<rss version="2.0"><channel><item><title>Title</title><link>https://example.org/</link></item></channel></rss>'
        self.assertEqual(len(fetch(self.src, http, NOW)), 1)
        http.get.assert_called_once()
        del self.src["fallback"]
        with self.assertRaisesRegex(RuntimeError, "403"):
            self.call([self.work])
