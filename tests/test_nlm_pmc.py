import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from health_sources.adapters import nlm_pmc
from health_sources.runner import load_config
from health_sources.schema import validate

CONFIG = load_config(Path(__file__).resolve().parents[1] / "sources.nlm.yaml")
CFG = CONFIG["sources"][0]
NOW = "2026-12-27T03:00:00+00:00"
DOC = {"articleids": [{"idtype": "doi", "value": "10.1371/journal.pgph.0000001"},
                      {"idtype": "pmcid", "value": "PMC123"}, {"idtype": "pmid", "value": "456"}],
       "title": "Health coverage", "source": "PLOS Glob Public Health", "epubdate": "2026 Dec 20"}


class NLMTest(unittest.TestCase):
    @patch("health_sources.adapters.nlm_pmc.time.sleep")
    def test_discover(self, sleep):
        http = Mock()
        http.get.return_value.json.side_effect = [
            {"esearchresult": {"count": "1", "idlist": ["123"], "errorlist": {"fieldsnotfound": []}}}, {"result": {"123": DOC}},
            {"esearchresult": {"count": "1", "idlist": ["456"]}}]
        row, = nlm_pmc.fetch(CFG, http, NOW)
        self.assertFalse(validate(row))
        self.assertFalse(CONFIG["enrich"]["enabled"])
        self.assertFalse(row["figures_allowed"])
        self.assertIsNone(row["license"])
        self.assertEqual(row["pmcid"], "PMC123")
        self.assertEqual(row["published_at"][:10], "2026-12-20")
        self.assertIn("[edat]", http.get.call_args_list[0].kwargs["params"]["term"])

    def test_wrong_source_or_pending_date(self):
        with self.assertRaises(ValueError):
            nlm_pmc._record(CFG, DOC, "1", NOW)
        with self.assertRaises(ValueError):
            nlm_pmc._record(CFG, dict(DOC, source="Other"), "123", NOW)
        for changes in ({"epubdate": "2026"}, {"title": "Retraction: Other"}, {"title":"RETRACTED: Original"}):
            self.assertIsNone(nlm_pmc._record(CFG, dict(DOC, **changes), "123", NOW))

    @patch("health_sources.adapters.nlm_pmc.time.sleep")
    def test_pubmed_excludes_unmarked_retraction(self, sleep):
        http = Mock()
        http.get.return_value.json.side_effect = [
            {"esearchresult": {"count": "1", "idlist": ["123"]}}, {"result": {"123": DOC}},
            {"esearchresult": {"count": "0", "idlist": []}}]
        with self.assertRaisesRegex(ValueError, "no usable"):
            nlm_pmc.fetch(CFG, http, NOW)
        params = http.get.call_args_list[-1].kwargs["params"]
        self.assertEqual(params["db"], "pubmed")
        self.assertIn('"retracted publication"[pt]', params["term"])

    def test_truncated(self):
        http = Mock()
        http.get.return_value.json.return_value = {"esearchresult": {"count": "2", "idlist": ["123"]}}
        with self.assertRaises(ValueError):
            nlm_pmc.fetch(CFG, http, NOW)
