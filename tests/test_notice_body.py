import unittest
from unittest.mock import patch
from datetime import datetime, timezone
import requests

from health_sources import notice_body as nb

E = "https://www.ecdc.europa.eu/en/public-health-events/2026-xyz-12345/2026-12-18"
H = "https://www.chp.gov.hk/en/media/116/110660.html"
INFO = "https://www.info.gov.hk/gia/general/202612/18/P2026121800664.htm"
TITLE = "Updated data & regional reporting"
PARA = ("The surveillance report lists 28 notifications in the period. "
        "The weekly data cover participating districts only. ")
E_PAGE = f"""
<link rel="canonical" href="{E}"><h1>Updated data &amp; regional reporting</h1>
<time datetime="2026-12-18T12:00:00Z">Today</time>
<h2 id="section-overview">Overview</h2><p><span>{PARA}</span>
<script>ignored</script><style>ignored</style></p>
<h2 id="section-assessment">Assessment</h2><p>Assessment sentence from the current update.</p>
<h2>Latest updates</h2><p>Stale data from the archive.</p>"""
JUMP = f'<meta http-equiv="refresh" content="0; URL={INFO}">'
PRESS = f'<span id="PRHeadlineSpan">{TITLE}</span><span id="pressrelease"><span>{PARA}</span>Final sentence.</span>irrelevant'


def row(url=E, key="x"):
    return {"kind": "news", "id": key, "license": "publisher", "source": "ecdc" if url == E else "hk_chp",
            "published_at": "2026-12-18T12:00:00+00:00" if url == E else "2026-12-17T16:00:00+00:00",
            "summary": "", "url": url, "title": TITLE}


class Offline:
    def __init__(self, routes):
        self.routes = routes
        self.session = self
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append(url)
        assert kwargs["allow_redirects"] is False and kwargs["stream"]
        body = self.routes[url]
        if isinstance(body, Exception):
            raise body
        response = requests.Response()
        response.status_code = 200
        response.headers["Content-Type"] = "text/html; charset=UTF-8"
        response._content = body.encode()
        response._content_consumed = True
        return response


class Store:
    def __init__(self, old=()):
        self.old = old

    def iter_records(self, **_kwargs):
        return iter(self.old)


class OfficialBodyTests(unittest.TestCase):
    def test_ecdc_uses_selected_sections_only(self):
        excerpt = nb.official_excerpt(row(), Offline({E: E_PAGE}))
        self.assertEqual(excerpt, PARA + "Assessment sentence from the current update.")
        for old, new in [(E, E + "?other=1"), ("18T12", "17T12"), ("Updated data", "Other data"),
                         ("section-overview", "section-archive")]:
            self.assertIsNone(nb.official_excerpt(row(), Offline({E: E_PAGE.replace(old, new)})))

    def test_chp_release_is_date_and_title_bound_in_hong_kong_time(self):
        self.assertEqual(nb.official_excerpt(row(H), Offline({H: JUMP, INFO: PRESS})), PARA + "Final sentence.")
        self.assertIsNone(nb.official_excerpt(row(H), Offline({H:JUMP, INFO:PRESS.replace(TITLE, "Unrelated")})))
        for target in (INFO.replace("18/P", "17/P"), INFO.replace("21800", "21700"),
                       INFO.replace("www.info.gov.hk", "www.info.gov.hk.attacker.example"),
                       INFO.replace("https", "http"), INFO + "?next=xyz"):
            http = Offline({H: JUMP.replace(INFO, target)})
            self.assertIsNone(nb.official_excerpt(row(H), http))
            self.assertEqual(http.calls, [H])

    def test_reject_multiple_redirects_and_untrusted_origins(self):
        for url in (H + "?url=other", "http://127.0.0.1/", H.replace(".hk/", ".hk:8888/")):
            self.assertIsNone(nb.official_excerpt(row(url), Offline({})))
        self.assertIsNone(nb.official_excerpt(row(H), Offline({H: JUMP*2})))
        self.assertIsNone(nb.official_excerpt(row(H), Offline({H:JUMP, INFO:PRESS+JUMP})))

    def test_missing_evidence_does_not_discard_the_notice(self):
        for cause in (requests.Timeout(), "error page", "<h1>wrong</h1>", "!" * (nb.LIMIT+1)):
            item = row()
            result = nb.fill_notices([item], Store(), Offline({E:cause}), "2026-12-19T00:00:00Z")
            self.assertTrue(result)
            self.assertEqual(item["summary"], "")

    def test_limits_and_no_automatic_refresh_of_complete_bodies(self):
        a, b, c, d = [row(key=k) for k in "abcd"]
        saved = {**a, "summary": PARA}
        http = Offline({E:E_PAGE})
        with patch("time.sleep"):
            nb.fill_notices([a,b,c,d], Store([saved,b,c]), http, "2026-12-19T00:00:00Z")
        self.assertEqual(http.calls, [E,E])
        self.assertEqual([bool(x["summary"]) for x in [a,b,c,d]], [False,True,False,True])
        self.assertTrue(nb.fill_notices([row()], Store(), Offline({}), "2026-12-19T00:00:00Z", budget=0))
        self.assertEqual(nb.fill_notices([row()], Store(), Offline({}), "2026-12-30T00:00:00Z"), [])
        self.assertEqual(nb.fill_notices([saved], Store(), Offline({}), "2026-12-19T00:00:00Z"), [])

    def test_cut_at_a_sentence_boundary(self):
        self.assertEqual(nb._excerpt("Complete. " + "Unfinished "*80, 90), "Complete.")
        self.assertEqual(nb._excerpt("Unfinished "*80, 90), "")
        self.assertLessEqual(len(nb._excerpt(PARA*500, 1100)), 1100)

    def test_multi_event_press_release_keeps_each_week_and_total(self):
        text = ("The department announced a local update on December 18. " + "General reminders. "*80
                + "First event ---- The centre recorded 3 cases this week. "
                + "The patient travelled before the reporting period. Hong Kong has recorded 47 cases this year. "
                + "Global data contain 5000 cases. Second event ----- No new cases were recorded this week. "
                + "Hong Kong has recorded 10 cases so far this year. Public information ---- Visit the department.")
        excerpt = nb._press_excerpt(text)
        for s in ("December 18", "3 cases", "47 cases", "No new cases", "10 cases", "Second event"):
            self.assertIn(s, excerpt)
        for s in ("patient", "5000", "Visit the department"):
            self.assertNotIn(s, excerpt)
        self.assertLessEqual(len(excerpt), 1100)

    def test_chp_removes_only_the_known_font_setting_before_download(self):
        jump = JUMP.replace(INFO, INFO + "?fontSize=1")
        http = Offline({H:jump, INFO:PRESS})
        self.assertEqual(nb.official_excerpt(row(H), http), PARA + "Final sentence.")
        self.assertEqual(http.calls, [H, INFO])
        for suffix in ("?fontSize=1&next=x", "?fontSize=1#test", "?next=x?fontSize=1", "?fontSize=10"):
            http = Offline({H: JUMP.replace(INFO, INFO + suffix)})
            self.assertIsNone(nb.official_excerpt(row(H), http))
            self.assertEqual(http.calls, [H])
