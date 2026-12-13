"""2026-12 审查修复的回归测试（离线；沿用 tests/helpers 的假 HTTP 与 fixtures）。"""
import contextlib
import importlib.machinery
import importlib.util
import io
import json
import os
import tempfile
import time
import unittest
from pathlib import Path

import requests
import yaml

from health_sources import push as P
from health_sources import runner, tags as tagmod
from health_sources.adapters import mmwr, paho
from health_sources.http import Http
from health_sources.store import Store
from tests.helpers import NOW, ROOT, FakeHttp, fixture, source_cfg
from tests.test_core import good_record
from tests.test_push import NOW as PNOW, FakeSubscriber, recs, rid

T0 = "2026-10-24T03:00:00+00:00"


def _store(d):
    return Store(Path(d) / "hs.sqlite")


class StrictStampTests(unittest.TestCase):
    """HS-01：同一个 now 的多次写入必须拿到严格递增的 updated_at / deleted_at，推送游标才不会越过之后的写入。"""

    def test_push_between_two_writes_of_the_same_run_does_not_skip(self):
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            st.upsert(recs(3, start=7), T0)              # 第一个来源提交：id 7..9
            fake = FakeSubscriber()
            sub = P.Subscriber(name="cdc", transport="fake", batch_size=50)
            ro = Store(Path(d) / "hs.sqlite", readonly=True)
            P.push(ro, fake, sub, now=PNOW)               # 推送恰好在两次提交之间读库
            self.assertEqual(fake.state["records"]["id"], rid(9))
            st.upsert(recs(3, start=1), T0)              # 同一次运行（同一个 now）的下一个来源：id 1..3 更小
            P.push(ro, fake, sub, now=PNOW)
            ro.close()
            # 旧实现：id 1..3 的 updated_at 也是 T0 且 id < 游标 id，永远读不到（要等每周对账才补上）
            self.assertEqual(sorted(fake.live()), [rid(i) for i in (1, 2, 3, 7, 8, 9)])
            st.close()

    def test_stamps_increase_and_first_write_keeps_now(self):
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            st.upsert(recs(1), T0)
            u1 = st.conn.execute("SELECT updated_at FROM records").fetchone()[0]
            self.assertEqual(u1, T0)
            st.upsert([dict(recs(1)[0], summary="changed")], T0)
            u2 = st.conn.execute("SELECT updated_at FROM records").fetchone()[0]
            self.assertGreater(u2, u1)
            self.assertEqual(u2, "2026-10-24T03:00:01+00:00")
            # 内容没变：updated_at 不动
            st.upsert([dict(recs(1)[0], summary="changed")], T0)
            self.assertEqual(st.conn.execute("SELECT updated_at FROM records").fetchone()[0], u2)
            st.close()

    def test_enrichment_bumps_cursor_but_keeps_enriched_at(self):
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            st.upsert(recs(1), T0)
            st.apply_enrichment(rid(1), {"pmcid": "PMC1"}, T0, "europepmc")
            row = st.conn.execute("SELECT updated_at, enriched_at FROM records").fetchone()
            self.assertGreater(row["updated_at"], T0)
            self.assertEqual(row["enriched_at"], T0)
            st.close()

    def test_tombstone_stamps_increase(self):
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            st.upsert(recs(2, source="a") + recs(2, start=10, source="b"), T0)
            st.purge_source("a", T0)
            st.purge_source("b", T0)
            rows = st.conn.execute("SELECT source, deleted_at FROM tombstones ORDER BY deleted_at").fetchall()
            a = {r["deleted_at"] for r in rows if r["source"] == "a"}
            b = {r["deleted_at"] for r in rows if r["source"] == "b"}
            self.assertLess(max(a), min(b))
            st.close()

    def test_source_runs_warnings_are_a_list(self):
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            st.mark_source_ok("x", NOW, 1, ["w1"])
            st.mark_source_ok("y", NOW, 1, [])
            runs = st.source_runs()
            self.assertEqual(runs["x"]["warnings"], ["w1"])
            self.assertIsNone(runs["y"]["warnings"])
            st.close()


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0
        self.headers = {}

    def _next(self):
        self.calls += 1
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    def get(self, *a, **k):
        return self._next()

    def head(self, *a, **k):
        return self._next()


def _resp(code, headers=None, url="https://x.org/a"):
    r = requests.Response()
    r.status_code = code
    r.url = url
    r.headers = requests.structures.CaseInsensitiveDict(headers or {})
    r._content = b""
    return r


class HttpTests(unittest.TestCase):
    def http(self, responses):
        h = Http("t", timeout=5, retries=2, backoff=0)
        h.session = _Session(responses)
        return h

    def test_404_is_not_retried(self):
        h = self.http([_resp(404), _resp(200), _resp(200)])
        with self.assertRaises(requests.HTTPError):
            h.get("https://x.org/a")
        self.assertEqual(h.session.calls, 1)

    def test_503_and_429_are_retried(self):
        h = self.http([_resp(503), _resp(429), _resp(200)])
        self.assertEqual(h.get("https://x.org/a").status_code, 200)
        self.assertEqual(h.session.calls, 3)

    def test_relative_redirect_is_made_absolute(self):
        h = self.http([_resp(302, {"Location": "/mmwr/volumes/75/wr/mm7541a2.htm"})])
        self.assertEqual(h.resolve_redirect("https://tools.cdc.gov/api/embed/downloader/download.asp?m=1&c=2"),
                         "https://tools.cdc.gov/mmwr/volumes/75/wr/mm7541a2.htm")


class MmwrUnresolvedTests(unittest.TestCase):
    """HS-02：跳转没解析出来的条目不入库，避免同一篇按 URL / 按 DOI 变成两条。"""

    def test_all_unresolved_fails_source_instead_of_storing_url_ids(self):
        cfg = runner.load_config(ROOT / "sources.yaml")
        src = dict({s["id"]: s for s in cfg["sources"]}["mmwr"], resolve_retry_delay_seconds=0)
        http = FakeHttp({"https://tools.cdc.gov/api/v2": fixture("mmwr.xml")})    # HEAD 全部失败
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            res = runner.collect_source(src, http, st, NOW)
            self.assertFalse(res["ok"])
            self.assertEqual(st.records(), [])
            st.close()

    def test_backfill_parse_filters_downloader_links(self):
        cfg = dict(source_cfg("mmwr"), max_items=4)
        recs_ = mmwr.parse(fixture("mmwr.xml"), cfg, NOW, {})
        self.assertEqual(recs_, [])
        legacy = mmwr.parse(fixture("mmwr.xml"), cfg, NOW)     # 不给 resolved：纯解析，行为不变
        self.assertEqual(len(legacy), 4)


class MmwrAliasCleanupTests(unittest.TestCase):
    def test_existing_downloader_duplicates_are_merged_by_title(self):
        title = "Notes from the Field: Dengue Outbreak - American Samoa, 2025-2026"
        alias_url = "https://tools.cdc.gov/api/embed/downloader/download.asp?c=766823&m=342778"
        lone_url = "https://tools.cdc.gov/api/embed/downloader/download.asp?c=1&m=342778"
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            st.upsert([
                good_record(id="3ae940e5a3d813be", source="mmwr", title=title, url=alias_url),
                good_record(id="66faeab6c294388e", source="mmwr", title=title, doi="10.15585/mmwr.mm7544a2",
                            url="https://www.cdc.gov/mmwr/volumes/75/wr/mm7544a2.htm"),
                good_record(id="0000000000000abc", source="mmwr", title="No twin yet", url=lone_url),
            ], T0)
            cfg = runner.load_config(ROOT / "sources.yaml")
            self.assertEqual(runner.merge_mmwr_aliases(cfg, st, "2026-10-25T03:00:00+00:00"), 1)
            ids = {r["id"] for r in st.records()}
            self.assertEqual(ids, {"66faeab6c294388e", "0000000000000abc"})   # 配不上的保留，不推测
            tomb = st.conn.execute("SELECT id, reason FROM tombstones").fetchall()
            self.assertEqual([(t["id"], t["reason"]) for t in tomb], [("3ae940e5a3d813be", "merged")])
            st.close()


EMPTY_RSS = b'<?xml version="1.0"?><rss version="2.0"><channel><title>HAN</title><link>https://x</link></channel></rss>'
HTML_200 = b"<!DOCTYPE html><html><head><title>Maintenance</title></head><body><p>Back soon</p></body></html>"


class AllowEmptyTests(unittest.TestCase):
    """HS-08：allow_empty 只接受「合法的空 feed」，200 的 HTML 维护页不能算成功。"""

    def run_han(self, body):
        cfg = runner.load_config(ROOT / "sources.yaml")
        src = dict({s["id"]: s for s in cfg["sources"]}["cdc_han"])
        http = FakeHttp({src["url"]: body})
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            try:
                return runner.collect_source(src, http, st, NOW)
            finally:
                st.close()

    def test_valid_empty_feed_is_ok(self):
        res = self.run_han(EMPTY_RSS)
        self.assertTrue(res["ok"])
        self.assertEqual(res["count"], 0)

    def test_html_page_is_a_failure(self):
        self.assertFalse(self.run_han(HTML_200)["ok"])


class PushLimitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "hs.sqlite"
        self.store = Store(self.db)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def ro(self):
        s = Store(self.db, readonly=True)
        self.addCleanup(s.close)
        return s

    def test_body_limit_counts_tombstones(self):
        """HS-09：records + deleted + 信封 一起不超过 max_body_bytes。"""
        self.store.upsert(recs(40, start=100, source="old"), T0)
        self.store.purge_source("old", "2026-10-24T04:00:00+00:00")
        big = recs(3)
        for r in big:
            r["summary"] = "x" * 3000
        self.store.upsert(big, "2026-10-24T05:00:00+00:00")
        sub = P.Subscriber(name="cdc", transport="fake", batch_size=50, max_body_bytes=12000)
        fake = FakeSubscriber()
        P.push(self.ro(), fake, sub, now=PNOW)
        ups = [b for b in fake.bodies if b["action"] == "upsert"]
        for b in ups:
            self.assertLessEqual(len(json.dumps(b, ensure_ascii=False).encode("utf-8")), 12000)
        self.assertEqual(sorted(fake.live()), [rid(1), rid(2), rid(3)])
        self.assertEqual(sum(len(b["deleted"]) for b in ups), 40)

    def test_oversized_record_trimmed_or_skipped_without_stalling(self):
        """HS-04：超过订阅方 16 KB 单条上限的记录不能让整条推送永久卡住。"""
        many = good_record(id=rid(1), source="eid", url="https://e.org/1", title="Consortium",
                           authors=[f"Author Number {i:04d}" for i in range(2000)])
        huge = good_record(id=rid(2), source="eid", url="https://e.org/2", title="T" * 20000)
        normal = good_record(id=rid(3), source="eid", url="https://e.org/3", title="Fine")
        self.store.upsert([many, huge, normal], T0)
        sub = P.Subscriber(name="cdc", transport="fake", batch_size=10)
        fake = FakeSubscriber()
        s = P.push(self.ro(), fake, sub, now=PNOW)
        self.assertTrue(s["complete"])
        self.assertEqual(s["skippedOversize"], 1)        # D2 的计数名
        live = fake.live()
        self.assertEqual(sorted(live), [rid(1), rid(3)])
        doc = {k: v for k, v in live[rid(1)].items() if k != "deleted"}
        self.assertLessEqual(len(json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode()), 16 * 1024)
        self.assertLess(len(doc["authors"]), 2000)
        self.assertEqual(doc["content_hash"], P.content_hash(doc))
        # 对账用同样的整形：不会把截短过的那条当成「内容不同」反复补推
        r = P.reconcile(self.ro(), fake, sub, now=PNOW)
        self.assertEqual((r["missing"], r["changed"], r["skippedOversize"]), (0, 0, 1))
        self.assertTrue(r["complete"])

    def test_normal_records_hash_unchanged(self):
        r = dict(recs(1)[0], hs_updated_at=T0, sort_key=T0)
        self.assertEqual(P.to_push(r), P.to_push(r, max_record_bytes=16 * 1024))

    def test_hmac_transport_retries_network_errors_with_fresh_nonce(self):
        class S:
            def __init__(self):
                self.sent = []

            def post(self, url, data=None, headers=None, timeout=None):
                self.sent.append(headers)
                if len(self.sent) == 1:
                    raise requests.ConnectionError("reset")
                class R:
                    status_code = 200
                    def json(self):
                        return {"ok": True, "data": {"x": 1}}
                return R()
        sess, slept = S(), []
        t = P.HmacHttpsTransport("https://example.org/hs-ingest", "s3cret", session=sess, clock=lambda: 100,
                                 sleep=slept.append)
        self.assertEqual(t.call({"action": "cursor"}), {"x": 1})
        self.assertEqual(len(sess.sent), 2)
        self.assertNotEqual(sess.sent[0]["X-HS-Nonce"], sess.sent[1]["X-HS-Nonce"])
        self.assertEqual(len(slept), 1)


class CountryTagTests(unittest.TestCase):
    """HS-12：美国州名 / 食品与国家名撞车。"""

    def test_us_states_and_food_not_tagged(self):
        self.assertNotIn("MEX", tagmod.country_iso3("Measles Outbreak - New Mexico and Texas, 2025"))
        self.assertNotIn("JEY", tagmod.country_iso3("Legionnaires' Disease Cluster - New Jersey"))
        self.assertNotIn("GEO", tagmod.country_iso3("Hepatitis A Among People Experiencing Homelessness - Georgia, United States"))
        self.assertNotIn("TUR", tagmod.country_iso3("Salmonella Outbreak Linked to Ground Turkey"))

    @unittest.skipUnless(importlib.util.find_spec("pycountry"), "pycountry not installed")
    def test_real_countries_still_tagged(self):
        self.assertIn("MEX", tagmod.country_iso3("Dengue - Mexico"))
        self.assertIn("GEO", tagmod.country_iso3("Anthrax - Georgia"))


class ExportTmpTests(unittest.TestCase):
    """HS-03：by-source/ 里不能出现临时文件（公卫前沿 hs-sync 只接受 by-source/<id>.jsonl，整包拒收）。"""

    def test_no_dotfiles_in_by_source_and_stale_leftovers_removed(self):
        with tempfile.TemporaryDirectory() as d:
            data = Path(d)
            st = _store(d)
            st.upsert(recs(2), T0)
            (data / "by-source").mkdir()
            left = data / "by-source" / ".eid.jsonl.ab12cd"          # 旧版本进程被杀后留下的
            left.write_text("partial")
            old = time.time() - 3600
            os.utime(left, (old, old))
            runner.export(st, data, window_days=36500, now=NOW)
            names = [p.name for p in (data / "by-source").iterdir()]
            self.assertEqual(names, ["eid.jsonl"])
            self.assertTrue((data / "status.json").exists())
            st.close()


class RunBudgetTests(unittest.TestCase):
    """HS-10：时间预算用完时剩余来源标 stale，但导出和 status.json 照常写出。"""

    def test_budget_exhausted_still_exports(self):
        with tempfile.TemporaryDirectory() as d:
            cfg = yaml.safe_load((ROOT / "sources.yaml").read_text(encoding="utf-8"))
            cfg["sources"] = [s for s in cfg["sources"] if s["id"] in ("who_don", "plos_ntds")]
            cfg["run"] = {"max_seconds": -1}
            p = Path(d) / "sources.yaml"
            p.write_text(yaml.safe_dump(cfg, allow_unicode=True), encoding="utf-8")
            orig = runner.Http
            runner.Http = lambda *a, **k: FakeHttp({})
            try:
                res = runner.run(p, d, do_enrich=False, now=NOW)
            finally:
                runner.Http = orig
            self.assertTrue(all(not r["ok"] and "budget" in r["error"] for r in res))
            status = json.loads((Path(d) / "status.json").read_text())
            self.assertEqual(status["runs"]["who_don"]["last_status"], "failed")

    def test_stale_feed_warning(self):
        cfg = runner.load_config(ROOT / "sources.yaml")
        src = dict({s["id"]: s for s in cfg["sources"]}["who_don"])
        http = FakeHttp({"https://www.who.int/": fixture("who_don.json")})
        with tempfile.TemporaryDirectory() as d:
            st = _store(d)
            res = runner.collect_source(src, http, st, "2027-06-01T03:00:00+00:00")
            st.close()
        self.assertTrue(res["ok"])
        self.assertTrue(any("days old" in w for w in res["warnings"]))


PAHO_CFG = {"id": "paho", "kind": "news", "lang": "en", "url": "https://www.paho.org/en/epidemiological-alerts-and-updates",
            "max_items": 30, "license": "© PAHO/WHO", "figures_allowed": False}


class InboxAndPahoTests(unittest.TestCase):
    def test_late_inbox_is_used_with_warning(self):
        recs_ = paho.parse(fixture("paho_alerts.html"), PAHO_CFG, NOW)
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "paho.jsonl"
            p.write_text("".join(json.dumps(r) + "\n" for r in recs_), encoding="utf-8")
            t = time.time() - 40 * 3600
            os.utime(p, (t, t))
            cfg = {**PAHO_CFG, "inbox": str(p)}
            out = paho.fetch(cfg, http=None, fetched_at=NOW)
        self.assertEqual(len(out), len(recs_))
        self.assertTrue(any("delivery late" in w for w in cfg["_warnings"]))

    def test_summary_budget_stops_detail_requests(self):
        recs_ = paho.parse(fixture("paho_alerts.html"), PAHO_CFG, NOW)
        http = FakeHttp({})
        ticks = iter(range(0, 10_000, 1000))
        cfg = {"summary_max_seconds": 500, "summary_delay_seconds": 0}
        paho._fill_summaries(recs_, http, cfg, clock=lambda: next(ticks))
        self.assertLessEqual(len(http.calls), 1)
        self.assertTrue(any("budget" in w for w in cfg["_warnings"]))


class IntakeStatusTests(unittest.TestCase):
    def load(self):
        path = ROOT / "deploy" / "intake" / "hs-intake"
        loader = importlib.machinery.SourceFileLoader("hs_intake_under_test", str(path))
        spec = importlib.util.spec_from_loader(loader.name, loader)
        mod = importlib.util.module_from_spec(spec)
        loader.exec_module(mod)
        return mod

    def test_hs_status_omits_error_texts(self):
        mod = self.load()
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "status.json"
            p.write_text(json.dumps({"generated_at": NOW, "runs": {"paho": {
                "last_status": "failed", "last_error": "secret-ish /var/lib/path", "last_success_at": NOW,
                "last_attempt_at": NOW, "last_count": 3, "warnings": ["x"]}},
                "sources": {"paho": {"latest_published_at": NOW, "records": 9}}}), encoding="utf-8")
            mod.HS_STATUS = str(p)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                mod.hs_status()
        out = json.loads(buf.getvalue())
        self.assertEqual(out["runs"]["paho"]["last_status"], "failed")
        self.assertNotIn("last_error", out["runs"]["paho"])
        self.assertNotIn("/var/lib", buf.getvalue())
        self.assertEqual(out["latest"]["paho"], NOW)


class ExportLockTests(unittest.TestCase):
    """X-09：导出期间持有 .export.lock 排他锁（hs-export-read 用共享锁读）；注入的 now 决定 generated_at。"""

    @unittest.skipUnless(runner.fcntl is not None, "fcntl not available")
    def test_lock_file_is_created_world_readable_and_released(self):
        import fcntl
        import stat
        with tempfile.TemporaryDirectory() as d:
            data = Path(d)
            st = _store(d)
            st.upsert(recs(1), T0)
            status = runner.export(st, data, window_days=36500, now=NOW)
            st.close()
            lock = data / runner.EXPORT_LOCK
            self.assertTrue(lock.exists())
            self.assertEqual(stat.S_IMODE(lock.stat().st_mode), 0o644)
            fd = os.open(lock, os.O_RDONLY)            # hs-reader 只读打开即可加共享锁；导出结束后锁已释放
            try:
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            finally:
                os.close(fd)
            self.assertEqual(status["generated_at"], NOW)
            self.assertEqual(json.loads((data / "status.json").read_text())["generated_at"], NOW)


if __name__ == "__main__":
    unittest.main()
