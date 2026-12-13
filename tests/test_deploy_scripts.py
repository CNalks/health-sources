"""服务器侧脚本（deploy/gh-dispatch、deploy/notify/hs-notify）的离线测试：不联网，urlopen / sleep / 时钟都注入。"""
import contextlib
import importlib.machinery
import importlib.util
import io
import json
import os
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

from tests.helpers import ROOT


def load_script(rel: str, name: str):
    loader = importlib.machinery.SourceFileLoader(name, str(ROOT / rel))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


class _Resp:
    def __init__(self, status=204):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeUrlopen:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.requests = []

    def __call__(self, req, timeout=None):
        self.requests.append(req)
        o = self.outcomes.pop(0)
        if isinstance(o, int) and o >= 400:
            raise urllib.error.HTTPError(req.full_url, o, "err", {}, None)
        if isinstance(o, Exception):
            raise o
        return _Resp(o)


class GhDispatchTests(unittest.TestCase):
    TOKEN = "github_pat_TESTSECRET123"

    def setUp(self):
        self.mod = load_script("deploy/gh-dispatch", "gh_dispatch_under_test")
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        (d / "creds").mkdir()
        (d / "creds" / "github-dispatch.token").write_text(self.TOKEN + "\n", encoding="utf-8")
        env = mock.patch.dict(os.environ, {"CREDENTIALS_DIRECTORY": str(d / "creds"), "STATE_DIRECTORY": str(d / "state")})
        env.start()
        self.addCleanup(env.stop)
        self.addCleanup(self.tmp.cleanup)
        self.clock = [1_000_000.0]

    def run_main(self, argv, outcomes):
        op, slept = FakeUrlopen(outcomes), []
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = self.mod.main(argv, urlopen=op, sleep=slept.append, clock=lambda: self.clock[0])
        self.assertNotIn(self.TOKEN, out.getvalue() + err.getvalue())       # 令牌永不打印
        return rc, op, slept

    def test_dispatch_posts_workflow_dispatch_with_inputs(self):
        rc, op, _ = self.run_main(["fetch-blocked.yml", "reason=server"], [204])
        self.assertEqual(rc, 0)
        (req,) = op.requests
        self.assertEqual(req.full_url,
                         "https://api.github.com/repos/CNalks/health-sources/actions/workflows/fetch-blocked.yml/dispatches")
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(json.loads(req.data), {"ref": "main", "inputs": {"reason": "server"}})
        self.assertEqual(req.get_header("Authorization"), f"Bearer {self.TOKEN}")

    def test_same_workflow_is_debounced_for_ten_minutes(self):
        self.assertEqual(self.run_main(["ghs-site.yml", "reason=server"], [204])[0], 0)
        self.clock[0] += 300
        rc, op, _ = self.run_main(["ghs-site.yml", "reason=server"], [204])
        self.assertEqual((rc, len(op.requests)), (0, 0))
        self.clock[0] += 400                                                  # 超过 10 分钟
        rc, op, _ = self.run_main(["ghs-site.yml", "reason=server"], [204])
        self.assertEqual((rc, len(op.requests)), (0, 1))

    def test_alerts_for_different_units_are_not_merged(self):
        self.assertEqual(self.run_main(["hs-alert.yml", "unit=health-sources.service"], [204])[0], 0)
        rc, op, _ = self.run_main(["hs-alert.yml", "unit=hs-push@cdc.service"], [204])
        self.assertEqual((rc, len(op.requests)), (0, 1))
        rc, op, _ = self.run_main(["hs-alert.yml", "unit=health-sources.service"], [204])
        self.assertEqual((rc, len(op.requests)), (0, 0))

    def test_retries_three_times_on_5xx_and_network_errors(self):
        rc, op, slept = self.run_main(["fetch-blocked.yml"], [502, urllib.error.URLError("down"), 503, 204])
        self.assertEqual((rc, len(op.requests)), (0, 4))
        self.assertEqual(slept, [10.0, 20.0, 40.0])
        rc, op, _ = self.run_main(["ghs-site.yml"], [500, 500, 500, 500, 204])
        self.assertEqual((rc, len(op.requests)), (1, 4))

    def test_client_errors_are_not_retried_and_not_remembered(self):
        rc, op, slept = self.run_main(["fetch-blocked.yml", "bogus=1"], [422])
        self.assertEqual((rc, len(op.requests), slept), (1, 1, []))
        rc, op, _ = self.run_main(["fetch-blocked.yml"], [204])               # 失败的那次不计入去抖
        self.assertEqual((rc, len(op.requests)), (0, 1))

    def test_bad_arguments(self):
        for argv in ([], ["not-a-workflow"], ["x.yml", "novalue"], ["x.yml", "k=$(id)"], ["x.yml", "1k=v"]):
            rc, op, _ = self.run_main(argv, [])
            self.assertEqual((rc, op.requests), (2, []), argv)


class HsNotifyTests(unittest.TestCase):
    def test_alert_arguments_are_sanitised_and_accepted_by_gh_dispatch(self):
        notify = load_script("deploy/notify/hs-notify", "hs_notify_under_test")
        gh = load_script("deploy/gh-dispatch", "gh_dispatch_for_notify")
        args = notify.build_args("hs-push@cdc.service", {"MONITOR_SERVICE_RESULT": "exit-code",
                                                         "MONITOR_EXIT_CODE": "exited",
                                                         "MONITOR_EXIT_STATUS": "1; rm -rf /"})
        self.assertEqual(args[:5], ["hs-alert.yml", "unit=hs-push@cdc.service", "result=exit-code",
                                    "exit_code=exited", "exit_status=1rm-rf"])
        self.assertTrue(args[5].startswith("at="))
        workflow, inputs = gh.parse_args(args)
        self.assertEqual((workflow, inputs["unit"]), ("hs-alert.yml", "hs-push@cdc.service"))
        self.assertEqual(notify.build_args("bad unit\nname", {})[1], "unit=invalid-unit-name")
        self.assertEqual([a.split("=")[0] for a in notify.build_args("x.service", {})], ["hs-alert.yml", "unit", "at"])


if __name__ == "__main__":
    unittest.main()
