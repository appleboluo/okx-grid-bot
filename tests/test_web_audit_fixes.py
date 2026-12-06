"""2026-11-01 审核回归：真实网关/控制台入口，只有 loopback 和临时文件；Popen 永不启动交易。"""
import http.client
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import cfgedit
import console
import webgate
from common import method_fingerprint, strategy_fingerprint


class GateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.admin = str(Path(self.tmp.name) / "admin.json")
        p = patch.object(webgate, "ADMIN_FILE", self.admin)
        p.start()
        self.addCleanup(p.stop)
        webgate.set_admin("auditor", "old-audit-password")
        p = patch.object(console.Handler, "route_get", return_value={"ok": True})
        p.start()
        self.addCleanup(p.stop)
        self.up = self.server(console.Handler)
        p = patch.object(webgate, "UPSTREAM", self.up.server_address)
        p.start()
        self.addCleanup(p.stop)
        self.gate = self.server(webgate.Gate)

    def server(self, handler):
        srv = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        return srv

    def request(self, method, path, cookie=None, body=None, server=None):
        c = http.client.HTTPConnection(*(server or self.gate).server_address, timeout=5)
        headers = {"X-Token": console.TOKEN}
        if cookie:
            headers["Cookie"] = cookie
        if body:
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        try:
            c.request(method, path, body=body, headers=headers)
            r = c.getresponse()
            return r.status, dict(r.getheaders()), r.read()
        finally:
            c.close()

    def login(self, password="old-audit-password"):
        status, headers, _ = self.request("POST", "/login", body=f"username=auditor&password={password}")
        self.assertEqual(status, 303)
        return headers["Set-Cookie"].split(";", 1)[0]

    def test_admin_cli_revokes_existing_session_across_processes(self):
        cookie = self.login()
        self.assertEqual(self.request("GET", "/api/state", cookie)[0], 200)
        code = """import sys; from unittest.mock import patch
import admin, webgate
webgate.ADMIN_FILE = sys.argv[1]
with patch('builtins.input', return_value='auditor'), patch('getpass.getpass', return_value='new-audit-password'):
    admin.main()
"""
        subprocess.run([sys.executable, "-c", code, self.admin], cwd=str(Path(webgate.__file__).parent),
                       check=True, capture_output=True, text=True)
        self.assertEqual(self.request("GET", "/api/state", cookie)[0], 401)
        self.assertEqual(self.request("GET", "/api/state", self.login("new-audit-password"))[0], 200)

    def test_password_change_during_login_cannot_issue_new_version_session(self):
        old = webgate.load_admin()
        self.assertTrue(webgate.check_login("auditor", "old-audit-password", old))
        webgate.set_admin("auditor", "new-audit-password")
        cookie = webgate.COOKIE + "=" + webgate.new_session("auditor", old)
        self.assertEqual(self.request("GET", "/api/state", cookie)[0], 401)

    def test_head_matches_get_status_headers_and_has_no_body(self):
        cookie = self.login()
        for server, path, auth in [(self.gate, "/", None), (self.gate, "/login", None),
                                   (self.gate, "/api/state", None), (self.gate, "/", cookie),
                                   (self.gate, "/api/state", cookie), (self.up, "/", None),
                                   (self.up, "/api/state", None)]:
            with self.subTest(path=path, authenticated=bool(auth), port=server.server_port):
                gs, gh, data = self.request("GET", path, auth, server=server)
                hs, hh, hb = self.request("HEAD", path, auth, server=server)
                self.assertEqual(hs, gs)
                self.assertEqual(hb, b"")
                for key in ("Content-Type", "Content-Length", "Location", "Cache-Control", "X-Frame-Options"):
                    self.assertEqual(hh.get(key), gh.get(key), key)
                self.assertEqual(int(hh["Content-Length"]), len(data))
        self.assertEqual(self.request("HEAD", "/logout", cookie)[0], 303)
        self.assertEqual(self.request("GET", "/api/state", cookie)[0], 200, "HEAD 不应退出登录")


class ConfigTests(unittest.TestCase):
    def test_atomic_replace_preserves_config_and_permissions(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.yaml"
            original = "grid:\n  grid_count: 10  # 保留注释\n"
            path.write_text(original)
            path.chmod(0o600)
            replaced = []
            real_replace = os.replace

            def replace(src, dst):
                self.assertEqual(path.read_text(), original)
                self.assertEqual(cfgedit.yaml.safe_load(Path(src).read_text())["grid"]["grid_count"], 20)
                self.assertEqual(stat.S_IMODE(os.stat(src).st_mode), 0o600)
                replaced.append(True)
                real_replace(src, dst)

            with patch.object(cfgedit.os, "replace", side_effect=replace):
                cfgedit.set_config_values({"grid.grid_count": 20}, str(path))
            self.assertEqual(replaced, [True])
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertIn("# 保留注释", path.read_text())

    def test_invalid_or_failed_write_keeps_original(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.yaml"
            original = "grid:\n  grid_count: 10\n"
            path.write_text(original)
            with self.assertRaises(ValueError):
                cfgedit.set_config_values({"grid.grid_count": float("nan")}, str(path))
            self.assertEqual(path.read_text(), original)
            with patch.object(cfgedit.os, "replace", side_effect=OSError("simulated disk failure")):
                with self.assertRaises(OSError):
                    cfgedit.set_config_values({"grid.grid_count": 20}, str(path))
            self.assertEqual(path.read_text(), original)
            self.assertEqual(list(Path(tmp).glob(".config-*")), [])


class FakeProcess:
    returncode = None

    def poll(self):
        return self.returncode


class BotLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sym = "BTC-USDT-SWAP"
        self.cfg = {"symbol": self.sym, "api": {m: {"api_key": "test", "secret": "test", "passphrase": "test"}
                                               for m in console.MODES}}
        self.j = console.Jobs()
        for obj, key, value in [(console, "CTRL", self.tmp.name), (console, "LOGS", self.tmp.name),
                                (console, "PREFS", str(Path(self.tmp.name) / "prefs.json")),
                                (console.symbols, "FILE", str(Path(self.tmp.name) / "symbols.json")),
                                (console, "load_config", lambda: self.cfg), (console, "JOBS", self.j),
                                # 启动流程会联网查欧易模拟盘合约列表：测试里不联网（2026-11-17：网络慢时等过 5 秒，
                                # 这几个竞态用例时过时不过）。None = 查不到，按原逻辑不阻止启动
                                (console, "demo_instruments", lambda: None), (console, "instruments", lambda: [])]:
            p = patch.object(obj, key, value)
            p.start()
            self.addCleanup(p.stop)
        console.symbols.add(self.sym, self.cfg)
        self.processes = []
        p = patch.object(console.subprocess, "Popen", side_effect=self.spawn)
        p.start()
        self.addCleanup(p.stop)
        self.handler = console.Handler.__new__(console.Handler)

    def spawn(self, *args, **kwargs):
        proc = FakeProcess()
        self.processes.append(proc)
        return proc

    def start(self, mode="live"):
        return self.handler.route_post("/api/bot/start", {"symbol": self.sym, "mode": mode, "confirm": "我确认"})

    def race(self, background, foreground):
        entered, release, requested, completed = (threading.Event() for _ in range(4))
        errors = []
        real_spawn = self.spawn

        def slow_spawn(*a, **kw):
            entered.set()
            if not release.wait(5):
                raise RuntimeError("test spawn timeout")
            return real_spawn(*a, **kw)

        def run(fn, main=False):
            if main:
                requested.set()
            try:
                fn()
            except Exception as e:
                errors.append((main, e))
            finally:
                if main:
                    completed.set()

        with patch.object(console.subprocess, "Popen", side_effect=slow_spawn):
            a = threading.Thread(target=run, args=(background,))
            b = threading.Thread(target=run, args=(foreground, True))
            a.start()
            self.assertTrue(entered.wait(5))
            b.start()
            self.assertTrue(requested.wait(5))
            try:
                self.assertFalse(completed.wait(0.05), "另一生命周期操作必须等待启动事务")
            finally:
                release.set()
                a.join(5)
                b.join(5)
            self.assertFalse(a.is_alive() or b.is_alive())
        return errors

    def test_resume_and_http_start_spawn_only_one_live_bot(self):
        console.write_json(console.PREFS, {"resume_live": True})
        self.j.set_desired("live", self.sym, True, "user")
        errors = self.race(lambda: self.j._resume("live", self.sym), self.start)
        self.assertEqual(len(self.processes), 1)
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0][0])
        self.assertIn("已经在运行", str(errors[0][1]))

    def test_auto_trade_and_http_start_spawn_only_one_demo_bot(self):
        self.seed_days({1: (3, 0)})                       # 昨天、今天每次回测都赚钱 → 满足自动开始
        bt = self.backtest(1, 5)
        with patch.object(console, "symbol_assess", return_value={"demo_ok": True}), \
                patch.object(console, "latest", side_effect=lambda name, sym: bt if name == "backtest" else None):
            errors = self.race(lambda: self.j._auto_trade(self.cfg), lambda: self.start("demo"))
        self.assertEqual(len(self.processes), 1)
        self.assertEqual(len(errors), 1)
        self.assertIn("已经在运行", str(errors[0][1]))

    def test_stop_during_restart_wins_and_prevents_further_resume(self):
        self.j.set_desired("demo", self.sym, True, "user", restart=True)
        d = self.j.desired("demo", self.sym)
        d["restart"] = True
        console.write_json(self.j._desired_path("demo", self.sym), d)
        errors = self.race(lambda: self.j._resume("demo", self.sym),
                           lambda: self.handler.route_post("/api/bot/stop", {"mode": "demo", "symbol": self.sym, "close": True}))
        self.assertEqual(errors, [])
        d = self.j.desired("demo", self.sym)
        self.assertFalse(d["run"])
        self.assertTrue(d["user_stopped"])
        self.assertNotIn("restart", d)
        self.assertTrue(console.read_json(self.j._ctrl_path("stop", "demo", self.sym))["close"])
        self.processes[0].returncode = 0
        self.j._resume("demo", self.sym)
        with patch.object(console, "symbol_assess", return_value={"demo_ok": True}):
            self.j._auto_trade(self.cfg)
        self.assertEqual(len(self.processes), 1)

    def test_live_resume_disabled_and_opposite_mode_checked(self):
        self.j.set_desired("live", self.sym, True, "user")
        self.j._resume("live", self.sym)
        self.assertEqual(self.processes, [])
        self.start("demo")
        console.write_json(console.PREFS, {"resume_live": True})
        self.j._resume("live", self.sym)
        self.assertEqual(len(self.processes), 1)
        with self.assertRaisesRegex(RuntimeError, "不能同时"):
            self.j._spawn_bot("live", self.sym)

    def test_explicit_restart_remains_allowed_but_user_stop_clears_it(self):
        self.j.set_desired("live", self.sym, True, "user")
        d = self.j.desired("live", self.sym)
        d["restart"] = True
        console.write_json(self.j._desired_path("live", self.sym), d)
        console.write_json(self.j._ctrl_path("status", "live", self.sym),
                           {"state": "stopped", "exit_reason": "stop", "updated": time.time()})
        self.j._resume("live", self.sym)
        self.assertEqual(len(self.processes), 1)
        self.assertNotIn("restart", self.j.desired("live", self.sym))

    def test_restart_never_overrides_risk_or_review_exit(self):
        for mode in ("demo", "live"):
            for reason in ("risk", "review"):
                with self.subTest(mode=mode, reason=reason):
                    self.j.set_desired(mode, self.sym, True, "user")
                    d = self.j.desired(mode, self.sym)
                    d["restart"] = True
                    console.write_json(self.j._desired_path(mode, self.sym), d)
                    console.write_json(self.j._ctrl_path("status", mode, self.sym),
                                       {"state": "stopped", "exit_reason": reason, "updated": time.time()})
                    self.j._resume(mode, self.sym)
                    self.assertFalse(self.processes)
                    d = self.j.desired(mode, self.sym)
                    self.assertFalse(d["run"])
                    self.assertNotIn("restart", d)

    def backtest(self, conservative, seconds_ago):
        cfg = console.sym_cfg(self.sym, self.cfg)
        return {"created": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - seconds_ago)),
                "symbol": self.sym, "fingerprint": strategy_fingerprint(cfg),
                "method": method_fingerprint("backtest", cfg), "start": 0, "end": 86_400_000,
                "columns": [{"name": "升级版", "ret": conservative, "max_dd": 1}],
                "sensitivity": {"rows": [{"level": 0.05, "ret": conservative}]}}

    @staticmethod
    def day(i=0):
        return time.strftime("%Y-%m-%d", time.localtime(time.time() - i * 86400))

    def seed_days(self, days, fingerprint=None):
        """写入按天的回测记录：{几天前: (赚钱次数, 不赚钱次数)}"""
        d = self.j.desired("demo", self.sym)
        d.update(bt_fingerprint=fingerprint or method_fingerprint("backtest", console.sym_cfg(self.sym, self.cfg)),
                 bt_days={self.day(i): {"good": g, "bad": b} for i, (g, b) in days.items()}, bt_last=None)
        console.write_json(self.j._desired_path("demo", self.sym), d)

    def assess_backtest(self, bt):
        with patch.object(console, "latest", side_effect=lambda name, sym: bt if name == "backtest" else None), \
                patch.object(console.assess_mod, "demo_history", return_value={"hours": 0, "last": None}):
            self.assertFalse(console.symbol_assess(self.sym, self.cfg)["demo_ok"], "优化缺失时不满足启动条件")
            self.j._auto_trade(self.cfg)

    def test_waiting_for_current_research_does_not_stop_running_auto_bot(self):
        self.start("demo")
        self.j.set_desired("demo", self.sym, True, "auto")
        old = self.backtest(1, 4)
        old["method"] = "previous-execution-method"
        self.assess_backtest(old)
        self.assess_backtest(self.backtest(-1, 13 * 3600))  # 已过期的失败回测也不是当前证据。
        self.assess_backtest(self.backtest(1, 3))          # 回测更新了，优化还没有。
        d = self.j.desired("demo", self.sym)
        self.assertTrue(d["run"])
        # 旧方法的、过期的回测都不记；只记了当前有效的那次（赚钱）
        self.assertEqual(d["bt_days"], {self.day(): {"good": 1, "bad": 0}})
        self.assertFalse(Path(self.j._ctrl_path("stop", "demo", self.sym)).exists())

    def test_only_three_consecutive_unprofitable_days_stop_bot(self):
        self.start("demo")
        self.j.set_desired("demo", self.sym, True, "auto")
        bad = self.backtest(-1, 5)
        self.assess_backtest(bad)
        self.assess_backtest(bad)                          # 同一份结果只记一次
        self.assertEqual(self.j.desired("demo", self.sym)["bt_days"], {self.day(): {"good": 0, "bad": 1}})
        self.assess_backtest(self.backtest(1, 4))          # 今天有一次赚钱 → 今天不算「不赚钱的一天」
        self.assertEqual(self.j.desired("demo", self.sym)["bt_days"], {self.day(): {"good": 1, "bad": 1}})
        self.seed_days({0: (1, 1), 1: (0, 2), 2: (0, 2)})
        self.assess_backtest(self.backtest(-1, 3))
        self.assertTrue(self.j.desired("demo", self.sym)["run"])
        self.seed_days({0: (0, 1), 1: (0, 2), 2: (0, 2)})  # 前天、昨天、今天每次都不赚钱
        self.assess_backtest(self.backtest(0, 2))          # 收益 0 也算不赚钱
        self.assertFalse(self.j.desired("demo", self.sym)["run"])
        self.assertTrue(console.read_json(self.j._ctrl_path("stop", "demo", self.sym))["close"])

    def test_upgrade_does_not_reuse_old_failure_counter(self):
        self.start("demo")
        self.j.set_desired("demo", self.sym, True, "auto")
        self.seed_days({1: (0, 5), 2: (0, 5)}, fingerprint="previous-method")   # 旧方法下已经连续 2 天不赚钱
        d = self.j.desired("demo", self.sym)
        d.update(bad_seen=["old-failed-backtest"], bad_fingerprint="previous-method")       # 更早的按次数记录
        console.write_json(self.j._desired_path("demo", self.sym), d)
        current = self.backtest(-1, 2)
        self.assess_backtest(current)
        d = self.j.desired("demo", self.sym)
        self.assertTrue(d["run"])
        self.assertEqual(d["bt_days"], {self.day(): {"good": 0, "bad": 1}})
        self.assertEqual(d["bt_fingerprint"], current["method"])
        self.assertNotIn("bad_seen", d)
        self.assertNotIn("bad_fingerprint", d)


if __name__ == "__main__":
    unittest.main(verbosity=2)
