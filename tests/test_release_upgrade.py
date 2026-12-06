"""受控升级 / 回滚（deploy/release_tool.py upgrade）的端到端测试：从「当前生产旧版本（EXEC5）代码」升级到本候选。
离线：运行目录是临时目录，旧代码来自 tests/fixtures/prod_exec5_src.tar.gz（只有 .py 代码，没有配置 / 凭据 / 数据）；
交易进程和事件采集进程是真实子进程（按旧版本的停止协议行为），systemctl 由假命令代替，rsync 是真实命令（可注入失败）。
每个失败场景都核对：错误被拦住（返回非 0）、代码和升级前一致、风险周期没结束、运行意图恢复原样、用户停掉的币种没被拉起。
退出码：0 完成；1 被拒绝（什么都没改）；3 失败但已受控恢复并核对；2 需要人工（恢复失败 / 被阻断时维护标记和冻结保留）。
状态文件用真实执行者能读的完整结构（账本 cash / pos / fees / funding、orders / pending / intents / unsettled）。"""
import ast
import asyncio
import json
import os
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "deploy"))
import release_tool as RT  # noqa: E402

PROD_TAR = os.path.join(HERE, "fixtures", "prod_exec5_src.tar.gz")
STATE_VERSION = RT._const(os.path.join(ROOT, "live.py"), "STATE_VERSION")
SYMS = {"BTC-USDT-SWAP": True, "ETH-USDT-SWAP": True, "XRP-USDT-SWAP": False}   # XRP：用户手动停的

BOT = r'''
import json, os, signal, sys, time
ctrl, mode, key, sym, release, drop_state = sys.argv[1:7]
ORDERS = json.loads(sys.argv[7]) if len(sys.argv) > 7 else {}       # 收尾后还留着的订单（模拟撤单没确认）
STUBBORN = os.environ.get("BOT_STUBBORN") == "1"                      # 不响应停止请求
cyc = json.load(open(os.path.join(ctrl, f"state_{mode}_{key}.json")))["cycle"]
def status(state):
    st = {"pid": os.getpid(), "state": state, "symbol": sym, "updated": time.time(), "started": START,
          "exit_reason": "stop" if state == "stopped" else None}
    if release != "-":
        st["code"] = {"release": release, "exec_version": 6}
    json.dump(st, open(os.path.join(ctrl, f"status_{mode}_{key}.json"), "w"))
START = time.time()
status("running")
stop = os.path.join(ctrl, f"stop_{mode}_{key}.json")
while STUBBORN or not os.path.exists(stop):
    time.sleep(0.05)
req = json.load(open(stop)); os.remove(stop)
# 和 live.py（EXEC5 及以后）相同：正常收尾后 closed = not keep_cycle
if drop_state == "1":
    os.remove(os.path.join(ctrl, f"state_{mode}_{key}.json"))
else:
    json.dump({"version": %d, "symbol": sym, "mode": mode, "closed": not req.get("keep_cycle"), "cycle": cyc,
               "ledger": {"cash": -3.0, "pos": 0.0, "fees": 0.0, "funding": 0.0}, "orders": ORDERS,
               "pending": {}, "intents": {}, "unsettled": {}, "review": None},
              open(os.path.join(ctrl, f"state_{mode}_{key}.json"), "w"))
status("stopped")
''' % STATE_VERSION

WORKER = r'''
import signal, sys, time
if sys.argv[1] == "stubborn":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
while True:
    time.sleep(0.1)
'''


class Server:
    """假服务器：运行目录 + 发布目录 + 真实子进程 + 假 systemctl（服务端启动后按 desired 的 restart 拉起交易）。"""

    def __init__(self, td, *, fail_stop=False, fail_rsync_to_base=False, stubborn_worker=False, drop_state=None,
                 honor_maintenance=True, fail_start=0, new_bot_orders=None, new_bot_stubborn=False):
        self.td = td
        self.base = os.path.join(td, "okx_grid_bot")
        self.rels = os.path.join(td, "okx_releases")
        os.makedirs(self.base)
        with tarfile.open(PROD_TAR) as t:
            t.extractall(self.base)
        self.c = RT.ctrl_dir(self.base)
        os.makedirs(self.c)
        self.target = os.path.join(self.rels, "rel-new")
        shutil.copytree(ROOT, self.target, ignore=shutil.ignore_patterns(".venv", "data", "logs", "__pycache__",
                                                                          "backtest_results", "docs", "*.pyc"))
        self.procs, self.active, self.restarted = [], True, []
        self.fail_stop, self.fail_rsync, self.drop = fail_stop, fail_rsync_to_base, drop_state
        self.honor_maintenance = honor_maintenance
        self.fail_start, self.new_bot_orders, self.new_bot_stubborn = fail_start, new_bot_orders, new_bot_stubborn
        self.calls, self.copies, self.gen, self.threads = [], [], 0, []
        for sym, running in SYMS.items():
            key = sym
            RT.write_json(os.path.join(self.c, f"state_demo_{key}.json"),
                          {"version": STATE_VERSION, "symbol": sym, "mode": "demo", "closed": not running,
                           "cycle": {"id": f"cycle-{sym}", "tag": "g1", "start_ms": 1},
                           "ledger": {"cash": -3.0, "pos": 0.0, "fees": 0.0, "funding": 0.0}, "orders": {},
                           "pending": {}, "intents": {}, "unsettled": {}, "review": None})
            RT.write_json(os.path.join(self.c, f"desired_demo_{key}.json"),
                          {"run": running, "user_stopped": not running, "why": "user" if running else "你点了停止"})
            if running:
                self.spawn_bot(sym, "-")
            else:
                RT.write_json(os.path.join(self.c, f"status_demo_{key}.json"),
                              {"pid": 999999, "state": "stopped", "symbol": sym, "exit_reason": "stop"})
        self.worker = subprocess.Popen([sys.executable, "-c", WORKER, "stubborn" if stubborn_worker else "ok"])
        self.track(self.worker, "events-worker", None)
        RT.write_json(os.path.join(self.c, "events_control.json"), {"written_at": int(time.time() * 1000)})
        self.code_before = RT.code_manifest(self.base)
        time.sleep(0.3)

    def track(self, p, kind, sym):
        self.procs.append((p, kind, sym))
        threading.Thread(target=p.wait, daemon=True).start()     # 及时回收，避免僵尸进程被当成还活着

    def spawn_bot(self, sym, release):
        new = release != "-"
        orders = json.dumps(self.new_bot_orders or {}) if new else "{}"
        env = dict(os.environ, BOT_STUBBORN="1" if new and self.new_bot_stubborn else "0")
        p = subprocess.Popen([sys.executable, "-c", BOT, self.c, "demo", sym, sym, release,
                              "1" if self.drop == sym else "0", orders], env=env)
        self.track(p, "demo", sym)
        return p

    def scan(self):
        return [(p.pid, kind, sym) for p, kind, sym in self.procs if p.poll() is None]

    def run(self, cmd):
        self.calls.append(cmd)
        if cmd[:4] == ["sudo", "-n", "systemctl", "stop"]:
            if self.fail_stop:
                return 1, "Failed to stop okx-grid.service: Access denied"
            self.active = False
            self.gen += 1                    # 停服务端 = 服务端进程（含它正在等待的拉起动作）一起结束
            return 0, ""
        if cmd[:2] == ["systemctl", "is-active"]:
            return (0, "active\n") if self.active else (3, "inactive\n")
        if cmd[:4] == ["sudo", "-n", "systemctl", "start"]:
            if self.fail_start:
                self.fail_start -= 1
                return 1, "Job for okx-grid.service failed"
            self.active = True
            th = threading.Thread(target=self.console, args=(self.gen,), daemon=True)
            self.threads.append(th)
            th.start()
            return 0, ""
        if cmd[0] == "rsync":
            self.copies.append({"src": cmd[-2], "dst": cmd[-1], "service_active": self.active,
                                "procs": [(k, sym) for p, k, sym in self.procs if p.poll() is None]})
            if self.fail_rsync and cmd[-1].rstrip("/") == self.base and cmd[-2].rstrip("/") != self.base and \
                    "prev-" not in cmd[-2]:
                for fn in ("events_rules.py", "live.py"):            # 复制到一半失败：部分文件已经被换掉
                    shutil.copy2(os.path.join(self.target, fn), os.path.join(self.base, fn))
                return 23, "rsync error: some files could not be transferred (code 23)"
            p = subprocess.run(cmd, capture_output=True, text=True)
            return p.returncode, p.stdout + p.stderr
        raise AssertionError(f"测试里不该执行的命令：{cmd}")

    def console(self, gen=None):
        """服务端启动后：按 desired 的 restart 拉起交易（新版本等维护标记去掉；旧版本不认识维护标记），并写采集快照。"""
        rel = open(os.path.join(self.base, "RELEASE")).read().strip() if os.path.exists(os.path.join(self.base, "RELEASE")) else "-"
        for _ in range(100):
            if not (self.honor_maintenance and os.path.exists(os.path.join(self.c, "maintenance.json"))):
                break
            time.sleep(0.05)
        if gen is not None and gen != self.gen:
            return                                                   # 这个服务端进程已经被停掉
        for sym in SYMS:
            p = os.path.join(self.c, f"desired_demo_{sym}.json")
            d = RT.read_json(p) or {}
            if d.get("run") and d.get("restart") and not d.get("user_stopped"):
                d.pop("restart")
                RT.write_json(p, d)
                self.restarted.append(sym)
                self.spawn_bot(sym, rel)
        RT.write_json(os.path.join(self.c, "events_control.json"), {"written_at": int(time.time() * 1000)})

    def upgrade(self, **kw):
        opt = dict(quiesce_timeout=10, worker_timeout=2, verify_timeout=10, say=lambda *_: None)
        opt.update(kw)
        return RT.upgrade(self.base, self.target, "rel-new", releases_dir=self.rels, run=self.run, scan=self.scan, **opt)

    def last(self):
        return RT.read_json(os.path.join(self.c, "upgrade_last.json"))

    def restore_copies(self):
        """用备份换回旧代码的那几次复制（prev-* → 运行目录）。"""
        return [x for x in self.copies if "prev-" in x["src"] and x["dst"].rstrip("/") == self.base]

    def close(self):
        """收尾：先让假服务端不再拉起任何进程，再杀子进程并等它们真正退出、等假服务端线程结束，
        之后临时目录才能删干净（否则偶发 rmtree: Directory not empty）。"""
        self.active = False
        self.gen += 1
        for th in self.threads:
            th.join(timeout=10)
        for p, *_ in self.procs:
            if p.poll() is None:
                p.kill()
        for p, *_ in self.procs:
            try:
                p.wait(timeout=10)
            except Exception:
                pass

    def state(self, sym):
        return RT.read_json(os.path.join(self.c, f"state_demo_{sym}.json"))

    def desired(self, sym):
        return RT.read_json(os.path.join(self.c, f"desired_demo_{sym}.json"))

    def wait_bots(self, syms, timeout=10):
        t0 = time.time()
        while time.time() - t0 < timeout:
            if all(any(s == sym and p.poll() is None and k == "demo" for p, k, s in self.procs) for sym in syms):
                return True
            time.sleep(0.05)
        return False


def ok(msg):
    print(msg + " ✓", flush=True)


def happy():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td)
        try:
            rc = s.upgrade()
            assert rc == 0, RT.read_json(os.path.join(s.c, "upgrade_last.json"))
            assert RT.code_manifest(s.base) == RT.code_manifest(s.target)
            assert open(os.path.join(s.base, "RELEASE")).read().strip() == "rel-new"
            assert sorted(s.restarted) == ["BTC-USDT-SWAP", "ETH-USDT-SWAP"]            # XRP 没被拉起
            for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
                st = s.state(sym)
                assert st["closed"] is False and st["cycle"]["id"] == f"cycle-{sym}"   # 风险周期保留
                d = s.desired(sym)
                assert d["run"] and not d.get("user_stopped") and not d.get("restart")
                assert RT.read_json(os.path.join(s.c, f"status_demo_{sym}.json"))["code"]["release"] == "rel-new"
            assert s.desired("XRP-USDT-SWAP") == {"run": False, "user_stopped": True, "why": "你点了停止"}
            assert not os.path.exists(os.path.join(s.c, "maintenance.json"))
            assert RT.code_manifest(os.path.join(s.rels, "prev-rel-new")) == s.code_before   # 旧代码备份完整
            assert s.worker.poll() is not None                                             # 旧采集进程已停
            stops = [c for c in s.calls if c[:4] == ["sudo", "-n", "systemctl", "stop"]]
            first_stop = s.calls.index(stops[0])
            assert all("rsync" != c[0] for c in s.calls[:first_stop]), "服务端停止之前不能动代码"
        finally:
            s.close()
    ok("升级正常路径：先停服务端和采集（确认退出）→ 维护停止交易 → 备份并切换代码（清单一致）→ 只拉起原来在跑的交易；"
       "风险周期不变、手动停止的 XRP 不重开、各进程报告新版本")


def rsync_fail():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, fail_rsync_to_base=True)
        try:
            rc = s.upgrade()
            last = RT.read_json(os.path.join(s.c, "upgrade_last.json"))
            assert rc == 3 and last["phase"] == "recovered" and last["code_on"] == "old", last
            assert RT.code_manifest(s.base) == s.code_before, "部分复制的新文件必须被换回"
            assert s.restore_copies() and all(not x["service_active"] and not x["procs"] for x in s.restore_copies())
            assert not os.path.exists(os.path.join(s.base, "RELEASE")), "复制失败不能写发布标识"
            assert s.wait_bots(["BTC-USDT-SWAP", "ETH-USDT-SWAP"]) and s.active                  # 旧代码接着原周期运行
            assert "XRP-USDT-SWAP" not in s.restarted
            for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
                assert s.state(sym)["closed"] is False and s.state(sym)["cycle"]["id"] == f"cycle-{sym}"
            assert s.desired("XRP-USDT-SWAP")["user_stopped"]
            assert not os.path.exists(os.path.join(s.c, "maintenance.json"))
        finally:
            s.close()
    ok("复制代码失败（rsync 23，已有部分文件被换掉）：不写 RELEASE，用备份恢复旧代码并按清单核对，接着原周期拉起原来的交易")


def worker_stubborn():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, stubborn_worker=True)
        try:
            rc = s.upgrade()
            last = RT.read_json(os.path.join(s.c, "upgrade_last.json"))
            assert rc == 3 and "没有退出" in last["error"] and last["phase"] == "recovered", last
            assert RT.code_manifest(s.base) == s.code_before and not any(c[0] == "rsync" for c in s.calls)
            assert all(p.poll() is None for p, k, _ in s.procs if k == "demo"), "交易还没停：保持原样运行"
            for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
                assert s.desired(sym) == {"run": True, "user_stopped": False, "why": "user"}     # 运行意图原样
            assert s.active                                                                    # 服务端已重新启动
        finally:
            s.close()
    ok("事件采集进程停不下来：不再报告成功，切换前中止；代码没动、交易照常、运行意图原样、服务端重新启动")


def final_state_missing():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, drop_state="ETH-USDT-SWAP")
        try:
            rc = s.upgrade()
            last = RT.read_json(os.path.join(s.c, "upgrade_last.json"))
            assert rc == 2 and "最终状态" in last["error"] and last["phase"] == "recovered_partial", last
            assert RT.code_manifest(s.base) == s.code_before and not any(c[0] == "rsync" for c in s.calls)
            assert s.wait_bots(["BTC-USDT-SWAP"])                         # 核对通过的照常接着原周期拉起
            assert "ETH-USDT-SWAP" not in s.restarted and last["not_restartable"] == [["demo", "ETH-USDT-SWAP"]]
            assert last["held"] == [["demo", "ETH-USDT-SWAP"]] and s.desired("ETH-USDT-SWAP")["user_stopped"]
        finally:
            s.close()
    ok("退出后风险状态文件缺失：核对不通过、不切换代码；核对通过的交易恢复，有问题的那个保持冻结、退出码 2 待人工核对")


def stop_fail():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, fail_stop=True)
        try:
            rc = s.upgrade()
            assert rc == 3 and s.last()["phase"] == "recovered" and RT.code_manifest(s.base) == s.code_before
            assert all(p.poll() is None for p, *_ in s.procs), "服务端没停下：什么都不动"
            for sym, running in SYMS.items():
                d = s.desired(sym)
                assert d.get("user_stopped") is (not running) and not d.get("restart")
            assert not os.path.exists(os.path.join(s.c, "maintenance.json"))
        finally:
            s.close()
    ok("systemctl stop 失败：立即中止，交易 / 采集 / 代码 / 运行意图全部保持原样")


def old_console_resume():
    """生产旧版本（EXEC5）服务端真实的 _resume：冻结期间的 desired 不会被拉起；恢复时加的 restart 会被拉起。"""
    with tempfile.TemporaryDirectory() as td:
        with tarfile.open(PROD_TAR) as t:
            src = t.extractfile("console.py").read().decode()
        jobs = next(n for n in ast.parse(src).body if isinstance(n, ast.ClassDef) and n.name == "Jobs")
        fn = next(n for n in jobs.body if isinstance(n, ast.FunctionDef) and n.name == "_resume")
        ns = {"read_json": RT.read_json, "write_json": RT.write_json, "MAX_BOTS": 8, "time": time,
              "prefs": lambda: {"resume_live": False}}
        exec(compile(ast.Module(body=[fn], type_ignores=[]), "prod_exec5_console_resume", "exec"), ns)
        c = os.path.join(td, "data", "control")
        os.makedirs(c)
        sym = "BTC-USDT-SWAP"
        RT.write_json(os.path.join(c, f"status_demo_{sym}.json"), {"pid": 1, "state": "stopped", "exit_reason": "stop"})
        RT.write_json(os.path.join(c, "maintenance.json"), {"why": "upgrade"})

        class Jobs:
            lock = threading.RLock()
            spawned = []
            desired = staticmethod(lambda m, s: RT.read_json(os.path.join(c, f"desired_{m}_{s}.json")) or {})
            _desired_path = staticmethod(lambda m, s: os.path.join(c, f"desired_{m}_{s}.json"))
            _ctrl_path = staticmethod(lambda k, m, s: os.path.join(c, f"{k}_{m}_{s}.json"))
            set_desired = staticmethod(lambda m, s, run, why="", **kw: RT.write_json(
                os.path.join(c, f"desired_{m}_{s}.json"), dict(run=run, why=why, **kw)))
            bot_status = staticmethod(lambda *a: {"running": False})
            running_bots = staticmethod(lambda: [])

            def _spawn_bot(self, m, s):
                self.spawned.append(s)
        j = Jobs()
        # upgrade 冻结期间写出的 desired：原样 + user_stopped
        RT.write_json(os.path.join(c, f"desired_demo_{sym}.json"), {"run": True, "user_stopped": True, "why": "升级维护中"})
        ns["_resume"](j, "demo", sym)
        assert not j.spawned, "冻结期间旧服务端不能拉起交易"
        RT._restore_desired(td, {f"desired_demo_{sym}.json": {"run": True, "why": "user"}}, [("demo", sym)])
        ns["_resume"](j, "demo", sym)
        assert j.spawned == [sym], "恢复时旧服务端要按 restart 接着原周期拉起"
    ok("生产旧版本服务端（EXEC5 的 _resume 原码）：升级冻结期间不拉起交易；恢复时按 restart 拉起")


def old_live_keep_cycle():
    """生产旧版本（EXEC5）的 LiveRunner 收到维护停止（keep_cycle）后风险周期不结束（假交易所，不联网）。"""
    with tempfile.TemporaryDirectory() as td:
        with tarfile.open(PROD_TAR) as t:
            t.extractall(td)
        code = r'''
import asyncio, json, os, sys, socket
sys.path.insert(0, os.getcwd()); sys.path.insert(0, os.path.join(os.getcwd(), "tests"))
socket.socket.connect = lambda *a, **k: (_ for _ in ()).throw(AssertionError("no network"))
import common; common.BASE_DIR = os.getcwd()
import test_orders as T
async def main():
    r, f = T.runner()
    r.ledger.cash = -20.0; f.cash = 980.0
    r.save_state(force=True)
    json.dump({"close": False, "keep_cycle": True, "maintenance": True, "t": 1}, open(r._ctrl("stop"), "w"))
    async def stop():
        req = r.stop_requested(); r.stop_close, r.keep_cycle = req["close"], req["keep_cycle"]; return "stop"
    async def idle(): await asyncio.Event().wait()
    r.main_loop, r.ws_price, r.ws_orders = stop, idle, idle
    await r.run()
    st = r.load_state()
    print(json.dumps({"closed": st["closed"], "pnl": r.ledger.pnl(100), "exec": common.EXEC_VERSION}))
asyncio.run(main())
'''
        env = {k: v for k, v in os.environ.items() if not k.startswith(("OKX_", "API_"))}
        p = subprocess.run([sys.executable, "-W", "ignore", "-c", code], cwd=td, capture_output=True, text=True,
                           timeout=120, env=env)
        out = json.loads(p.stdout.strip().splitlines()[-1])
        assert out == {"closed": False, "pnl": -20.0, "exec": 5}, (out, p.stderr[-500:])
    ok("生产旧版本（EXEC5）LiveRunner 收到维护停止：closed=false、本周期盈亏 -20 保留")


def rollback_policy():
    with tempfile.TemporaryDirectory() as td:
        base, old = os.path.join(td, "base"), os.path.join(td, "old")
        c = RT.ctrl_dir(base)
        os.makedirs(c)
        os.makedirs(old)
        open(os.path.join(old, "live.py"), "w").write(f"STATE_VERSION = {STATE_VERSION}\n")
        open(os.path.join(old, "event_guard.py"), "w").write("POLICY_FILE = 'events_policy.json'\n")
        st = {"version": STATE_VERSION, "closed": False,
              "event_guard": {"active": [], "policy_last": {"enabled": True, "protect": [{"environment": "demo",
                                                                                         "symbol": "*"}]}}}
        RT.write_json(os.path.join(c, "state_demo_BTC-USDT-SWAP.json"), st)
        probs = RT.precheck(base, old)
        assert probs and "最近有效配置" in probs[0], probs                    # 配置文件已丢也不放行
        st["event_guard"]["policy_last"] = None
        RT.write_json(os.path.join(c, "state_demo_BTC-USDT-SWAP.json"), st)
        RT.write_json(os.path.join(c, "events_policy.json"), {"enabled": True, "protect": [{"environment": "demo",
                                                                                            "symbol": "BTC-USDT-SWAP"}]})
        assert RT.precheck(base, old), "当前配置了保护：也不能回滚到不认识最近有效配置的版本"
        os.remove(os.path.join(c, "events_policy.json"))
        assert RT.precheck(base, old) == []                                   # 从没配置过保护：可以回滚
        st["event_guard"]["active"] = ["window:nfp:2026-10"]
        RT.write_json(os.path.join(c, "state_demo_BTC-USDT-SWAP.json"), st)
        open(os.path.join(old, "event_guard.py"), "w").write("GUARD_STATE_VERSION = 2\n")
        assert RT.precheck(base, old), "保护窗口生效中：不能回滚到不会把长停机窗口转为等待的版本"
        assert RT.precheck(base, ROOT) == []
    ok("回滚预检查：配置过保护（最近有效配置 / 当前配置）或保护生效中，目标版本接不住时拒绝；从没配置过才放行")


def _inject_verify(problems_first):
    """只让第一次核对（新版本）返回问题，之后（恢复后核对旧版本）用真实 verify。"""
    real, n = RT.verify, {"k": 0}

    def fake(*a, **k):
        n["k"] += 1
        return problems_first(*a, **k) if n["k"] == 1 else real(*a, **k)
    return real, fake


def _after_new_bots(s, msg):
    """新版本交易都启动并报告新版本之后，再让核对失败（覆盖「新进程已经在跑」的恢复路径）。"""
    def f(*a, **k):
        t0 = time.time()
        while time.time() - t0 < 8 and not all(
                ((RT.read_json(os.path.join(s.c, f"status_demo_{x}.json")) or {}).get("code") or {}).get("release")
                == "rel-new" for x in ("BTC-USDT-SWAP", "ETH-USDT-SWAP")):
            time.sleep(0.02)
        return [msg]
    return f


def _assert_recovered_old(s, last):
    assert last["phase"] == "recovered" and last["code_on"] == "old", last
    assert RT.code_manifest(s.base) == s.code_before and not os.path.exists(os.path.join(s.base, "RELEASE"))
    copies = s.restore_copies()
    assert copies and all(not x["service_active"] and not x["procs"] for x in copies), \
        f"换回旧代码时服务端 / 新进程必须已经停下：{copies}"
    assert s.wait_bots(["BTC-USDT-SWAP", "ETH-USDT-SWAP"]) and "XRP-USDT-SWAP" not in s.restarted
    for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
        st = s.state(sym)
        assert st["closed"] is False and st["cycle"]["id"] == f"cycle-{sym}"
        assert "code" not in RT.read_json(os.path.join(s.c, f"status_demo_{sym}.json"))   # 旧代码进程（EXEC5 不报告版本）
    assert s.desired("XRP-USDT-SWAP") == {"run": False, "user_stopped": True, "why": "你点了停止"}
    assert not os.path.exists(os.path.join(s.c, "maintenance.json"))


def verify_problems_rollback():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td)
        real, fake = _inject_verify(_after_new_bots(s, "注入：新版本核对没通过"))
        try:
            RT.verify = fake
            rc = s.upgrade()
            last = s.last()
            assert rc == 3 and "核对没通过" in last["error"], last
            _assert_recovered_old(s, last)
        finally:
            RT.verify = real
            s.close()
    ok("新版本核对返回问题：退出码 3 = 真的已恢复（先重新冻结、停服务端和新进程并严格核对，再换回旧代码），"
       "旧进程接着原周期运行、XRP 不重开")


def verify_raises_malformed_status():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td)
        real = RT.verify

        def malformed(*a, **k):
            t0 = time.time()
            while time.time() - t0 < 5 and not all(
                    ((RT.read_json(os.path.join(s.c, f"status_demo_{x}.json")) or {}).get("code") or {}).get("release")
                    == "rel-new" for x in ("BTC-USDT-SWAP", "ETH-USDT-SWAP")):
                time.sleep(0.02)                                     # 等新进程自己写完状态，再注入坏结构
            for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
                p = os.path.join(s.c, f"status_demo_{sym}.json")
                st = RT.read_json(p)
                st["code"] = ["invalid-code-object"]
                RT.write_json(p, st)
            return real(a[0], a[1], a[2], 1, **{x: v for x, v in k.items() if x != "timeout"})
        n = {"k": 0}

        def first(*a, **k):
            n["k"] += 1
            return malformed(*a, **k) if n["k"] == 1 else real(*a, **k)
        try:
            RT.verify = first
            rc = s.upgrade()
            last = s.last()
            assert rc == 3 and any("结构不对" in p for p in last.get("verify_problems") or []), \
                {k: last.get(k) for k in ("phase", "error", "verify_problems", "recovery_error", "steps")}
            _assert_recovered_old(s, last)
        finally:
            RT.verify = real
            s.close()
    ok("新版本状态结构不对（code 不是对象）：核对按问题处理不抛异常；恢复前先静止新服务端和新交易进程，再换回旧代码")


def recovery_start_fails_keeps_freeze():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, fail_rsync_to_base=True, fail_start=99)
        try:
            rc = s.upgrade()
            last = s.last()
            assert rc == 2 and last["phase"] == "recovery_failed" and last["code_on"] == "old", last
            assert os.path.exists(os.path.join(s.c, "maintenance.json")), "恢复失败：维护标记必须保留"
            for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
                d = s.desired(sym)
                assert d["user_stopped"] and not d.get("restart"), d                 # 冻结：旧服务端也不会拉起
                assert s.state(sym)["closed"] is False and s.state(sym)["cycle"]["id"] == f"cycle-{sym}"
            assert s.desired("XRP-USDT-SWAP")["user_stopped"]
            assert not s.restarted and not s.wait_bots(["BTC-USDT-SWAP"], timeout=0.5)
            assert RT.code_manifest(s.base) == s.code_before
            assert RT.read_json(os.path.join(s.c, "upgrade_desired_before.json"))["desired_demo_BTC-USDT-SWAP.json"] == \
                {"run": True, "user_stopped": False, "why": "user"}
            # 人工处理好服务端之后：recover 重新静止核对 → 恢复原运行意图 → 核对旧进程
            s.fail_start = 0
            rc2 = RT.recover_cmd(s.base, run=s.run, scan=s.scan, quiesce_timeout=10, worker_timeout=2,
                                 verify_timeout=10, say=lambda *_: None)
            last = s.last()
            assert rc2 == 3 and last["phase"] == "recovered", last
            assert s.wait_bots(["BTC-USDT-SWAP", "ETH-USDT-SWAP"]) and "XRP-USDT-SWAP" not in s.restarted
            assert not os.path.exists(os.path.join(s.c, "maintenance.json"))
        finally:
            s.close()
    ok("切换失败后恢复时服务端又起不来：退出码 2，维护标记和冻结的运行意图保留、不拉起任何交易；"
       "修好后 recover 重新核对并接着原周期恢复")


def recovery_blocked_unresolved_orders():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, new_bot_orders={"o1": {"side": "buy", "canceling": True}})
        real, fake = _inject_verify(_after_new_bots(s, "注入：新版本核对没通过"))
        try:
            RT.verify = fake
            rc = s.upgrade()
            last = s.last()
            assert rc == 2 and last["phase"] == "recovery_failed" and last["code_on"] == "new", last
            assert "撤单" in last["recovery_error"] and not s.restore_copies(), "撤单没确认：不能在原地换回代码"
            assert RT.code_manifest(s.base) == RT.code_manifest(s.target)
            assert os.path.exists(os.path.join(s.c, "maintenance.json"))
            for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
                assert s.desired(sym)["user_stopped"] and not s.desired(sym).get("restart")
        finally:
            RT.verify = real
            s.close()
    ok("恢复时新版本交易留下没确认的撤单：明确阻断（退出码 2，代码停在新版本并写明），不强行换回、维护和冻结保留")


def recovery_blocked_stubborn_new_bot():
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, new_bot_stubborn=True)
        real, fake = _inject_verify(_after_new_bots(s, "注入：新版本核对没通过"))
        try:
            RT.verify = fake
            rc = s.upgrade(quiesce_timeout=2)
            last = s.last()
            assert rc == 2 and last["phase"] == "recovery_failed" and last["code_on"] == "new", last
            assert not s.restore_copies() and os.path.exists(os.path.join(s.c, "maintenance.json"))
        finally:
            RT.verify = real
            s.close()
    ok("恢复时新版本交易进程停不下来：不在运行中的进程下面换文件，退出码 2，维护和冻结保留")


def final_state_contract():
    with tempfile.TemporaryDirectory() as td:
        c = RT.ctrl_dir(td)
        os.makedirs(c)
        good = {"version": STATE_VERSION, "symbol": "BTC-USDT-SWAP", "mode": "demo", "closed": False,
                "cycle": {"id": "cy", "tag": "g1", "start_ms": 1},
                "ledger": {"cash": 1.0, "pos": 0.0, "fees": 0.0, "funding": 0.0},
                "orders": {}, "pending": {}, "intents": {}, "unsettled": {}, "review": None}

        def prob(**kw):
            RT.write_json(os.path.join(c, "state_demo_BTC-USDT-SWAP.json"), dict(good, **kw))
            return RT.final_state_problem(td, "demo", "BTC-USDT-SWAP", "cy", STATE_VERSION, "BTC-USDT-SWAP")
        assert prob() is None
        assert prob(ledger={}) and "账本" in prob(ledger={})
        assert prob(ledger=dict(good["ledger"], pos=float("nan")))
        assert prob(orders={"old": {"side": "buy", "canceling": True}})
        assert prob(orders=None) and prob(pending={"c": {}}) and prob(intents={"c": {}}) and prob(unsettled={"o": {}})
        assert prob(cycle={"id": "cy"}) and prob(cycle=dict(good["cycle"], id="other"))
        assert prob(symbol="ETH-USDT-SWAP") and prob(closed=None) and prob(review="x")
        # 生产 EXEC5 的真实账本结构可以通过
        with tarfile.open(PROD_TAR) as t:
            src = t.extractfile("live.py").read().decode()
        assert 'FIELDS = ("cash", "pos", "fees", "funding")' in src and RT.LEDGER_FIELDS == ("cash", "pos", "fees", "funding")
    ok("最终状态严格核对：空账本 / 非有限账本、未确认撤单、缺订单字段、周期身份不全、品种不符都拒绝；EXEC5 账本结构通过")


FAKE_SSH = r"""#!PY
import json, os, sys
cmd = sys.argv[-1]
open(os.environ["SSH_LOG"], "a").write(json.dumps(cmd) + "\n")
if "test -f" in cmd and ".deploy_manifest" in cmd: sys.exit(1)
if "test -f" in cmd and "/live.py" in cmd: sys.exit(0)
if " precheck " in cmd: sys.exit(0 if "--expect-tool-sha " + os.environ["GOOD_SHA"] in cmd else 1)
if " upgrade " in cmd: sys.exit(int(os.environ["UPGRADE_RC"]))
sys.exit(97)
"""


def shell_entry():
    """真实 deploy.sh + 假 ssh（不联网）：回滚到自动备份的旧 EXEC5 目录能跑到 precheck；退出码说明和阶段一致。"""
    with tempfile.TemporaryDirectory() as td:
        local, fake = os.path.join(td, "client"), os.path.join(td, "bin")
        os.makedirs(os.path.join(local, "deploy"))
        os.makedirs(fake)
        shutil.copy2(os.path.join(ROOT, "deploy.sh"), local)
        shutil.copy2(os.path.join(ROOT, "deploy", "release_tool.py"), os.path.join(local, "deploy"))
        json.dump({"host": "offline.invalid", "user": "u", "key": os.path.join(td, "k"),
                   "remote_dir": os.path.join(td, "srv", "okx_grid_bot")}, open(os.path.join(local, "client.json"), "w"))
        open(os.path.join(fake, "ssh"), "w").write(FAKE_SSH.replace("#!PY", "#!" + sys.executable))
        os.chmod(os.path.join(fake, "ssh"), 0o755)
        good = RT.tool_sha()

        def sh(**env):
            log = os.path.join(td, f"ssh_{len(os.listdir(td))}.jsonl")
            e = {"PATH": fake + ":/usr/bin:/bin", "SSH_LOG": log, "GOOD_SHA": good, "UPGRADE_RC": "0", "LANG": "en_US.UTF-8"}
            e.update(env)
            p = subprocess.run(["/bin/bash", os.path.join(local, "deploy.sh")], cwd=local, env=e, capture_output=True,
                               text=True, timeout=30)     # 严格按 UTF-8 解码：提示不能有乱码
            calls = [json.loads(x) for x in open(log)] if os.path.exists(log) else []
            return p.returncode, p.stdout + p.stderr, calls
        rc, out, calls = sh(ROLLBACK="prev-20261101-old", DRY_RUN="1")
        assert rc == 0 and any(" precheck " in c for c in calls), (rc, out, calls)
        assert not any(c.startswith("cp ") for c in calls), "回滚不能从回滚目标复制升级工具"
        assert not any("config.yaml" in c for c in calls), "回滚不会走第一次部署"
        rc, out, calls = sh(ROLLBACK="prev-20261101-old", DRY_RUN="1", GOOD_SHA="0" * 64)
        assert rc == 1 and "身份不符" in out, out                               # 服务器上的工具不是已审核版本：拒绝
        for urc, want in (("1", "什么都没改"), ("3", "已受控恢复"), ("2", "需要人工处理")):
            rc, out, calls = sh(ROLLBACK="prev-20261101-old", UPGRADE_RC=urc)
            assert rc == int(urc) and want in out, (urc, rc, out)
            assert any("--expect-tool-sha " + good in c for c in calls if " upgrade " in c)
        assert RT.main(["precheck", "--dir", td, "--target", td, "--expect-tool-sha", "0" * 64]) == 1
    ok("真实 deploy.sh：ROLLBACK 到没有升级工具的旧 EXEC5 备份能跑到 precheck（工具按 SHA256 核对、不从目标复制）；"
       "退出码 1 / 3 / 2 的说明分别是 未改动 / 已受控恢复 / 需要人工")


def rollback_compat_rechecked_on_final_state():
    """D3-01：新版本跑过后留下旧版本接不住的保护状态（生效中的等待原因 + 最近有效 protect 配置），核验又失败：
    不能把这份最终状态交给旧代码 —— 不换回代码、停在维护状态（返回 2），保护状态原样保留。"""
    global BOT
    with tempfile.TemporaryDirectory() as td:
        s = Server(td)
        old_bot = BOT
        BOT = old_bot.replace('"review": None}', '"review": None, "event_guard": ({"guard_state_version": 3, "active": ["await:cpi:2026-10"], '
                              '"policy_last": {"enabled": True, "protect": [{"environment": "demo", "symbol": "*"}]}} '
                              'if release != "-" else {})}')
        real, fake = _inject_verify(_after_new_bots(s, "注入：新版本核对没通过"))
        try:
            RT.verify = fake
            rc = s.upgrade()
            last = s.last()
            assert rc == 2 and last["phase"] == "recovery_failed" and last["code_on"] == "new", last
            assert "接不住" in last["recovery_error"] and not s.restore_copies()
            assert RT.code_manifest(s.base) == RT.code_manifest(s.target)
            assert s.state("BTC-USDT-SWAP")["event_guard"]["active"] == ["await:cpi:2026-10"]     # 没被擦掉
            assert os.path.exists(os.path.join(s.c, "maintenance.json"))
            assert s.desired("BTC-USDT-SWAP")["user_stopped"]
        finally:
            RT.verify = real
            BOT = old_bot
            s.close()
    ok("自动回退前在最终静止状态上重新核对兼容性：旧版本接不住新版本留下的保护状态 → 不换回代码、保护状态原样保留、"
       "维护和冻结保留，退出码 2 写明代码停在新版本")


def recover_revalidates_current_state():
    """D3-02：上次核对通过、之后状态变了（出现未确认撤单）：recover 按现在的状态重新核对，不按历史资格拉起。"""
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, fail_rsync_to_base=True, fail_start=1)
        try:
            assert s.upgrade() == 2
            st = s.state("BTC-USDT-SWAP")
            st["orders"] = {"unconfirmed-cancel": {"side": "buy", "canceling": True}}
            RT.write_json(os.path.join(s.c, "state_demo_BTC-USDT-SWAP.json"), st)
            s.fail_rsync = False
            before = len(s.restarted)
            rc = RT.recover_cmd(s.base, run=s.run, scan=s.scan, quiesce_timeout=10, worker_timeout=2, verify_timeout=10,
                                say=lambda *_: None)
            last = s.last()
            assert rc == 2 and last["phase"] == "recovered_partial", last
            assert s.restarted[before:] == ["ETH-USDT-SWAP"] and last["held"] == [["demo", "BTC-USDT-SWAP"]]
            assert "撤单" in last["hold_reasons"]["demo/BTC-USDT-SWAP"]
            assert s.desired("BTC-USDT-SWAP")["user_stopped"] and "XRP-USDT-SWAP" not in s.restarted
            assert RT.code_manifest(s.base) == s.code_before
            # 人工处理好之后再 recover：BTC 按现在的状态核对通过，接着原周期拉起
            st["orders"] = {}
            RT.write_json(os.path.join(s.c, "state_demo_BTC-USDT-SWAP.json"), st)
            rc = RT.recover_cmd(s.base, run=s.run, scan=s.scan, quiesce_timeout=10, worker_timeout=2, verify_timeout=10,
                                say=lambda *_: None)
            assert rc == 3 and s.wait_bots(["BTC-USDT-SWAP", "ETH-USDT-SWAP"]), s.last()
            assert s.state("BTC-USDT-SWAP")["cycle"]["id"] == "cycle-BTC-USDT-SWAP"
        finally:
            s.close()
    ok("recover 按现在磁盘上的最终状态重新核对每个要拉起的交易：出现未确认撤单的 BTC 保持停止（返回 2、写明原因），"
       "ETH 照常恢复；处理好后再 recover，BTC 接着原周期恢复")


def recover_preswitch_without_backup():
    """D3-03：备份前就停下（没有 prev 备份）的 recovered_partial：确认当前仍是原代码后能用 recover 恢复；
    代码被改过则拒绝（什么都不改）。"""
    with tempfile.TemporaryDirectory() as td:
        s = Server(td, drop_state="ETH-USDT-SWAP")
        try:
            assert s.upgrade() == 2
            last = s.last()
            assert last["phase"] == "recovered_partial" and not os.path.exists(last["prev"])
            fixed = s.state("BTC-USDT-SWAP")
            fixed.update(symbol="ETH-USDT-SWAP", cycle={"id": "cycle-ETH-USDT-SWAP", "tag": "g1", "start_ms": 1})
            RT.write_json(os.path.join(s.c, "state_demo_ETH-USDT-SWAP.json"), fixed)
            s.drop = None
            # 运行目录代码被人改过：不能确认是原代码 → 拒绝
            with open(os.path.join(s.base, "live.py"), "a") as f:
                f.write("\n# edited\n")
            assert RT.recover_cmd(s.base, run=s.run, scan=s.scan, quiesce_timeout=10, worker_timeout=2,
                                  verify_timeout=10, say=lambda *_: None) == 1
            with open(os.path.join(s.base, "live.py")) as f:
                src = f.read()
            with open(os.path.join(s.base, "live.py"), "w") as f:
                f.write(src.replace("\n# edited\n", ""))
            rc = RT.recover_cmd(s.base, run=s.run, scan=s.scan, quiesce_timeout=10, worker_timeout=2, verify_timeout=10,
                                say=lambda *_: None)
            assert rc == 3 and s.last()["phase"] == "recovered", s.last()
            assert s.wait_bots(["BTC-USDT-SWAP", "ETH-USDT-SWAP"]) and "XRP-USDT-SWAP" not in s.restarted
            assert RT.code_manifest(s.base) == s.code_before
        finally:
            s.close()
    ok("备份前就停下（没有 prev 备份）：recover 按升级开始时记录的代码清单确认仍是原代码后，静止核对并恢复；"
       "代码被改过就拒绝、什么都不改")


def main():
    happy()
    rsync_fail()
    worker_stubborn()
    final_state_missing()
    stop_fail()
    old_console_resume()
    old_live_keep_cycle()
    rollback_policy()
    final_state_contract()
    verify_problems_rollback()
    verify_raises_malformed_status()
    recovery_start_fails_keeps_freeze()
    recovery_blocked_unresolved_orders()
    recovery_blocked_stubborn_new_bot()
    shell_entry()
    rollback_compat_rechecked_on_final_state()
    recover_revalidates_current_state()
    recover_preswitch_without_backup()
    print("受控升级 / 回滚测试全部通过")


main()
