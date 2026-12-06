"""任务书 P1 四项的回归测试（离线，不联网，不读真实配置和密钥）：
P1-1 证据归属（品种 / 参数 / 方法 / 验证会话）；P1-2 进程存活 ≠ 心跳正常 ≠ 订单链路正常；
P1-3 信号可追溯、追加未来数据不改写过去、重训时刻不随数据起点漂移；P1-4 终止信号统一收尾、不依赖终端输入。"""
import asyncio
import builtins
import copy
import json
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_orders as T  # noqa: E402  导入时会顺带跑一遍 test_orders（很快）
import assess  # noqa: E402
import console  # noqa: E402
import indicators as im  # noqa: E402
import learner  # noqa: E402
import sentiment as sm  # noqa: E402
from common import load_config, method_fingerprint, strategy_fingerprint  # noqa: E402
from engine import GridEngine  # noqa: E402
from synth import make  # noqa: E402
from synth_sent2 import make_store  # noqa: E402
from testcfg import TEST_CFG  # noqa: E402

live = T.live

# ====================================================================== P1-1 证据归属
cfg = load_config(TEST_CFG)
cfg["symbol"] = "BTC-USDT-SWAP"
fp = strategy_fingerprint(cfg)
logs = tempfile.mkdtemp()
assess.LOGS = logs


def shadow_file(name, fp_col, n_min, start="2026-11-01 00:00", sess="s1"):
    t0 = time.mktime(time.strptime(start, "%Y-%m-%d %H:%M"))
    with open(os.path.join(logs, name), "w", encoding="utf-8-sig") as f:
        f.write("时间,主账户盈亏,影子盈亏,主账户成交,影子成交,主账户价格,正式盘价格,验证会话,策略指纹\n")
        for k in range(n_min):
            ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t0 + 60 * k))
            row = [ts, "1.0", "2.0", "12", "12", "100", "100"] + ([sess, fp_col] if fp_col is not None else [])
            f.write(",".join(row) + "\n")
            if k % 2 == 0:
                f.write(",".join(row) + "\n")           # 重复行：不应增加时长


shadow_file("shadow_demo_BTC-USDT-SWAP_a.csv", fp, 180)                       # 当前参数 3 小时
shadow_file("shadow_demo_BTC-USDT-SWAP_b.csv", "0000000000000000", 600, "2026-10-20 00:00")   # 旧参数 10 小时
shadow_file("shadow_demo_BTC-USDT-SWAP_old.csv", None, 300, "2020-01-01 00:00")   # 2020 年、没有身份的旧记录
dh = assess.demo_history("demo", "BTC-USDT-SWAP", fp)
assert dh["hours"] == 3 and dh["legacy_hours"] == 5, dh
assert assess.demo_history("demo", "ETH-USDT-SWAP", fp)["hours"] == 0              # BTC 的记录不能证明 ETH
changed = copy.deepcopy(cfg)
changed["grid"]["grid_count"] = 37
assert assess.demo_history("demo", "BTC-USDT-SWAP", strategy_fingerprint(changed))["hours"] == 0
print("P1-1 模拟盘时长：只算当前品种 + 当前参数；旧参数、2020 年无身份记录、重复行都不计入 ✓")

now = time.strftime("%Y-%m-%d %H:%M:%S")
bt = {"created": now, "symbol": cfg["symbol"], "fingerprint": fp, "method": method_fingerprint("backtest", cfg)}
op = {"created": now, "symbol": cfg["symbol"], "fingerprint": fp, "method": method_fingerprint("optimize", cfg)}
fc = {"created": now, "symbol": cfg["symbol"], "fingerprint": fp, "method": method_fingerprint("factors", cfg)}
assert all(assess.evidence_problem(k, d, cfg) is None for k, d in (("backtest", bt), ("optimize", op), ("factors", fc)))
assert assess.evidence_problem("backtest", bt, changed)                          # 改网格 → 旧回测失效
assert assess.evidence_problem("factors", fc, changed) is None                   # 改网格不影响多因子结论
s2 = copy.deepcopy(cfg)
s2.setdefault("optimize", {})["grid_counts"] = [3, 5]
assert assess.evidence_problem("optimize", op, s2) and "搜索范围" in assess.evidence_problem("optimize", op, s2)
s3 = copy.deepcopy(cfg)
s3["sentiment"]["threshold"] = 0.77
assert assess.evidence_problem("factors", fc, s3)                                # 改多因子设置 → 因子结论失效
old = dict(bt)
old.pop("method")
assert "旧版本" in assess.evidence_problem("backtest", old, cfg)                 # 没有方法身份 → 证据不足
eth = copy.deepcopy(cfg)
eth["symbol"] = "ETH-USDT-SWAP"
assert assess.evidence_problem("factors", fc, eth)
print("P1-1 研究证据：改网格 / 搜索范围 / 多因子设置 / 方法版本 / 品种都会让对应证据失效 ✓")

bots = {"demo": {"running": True, "status": {"state": "running", "fills": 0, "fingerprint": "ffffffffffffffff"},
                 "health": "ok"}, "live": {"running": False, "status": None}}
v = assess.assess(cfg, None, None, None, bots)
assert any("不是当前配置" in i["text"] for i in v["items"]), v["items"]
assert v["evidence_total"] == 4 and v["level"] != "good"
assert [c for c in v["checklist"] if "API" in c["name"]][0]["kind"] == "prep"
print("P1-1 运行中的配置 ≠ 磁盘配置：明确提示；API 已填写只算操作准备 ✓")

# ====================================================================== P1-2 健康状况
H = console.Jobs.health
t = time.time()
assert H({"updated": t, "last_reconcile": t, "state": "running"}, t)[0] == "ok"
assert H({"updated": t - 3600, "last_reconcile": t - 3600, "state": "running"}, t)[0] == "stale"   # 心跳停 1 小时
assert H({"updated": t, "last_reconcile": t - 600, "reconcile_s": 20, "state": "running"}, t)[0] == "recon"  # 行情在跳、对账停滞
assert H({"updated": t, "last_reconcile": t, "ws_order_err_t": t - 5, "state": "running"}, t)[0] == "ws"

ctrl = tempfile.mkdtemp()
console.CTRL = ctrl
console.PREFS = os.path.join(ctrl, "prefs.json")
import symbols  # noqa: E402
symbols.FILE = os.path.join(ctrl, "symbols.json")
symbols.add("BTC-USDT-SWAP", cfg)
j = console.Jobs()
j.spawned = []
j._spawn_bot = lambda mode, sym, **kw: j.spawned.append((mode, sym))


def status(pid, age):
    with open(console.Jobs._ctrl_path("status", "demo", "BTC-USDT-SWAP"), "w") as f:
        json.dump({"state": "running", "updated": time.time() - age, "pid": pid, "last_reconcile": time.time() - age}, f)


status(os.getpid(), 3600)                       # 进程号被别的程序（本测试进程）占用、心跳停了 1 小时
b = j.bot_status("demo", "BTC-USDT-SWAP")
assert b["running"] is False and b["pid_ok"] is False, b
fake = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", "main.py", "demo", "--symbol",
                         "BTC-USDT-SWAP"])
try:
    time.sleep(0.3)
    status(fake.pid, 3600)                      # 确实是交易进程，但循环卡住、心跳停了
    b = j.bot_status("demo", "BTC-USDT-SWAP")
    assert b["running"] is True and b["health"] == "stale" and "心跳" in b["health_why"], b
    console.Jobs.set_desired("demo", "BTC-USDT-SWAP", True, "user")
    j._resume("demo", "BTC-USDT-SWAP")
    assert j.spawned == [], "心跳异常但进程还在：不能另起第二个实例"
    status(fake.pid, 0)                         # 恢复健康
    assert j.bot_status("demo", "BTC-USDT-SWAP")["health"] == "ok"
finally:
    fake.kill()
print("P1-2 进程号被复用 → 不算运行；进程卡住 → 异常 / 待核对且不另起实例；对账停滞单独标出；恢复后自动变正常 ✓")

# ====================================================================== P1-3 信号解释与可追溯
e = GridEngine({"grid": {"range_mode": "pct", "range_pct": 10, "grid_count": 10}, "trend": {"enabled": False},
                "sentiment": {"enabled": True, "threshold": 0.3, "mode": "switch", "min_hold_hours": 12}}, 1)
e.build(100)
assert e.signal_explain(0)[2]                                                   # 还没有方向分
e.on_sentiment(0.5, 13 * 3_600_000, 100)
sug, exe, why = e.signal_explain(13 * 3_600_000)
assert sug == "做多" and exe == "做多" and not why, (sug, exe, why)
e.on_sentiment(-0.5, 14 * 3_600_000, 100)                                       # 1 小时后反向：最短持有期未到
sug, exe, why = e.signal_explain(14 * 3_600_000)
assert sug == "做空" and exe == "做多" and "最短持有期" in why, (sug, exe, why)
e.cautious = True
assert "护栏" in e.signal_explain(14 * 3_600_000)[2]
off = GridEngine({"grid": {"range_mode": "pct", "range_pct": 10, "grid_count": 10}, "trend": {"enabled": False},
                  "sentiment": {"enabled": False}}, 1)
assert "关闭" in off.signal_explain(0)[2]
print("P1-3 建议方向 vs 实际执行：最短持有期 / 护栏 / 多因子关闭都给出明确原因 ✓")

lcfg = load_config(TEST_CFG)
lcfg["learning"] = {"model": True}
c, _ = make(days=60, seed=7)
h1 = im.aggregate(c, 3600000)
hourly = [(k[0], k[4]) for k in h1[:-1]]
store = make_store(c, strength=1.0, decay_top=False)
full = sm.compute(store, hourly, lcfg)
again = sm.compute(store, hourly, lcfg)
assert full["score"] == again["score"]                                          # 同一快照 → 同样的分数
part = sm.compute(store, hourly[:-72], lcfg)                                    # 3 天前的快照
n = len(part["ts"])
assert part["ts"] == full["ts"][:n] and part["score"] == full["score"][:n], "追加未来数据改写了过去的分数"
assert set(full["score_source"]) <= {"model", "weighted"} and learner.model_version(full)
shift = sm.compute(store, hourly[5:], lcfg)                                     # 数据起点晚 5 小时
ts_full = {r["ts"] for r in full["model_log"]}
ts_shift = {r["ts"] for r in shift["model_log"]}
assert ts_shift and ts_shift <= ts_full, "重训时刻随数据起点漂移了"
assert all((r["ts"] - 3600000) // 3600000 % 24 == 0 for r in full["model_log"])
print("P1-3 同一快照分数一致；追加未来数据不改写过去；重训按 UTC 整点对齐，不随数据起点漂移；有模型版本和分数来源 ✓")


# ====================================================================== P1-4 终止信号与收尾
async def p1_4():
    builtins.input = lambda *a: (_ for _ in ()).throw(AssertionError("后台收尾不能等终端输入"))

    async def idle():
        await asyncio.Event().wait()

    def prepared(cfg_over=None):
        cf = copy.deepcopy(T.CFG)
        cf["run"].update(cfg_over or {})
        r, f = T.runner(cfg=cf)
        r.ws_price = r.ws_orders = idle
        return r, f

    # 收到 SIGTERM（两次）：只收尾一次，默认撤单保留持仓；状态 stopped / signal，风险周期不结束（开机后接着算）
    r, f = prepared()
    await r.sync()
    f.fill(next(o for o, x in r.orders.items() if x["side"] == "buy"), 1)
    states = []
    r.write_status = lambda: states.append(r.state)
    calls = {"n": 0}
    orig = r.shutdown

    async def counted(close):
        calls["n"] += 1
        await orig(close)
    r.shutdown = counted
    r.request_signal_stop("SIGTERM")
    r.request_signal_stop("SIGTERM")
    await r.run()
    assert calls["n"] == 1 and r.exit_reason == "signal" and states[-1] == "stopped", (calls, r.exit_reason, states)
    assert not [o for o in f.book.values() if o["status"] == "open"]
    assert f.pos == 1 and r.load_state()["closed"] is False
    # on_signal: close → 平仓
    r, f = prepared({"on_signal": "close"})
    f.pos = 1
    r.ledger.start(1, 100)
    r.request_signal_stop("SIGINT")
    await r.run()
    assert f.pos == 0 and not r.cleanup_error
    # 收尾卡住超过时限 → 收尾失败，保存未完成状态，不报告成功
    r, f = prepared({"shutdown_timeout": 0.2})

    async def hang():
        await asyncio.Event().wait()
    f.cancel_all = hang
    states = []
    r.write_status = lambda: states.append(r.state)
    r.request_signal_stop("SIGTERM")
    await r.run()
    assert states[-1] == "cleanup_failed" and "收尾超过" in r.cleanup_error and r.load_state()["closed"] is False
    # 被中断（任务取消）：按预定策略收尾，不提问
    r, f = prepared()

    async def forever():
        await asyncio.Event().wait()
    r.main_loop = forever
    task = asyncio.create_task(r.run())
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert r.exit_reason == "interrupted" and r.state == "stopped"
    print("P1-4 终止信号：重复信号只收尾一次、按 run.on_signal 撤单 / 平仓、超时记为收尾失败、被中断也不等终端输入 ✓")


asyncio.run(p1_4())
