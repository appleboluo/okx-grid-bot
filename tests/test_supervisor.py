"""多币种交易守护：自动恢复、自动选币、组合风控、换参数重启。"""
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import console  # noqa: E402
import symbols  # noqa: E402
from common import method_fingerprint, strategy_fingerprint

TMP = tempfile.mkdtemp()
console.CTRL = TMP
console.PREFS = os.path.join(TMP, "prefs.json")
symbols.FILE = os.path.join(TMP, "symbols.json")
CFG = {"symbol": "BTC-USDT-SWAP", "api": {"demo": {"api_key": "k", "secret": "s", "passphrase": "p"}, "live": {}}}
console.load_config = lambda *a, **k: CFG
symbols.add("BTC-USDT-SWAP", CFG)
symbols.add("ETH-USDT-SWAP", CFG)
BTC, ETH = "BTC-USDT-SWAP", "ETH-USDT-SWAP"


def make(qualified=()):
    j = console.Jobs()
    j.spawned = []

    def spawn(mode, sym):
        j.spawned.append((mode, sym))
        status(mode, sym, updated=time.time())          # 新进程马上开始写心跳
    j._spawn_bot = spawn
    j._pid_alive = lambda pid: False
    console.symbol_assess = lambda sym, cfg=None, p=None: {"demo_ok": sym in qualified, "demo_why": "回测不赚钱"}
    return j


def status(mode, sym, **kw):
    d = {"state": "running", "updated": time.time() - 120, "pid": 999999}
    d.update(kw)
    with open(console.Jobs._ctrl_path("status", mode, sym), "w") as f:
        json.dump(d, f)


def clear():
    for f in os.listdir(TMP):
        if f.startswith(("status_", "desired_", "stop_")):
            os.remove(os.path.join(TMP, f))
    symbols.set_portfolio({"auto_trade": True, "max_trading": 6, "max_total_loss_usdt": 150}, CFG)


DAY = 86400


def day(i):
    """i 天前的日期（0 = 今天）"""
    return time.strftime("%Y-%m-%d", time.localtime(time.time() - i * DAY))


def bt_now(sym, ret):
    """一份「现在」生成、证据有效的回测结果（保守成交收益 ret）"""
    c = symbols.symbol_config(CFG, sym)
    bt_now.n += 1
    created = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - 60 + bt_now.n % 50))
    return {"created": created, "symbol": sym, "fingerprint": strategy_fingerprint(c),
            "method": method_fingerprint("backtest", c), "sensitivity": {"rows": [{"level": 0.05, "ret": ret}]}}


bt_now.n = 0


def history(sym, days):
    """写入以前几天的回测记录：days = {几天前: (赚钱次数, 不赚钱次数)}"""
    d = console.Jobs.desired("demo", sym)
    d.update(bt_fingerprint=method_fingerprint("backtest", symbols.symbol_config(CFG, sym)),
             bt_days={day(i): {"good": g, "bad": b} for i, (g, b) in days.items()}, bt_last=None)
    console.write_json(console.Jobs._desired_path("demo", sym), d)


def use_bt(**by_coin):
    """use_bt(ETH=回测结果, ...)：让控制台读到这些回测结果"""
    by_sym = {f"{k}-USDT-SWAP": v for k, v in by_coin.items()}
    console.latest = lambda name, sym: by_sym.get(sym) if name == "backtest" else None


def stop_file(mode, sym):
    p = console.Jobs._ctrl_path("stop", mode, sym)
    return json.load(open(p)) if os.path.exists(p) else None


# 1. 意外退出 → 自动恢复（按币种）；风控 / 停止 / 收尾失败 → 不恢复
clear()
j = make()
console.Jobs.set_desired("demo", BTC, True, "user")
status("demo", BTC)
j._resume("demo", BTC)
assert j.spawned == [("demo", BTC)], j.spawned
for kw in ({"state": "stopped", "exit_reason": "risk"}, {"state": "stopped", "exit_reason": "stop"}, {"state": "cleanup_failed"},
           {"state": "needs_review", "exit_reason": "review"}):
    j = make()
    console.Jobs.set_desired("demo", ETH, True, "user")
    status("demo", ETH, **kw)
    j._resume("demo", ETH)
    assert j.spawned == [] and not console.Jobs.desired("demo", ETH)["run"], kw
print("自动恢复：意外退出才恢复，风控 / 停止 / 收尾失败 / 需要核对不恢复 ✓")

# 2. 自动选币：最近连续 2 天每天的回测都赚钱 + 综合判断合格才开；不合格不开；手动停过的不自动开
clear()
j = make(qualified={BTC, ETH})
status("demo", BTC, state="stopped")
status("demo", ETH, state="stopped")
history(ETH, {1: (5, 0)})                     # 昨天全赚钱，今天这次也赚钱 → 连续 2 天
history(BTC, {})                              # 只有今天一天 → 不够
use_bt(BTC=bt_now(BTC, 1), ETH=bt_now(ETH, 1))
j._auto_trade(CFG)
assert j.spawned == [("demo", ETH)], j.spawned
assert console.Jobs.desired("demo", ETH)["why"] == "auto"
clear()
j = make(qualified={ETH})
status("demo", ETH, state="stopped")
history(ETH, {1: (5, 1)})                     # 昨天有好有坏 → 那天不算赚钱
use_bt(ETH=bt_now(ETH, 1))
j._auto_trade(CFG)
assert j.spawned == [], "昨天有一次不赚钱，不该自动开"
clear()
j = make(qualified={ETH})
status("demo", ETH, state="stopped")
history(ETH, {2: (5, 0)})                     # 中间缺了昨天 → 不连续
use_bt(ETH=bt_now(ETH, 1))
j._auto_trade(CFG)
assert j.spawned == [], "缺一天不算连续"
clear()
j = make(qualified=set())                     # 回测天天赚钱，但综合判断不合格（例如优化没通过）
status("demo", ETH, state="stopped")
history(ETH, {1: (5, 0)})
use_bt(ETH=bt_now(ETH, 1))
j._auto_trade(CFG)
assert j.spawned == []
clear()
j = make(qualified={ETH})
status("demo", ETH, state="stopped")
history(ETH, {1: (5, 0)})
use_bt(ETH=bt_now(ETH, 1))
console.Jobs.set_desired("demo", ETH, False, "你点了停止", user_stopped=True)
j._auto_trade(CFG)
assert j.spawned == [], "手动停过的币种不应被自动启动"
print("自动选币：连续 2 天每天回测都赚钱且综合判断合格才开；有一天好坏参半 / 缺一天 / 手动停过都不开 ✓")

# 3. 自动开的币种：最近连续 3 天每天的回测都不赚钱 → 自动停止并平仓；同一天里多次不赚钱不算多天
clear()
j = make(qualified=set())
status("demo", ETH, updated=time.time())                       # 正在运行
console.Jobs.set_desired("demo", ETH, True, "auto")
history(ETH, {})
for n in range(5):                                             # 今天连续 5 次不赚钱：旧规则第 2 次就停
    use_bt(ETH=bt_now(ETH, -1))
    j._auto_trade(CFG)
assert stop_file("demo", ETH) is None and console.Jobs.desired("demo", ETH)["run"], "只有今天一天，不该停"
assert console.Jobs.desired("demo", ETH)["bt_days"][day(0)] == {"good": 0, "bad": 5}
history(ETH, {1: (0, 3), 2: (1, 3)})                           # 前天有一次赚钱 → 不是连续 3 天
use_bt(ETH=bt_now(ETH, -1))
j._auto_trade(CFG)
assert stop_file("demo", ETH) is None, "前天有赚钱的回测，不算连续 3 天"
history(ETH, {1: (0, 3), 2: (0, 3)})
use_bt(ETH=bt_now(ETH, -1))
j._auto_trade(CFG)
assert stop_file("demo", ETH) == {"close": True, "t": stop_file("demo", ETH)["t"]}
d = console.Jobs.desired("demo", ETH)
assert not d["run"] and "连续 3 天" in d["why"] and not d.get("hold")
# 你手动开的不受自动停止影响
clear()
j = make(qualified=set())
status("demo", BTC, updated=time.time())
console.Jobs.set_desired("demo", BTC, True, "user")
history(BTC, {1: (0, 3), 2: (0, 3)})
use_bt(BTC=bt_now(BTC, -1))
j._auto_trade(CFG)
assert stop_file("demo", BTC) is None
# 同一份回测结果反复读到只记一次；过期 / 参数不符的回测不记
clear()
j = make(qualified=set())
status("demo", ETH, updated=time.time())
console.Jobs.set_desired("demo", ETH, True, "auto")
history(ETH, {})
one = bt_now(ETH, -1)
use_bt(ETH=one)
for _ in range(3):
    j._auto_trade(CFG)
assert console.Jobs.desired("demo", ETH)["bt_days"][day(0)] == {"good": 0, "bad": 1}
stale = dict(bt_now(ETH, -1), created=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - 3 * DAY)))
use_bt(ETH=stale)
j._auto_trade(CFG)
other = dict(bt_now(ETH, -1), fingerprint="别的参数")
use_bt(ETH=other)
j._auto_trade(CFG)
assert console.Jobs.desired("demo", ETH)["bt_days"] == {day(0): {"good": 0, "bad": 1}}
print("自动停止：连续 3 天每天回测都不赚钱才停并平仓；同一天多次只算一天；同一份结果只记一次；"
      "过期 / 参数不符不记；你手动开的不受影响 ✓")

# 3b. 安全原因停下的（需要核对 / 收尾失败 / 风控 / 反复崩溃）：自动选币不会再拉起，计数也不会被清零；
#     你手动启动一次才解除（11-04、11-07 服务器上的无限重启）
for kw, hold in (({"state": "needs_review", "exit_reason": "review"}, "needs_review"),
                 ({"state": "cleanup_failed"}, "cleanup_failed"),
                 ({"state": "stopped", "exit_reason": "risk"}, "risk")):
    clear()
    j = make(qualified={ETH})
    history(ETH, {1: (5, 0)})
    use_bt(ETH=bt_now(ETH, 1))
    console.Jobs.set_desired("demo", ETH, True, "auto")
    status("demo", ETH, **kw)
    j._resume("demo", ETH)
    assert console.Jobs.desired("demo", ETH)["hold"] == hold
    for _ in range(5):
        j._auto_trade(CFG)
        j._resume("demo", ETH)
    assert j.spawned == [], (kw, j.spawned)
    assert "手动启动" in console.Jobs.desired("demo", ETH)["why"]
# 反复崩溃：自动恢复 3 次 → 暂停（hold）；之后自动选币不再拉起，重启记录保留
clear()
j = make(qualified={ETH})
history(ETH, {1: (5, 0)})
use_bt(ETH=bt_now(ETH, 1))
status("demo", ETH, state="stopped")
j._auto_trade(CFG)                                             # 自动选币开了它
assert j.spawned == [("demo", ETH)]
for _ in range(10):                                            # 每次一启动就崩溃（模拟 59670）
    status("demo", ETH, state="error", updated=time.time() - 120)
    j._resume("demo", ETH)
    j._auto_trade(CFG)
assert len(j.spawned) == 4, j.spawned                          # 自动选币 1 次 + 自动恢复 3 次，然后停住
d = console.Jobs.desired("demo", ETH)
assert d["hold"] == "crash_limit" and not d["run"] and len(d["restarts"]) == 3
# 自动选币启动不清零重启记录
clear()
j = make(qualified={ETH})
d = console.Jobs.desired("demo", ETH)
d["restarts"] = [time.time() - 100, time.time() - 50]
console.write_json(console.Jobs._desired_path("demo", ETH), d)
console.Jobs.set_desired("demo", ETH, True, "auto")
assert len(console.Jobs.desired("demo", ETH)["restarts"]) == 2
# 你手动启动：清零、解除暂停
d = console.Jobs.desired("demo", ETH)
d["hold"] = "crash_limit"
console.write_json(console.Jobs._desired_path("demo", ETH), d)
console.Jobs.set_desired("demo", ETH, True, "user", user_stopped=False)
d = console.Jobs.desired("demo", ETH)
assert d["restarts"] == [] and "hold" not in d
# 普通意外退出（不是安全原因）照常自动恢复，不加暂停
clear()
j = make()
console.Jobs.set_desired("demo", BTC, True, "user")
status("demo", BTC, state="error")
j._resume("demo", BTC)
assert j.spawned == [("demo", BTC)] and "hold" not in console.Jobs.desired("demo", BTC)
print("重启循环：需要核对 / 收尾失败 / 风控 / 2 小时崩溃 3 次 → 暂停，自动选币不再拉起、不清零计数；"
      "你手动启动才解除；普通意外退出照常恢复 ✓")

# 4. 同时交易数上限
clear()
symbols.set_portfolio({"max_trading": 1}, CFG)
j = make(qualified={BTC, ETH})
history(ETH, {1: (5, 0)})
use_bt(ETH=bt_now(ETH, 1))
status("demo", BTC, updated=time.time())                       # BTC 已在运行
j._auto_trade(CFG)
assert j.spawned == [], j.spawned
print("同时交易数上限：已满时不再自动开新币种 ✓")

# 5. 组合风控：合计亏损达到上限 → 全部撤单平仓、关闭自动选币
clear()
j = make()
status("demo", BTC, updated=time.time(), pnl=-100)
status("demo", ETH, updated=time.time(), pnl=-60)
j._portfolio_guard(CFG)
assert stop_file("demo", BTC)["close"] and stop_file("demo", ETH)["close"]
assert not symbols.portfolio(CFG)["auto_trade"] and "合计亏损" in j.portfolio_msg
clear()
j = make()
status("demo", BTC, updated=time.time(), pnl=-100)
j._portfolio_guard(CFG)
assert stop_file("demo", BTC) is None
print("组合风控：合计亏到上限才全部停，并关闭自动选币 ✓")

# 6. 换参数重启：restart 标记 → 停止后立即用新参数重新启动
clear()
j = make()
console.Jobs.set_desired("demo", BTC, True, "auto")
d = console.Jobs.desired("demo", BTC)
d["restart"] = True
console.write_json(console.Jobs._desired_path("demo", BTC), d)
status("demo", BTC, state="stopped", exit_reason="stop")
j._resume("demo", BTC)
assert j.spawned == [("demo", BTC)] and "restart" not in console.Jobs.desired("demo", BTC)
print("换参数：停止后用新参数重新启动 ✓")

# 7. 实盘参数要你确认：模拟盘参数更新不影响实盘
symbols.set_params(BTC, {"grid.grid_count": 14}, CFG)
assert symbols.symbol_config(CFG, BTC)["grid"]["grid_count"] == 14
assert "grid" not in symbols.symbol_config(CFG, BTC, "live") or \
    symbols.symbol_config(CFG, BTC, "live").get("grid", {}).get("grid_count") != 14
symbols.adopt_live(BTC, CFG)
assert symbols.symbol_config(CFG, BTC, "live")["grid"]["grid_count"] == 14
print("实盘参数：模拟盘自动更新，实盘要你确认后才换 ✓")

# 8. 前向验证期间锁定参数：模拟盘在跑 → 优化通过只记建议，不改参数、不重启；没在跑 → 自动用于下次
clear()
console.DECISIONS = os.path.join(TMP, "decisions.jsonl")
symbols.set_params(ETH, {"grid.grid_count": 10}, CFG)
console.latest = lambda name, sym: {"verdict": "pass", "params": {"grid.grid_count": 16}, "created": "x", "params_text": "16 格"}
j = make()
status("demo", ETH, updated=time.time())                       # 正在运行
j._adopt_demo_params(ETH)
assert symbols.params_of(ETH, CFG) == {"grid.grid_count": 10} and stop_file("demo", ETH) is None
assert symbols.load(CFG)["symbols"][ETH]["suggestion"]["params"] == {"grid.grid_count": 16}
assert "restart" not in console.Jobs.desired("demo", ETH)
clear()
j = make()
j._adopt_demo_params(ETH)                                      # 没在运行
assert symbols.params_of(ETH, CFG) == {"grid.grid_count": 16}
kinds = [json.loads(x)["kind"] for x in open(console.DECISIONS)]
assert kinds == ["suggested", "auto_adopted"], kinds
print("验证锁定：模拟盘在跑时只记建议、不换参数不重启；每次决定都有前后差异记录 ✓")

# 9. 实盘参数必须 = 模拟盘正在验证的参数，否则检查清单不通过、给出提示；「模拟盘改用实盘这组参数」
clear()
console.DECISIONS = os.path.join(TMP, "decisions.jsonl")
console.latest = lambda name, sym: None
# 模拟盘 10 格 + 多因子开；实盘确认过的是 20 格 + 多因子关（服务器上 BTC 的情况）
symbols.set_params(BTC, {"grid.grid_count": 10, "sentiment.enabled": True}, CFG)
symbols.update(lambda d: d["symbols"][BTC].update(live_params={"grid.grid_count": 20, "sentiment.enabled": False}), CFG)
a = {"level": "good", "headline": "检查清单全部通过", "items": [], "checklist": [{"name": "x", "ok": True, "kind": "evidence"}]}
console._check_live_params(BTC, CFG, symbols.symbol_config(CFG, BTC), a)
chk = a["checklist"][-1]
assert chk["name"].startswith("实盘参数") and not chk["ok"] and "grid.grid_count 模拟盘 10 / 实盘 20" in chk["detail"], chk
assert a["level"] == "warn" and a["items"][0]["area"] == "实盘参数" and a["evidence_passed"] == 1 and a["evidence_total"] == 2
# 「模拟盘改用实盘这组参数」：没在跑 → 只改参数；在跑 → keep_cycle 重启（风险周期不变）
H = console.Handler
r = H.route_post(None, "/api/symbols/demo_use_live", {"symbol": BTC})
assert symbols.params_of(BTC, CFG) == {"grid.grid_count": 20, "sentiment.enabled": False} and stop_file("demo", BTC) is None, r
assert json.loads(open(console.DECISIONS).read().splitlines()[-1])["kind"] == "demo_use_live"
a = {"level": "good", "headline": "检查清单全部通过", "items": [], "checklist": []}
console._check_live_params(BTC, CFG, symbols.symbol_config(CFG, BTC), a)
assert a["checklist"][-1]["ok"] and a["level"] == "good" and not a["items"]
assert "已经一致" in H.route_post(None, "/api/symbols/demo_use_live", {"symbol": BTC})["msg"]
symbols.set_params(BTC, {"grid.grid_count": 10}, CFG)
status("demo", BTC, updated=time.time())                       # 正在运行
real_jobs = console.JOBS
console.JOBS = make()
try:
    r = H.route_post(None, "/api/symbols/demo_use_live", {"symbol": BTC})
    assert "重启" in r["msg"] and stop_file("demo", BTC)["keep_cycle"] and not stop_file("demo", BTC)["close"]
    assert console.Jobs.desired("demo", BTC)["restart"] is True
finally:
    console.JOBS = real_jobs
# 实盘参数还没确认过 → 拒绝（不能把「没有实盘参数」当成一组参数）
try:
    H.route_post(None, "/api/symbols/demo_use_live", {"symbol": ETH})
    raise AssertionError("没有实盘参数时应拒绝")
except ValueError as e:
    assert "还没有确认过实盘参数" in str(e)
# 实盘参数没确认过、模拟盘有自己的参数：实盘会用 config.yaml 共同设置 → 也是不一致
symbols.set_params(ETH, {"grid.grid_count": 16}, CFG)
a = {"level": "info", "headline": "", "items": [], "checklist": []}
console._check_live_params(ETH, CFG, symbols.symbol_config(CFG, ETH), a)
assert not a["checklist"][-1]["ok"] and "实盘 —" in a["checklist"][-1]["detail"]
print("实盘参数一致性：不一致 → 检查清单不通过、提示两种处理；「模拟盘改用实盘这组参数」改参数并按原风险周期重启 ✓")
