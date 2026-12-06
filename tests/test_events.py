"""金融事件 PRD 第 10 节 A01–A18 验收测试（离线：官方页面样本 + 假抓取器 + 假交易所，不联网、不下真实单）。"""
import asyncio
import copy
import json
import os
import sqlite3
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_orders as T  # noqa: E402  导入时会顺带跑一遍 test_orders
import test_scalp as TS  # noqa: E402  同上（超短模式的假交易所）
import event_guard as G  # noqa: E402
import events_rules as R  # noqa: E402
import events_worker as W  # noqa: E402
from common import ConfigError, method_fingerprint  # noqa: E402

FX = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "events")
live = T.live
H = 3600_000


def fx(name, mode="r"):
    with open(os.path.join(FX, name), mode, **({} if "b" in mode else {"encoding": "utf-8", "errors": "replace"})) as f:
        return f.read()


# ====================================================================== A01 夏令时 / 跨日 / 改期 / 取消
summer = R.et_to_utc_ms(2026, 7, 2, 8, 30)
winter = R.et_to_utc_ms(2026, 12, 4, 8, 30)
assert time.gmtime(summer / 1000).tm_hour == 12 and time.gmtime(winter / 1000).tm_hour == 13     # EDT / EST
assert R.fmt_sg(summer) == "2026-07-02 20:30" and R.fmt_sg(winter) == "2026-12-04 21:30"
assert R.fmt_sg(R.et_to_utc_ms(2026, 11, 6, 20, 0)).startswith("2026-11-07")          # 跨日显示
cal = [R.cal_entry("nfp", "2026-10", R.et_to_utc_ms(2026, 11, 6, 8, 30), "bls_schedule"),
       R.cal_entry("nfp", "2026-11", R.et_to_utc_ms(2026, 12, 4, 8, 30), "bls_schedule")]
now = R.et_to_utc_ms(2026, 11, 1, 0, 0)
moved = [dict(cal[0], scheduled_at=R.et_to_utc_ms(2026, 11, 13, 8, 30))]          # 10 月报告改期，11 月报告从日历消失
merged, changes = R.merge_calendar(cal, moved, now, "bls_schedule")
m = {e["cal_id"]: e for e in merged}
assert m["nfp:2026-10"]["status"] == "rescheduled" and m["nfp:2026-10"]["original_at"] == cal[0]["scheduled_at"]
assert m["nfp:2026-11"]["status"] == "canceled" and ("canceled", "nfp:2026-11") in changes
old_t = cal[0]["scheduled_at"]
p = R.protection(old_t, merged, {}, protect_scope=False)
assert not p["reasons"], "旧时间不能再触发保护"
p = R.protection(m["nfp:2026-10"]["scheduled_at"] + 60_000, merged, {}, protect_scope=False)
assert p["reasons"] == ["window:nfp:2026-10"]
assert not R.protection(cal[1]["scheduled_at"], merged, {})["reasons"], "取消的事件不触发"
assert R.parse_bls_schedule(fx("empsit_nr0.htm"), "nfp") == []                                    # 新闻稿页不是日程页：不会误解析出日程
print("A01 夏令时 / 跨日 / 改期 / 取消：UTC 正确、旧任务失效、不重复触发 ✓")

# ====================================================================== A02 旧报告 / 304 / 缺字段 / 错单位 / 解析器失配
emp = fx("empsit_nr0.htm")
assert R.parse_empsit(emp, "2026-09")["valid"]
old = R.parse_empsit(emp, "2026-10")
assert not old["valid"] and any("参考期不符" in e for e in old["errors"])            # 上一期旧报告
miss = R.parse_empsit(emp.replace("unemployment rate", "jobless measure"), "2026-09")
assert not miss["valid"] and miss["missing"] == ["unemployment_rate"] and "unemployment_rate" not in miss["fields"]
bad = R.parse_empsit(emp.replace("(+29,000)", "(+29,000,000)"), "2026-09")
assert not bad["valid"] and bad["fields"].get("nonfarm_change") is None                  # 错单位：不填 0
junk = R.parse_cpi("<html><body>maintenance page</body></html>", "2026-09")
assert not junk["valid"] and junk["fields"] == {}
cpi = R.parse_cpi(fx("cpi_nr0.htm"), "2026-09")
assert cpi["valid"] and cpi["fields"]["cpi_mom"] == 0.6 and cpi["fields"]["cpi_yoy"] == 3.7
fomc = R.parse_fomc_statement(fx("fomc_statement.htm"), "2026-10-28")
assert fomc["valid"] and fomc["fields"]["rate_lower"] == 3.75 and fomc["fields"]["rate_upper"] == 4.0
assert not R.parse_fomc_statement(fx("fomc_statement.htm"), "2026-12-09")["valid"]     # 上一次会议的声明
print("A02 旧报告 / 缺字段 / 错单位 / 失配：不产生有效数值，不填 0，保留原因 ✓")


# ---------------- 假抓取器（记录调用次数，可设置返回 304 / 失败）
class FakeFetch:
    def __init__(self, routes):
        self.routes, self.calls = routes, []

    def get(self, url, etag=None, last_modified=None):
        self.calls.append(url)
        r = self.routes.get(url)
        if callable(r):
            r = r()
        if isinstance(r, Exception):
            raise r
        if r is None:
            raise W.FetchError("HTTP 404", status=404)
        if r == 304:
            return 304, b"", etag, last_modified
        return 200, r if isinstance(r, bytes) else r.encode(), '"e1"', None


class Clock:
    def __init__(self, t):
        self.t = t

    def __call__(self):
        return self.t


def worker(routes, t=None):
    d = tempfile.mkdtemp()
    clk = Clock(t or time.time())
    w = W.Worker(data_dir=os.path.join(d, "events"), ctrl_dir=os.path.join(d, "control"), fetcher=FakeFetch(routes),
                 clock=clk)
    return w, clk, d


feeds = {u: None for u, _ in W.FEEDS.values()}
wh_news, wh_act = fx("wh_news.xml", "rb"), fx("wh_actions.xml", "rb")
routes = dict(feeds, **{W.FEEDS["whitehouse_news"][0]: wh_news, W.FEEDS["whitehouse_actions"][0]: wh_act,
                        W.FEEDS["fed_monetary"][0]: fx("fed_monetary.xml", "rb"), W.FEEDS["sec_press"][0]: fx("sec_press.xml", "rb")})
w, clk, d = worker(routes)
w.poll_feeds()
first = w.store.events(500)
assert first and all(e["is_backfill"] == 1 for e in first)                              # A04 冷启动 = 历史基线
n0 = len(first)
clk.t += 400
w.poll_feeds()
assert len(w.store.events(500)) == n0                                                   # A03 重复 RSS 不新增
dup_url = R.parse_rss(wh_news, "x")[0]["url"]
both = [e for e in w.store.events(500) if e["canonical_url"] == dup_url]
assert len(both) == 1                                                                    # 白宫两个源重叠只算一个
it = R.parse_rss(wh_news, "x")[0]
mod = wh_news.replace(it["title"].encode(), (it["title"] + " (Updated)").encode(), 1)
w.fetcher.routes[W.FEEDS["whitehouse_news"][0]] = mod
clk.t += 400
w.poll_feeds()
revs = w.store.event_revisions(both[0]["event_id"])
assert len(revs) == 2 and revs[0]["title"] == it["title"] and revs[1]["title"].endswith("(Updated)")
assert revs[1]["is_backfill"] == 0                                                       # 初始化之后的变化是真实修订
w.fetcher.routes[W.FEEDS["sec_press"][0]] = 304
clk.t += 400
w.poll_feeds()
assert w.store.source("sec_press")["state"] == "ok_no_new"                              # 304：只更新检查时间，不伪造新事件
print("A03/A04 重复 / 跨源转载 / 修订可追溯、初值不覆盖；空库启动的历史内容只作基线 ✓")

# ====================================================================== A05 限流 / 超时 / 断网：有界退避，没有请求风暴
w2, clk2, _ = worker(dict(feeds, **{W.FEEDS["sec_press"][0]: W.FetchError("HTTP 429", retry_after=120, status=429)}))
for _ in range(50):
    w2.poll_feeds()
    clk2.t += 1
sec_calls = [c for c in w2.fetcher.calls if c == W.FEEDS["sec_press"][0]]            # 只看被限流的这个来源
assert len(sec_calls) == 1, len(sec_calls)                                               # Retry-After 内不再请求
st = w2.store.source("sec_press")
assert st["state"] == "failed" and st["backoff_until"] - st["last_check"] == 120_000
for k in range(12):
    clk2.t += 1000
    w2.poll_feeds()
assert w2.store.source("sec_press")["backoff_until"] - w2.store.source("sec_press")["last_check"] <= 900_000   # 最长 15 分钟
print("A05 失败按 Retry-After / 指数退避（最长 15 分钟），没有重试风暴 ✓")

# ====================================================================== A06 数据库锁 / 写失败：不发布未落盘的状态
w3, clk3, d3 = worker(routes)
w3.tick()
ctrl_p = os.path.join(d3, "control", "events_control.json")
before = json.load(open(ctrl_p))["written_at"]


def boom(*a, **k):
    raise sqlite3.OperationalError("database is locked")


w3.store.upsert_event = boom
w3.store.update_source = boom
w3.store.calendar = boom                                                                  # 库被锁：读写都失败
w3.store.results = boom
clk3.t += 20
w3.tick()
assert not w3.db_ok and json.load(open(ctrl_p))["written_at"] == before                 # 控制快照没有被更新
print("A06 数据库写失败：这一轮不发布新的控制快照（执行者会看到快照过期）✓")


# ====================================================================== 交易执行者：保护
def setup_guard(r, mode="protect", t_event=None, results=None, written=None, verified=None, enabled=True):
    os.makedirs(r.ctrl_dir, exist_ok=True)
    now = int(time.time() * 1000)
    ev = R.cal_entry("nfp", "2026-10", t_event if t_event is not None else now + 60_000, "bls_schedule")
    json.dump({"enabled": enabled, "protect": [{"environment": "demo", "symbol": "*"}] if mode == "protect" else [],
               "window": [-120, 600]}, open(os.path.join(r.ctrl_dir, G.POLICY_FILE), "w"))
    json.dump({"written_at": written if written is not None else now, "calendar": [ev], "results": results or {},
               "acks": {}, "calendar_verified_at": verified if verified is not None else now},
              open(os.path.join(r.ctrl_dir, "events_control.json"), "w"))
    r.guard.read_t = 0
    r.update_events()
    return ev


def open_orders(f):
    return [o for o in f.book.values() if o["status"] == "open"]


async def a07_a08():
    r, f = T.runner()
    await r.sync()
    assert len(open_orders(f)) == 2                                                     # 正常：买 92、卖 108
    setup_guard(r)
    assert r.event_block and "非农" in r.event_block
    await r.sync()
    await r.reconcile()
    assert not open_orders(f), "持仓为 0：两边的单都会增加敞口，全部撤掉"
    for _ in range(3):
        await r.sync()
    assert not open_orders(f), "保护期间不补网格单"
    assert await r._submit_limit(0, "buy", r.eng.plan.version, 92, 1) is None             # 共用入口也拒绝
    try:
        await r.move_position_to(1)                                                      # 市价加仓被挡
        raise AssertionError("保护期间不能加仓")
    except live.EventBlocked:
        pass
    assert f.pos == 0 and not f.market_calls
    # 有多头持仓时：减仓单可以保留 / 提交，但合计不能超过持仓（防止反向开仓）
    f.pos = 1
    r.ledger.start(1, 100)
    r.pos = 1
    oid_ok = await r._submit_limit(1, "sell", r.eng.plan.version, 108, 1)
    assert oid_ok, "减仓单允许"
    assert await r._submit_limit(2, "sell", r.eng.plan.version, 109, 1) is None, "再卖就会反向开仓：拒绝"
    await r.move_position_to(0)                                                          # 减仓（只减仓市价）照常
    assert f.pos == 0 and f.market_calls[-1]["reduce_only"]
    # 撤单期间成交：成交照常入账，在途敞口不被低估
    r2, f2 = T.runner()
    await r2.sync()
    buy = next(o for o, x in r2.orders.items() if x["side"] == "buy")
    setup_guard(r2)
    f2.cancel_fails = True
    await r2.sync()
    assert r2.orders[buy]["canceling"]
    assert r2.adds_exposure("buy", 1)                                                    # 撤单未确认：仍计入最坏敞口
    f2.fill(buy, 1)
    f2.cancel_fails = False
    await r2.reconcile()
    assert abs(r2.ledger.pos - 1) < 1e-9 and abs(f2.pos - 1) < 1e-9
    print("A07/A08 网格：保护期间撤掉加仓挂单、不补单、共用入口和市价加仓都被挡；减仓照常且不反向；撤单期间成交正确入账 ✓")


asyncio.run(a07_a08())


async def a07_scalp():
    r, f = TS.runner()
    assert await r.prepare()
    r.book = dict(f.bk, recv=time.time())
    await r.sync()
    adds = [o for o in r.orders.values() if o["i"] != TS.S.SLOT_REDUCE]
    assert len(adds) == 4
    setup_guard(r)
    r.book = dict(f.bk, recv=time.time())
    await r.sync()
    await r.reconcile()
    await r.sync()
    assert not [o for o in open_orders(f)], "超短：保护期间加仓报价全部撤掉"
    assert r.pause and "事件保护" in r.pause
    print("A07 超短：保护期间只保留减仓报价，加仓报价撤掉 ✓")


asyncio.run(a07_scalp())


# ====================================================================== A09 重启 / 重叠 / 到期但数据不明；A17 采集进程停了
async def a09_a17():
    r, f = T.runner()
    now = int(time.time() * 1000)
    setup_guard(r)
    assert r.event_block
    r.save_state(force=True)
    cyc = r.cycle["id"]
    os.remove(os.path.join(r.ctrl_dir, "events_control.json"))                           # 重启时快照读不到（采集停了）
    r2 = live.LiveRunner(copy.deepcopy(T.CFG), f, r.log)
    r2.price, r2.contracts, r2.eng, r2.ctrl_dir, r2.write_status = 100.0, 1, r.eng, r.ctrl_dir, lambda: None
    await r2.recover(r2.load_state())
    r2.update_events()
    assert r2.cycle["id"] == cyc and r2.event_block, "重启后保护不丢失、风险周期不变"
    assert "window:nfp:2026-10" in r2.guard.active
    # 重叠：两个事件，一个解除另一个仍在
    ev2 = R.cal_entry("cpi", "2026-10", now + 60_000, "bls_schedule")
    snap = {"written_at": now, "calendar": [R.cal_entry("nfp", "2026-10", now - 700_000, "x"), ev2],
            "results": {"nfp:2026-10": {"valid": True}}, "acks": {}, "calendar_verified_at": now}
    p = R.protection(now, snap["calendar"], snap["results"], protect_scope=True, control_age_ms=0, calendar_verified_at=now)
    assert p["reasons"] == ["window:cpi:2026-10"]
    # 到期但必需结果缺失：保持「等待数据或核对」，不按计时解除；人工核对后才解除
    p = R.protection(now, [R.cal_entry("nfp", "2026-10", now - 700_000, "x")], {}, protect_scope=False)
    assert p["reasons"] == ["await:nfp:2026-10"] and "等待数据" in p["unmet"][0]
    p = R.protection(now, [R.cal_entry("nfp", "2026-10", now - 700_000, "x")], {}, acks={"nfp:2026-10": {}})
    assert not p["reasons"]
    # A17：采集在窗口前退出，快照停在 40 秒前：执行者仍按已知日历保护，并加「控制快照过期」
    r3, f3 = T.runner()
    setup_guard(r3, t_event=now + 60_000, written=now - 40_000)
    assert {"window:nfp:2026-10", "control_stale"} <= r3.guard.active
    r4, f4 = T.runner()
    setup_guard(r4, mode="observation", written=now - 40_000)
    assert r4.event_block is None and r4.guard.would                                     # 观察模式：不改订单
    await r4.sync()
    assert len(open_orders(f4)) == 2
    print("A09/A17 暂停中重启不丢保护、周期不变；重叠事件互不清除；到期缺数据要核对；采集停了按已知日历保护 ✓")


asyncio.run(a09_a17())


# ====================================================================== A10 保存意图后崩溃（沿用 P0 的订单意图机制）
async def a10():
    r, f = T.runner()
    await r.sync()
    for p in r.pending.values():
        raise AssertionError("提交完成后不应还有 submitting 的意图")
    saved = r.load_state()
    assert saved["orders"] and all(v.get("cid") for v in saved["orders"].values())     # 每笔挂单都有客户端订单号可查
    print("A10 先存意图再提交、按客户端订单号查回（P0 测试覆盖崩溃 / 超时场景，test_p0.py）✓")


asyncio.run(a10())

# ====================================================================== A11 同币种重复启动
from botlock import trading_lock  # noqa: E402
lockdir = tempfile.mkdtemp()
with trading_lock("demo", "BTC-USDT-SWAP", lockdir):
    try:
        with trading_lock("demo", "BTC-USDT-SWAP", lockdir):
            raise AssertionError("第二个执行者应该被拒绝")
    except ConfigError:
        pass
a = W.worker_lock(lockdir)
assert a is not None and W.worker_lock(lockdir) is None                                  # 采集进程也只允许一个
a.close()
print("A11 同币种第二个执行者被拒绝；事件采集也是单实例 ✓")

# ====================================================================== A12 追加未来事件 / 事后修订
now = int(time.time() * 1000)
base_cal = [R.cal_entry("nfp", "2026-09", now - 3 * H, "x")]
p1 = R.protection(now - 3 * H + 60_000, base_cal, {})
p2 = R.protection(now - 3 * H + 60_000, base_cal + [R.cal_entry("cpi", "2026-12", now + 30 * 86400_000, "x")], {})
assert p1 == p2                                                                          # 追加未来事件不改变过去的判定
import events_replay as ER  # noqa: E402
known = dict(base_cal[0], saved_at=now - 5 * H, version=1)
late_cancel = dict(known, status="canceled", saved_at=now, version=2)                   # 事后才知道的取消
g1, g2 = ER.AsOf([known]), ER.AsOf([known, late_cancel])
t_in = now - 3 * H + 60_000
assert g1.reasons(t_in) == g2.reasons(t_in) == {"window:nfp:2026-09"}                    # 当时不知道取消：照样保护
assert ER.AsOf([dict(known, saved_at=now)]).reasons(t_in) == set()                      # 当时还不知道的日历不能用
print("A12 追加未来事件 / 事后修订不改写过去：回放按当时已知的日历版本和结果推进（修订另存新版本，见 A03）✓")

# ====================================================================== A13 只改事件规则 / 版本：事件证据失效，网格证据不变
cfg = {"symbol": "BTC-USDT-SWAP", "grid": {"grid_count": 10}}
e1, b1 = method_fingerprint("events", cfg), method_fingerprint("backtest", cfg)
R.RULE_VERSION += 1
e2, b2 = method_fingerprint("events", cfg), method_fingerprint("backtest", cfg)
R.RULE_VERSION -= 1
assert e1 != e2 and b1 == b2
async def a13():
    r, f = T.runner()
    setup_guard(r, mode="observation")
    assert r.guard.identity() is None
    setup_guard(r, mode="protect")
    assert r.guard.identity() and r.cycle["session"]["events"] == r.guard.identity()   # 开启保护 → 新验证会话


asyncio.run(a13())
print("A13 事件规则改了：事件回放证据失效，网格回测证据不受影响；开启保护开始新验证会话（风险周期不变）✓")


# ====================================================================== A14 观察模式：原策略行为不变
async def a14():
    ra, fa = T.runner()
    rb, fb = T.runner()
    setup_guard(rb, mode="observation")
    for _ in range(3):
        await ra.sync()
        await rb.sync()
    pa = sorted((o["side"], o["price"]) for o in open_orders(fa))
    pb = sorted((o["side"], o["price"]) for o in open_orders(fb))
    assert pa == pb and rb.event_block is None
    print("A14 观察模式：订单和原策略完全一样，只记录「本来会保护」✓")


asyncio.run(a14())

# ====================================================================== A16 页面（静态检查；真实页面在部署后用浏览器核验）
page = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "web", "console.html"), encoding="utf-8").read()
for must in ("金融事件", ".evp{background:var(--panel)", "focus-visible", "来源时间未知", "历史基线", "正常，没有新内容", "初始化",
             "过期", "失败", "仅观察", "人工核对", "rel=\"noopener noreferrer\""):
    assert must in page, must
assert "esc(e.title)" in page and "esc(d.raw_text" in page                               # 原文 / 标题都转义展示
print("A16 页面：沿用深色终端风格、可见焦点、初始化 / 正常无新内容 / 过期 / 失败 / 来源时间未知等状态；原文转义 ✓")


# ====================================================================== A18 保护期间关闭功能
async def a18():
    r, f = T.runner()
    setup_guard(r)
    assert r.event_block
    setup_guard(r, enabled=False)                                                        # 关掉功能
    assert r.event_block, "关闭功能不能直接解除已生效的保护"
    now = int(time.time() * 1000)
    setup_guard(r, enabled=False, t_event=now - 700_000, results={"nfp:2026-10": {"valid": True}})
    assert r.guard.mode == "observation" and not r.guard.active                          # 事件原因按条件解除
    assert r.event_block and r.event_block.startswith("事件保护解除前核对中")              # 恢复前先对账（G05）
    await r.reconcile()
    r.update_events()
    assert r.event_block.endswith("行情超过 30 秒没更新")                                 # 假交易所没有价格推送：行情不新鲜也不恢复
    r.price_time = time.time()                                                           # 收到新行情
    r.update_events()
    assert r.event_block is None                                                         # 对账完成、行情新鲜后才恢复
    print("A18 保护期间关闭功能：保护继续，直到窗口结束且结果取得才解除；不清空周期或账本 ✓")


asyncio.run(a18())
print("（A15 = tests/run_all.sh 全部原有回归；部署后另做网页和服务器核验）")

# ====================================================================== M2 回放：同一行情、同样成本，原策略 vs 事件保护
from common import load_config  # noqa: E402
from synth import make  # noqa: E402
from testcfg import TEST_CFG  # noqa: E402
cfgb = load_config(TEST_CFG)
cfgb["sentiment"]["enabled"] = False
candles, funding = make(days=20, seed=11)
evs = [dict(R.cal_entry("nfp", f"x{k}", candles[600 + k * 900][0], "synthetic"), saved_at=candles[0][0] - 86400_000)
       for k in range(5)]
res = [{"cal_id": e["cal_id"], "available_at": e["scheduled_at"] + 60_000, "valid": True} for e in evs]   # 公布后 1 分钟取得
rep = ER.grid_compare(cfgb, candles, funding, evs, results=res)
assert rep["n_events"] == 5 and "样本不足" in rep["sample_note"] and len(rep["events"]) == 5
assert all(e["max_pos_protected"] is not None for e in rep["events"])                    # 持仓路径每个窗口都有记录
assert sum(e["fills_protected"] for e in rep["events"]) <= sum(e["fills_base"] for e in rep["events"])
assert rep["input_id"] == ER.grid_compare(cfgb, candles, funding, evs, results=res)["input_id"]
print(f"M2 回放（合成行情）：原策略 {rep['base']['ret']:+.3f}% / 加保护 {rep['protected']['ret']:+.3f}%，"
      f"窗口内挡掉 {rep['blocked_fill_attempts']} 次加仓成交；{rep['sample_note']} ✓")
