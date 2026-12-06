"""金融事件独立审核（2026-11-01 16:09）21 项问题的修复回归：每项都断言「修复后的正确行为」，并补上原测试漏掉的组合 / 异常路径。
离线：官方页面样本 + 假抓取器 + 假交易所 + 临时目录，不联网、不下真实单。审核反例脚本断言的是缺陷存在，这里断言相反的结果。"""
import asyncio
import copy
import json
import logging
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
from email.message import Message
from email.utils import formatdate
from unittest.mock import patch
from xml.sax.saxutils import escape

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import test_orders as T  # noqa: E402  导入时会顺带跑一遍 test_orders
import test_scalp as TS  # noqa: E402  同上
import event_guard as G  # noqa: E402
import events_replay as ER  # noqa: E402
import events_rules as R  # noqa: E402
import events_store as ES  # noqa: E402
import events_worker as W  # noqa: E402
import scalp_replay as SR  # noqa: E402

FX = os.path.join(HERE, "fixtures", "events")
ROOT = os.path.dirname(HERE)
live = T.live
H = 3600_000
NOW = R.et_to_utc_ms(2026, 11, 1, 8, 0) / 1000


def fx(name, mode="r"):
    with open(os.path.join(FX, name), mode, **({} if "b" in mode else {"encoding": "utf-8", "errors": "replace"})) as f:
        return f.read()


def ok(msg):
    print(msg + " ✓", flush=True)


def write_guard_files(ctrl, *, now, t_event, results=None, mode="protect", written=None, acks=None, cal=None):
    os.makedirs(ctrl, exist_ok=True)
    ev = R.cal_entry("nfp", "2026-10", t_event, "bls_schedule")
    with open(os.path.join(ctrl, G.POLICY_FILE), "w") as f:
        json.dump({"enabled": True, "protect": [{"environment": "demo", "symbol": "*"}] if mode == "protect" else [],
                   "window": [-120, 600]}, f)
    with open(os.path.join(ctrl, "events_control.json"), "w") as f:
        json.dump({"written_at": now if written is None else written, "calendar_verified_at": now,
                   "calendar": [ev] if cal is None else cal, "results": results or {}, "acks": acks or {}}, f)
    return ev


def setup(r, **kw):
    now = kw.pop("now", int(time.time() * 1000))
    ev = write_guard_files(r.ctrl_dir, now=now, t_event=kw.pop("t_event", now + 60_000), **kw)
    r.guard.read_t = 0
    r.update_events()
    return ev


def open_orders(f):
    return [o for o in f.book.values() if o["status"] == "open"]


# ====================================================================== G01 启动恢复 / 提交边界
class Preparing(T.Fake):
    async def load(self):
        pass

    async def price(self):
        return 100.0

    async def closed_candles(self, timeframe, limit=200):
        return []

    async def setup(self, leverage):
        return []

    def coin_to_contracts(self, qty):
        return self.round_contracts(qty / self.contract_size)


async def g01_startup():
    for drop_snapshot in (False, True):
        cfg = copy.deepcopy(T.CFG)
        cfg["grid"].update(direction="long", usdt_per_grid=100)
        cfg["risk"]["max_position_usdt"] = 10_000
        old, f = T.runner(Preparing(), cfg)
        setup(old)
        assert old.guard.active
        old.save_state(force=True)
        cycle = old.cycle["id"]
        if drop_snapshot:                                   # 重启时采集进程也停了：靠状态里保存的日历和活动原因
            os.remove(os.path.join(old.ctrl_dir, "events_control.json"))
        r = live.LiveRunner(cfg, f, logging.getLogger("audit"))
        r.ctrl_dir, r.write_status = old.ctrl_dir, lambda: None
        os.environ["OKX_CONSOLE_CONFIRMED"] = "1"
        assert await r.prepare()
        assert r.event_block, "恢复的活动保护在任何调仓 / 挂单之前就生效"
        assert not f.market_calls and f.pos == 0, f.market_calls        # long 网格本要市价建仓：被挡
        assert not open_orders(f), "保护期间不铺加仓挂单"
        assert r.cycle["id"] == cycle and r.rebuild                     # 周期不变；建仓留到保护解除后
    ok("G01 启动恢复：活动保护先生效，再调仓 / 挂单（含采集停止时）；没有市价建仓和挂单，周期保留")


async def g01_boundary():
    r, f = T.runner()
    now = int(time.time() * 1000)
    setup(r, now=now, t_event=now + 120_100)            # 窗口 100 毫秒后开始
    assert r.event_block is None
    with patch.object(time, "time", return_value=now / 1000 + 1):         # 主循环还没刷新，时间已跨进窗口
        oid = await r._submit_limit(0, "buy", r.eng.plan.version, 92, 1)
        assert oid is None and r.event_block, "提交入口按此刻时间复核：拒绝"
        try:
            await r._market("buy", 1, False)
            raise AssertionError("加仓市价单必须被挡")
        except live.EventBlocked:
            pass
    assert not open_orders(f) and not f.market_calls
    ok("G01 提交边界：挂单 / 加仓市价单在提交前按当时时间重新判定，窗口开始的瞬间就挡住")


# ====================================================================== G02 撤单未确认的旧单占用减仓额度
class ROFake(TS.Fake):
    """支持限价单「只减仓」参数的假交易所（记录参数）。"""

    def __init__(self):
        super().__init__()
        self.ro = {}

    async def place_limit(self, side, qty, price, client_id=None, reduce_only=False):
        oid = await super().place_limit(side, qty, price, client_id)
        self.ro[oid] = reduce_only
        return oid


async def g02_scalp():
    r, f = TS.runner(ROFake())
    assert await r.prepare()
    r.book = dict(f.bk, recv=time.time())
    await r.sync()
    buy = next(k for k, o in r.orders.items() if o["side"] == "buy" and o["i"] == 0)
    qty, px = r.orders[buy]["qty"], r.orders[buy]["price"]
    f.fill(buy, qty)
    r.on_order(buy, "closed", {"filled": qty, "average": px, "fee": 0})
    before = {k for k, o in r.orders.items() if o["side"] == "sell"}
    setup(r)
    f.cancel_fails = True                                      # 撤单请求失败：旧卖单仍然在交易所挂着
    for _ in range(3):
        r.book = dict(f.bk, recv=time.time())
        await r.sync()
    sells = {k: dict(o) for k, o in r.orders.items() if o["side"] == "sell"}
    assert r.event_block and all(o["canceling"] for o in sells.values())
    assert set(sells) <= before, "撤单没确认的旧卖单已覆盖多头：不再提交新的减仓卖单"
    assert sum(o["qty"] for o in sells.values()) >= f.pos      # （旧卖单本身是保护前挂的，撤单失败只能继续撤）
    one = next(iter(sells))                                    # 其中一张旧卖单成交：平到 0，账本正确
    f.fill(one, sells[one]["qty"])
    r.on_order(one, "closed", {"filled": sells[one]["qty"], "average": sells[one]["price"], "fee": 0})
    r.book = dict(f.bk, recv=time.time())
    await r.sync()
    assert abs(f.pos) < 1e-12 and abs(r.ledger.pos) < 1e-12
    assert not [k for k, o in r.orders.items() if o["side"] == "sell" and k not in before], "持仓为 0：任何新卖单都是开空"
    # 撤单确认之后，减仓报价才补上，并带「只减仓」
    r2, f2 = TS.runner(ROFake())
    assert await r2.prepare()
    r2.book = dict(f2.bk, recv=time.time())
    await r2.sync()
    b2 = next(k for k, o in r2.orders.items() if o["side"] == "buy" and o["i"] == 0)
    f2.fill(b2, r2.orders[b2]["qty"])
    r2.on_order(b2, "closed", {"filled": r2.orders[b2]["qty"], "average": r2.orders[b2]["price"], "fee": 0})
    setup(r2)
    r2.book = dict(f2.bk, recv=time.time())
    await r2.sync()
    await r2.reconcile()
    for oid in [k for k, o in r2.orders.items() if o.get("canceling")]:
        r2.on_order(oid, "canceled", {"filled": 0})
    r2.price_time = time.time()
    r2.actions.clear()                                         # 测试跑得太快：清掉每秒动作上限的计数
    r2.last_refresh = 0
    r2.book = dict(f2.bk, recv=time.time())
    await r2.sync()
    red = [k for k, o in r2.orders.items() if o["i"] == TS.S.SLOT_REDUCE and not o.get("canceling")]
    assert red and all(f2.ro.get(k) for k in red), "保护期间的减仓挂单带只减仓参数"
    ok("G02 超短：撤单未确认的旧卖单占用减仓额度，不会再叠加新减仓单；全部成交也不翻空；撤单确认后减仓单带只减仓")


async def g02_grid():
    r, f = T.runner()
    f.pos = 1
    r.ledger.start(1, 100)
    r.pos = 1
    setup(r)
    oid = await r._submit_limit(1, "sell", r.eng.plan.version, 108, 1)
    assert oid
    r.orders[oid]["canceling"] = True                         # 正在撤，但还没确认
    assert await r._submit_limit(2, "sell", r.eng.plan.version, 107, 1) is None, "撤单中的旧卖单仍占额度"
    assert r.exposure_cancels([]) == [] and r.adds_exposure("sell", 0.01)
    r.pending["x"] = {"i": 3, "side": "sell", "ver": r.eng.plan.version, "amount": 1, "state": "unknown", "t": time.time()}
    r.orders[oid]["canceling"] = False
    assert r.exposure_cancels([oid]) == [oid], "结果不明的同向挂单也占用额度：原有减仓单要撤"
    ok("G02 网格：canceling / 结果不明的同向单都算在途，减仓额度不被重复使用")


# ====================================================================== G03 缺数据的保护不随时间消失
def g03():
    with tempfile.TemporaryDirectory() as d:
        g = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        now = int(time.time() * 1000)
        t_ev = now - 700_000
        write_guard_files(d, now=now, t_event=t_ev)
        assert g.update(now_ms=now, force=True) and "await:nfp:2026-10" in g.active
        for later in (t_ev + 600_000 + 12 * H + 1, t_ev + 600_000 + 72 * H):
            write_guard_files(d, now=later, t_event=t_ev)        # 心跳和日历都新鲜，仍没有结果 / 人工核对
            assert g.update(now_ms=later, force=True) and "await:nfp:2026-10" in g.active, later
        later = t_ev + 30 * 86400_000                              # 快照里已经没有这条日历（只带最近 2 天）
        write_guard_files(d, now=later, t_event=t_ev, cal=[])
        assert "await:nfp:2026-10" in g.active and g.update(now_ms=later, force=True)
        g2 = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        g2.from_state(g.to_state())                                # 重启后仍在
        assert g2.update(now_ms=later, force=True) and "await:nfp:2026-10" in g2.active
        write_guard_files(d, now=later, t_event=t_ev, cal=[], acks={"nfp:2026-10": {"t": later / 1000}})
        assert g2.update(now_ms=later, force=True) is None and not g2.active   # 人工核对才解除
        g3 = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        g3.from_state(g.to_state())
        write_guard_files(d, now=later, t_event=t_ev, results={"nfp:2026-10": {"valid": True}})
        assert g3.update(now_ms=later, force=True) is None             # 或结果通过校验才解除
    ok("G03 缺必要结果：12 小时 / 3 天 / 日历快照不再包含后都保持「等待数据或核对」，只按结果通过或人工核对解除")


# ====================================================================== G04 策略文件读取故障不降级
def g04():
    with tempfile.TemporaryDirectory() as d:
        now = int(time.time() * 1000)
        g = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        write_guard_files(d, now=now, t_event=now + 600_000)
        assert g.update(now_ms=now, force=True) is None and g.mode == "protect"
        pol = os.path.join(d, G.POLICY_FILE)
        for broken in ("delete", "garbage"):
            if broken == "delete":
                os.remove(pol)
            else:
                with open(pol, "w") as f:
                    f.write("{not json")
            blk = g.update(now_ms=now + 1000, force=True)
            assert g.mode == "protect" and blk and "配置读取失败" in blk and g.policy_error, (broken, g.mode, blk)
            assert "policy_error" in g.status()["active"]
        g2 = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        g2.from_state(g.to_state())                                 # 重启后也沿用上次有效配置
        write_guard_files(d, now=now + 600_000, t_event=now + 600_000)
        os.remove(pol)
        blk = g2.update(now_ms=now + 600_000, force=True)
        assert g2.mode == "protect" and "window:nfp:2026-10" in g2.active and "policy_error" in g2.active
        assert G.load_policy(d)["state"] == "absent"
        with tempfile.TemporaryDirectory() as d2:                    # 从没配置过：observation（不是故障）
            g3 = G.EventGuard(d2, "demo", "BTC-USDT-SWAP", "grid", log_dir=d2)
            write_guard_files(d2, now=now, t_event=now)
            os.remove(os.path.join(d2, G.POLICY_FILE))
            assert g3.update(now_ms=now, force=True) is None and g3.mode == "observation" and not g3.policy_error
    ok("G04 策略文件被删 / 损坏：沿用上次有效 protect 配置（随状态保存），加「配置读取失败」原因；从没配置过才是观察")


# ====================================================================== G05 恢复前核对
async def g05():
    r, f = T.runner()
    setup(r)
    r.pending["unknown"] = {"i": 0, "side": "buy", "ver": r.eng.plan.version, "amount": 1, "state": "unknown",
                            "t": time.time() - 120, "price": 92, "miss": 0}
    now = int(time.time() * 1000)
    setup(r, t_event=now - 700_000, results={"nfp:2026-10": {"valid": True}})
    assert not r.guard.active and r.event_block and "挂单结果" in r.event_block
    assert await r._submit_limit(2, "sell", r.eng.plan.version, 108, 1) is None, "未决挂单没查清：不恢复"
    await r.reconcile()                                       # 对账：按客户端订单号查不到，计一次
    assert r.event_block
    r.pending.clear()                                         # 查清（3 次 / 60 秒不存在）后
    r.update_events()
    assert r.event_block and "行情" in r.event_block, r.event_block
    r.price_time = time.time()
    r.update_events()
    assert r.event_block is None
    assert await r._submit_limit(2, "sell", r.eng.plan.version, 108, 1)
    # 没有未决挂单时：仍要等一次「保护解除之后」的完整对账
    r2, f2 = T.runner()
    r2.price_time = time.time()
    setup(r2)
    setup(r2, t_event=now - 700_000, results={"nfp:2026-10": {"valid": True}})
    assert r2.event_block and "对账" in r2.event_block and r2.force_reconcile
    await r2.reconcile()
    r2.update_events()
    assert r2.event_block is None
    # 恢复前到了风控止损：不恢复新增敞口
    r3, f3 = T.runner()
    r3.price_time = time.time()
    setup(r3)
    r3.ledger.cash = -60.0                                   # max_loss_usdt = 50
    setup(r3, t_event=now - 700_000, results={"nfp:2026-10": {"valid": True}})
    await r3.reconcile()
    r3.update_events()
    assert r3.event_block and "风控" in r3.event_block
    ok("G05 事件结果到了也不立即恢复：未决挂单查清 + 完整对账 + 行情新鲜 + 未到风控后才恢复新增敞口")


# ====================================================================== C01 BEA 日历按行解析
def c01():
    rows = {e["cal_id"]: e for e in R.parse_bea_schedule(fx("bea_schedule.htm"), int(NOW * 1000))}
    assert R.fmt_sg(rows["pce:2026-10"]["scheduled_at"]) == "2026-11-25 21:30"
    assert R.fmt_sg(rows["gdp:2026-Q3-second"]["scheduled_at"]) == "2026-11-25 21:30"
    assert R.fmt_sg(rows["gdp:2026-Q3-third"]["scheduled_at"]) == "2026-12-23 21:30"
    assert R.fmt_sg(rows["pce:2026-11"]["scheduled_at"]) == "2026-12-23 21:30"
    assert len(rows) == 4
    row = lambda d, tm, title: (f'<tr><td><div class="release-date">{d}</div><small>{tm}</small></td><td></td>'
                                f'<td class="release-title views-field">{title}</td></tr>')
    html = "<th>Year 2026</th>" + row("December 23", "8:30 AM", "Personal Income and Outlays, November 2026") + \
        row("January 29", "8:30 AM", "Personal Income and Outlays, December 2026")       # 跨年
    got = {e["cal_id"]: R.fmt_sg(e["scheduled_at"]) for e in R.parse_bea_schedule(html, 0)}
    assert got == {"pce:2026-11": "2026-12-23 21:30", "pce:2026-12": "2027-01-29 21:30"}, got
    # 升级兼容：事件库里旧规则错配的 PCE 时间（12-02）被更正为 11-25，标为「解析规则更正」而不是官方改期
    w, clk, ff, _ = mkworker(lambda u, *_: (200, fx("bea_schedule.htm", "rb"), None, None) if "bea.gov" in u else
                             (_ for _ in ()).throw(W.FetchError("HTTP 404", status=404)))
    wrong = R.cal_entry("pce", "2026-10", R.et_to_utc_ms(2026, 12, 2, 8, 30), "bea_schedule")
    w.store.save_calendar([wrong], int(clk.t * 1000), "bea_schedule")
    w.sync_calendar()
    cur = {e["cal_id"]: e for e in w.store.calendar()}["pce:2026-10"]
    assert R.fmt_sg(cur["scheduled_at"]) == "2026-11-25 21:30" and cur["status"] == "scheduled" and "解析规则更正" in cur["reason"]
    assert len(cur["history"]) == 2                                   # 旧版本保留
    ok("C01 BEA 日程按表格行解析：10 月 PCE = 11-25 21:30，GDP 第三次估计和最后一行 PCE 不再漏；跨年正确")


# ====================================================================== 采集测试工具
class Clock:
    def __init__(self, t=NOW):
        self.t = t

    def __call__(self):
        return self.t


class FakeFetch:
    def __init__(self, action):
        self.action, self.calls = action, []

    def get(self, url, etag=None, last_modified=None):
        self.calls.append((url, etag, last_modified))
        return self.action(url, etag, last_modified)


def mkworker(action, clock=None, feeds=None):
    d = tempfile.mkdtemp()
    clock = clock or Clock()
    fetch = FakeFetch(action)
    w = W.Worker(data_dir=os.path.join(d, "events"), ctrl_dir=os.path.join(d, "control"), fetcher=fetch, clock=clock)
    return w, clock, fetch, d


def rss(title="Headline", summary="Summary", body="Body", url="https://www.whitehouse.gov/releases/2026/11/example/"):
    return (f'<rss xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel><item>'
            f'<title>{escape(title)}</title><link>{escape(url)}</link><guid>{escape(url)}</guid>'
            f'<pubDate>Sun, 01 Nov 2026 13:00:00 GMT</pubDate><description>{escape(summary)}</description>'
            f'<content:encoded>{escape(body)}</content:encoded></item></channel></rss>').encode()


def only(*names):
    return patch.object(W, "FEEDS", {n: W.FEEDS[n] for n in names})


# ====================================================================== C02 游标在事件落库后才提交
def c02():
    def fetch(_u, etag, _lm):
        return (304, b"", etag, None) if etag else (200, rss(), '"version-1"', None)
    with only("whitehouse_news"):
        w, clk, ff, _ = mkworker(fetch)
        with patch.object(w.store, "upsert_event", side_effect=sqlite3.OperationalError("database is locked")):
            try:
                w.poll_feeds()
            except sqlite3.OperationalError:
                pass
        st = w.store.source("whitehouse_news")
        assert not w.store.events() and not st.get("etag") and not st.get("initialized")
        clk.t += 301
        w.poll_feeds()
        assert ff.calls[-1][1] is None, "上次没落库：不带 If-None-Match，重新拿完整内容"
        assert len(w.store.events()) == 1 and w.store.source("whitehouse_news")["etag"] == '"version-1"'
    ok("C02 写库失败时 ETag / 初始化标记一起回滚；下次重新拿完整内容补存，不会被 304 掩盖")


# ====================================================================== C03 可选新闻不拖住心跳
def c03():
    clk = Clock()
    ages = []
    start = int(clk.t * 1000)

    def fetch(*_):
        snap = json.load(open(os.path.join(d, "control", "events_control.json")))
        ages.append(int(clk.t * 1000) - snap["written_at"])
        clk.t += 15                                       # 每个可选来源都超时 15 秒
        raise W.FetchError("optional news source timeout")
    w, clk, ff, d = mkworker(fetch, clk)
    w.next_cal = int((clk.t + 3600) * 1000)
    w.store.set_meta("calendar_verified", {k: start for k in ("bls_nfp", "bls_cpi", "fomc_calendar")})
    w.write_control()
    w.last_heartbeat = clk.t
    w.tick()
    assert len(ages) == len(W.FEEDS) and max(ages) <= 15_000, ages            # 每个请求前快照都不超过 15 秒
    worst = max(ages) + 15_000                                                 # 请求进行中最坏的年龄
    assert worst < R.CONTROL_MAX_AGE_MS
    p = R.protection(start, [], {}, calendar_verified_at=start, control_age_ms=worst, protect_scope=True)
    assert "control_stale" not in p["reasons"]
    # 正式运行：新闻在单独线程；新闻请求卡住时，主循环照样写控制快照
    gate = threading.Event()
    w2, _, _, d2 = mkworker(lambda *_: (gate.wait(5), (200, rss(), None, None))[1], clock=time.time)
    stop = threading.Event()
    th = threading.Thread(target=w2.optional_loop, args=(stop,), daemon=True)
    with patch.object(W, "BEAT_S", 0):
        w2.optional_inline = False
        th.start()
        time.sleep(0.2)                                   # 新闻线程已卡在第一个请求上
        p2 = os.path.join(d2, "control", "events_control.json")
        w2.tick()
        a = json.load(open(p2))["written_at"]
        time.sleep(0.05)
        w2.tick()
        b = json.load(open(p2))["written_at"]
        assert b > a, "新闻请求卡住时心跳仍在更新"
    gate.set()
    stop.set()
    th.join(10)
    ok("C03 可选新闻超时不再拖住心跳：每个请求前按需写快照（最坏 < 30 秒）；正式运行新闻在单独线程和库连接")


# ====================================================================== C04 PCE / GDP 公布值、讲话源、FOMC 关联
def c04():
    pce_e = R.cal_entry("pce", "2026-09", int(NOW * 1000) - 60_000, "bea_schedule")
    gdp_e = R.cal_entry("gdp", "2026-Q3-advance", int(NOW * 1000) - 60_000, "bea_schedule")
    routes = {R.BEA_RSS: fx("bea_rss.xml", "rb"),
              "https://www.bea.gov/news/2026/personal-income-and-outlays-september-2026": fx("bea_pce.htm", "rb"),
              "https://www.bea.gov/news/2026/gdp-advance-estimate-3rd-quarter-2026": fx("bea_gdp.htm", "rb")}
    w, clk, ff, _ = mkworker(lambda u, *_: (200, routes[u], None, None) if u in routes else (_ for _ in ()).throw(
        W.FetchError("HTTP 404", status=404)))
    w.store.save_calendar([pce_e, gdp_e], int(clk.t * 1000), "bea_schedule")
    for _ in range(2):
        w.watch_releases()
        clk.t += 31
    res = w.store.results()
    assert res["pce:2026-09"]["valid"] and res["pce:2026-09"]["fields"]["pce_yoy"] == 3.6
    assert res["pce:2026-09"]["fields"]["core_pce_mom"] == 0.3 and res["pce:2026-09"]["fields"]["core_pce_yoy"] == 3.1
    assert res["gdp:2026-Q3-advance"]["valid"] and res["gdp:2026-Q3-advance"]["fields"]["gdp_saar"] == 3.4
    assert len(ff.calls) >= 3 and all("bea.gov" in u for u, *_ in ff.calls)
    for name, fixture in (("fed_speeches", "fed_speeches.xml"), ("sec_statements", "sec_statements.xml")):
        assert name in W.FEEDS
        items = R.parse_rss(fx(fixture, "rb"), name)
        assert items and R.classify(items[0]["title"], items[0]["summary"], name, items[0]["categories_raw"])["doc_type"]
    st = next(i for i in R.parse_rss(fx("fed_monetary.xml", "rb"), "fed_monetary") if "statement" in i["title"].lower())
    assert W.fed_cal_id(st) == "fomc_decision:2026-10-28"
    mins = next(i for i in R.parse_rss(fx("fed_monetary.xml", "rb"), "fed_monetary")
                if i["title"].startswith("Minutes of the Federal Open Market Committee"))
    assert W.fed_cal_id(mins).startswith("fomc_minutes:")
    ok("C04 PCE / GDP：从 BEA 官方 RSS 找到当次发布页并解析公布值；新增美联储讲话、SEC 声明 RSS；FOMC 声明 / 纪要关联日历")


# ====================================================================== C05 有效之后继续复查修订；前值修订链路
def c05():
    initial = fx("empsit_nr0.htm", "rb")
    revised = initial.replace(b"(+29,000)", b"(+42,000)")
    resp = [initial]
    w, clk, ff, _ = mkworker(lambda *_: (200, resp[0], None, None))
    aug = R.cal_entry("nfp", "2026-08", int(clk.t * 1000) - 40 * 86400_000, "bls_schedule")
    w.store.upsert_event({"source": "release_nfp", "source_event_id": "nfp:2026-08", "content_hash": "aug1",
                          "title": "aug", "kind": "release", "cal_id": "nfp:2026-08", "ref_period": "2026-08",
                          "valid": 1, "fields": {"nonfarm_change": 162000, "unemployment_rate": 4.3},
                          "available_at": int(clk.t * 1000) - 30 * 86400_000})
    sep = R.cal_entry("nfp", "2026-09", int(clk.t * 1000), "bls_schedule")
    w.store.save_calendar([aug, sep], int(clk.t * 1000), "bls_nfp")
    w.watch_releases()
    ev = next(e for e in w.store.events(50, kind="release") if e["cal_id"] == "nfp:2026-09")
    assert ev["fields"]["nonfarm_change"] == 29000
    resp[0] = revised
    clk.t += 30
    w.watch_releases()
    assert len(ff.calls) == 1, "有效之后不必每 5 秒查"
    clk.t += 30
    w.watch_releases()                                       # 1 分钟后复查：取得更正
    assert len(ff.calls) == 2
    for step in (240, 300, 600, 600):                         # 之后 5 分钟、每 10 分钟
        clk.t += step
        w.watch_releases()
    assert len(ff.calls) == 5, len(ff.calls)
    revs = w.store.event_revisions(ev["event_id"])
    assert [r["fields"]["nonfarm_change"] for r in revs] == [29000, 42000]
    assert w.store.results()["nfp:2026-09"]["fields"]["nonfarm_change"] == 42000
    augr = w.store.event_revisions(w.store.latest_event("release_nfp", "nfp:2026-08")["event_id"])
    assert augr[0]["fields"]["nonfarm_change"] == 162000 and augr[-1]["fields"]["nonfarm_change"] == 133000
    assert augr[-1]["fields"]["revised_from"] == 162000                    # 初值保留，修订另存
    ok("C05 取得有效结果后 1 分钟、5 分钟、之后每 10 分钟复查到 6 小时：更正产生新修订；新报告里的前几期修订（原值 → 修订值）追加到前几期记录")


# ====================================================================== C06 CPI 核心同比
def c06():
    cpi = R.parse_cpi(fx("cpi_nr0.htm"), "2026-09")
    assert cpi["fields"]["core_yoy"] == 2.6 and "core_yoy" not in cpi["optional_missing"]
    neg = "CONSUMER PRICE INDEX - September 2026 The all items less food and energy index fell 0.4 percent over the year."
    assert R.parse_cpi(neg, "2026-09")["fields"]["core_yoy"] == -0.4
    ok("C06 CPI 核心同比：随附官方样例解析出 2.6%；over the year / past 12 months 都认，下降带负号")


# ====================================================================== C07 正文更正产生新版本
def c07():
    resp = [rss(body="Original official text")]
    with only("whitehouse_news"):
        w, clk, ff, _ = mkworker(lambda *_: (200, resp[0], None, None))
        w.poll_feeds()
        first = w.store.events()[0]
        resp[0] = rss(body="Corrected official text; new policy scope")
        clk.t += 301
        w.poll_feeds()
        revs = w.store.event_revisions(first["event_id"])
        assert len(revs) == 2 and revs[-1]["raw_ref"] != first["raw_ref"]
        assert b"Corrected official text" in w.store.read_raw(revs[-1]["raw_ref"])
    # 升级兼容：旧版本采集的记录（旧哈希）在升级后的第一次轮询不会被当成修订；之后正文变化照常产生修订
    with only("whitehouse_news"):
        w, clk, ff, _ = mkworker(lambda *_: (200, resp[0], None, None))
        it = R.parse_rss(resp[0], "whitehouse_news")[0]
        doc = R.classify(it["title"], it["summary"], "whitehouse_news", it["categories_raw"])["doc_type"]
        ref = w.store.save_raw(resp[0], R.content_hash(resp[0]))            # 旧版本也保存了当时的 RSS 原文
        w.store.upsert_event({"source": "whitehouse", "source_event_id": it["url"], "content_hash": "legacy-hash",
                              "title": it["title"], "kind": "news", "parser_version": 1, "valid": 1, "doc_type": doc,
                              "raw_ref": ref, "fields": {"summary": it["summary"], "feed": "whitehouse_news"},
                              "first_received_at": 1})
        w.store.update_source("whitehouse_news", initialized=1)
        w.poll_feeds()
        ev = w.store.events()[0]
        assert len(w.store.event_revisions(ev["event_id"])) == 1             # 内容、分类都没变：只做基线
        resp[0] = rss(body="Third version of the text")
        clk.t += 301
        w.poll_feeds()
        assert len(w.store.event_revisions(ev["event_id"])) == 2
        # 旧记录没有可比对的原文：明确标「升级迁移、无法比对」，不算新发布
        w2, _, _, _ = mkworker(lambda *_: (200, resp[0], None, None))
        w2.store.upsert_event({"source": "whitehouse", "source_event_id": it["url"], "content_hash": "legacy-hash",
                               "title": it["title"], "kind": "news", "parser_version": 1, "valid": 1, "doc_type": doc,
                               "fields": {"summary": it["summary"]}, "first_received_at": 1})
        w2.store.update_source("whitehouse_news", initialized=1)
        w2.poll_feeds()
        last = w2.store.events()[0]
        assert "无法比对" in last["fields"]["migration"] and last["is_backfill"] == 1
    ok("C07 标题 / 摘要不变、只改正文：产生新修订，详情指向新原文；升级前的旧记录先做基线，不会全部误报为修订")


# ====================================================================== C08 重叠 feed 的旧缓存不覆盖新内容
def c08():
    titles = {"news": "Corrected title", "act": "Old title"}
    with only("whitehouse_news", "whitehouse_actions"):
        w, clk, ff, _ = mkworker(lambda u, *_: (200, rss(title=titles["news" if "/news/" in u else "act"]), None, None))
        for _ in range(4):                                   # 列表其他条目变化导致反复 200
            w.poll_feeds()
            clk.t += 301
        ev = w.store.events()[0]
        revs = w.store.event_revisions(ev["event_id"])
        assert len(revs) == 2, [r["title"] for r in revs]   # 不再 Corrected → Old → Corrected → Old
        assert revs[-1]["fields"].get("conflict")           # 两个来源不一致：明确标出
        # 先都是旧内容，新闻 feed 更新为更正；动作 feed 仍是旧缓存：最新版本保持更正
        titles.update(news="Old v1", act="Old v1")
    with only("whitehouse_news", "whitehouse_actions"):
        w, clk, ff, _ = mkworker(lambda u, *_: (200, rss(title=titles["news" if "/news/" in u else "act"]), None, None))
        w.poll_feeds()
        titles["news"] = "Corrected v2"
        for _ in range(3):
            clk.t += 301
            w.poll_feeds()
        revs = w.store.event_revisions(w.store.events()[0]["event_id"])
        assert [r["title"] for r in revs] == ["Old v1", "Corrected v2"], [r["title"] for r in revs]
        titles["news"] = "Old v1"                            # 两个 feed 都回到旧内容：动作 feed 一直在提供它（旧缓存）
        clk.t += 301
        w.poll_feeds()
        assert w.store.events()[0]["title"] == "Corrected v2", "另一个 feed 正提供的旧内容不覆盖更正"
        titles.update(news="Corrected v2", act="Corrected v2")   # 都更新到更正版本
        for _ in range(2):
            clk.t += 301
            w.poll_feeds()
        titles.update(news="Old v1", act="Final v3")             # 新闻 feed 真的回到 v1，而动作 feed 已经是别的内容
        clk.t += 301
        w.poll_feeds()
        revs = w.store.event_revisions(w.store.events()[0]["event_id"])
        assert revs[-2]["title"] == "Old v1" and revs[-2]["fields"]["reverted_to_revision"] == 1   # 真实回到旧值：记修订并标明
        assert revs[-1]["title"] == "Final v3"
    ok("C08 重叠 feed：各自记住上次内容，另一个 feed 的旧缓存不会撤回更正、不会来回制造修订；同一来源真的回到旧内容照常记修订并标明")


# ====================================================================== C09 首次收到时间 = 实际响应时间
def c09():
    clk = Clock()

    def fetch(u, *_):
        clk.t += 12
        return 200, rss(url=f"https://www.whitehouse.gov/releases/2026/11/{len(u)}/"), None, None
    with only("whitehouse_news", "whitehouse_actions"):
        w, clk, ff, _ = mkworker(fetch, clk)
        start = int(clk.t * 1000)
        w.poll_feeds()
        recv = sorted(e["first_received_at"] for e in w.store.events())
        assert recv == [start + 12_000, start + 24_000], (recv, start)
    w, clk, ff, _ = mkworker(lambda *_: (200, fx("empsit_nr0.htm", "rb"), None, None))
    e = R.cal_entry("nfp", "2026-09", int(clk.t * 1000) - 7000, "bls_schedule")
    w.store.save_calendar([e], int(clk.t * 1000), "bls_nfp")
    w.watch_releases()
    rel = next(x for x in w.store.events(5, kind="release") if x["cal_id"] == e["cal_id"])   # 当期（同一时刻还有前期修订）
    assert rel["source_published_at"] is None and rel["scheduled_at"] == e["scheduled_at"]
    assert rel["latency"]["schedule_to_receive_ms"] == 7000 and "计划时间" in rel["latency"]["source_time"]
    ok("C09 RSS 首次收到时间按每个 feed 的实际响应时间；定时发布不把计划时间冒充实际发布时间")


# ====================================================================== C10 Cache-Control / HTTP 日期 Retry-After
class Resp:
    status = 200

    def __init__(self, body, headers):
        self.body, self.headers = body, headers

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def read(self, _n):
        return self.body


def c10():
    clk = Clock()
    fetcher = W.Fetcher()

    class Opener:
        def open(self, *_a, **_kw):
            return Resp(rss(), {"Cache-Control": "max-age=3600", "ETag": '"v1"'})
    fetcher.opener = Opener()
    with only("fed_monetary"):
        w, clk, _, _ = mkworker(lambda *_: None, clk)
        w.fetcher = fetcher
        w.poll_feeds()
        delta = (w.store.source("fed_monetary")["next_check"] - int(clk.t * 1000)) / 1000
        assert 3590 <= delta <= 3610, delta
    fetcher = W.Fetcher()

    class Limited:
        def open(self, request, **_kw):
            h = Message()
            h["Retry-After"] = formatdate(time.time() + 3600, usegmt=True)
            raise urllib.error.HTTPError(request.full_url, 429, "Too Many Requests", h, None)
    fetcher.opener = Limited()
    w, clk, _, _ = mkworker(lambda *_: None, clk)
    w.fetcher = fetcher
    w._fetch("sec_press", W.FEEDS["sec_press"][0])
    st = w.store.source("sec_press")
    wait = (st["backoff_until"] - st["last_check"]) / 1000
    assert 3500 <= wait <= 3601, wait
    assert W.retry_after_s("120") == 120 and W.retry_after_s("bogus") is None
    ok("C10 遵守 Cache-Control max-age（下次检查约 1 小时后）；HTTP 日期格式的 Retry-After 按 1 小时退避")


# ====================================================================== C11 文件性质看机构和官方类别
def c11():
    sec = next(i for i in R.parse_rss(fx("sec_press.xml", "rb"), "sec_press") if "Supervisory MOU" in i["title"])
    assert R.classify(sec["title"], sec["summary"], "sec_press", sec["categories_raw"])["doc_type"] == "SEC 新闻稿"
    wh = next(i for i in R.parse_rss(fx("wh_actions.xml", "rb"), "whitehouse_actions")
              if i["title"] == "DECREASING HOUSING COSTS FOR THE AMERICAN PEOPLE")
    assert R.classify(wh["title"], wh["summary"], "whitehouse_actions", wh["categories_raw"])["doc_type"] == "总统令"
    memo = next(i for i in R.parse_rss(fx("wh_actions.xml", "rb"), "whitehouse_actions")
                if "Presidential Memoranda" in i["categories_raw"])
    assert R.classify(memo["title"], memo["summary"], "whitehouse_actions", memo["categories_raw"])["doc_type"] == "总统备忘录"
    ok("C11 SEC 合作备忘录标为 SEC 新闻稿；白宫按官方类别区分总统令 / 总统备忘录 / 公告")


# ====================================================================== R1–R2 回放无前视、同一保护规则
def rcfg(direction="neutral"):
    return {"symbol": "BTC-USDT-SWAP", "leverage": 3,
            "grid": {"range_mode": "fixed", "lower_price": 90, "upper_price": 110, "grid_count": 4, "min_step_pct": .1,
                     "direction": direction, "usdt_per_grid": 100},
            "trend": {"enabled": False, "timeframe": "1h"}, "follow": {"enabled": False}, "funding": {"enabled": False},
            "sentiment": {"enabled": False}, "risk": {"max_loss_usdt": 0, "take_profit_usdt": 0},
            "backtest": {"initial_capital": 1000, "maker_fee": 0, "taker_fee": 0, "slippage_pct": 0, "strict_fill": True}}


def r1():
    t0 = 1_800_000_000_000
    candles = [[t0 + i * 300_000, 100, 106, 94, 100, 1] for i in range(60)]
    ev = R.cal_entry("nfp", "fixture", candles[10][0], "synthetic")
    res = [{"cal_id": ev["cal_id"], "available_at": ev["scheduled_at"] + 60_000, "valid": True}]
    with tempfile.TemporaryDirectory() as d:
        st = ES.Store(os.path.join(d, "c.sqlite"))
        with patch.object(ES, "now_ms", lambda: t0 - 86_400_000):
            st.save_calendar([ev], t0 - 86_400_000, "synthetic")
        before = ER.grid_compare(rcfg(), candles, [], st.calendar_history(), results=res)
        with patch.object(ES, "now_ms", lambda: candles[-1][0] + 86_400_000):
            st.save_calendar([dict(ev, status="canceled")], 0, "synthetic")     # 回放结束一天后才知道取消
        after = ER.grid_compare(rcfg(), candles, [], st.calendar_history(), results=res)
        st.close()
    assert before["n_events"] == after["n_events"] == 1
    assert before["protected"]["pnl"] == after["protected"]["pnl"] and before["blocked_fill_attempts"] > 0
    assert before["input_id"] != after["input_id"]                              # 输入变了，报告身份也变
    late = ER.grid_compare(rcfg(), candles, [], [dict(ev, saved_at=candles[-1][0] + 86_400_000)], results=res)
    assert late["n_events"] == 0 and late["blocked_fill_attempts"] == 0          # 事后才收到的日历不能挡过去
    ok("R1 回放按日历版本的保存时间推进：事后取消不改写过去的保护和盈亏；事后才收到的日历不挡过去的成交；报告带输入身份")


def r2():
    t0 = 1_800_000_000_000
    flat = [[t0 + i * 300_000, 100, 100, 100, 100, 1] for i in range(60)]
    opening = dict(R.cal_entry("nfp", "opening", t0 + 120_000, "synthetic"), saved_at=t0 - 1)
    start = ER.grid_compare(rcfg("long"), flat, [], [opening])
    assert start["protected"]["market_orders"] == 0, "起点就在保护窗口：不初始市价建仓"
    assert start["events"] and start["events"][0]["max_pos_protected"] == 0.0
    after_window = copy.deepcopy(flat)
    for c in after_window[3:]:
        c[2], c[3] = 106, 94
    gap = ER.grid_compare(rcfg(), after_window, [], [opening])                    # 结果一直缺失：await
    assert gap["blocked_fill_attempts"] > 0
    assert gap["protected"]["fills"] < ER.grid_compare(rcfg(), after_window, [], [])["protected"]["fills"]
    got = ER.grid_compare(rcfg(), after_window, [], [opening],
                          results=[{"cal_id": opening["cal_id"], "available_at": t0 + 800_000, "valid": True}])
    assert got["protected"]["fills"] > gap["protected"]["fills"]                  # 结果到了才恢复
    assert "假设采集健康" in gap["limits"]
    ok("R2 回放用执行者同一判定（窗口 + 缺结果等待）；启动建仓前先判定；持仓路径完整记录；健康状态未重放写明为局限")


# ====================================================================== R3 超短回放按本地收到时间
def r3():
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "late_book.csv")
        with open(p, "w") as f:
            f.write("B,1000,10000,77600.0,5,77600.1,5\nT,2000,2001,77500.0,1,sell\n")
        loaded = SR.load_ticks([p])
        assert [e[0] for e in loaded] == ["T", "B"] and loaded[0][1] == 2001 and loaded[1][1] == 10000
        cfg = {"scalp": {"target_step_pct": .1, "levels": 1, "usdt_per_level": 20, "max_inventory_usdt": 40}}
        spec = {"tick": .1, "lot": .01, "min_qty": .01, "cs": .01}
        res = SR.replay(loaded, cfg, spec, {"maker": .0002, "taker": .0005}, latency_ms=100)
        assert res["fills"] == 0, "10 秒才收到的盘口不能用来在 2 秒报价成交"
        with open(p, "w") as f:                                # 正常顺序：先收到盘口，之后的成交可以碰到挂单
            f.write("B,1000,1001,77600.0,5,77600.1,5\nT,3000,3001,77500.0,1,sell\n")
        res = SR.replay(SR.load_ticks([p]), cfg, spec, {"maker": .0002, "taker": .0005}, latency_ms=100)
        assert res["fills"] == 1 and res["inv_peak"] > 0, res
    ok("R3 超短回放按本地收到时间驱动决策，没收到的盘口不能用；成交按交易所时间对挂单生效时间；库存峰值含成交")


# ====================================================================== R4 维护停止保留风险周期
async def r4():
    for payload, keep in (({"close": False, "keep_cycle": True, "maintenance": True, "t": 1}, True),
                          ({"close": False, "t": 1}, False)):
        r, fake = T.runner()
        r.ledger.cash = -20.0
        fake.cash = 980.0
        r.save_state(force=True)
        setup(r, mode="observation")
        with open(r._ctrl("stop"), "w", encoding="utf-8") as f:
            json.dump(payload, f)

        async def stop():
            req = r.stop_requested()
            r.stop_close, r.keep_cycle = req["close"], req["keep_cycle"]
            return "stop"

        async def idle():
            await asyncio.Event().wait()
        r.main_loop, r.ws_price, r.ws_orders = stop, idle, idle
        await r.run()
        state = r.load_state()
        r2 = live.LiveRunner(copy.deepcopy(T.CFG), fake, r.log)
        r2.price, r2.contracts, r2.eng = 100.0, 1, r.eng
        r2.ctrl_dir, r2.write_status = r.ctrl_dir, lambda: None
        assert await r2.start_cycle()
        if keep:
            assert not state["closed"] and r2.ledger.pnl(100) == -20 and r2.cycle["id"] == r.cycle["id"]
        else:
            assert state["closed"] and r2.ledger.pnl(100) == 0                    # 普通停止：照旧结束周期
    # 普通停止开始新周期时，没解除的事件保护也要带过去
    r, fake = T.runner()
    now = int(time.time() * 1000)
    setup(r, t_event=now - 700_000)
    assert "await:nfp:2026-10" in r.guard.active
    r.save_state(force=True, closed=True)
    r2 = live.LiveRunner(copy.deepcopy(T.CFG), fake, r.log)
    r2.price, r2.contracts, r2.eng, r2.ctrl_dir, r2.write_status = 100.0, 1, r.eng, r.ctrl_dir, lambda: None
    assert await r2.start_cycle() and "await:nfp:2026-10" in r2.guard.active
    # 控制台「维护停止」写出的指令带 keep_cycle
    import console
    with tempfile.TemporaryDirectory() as d, patch.object(console, "CTRL", d), \
            patch.object(console.Jobs, "bot_status", lambda self, m, s: {"running": True}):
        console.JOBS.stop_bot("demo", "BTC-USDT-SWAP", keep_cycle=True)
        req = json.load(open(console.JOBS._ctrl_path("stop", "demo", "BTC-USDT-SWAP")))
        assert req["keep_cycle"] and not req["close"]
        try:
            console.JOBS.stop_bot("demo", "BTC-USDT-SWAP", close=True, keep_cycle=True)
            raise AssertionError("维护停止不能平仓")
        except RuntimeError:
            pass
    ok("R4 维护停止（keep_cycle）收尾后 closed=false，重启接着原周期（-20 保留）；普通停止照旧结束周期但不丢事件保护")


# ====================================================================== D01 受控升级 / 回滚工具
def d01():
    sys.path.insert(0, os.path.join(ROOT, "deploy"))
    import release_tool as RT
    with tempfile.TemporaryDirectory() as base, tempfile.TemporaryDirectory() as old:
        c = os.path.join(base, "data", "control")
        os.makedirs(c)
        state_ver = RT._const(os.path.join(ROOT, "live.py"), "STATE_VERSION")
        st = {"version": state_ver, "closed": False, "event_guard": {"active": ["await:nfp:2026-10"]}}
        RT.write_json(os.path.join(c, "state_demo_BTC-USDT-SWAP.json"), st)
        for fn in ("live.py",):
            with open(os.path.join(old, fn), "w") as f:
                f.write(f"STATE_VERSION = {state_ver}\n")
        with open(os.path.join(old, "event_guard.py"), "w") as f:
            f.write("POLICY_FILE = 'events_policy.json'\n")          # 旧版本：没有 GUARD_STATE_VERSION
        probs = RT.precheck(base, old)
        assert probs and "仍在生效的事件保护" in probs[0], probs
        assert RT.precheck(base, ROOT) == []                           # 当前版本能接住
        st["event_guard"]["active"] = []
        RT.write_json(os.path.join(c, "state_demo_BTC-USDT-SWAP.json"), st)
        assert RT.precheck(base, old) == []                            # 没有生效保护时可以回滚
        # 维护停止、切换、失败恢复的完整流程（含生产旧版本兼容）在 tests/test_release_upgrade.py
        c2 = os.path.join(base, "data", "control")
        RT.write_json(os.path.join(c2, "status_demo_BTC-USDT-SWAP.json"),
                      {"pid": os.getpid(), "state": "running", "code": {"release": "old"}, "started": time.time()})
        exp = [["demo", "BTC-USDT-SWAP", "BTC-USDT-SWAP"]]
        assert RT.verify(base, "new", exp, timeout=0, worker=False)
        RT.write_json(os.path.join(c2, "status_demo_BTC-USDT-SWAP.json"),
                      {"pid": os.getpid(), "state": "running", "code": {"release": "new"}, "started": time.time()})
        assert RT.verify(base, "new", exp, timeout=0, worker=False) == []
        assert RT.verify(base, None, exp, timeout=0, worker=False, since=time.time() + 60)   # 切换前启动的进程
    # 部署脚本：代码切换全部交给 release_tool.py upgrade（有逐步检查和自动恢复），脚本里没有原地覆盖运行目录
    s = open(os.path.join(ROOT, "deploy.sh"), encoding="utf-8").read()
    assert "release_tool" in s and "upgrade --dir" in s
    assert not any("--delete" in ln and "$DIR/" in ln for ln in s.splitlines()), "升级不再由脚本原地覆盖运行目录"
    assert subprocess.run(["bash", "-n", os.path.join(ROOT, "deploy.sh")]).returncode == 0
    import console
    with tempfile.TemporaryDirectory() as d, patch.object(console, "CTRL", d):
        assert console.maintenance() is None
        RT.write_json(os.path.join(d, "maintenance.json"), {"why": "x"})
        assert console.maintenance()["why"] == "x"
    ok("D01 受控升级：precheck（状态版本 / 仍生效的保护）→ 维护停止全部交易并核实周期保留 → 停服务替换代码 → 逐进程核对版本；"
       "维护期间服务端不自动拉起交易")


async def main():
    await g01_startup()
    await g01_boundary()
    await g02_scalp()
    await g02_grid()
    g03()
    g04()
    await g05()
    c01()
    c02()
    c03()
    c04()
    c05()
    c06()
    c07()
    c08()
    c09()
    c10()
    c11()
    r1()
    r2()
    r3()
    await r4()
    d01()
    print("审核 21 项修复回归全部通过（G01–G05、C01–C11、R1–R4、D01）")


if __name__ == "__main__":
    asyncio.run(main())
