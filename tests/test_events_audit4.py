"""第四次独立复核（round3_2138）10 项中非部署的 7 项修复回归：RG3-01 / RG3-02、C3-01–C3-04、RR3-01
（D3-01–D3-03 在 tests/test_release_upgrade.py：真实子进程 + 生产旧版本代码）。
每项断言修复后的正确行为，并覆盖买卖双侧、连续崩溃、结果取得可解除、观察模式不变、旧身份迁移、并发 + 坏缓存、
正常与迟到 post-only 等组合。离线：不联网。"""
import asyncio
import gzip
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import test_orders as T  # noqa: E402
import test_events_audit2 as A2  # noqa: E402
import exchange  # noqa: E402
import events_rules as R  # noqa: E402
import events_store as ES  # noqa: E402
import events_worker as W  # noqa: E402
import scalp_replay as SR  # noqa: E402
from test_events_audit import Preparing  # noqa: E402
from test_events_audit3 import long_cfg  # noqa: E402

live = T.live
files, fx, ok, worker = A2.files, A2.fx, A2.ok, A2.worker
DAY = 86400_000


# ====================================================================== RG3-01 恢复过程反复崩溃不丢停机水位
async def _crash_during_recover(mode="protect", results=None, crashes=1):
    """保存未来事件 → 停机跨过窗口 → 每次 recover() 之后、prepare 判定之前再崩溃（共 crashes 次）→ 真实 prepare。"""
    cfg = long_cfg()
    now = int(time.time() * 1000)
    event = now + 600_000
    with patch.object(time, "time", return_value=now / 1000):
        old, fake = T.runner(Preparing(), cfg)
        files(old.ctrl_dir, now, event, mode=mode)
        old.guard.read_t = 0
        old.update_events()
        old.save_state(force=True)
        before = old.load_state()
    assert before["event_guard"]["active"] == []
    later = now + 3 * DAY
    files(old.ctrl_dir, later, event, cal=[], mode=mode, results=results)
    saved_marks = []
    for k in range(crashes):
        r = live.LiveRunner(cfg, fake, T.logging.getLogger("rg3-01"))
        r.ctrl_dir, r.write_status = old.ctrl_dir, lambda: None
        r.price, r.price_time, r.contracts, r.eng = 100., (later + k) / 1000, 1, old.eng
        with patch.object(time, "time", return_value=(later + k) / 1000):
            await r.recover(r.load_state())                  # 恢复中提前保存了状态，然后进程又死了
        disk = r.load_state()["event_guard"]
        saved_marks.append((disk["saved_at"], (disk.get("downtime") or [None])[0]))
    final = live.LiveRunner(cfg, fake, T.logging.getLogger("rg3-01b"))
    final.ctrl_dir, final.write_status = old.ctrl_dir, lambda: None
    os.environ["OKX_CONSOLE_CONFIRMED"] = "1"
    with patch.object(time, "time", return_value=(later + crashes) / 1000):
        await final.prepare()
    return before, saved_marks, final, fake


async def rg3_01():
    for crashes in (1, 3):
        before, marks, r, f = await _crash_during_recover(crashes=crashes)
        # 每次提前保存后，磁盘上的水位都还是最初那次保存的时刻（不是被覆盖成更晚的恢复时刻）
        assert all(m[1] == before["event_guard"]["saved_at"] for m in marks), (marks, before["event_guard"]["saved_at"])
        assert "await:nfp:2026-10" in r.guard.active and r.event_block and not f.market_calls, \
            (crashes, r.guard.active, f.market_calls)
        assert r.load_state()["event_guard"].get("downtime") is None      # 补判完成后马上落盘、不再重复补判
    # 结果有效：补判不误挡；观察模式：不改变订单（照常建仓）
    _, _, r, f = await _crash_during_recover(results={"nfp:2026-10": {"valid": True}})
    assert not r.guard.active and r.event_block is None and f.market_calls
    _, _, r, f = await _crash_during_recover(mode="observation")
    assert not r.guard.active and r.event_block is None and f.market_calls
    assert "await:nfp:2026-10" in r.guard.would                         # 观察模式只记「本来会保护」
    ok("RG3-01 恢复过程中提前保存状态后再次崩溃（1 次 / 连续 3 次）：未补判的停机水位随状态保存、不被新保存时刻覆盖，"
       "最终真实 prepare 仍是「等待数据或核对」、0 笔建仓；结果有效时不误挡，观察模式订单照常")


# ====================================================================== RG3-02 意图落盘跨过保护边界
class _Transport:
    def __init__(self, fake):
        self.fake = fake

    def price_to_precision(self, symbol, price):
        return str(price)

    async def create_order(self, symbol, order_type, side, amount, price, params):
        self.fake.transport_calls.append({"type": order_type, "side": side, "amount": amount, "params": dict(params),
                                          "at_ms": int(time.time() * 1000)})
        if order_type == "limit":
            oid = await T.Fake.place_limit(self.fake, side, amount, price, params.get("clOrdId"))
        else:
            oid = await T.Fake.place_market(self.fake, side, amount, params.get("reduceOnly", False),
                                            params.get("clOrdId"))
        return {"id": oid}


class Production(T.Fake):
    """真实的 AsyncOKX 下单包装（客户端订单号分支），只把最末端 ccxt create_order 换成离线记录。"""
    place_limit = exchange.AsyncOKX.place_limit
    place_market = exchange.AsyncOKX.place_market

    def __init__(self):
        super().__init__()
        self.symbol, self.margin_mode, self.post_only = "BTC/USDT:USDT", "cross", True
        self.transport_calls = []
        self.ex = _Transport(self)


async def _crossing(kind, side, pos=0.0, delay_ms=200):
    clock = [int(time.time() * 1000) / 1000]
    now = int(clock[0] * 1000)
    event = now + 120_100                               # 窗口在判定后 100 ms 开始
    with patch.object(time, "time", side_effect=lambda: clock[0]):
        r, f = T.runner(Production())
        if pos:
            f.pos = pos
            r.begin_cycle(pos, "测试持仓")
            r.pos = pos
        files(r.ctrl_dir, now, event)
        r.guard.read_t = 0
        r.update_events()
        assert r.event_block is None and r._cid_ok and r._mkt_cid_ok
        real = r.save_state

        def slow(*a, **k):
            res = real(*a, **k)
            if r.pending or r.intents:
                clock[0] = (now + delay_ms) / 1000           # 这次 fsync 用了 delay_ms
            return res
        r.save_state = slow
        out = None
        try:
            if kind == "limit":
                out = await r._submit_limit(0, side, r.eng.plan.version, 92 if side == "buy" else 108, 0.5)
            else:
                out = await r._market(side, 0.5, False)
        except live.EventBlocked:
            out = "blocked"
        r.save_state = real
        disk = r.load_state()
    return r, f, out, disk


async def rg3_02():
    for kind in ("limit", "market"):
        r, f, out, disk = await _crossing(kind, "buy")
        assert not f.transport_calls and r.event_block, (kind, f.transport_calls)
        assert not r.pending and not r.intents and not disk["pending"] and not disk["intents"]   # 意图撤销，不变成「结果不明」
        assert r.within_position_limit("buy", 0.5)                                            # 也不占额度
    # 卖方向在有多仓时是减仓：保护边界后仍提交，并带 reduceOnly
    r, f, out, disk = await _crossing("limit", "sell", pos=1.0)
    assert out and len(f.transport_calls) == 1 and f.transport_calls[0]["params"].get("reduceOnly") is True, f.transport_calls
    # 空仓时卖出是开空（增加敞口）：同样被挡
    r, f, out, disk = await _crossing("limit", "sell")
    assert not f.transport_calls and not disk["pending"]
    # 没有跨过边界（fsync 很快）：正常提交
    r, f, out, disk = await _crossing("limit", "buy", delay_ms=1)
    assert out and len(f.transport_calls) == 1 and r.event_block is None
    ok("RG3-02 意图落盘（fsync）期间跨过保护边界：限价 / 市价的加仓单在真正提交前按此刻时间重判被挡，"
       "意图撤销、不占额度、不变成结果不明；多仓时的卖出减仓照常提交并带 reduceOnly；没跨边界照常提交")


# ====================================================================== C3-01 不同报告期相同公布值
def c3_01():
    cpi = fx("cpi_nr0.htm")
    later = cpi.replace("SEPTEMBER", "OCTOBER").replace("September", "October")
    a, b = R.parse_cpi(cpi, "2026-09"), R.parse_cpi(later, "2026-10")
    assert a["valid"] and b["valid"] and a["fields"] == b["fields"]
    body = [cpi.encode()]
    with worker(lambda *x: (200, body[0], None, None)) as (w, clk, ff):
        one = R.cal_entry("cpi", "2026-09", w.now_ms(), "bls_schedule")
        w.store.save_calendar([one], w.now_ms(), "bls_cpi")
        w.watch_releases()
        clk.t += 31 * 86400
        body[0] = later.encode()
        two = R.cal_entry("cpi", "2026-10", w.now_ms(), "bls_schedule")
        w.store.save_calendar([one, two], w.now_ms(), "bls_cpi")
        w.watch_releases()
        res = w.store.results()
        assert res[one["cal_id"]]["valid"] and res[two["cal_id"]]["valid"]
        assert res[one["cal_id"]]["event_id"] != res[two["cal_id"]]["event_id"]
        assert res[two["cal_id"]]["event_id"] == "release_cpi:" + two["cal_id"]
    # 旧版本按内容哈希生成的身份：已有事件沿用旧身份，新修订接在旧身份后面；新事件哪怕内容哈希相同也不撞主键
    with tempfile.TemporaryDirectory() as td:
        st = ES.Store(os.path.join(td, "e.sqlite"))
        legacy = {"source": "release_cpi", "source_event_id": "cpi:2026-09", "content_hash": "h1", "kind": "release",
                  "title": "x", "first_received_at": 1, "available_at": 1, "valid": 1, "fields": {},
                  "event_id": "release_cpi:h1h1h1h1h1h1"}
        st.upsert_event(legacy)
        eid, rev, how = st.upsert_event(dict(legacy, content_hash="h2", event_id=None))
        assert (eid, rev, how) == ("release_cpi:h1h1h1h1h1h1", 2, "revision")
        # 另一个事件请求的身份恰好和旧身份同名：加序号，不撞主键
        eid2, rev2, _ = st.upsert_event(dict(legacy, source_event_id="cpi:2026-10", content_hash="h1"))
        assert eid2 != eid and rev2 == 1
        st.close()
    ok("C3-01 不同报告期公布值完全相同（CPI 两期）：两期都保存为有效结果，身份 = 来源 + 日历事件；"
       "旧版本按内容哈希的身份照旧沿用并接修订，新事件即使同名也不撞主键")


def c3_01_fomc():
    from datetime import datetime, timedelta
    st_html = fx("fomc_statement.htm")
    base = R.parse_fomc_statement(st_html)
    d0 = datetime.strptime(base["ref_period"], "%Y-%m-%d")
    d1 = d0 + timedelta(days=42)
    lab = lambda d: d.strftime("%B ") + str(d.day) + d.strftime(", %Y")
    nxt = st_html.replace(lab(d0), lab(d1))
    body = [st_html.encode()]
    with worker(lambda *x: (200, body[0], None, None)) as (w, clk, ff):
        one = R.cal_entry("fomc_decision", base["ref_period"], w.now_ms(), "fomc_calendar")
        w.store.save_calendar([one], w.now_ms(), "fomc_calendar")
        w.watch_releases()
        clk.t += 42 * 86400
        body[0] = nxt.encode()
        two = R.cal_entry("fomc_decision", d1.strftime("%Y-%m-%d"), w.now_ms(), "fomc_calendar")
        w.store.save_calendar([one, two], w.now_ms(), "fomc_calendar")
        w.watch_releases()
        assert {one["cal_id"], two["cal_id"]} <= set(w.store.results())
    ok("C3-01 连续两次 FOMC 维持利率（决定 / 利率区间 / 票数都相同）：两次会议都保存")


# ====================================================================== C3-02 / C3-03 / C3-04 BEA 共享 RSS 与原文缓存
BEA_PCE = "https://www.bea.gov/news/2026/personal-income-and-outlays-september-2026"
BEA_GDP = "https://www.bea.gov/news/2026/gdp-advance-estimate-3rd-quarter-2026"


def _bea_routes(cache_s=3600):
    rss = fx("bea_rss.xml", "rb")
    routes = {R.BEA_RSS: rss, BEA_PCE: fx("bea_pce.htm", "rb"), BEA_GDP: fx("bea_gdp.htm", "rb")}

    def get(url, etag, lm):
        if url == R.BEA_RSS:
            if etag:
                return 304, b"", etag, None, {"cache_s": cache_s}
            return 200, rss, '"rss-v1"', None, {"cache_s": cache_s}
        return 200, routes[url], None, None, {}
    return rss, get


def c3_02():
    rss, get = _bea_routes()
    with worker(get) as (w, clk, ff):
        es = [R.cal_entry("pce", "2026-09", w.now_ms(), "bea_schedule"),
              R.cal_entry("gdp", "2026-Q3-advance", w.now_ms(), "bea_schedule")]
        w.store.save_calendar(es, w.now_ms(), "bea_schedule")
        for _ in range(3):
            w.watch_releases()
            clk.t += 61
        assert sum(c[0] == R.BEA_RSS for c in ff.calls) == 1, ff.calls      # 有效期内一份 RSS 供两份报告
        assert {e["cal_id"] for e in es} <= set(w.store.results())
        assert w._bea_rss_fresh() is not None
        clk.t += 3600                                                     # 过期后不再直接用副本：重新验证
        assert w._bea_rss_fresh() is None
    rss, get = _bea_routes(cache_s=None)                                  # 来源没有缓存要求：每次都条件请求（C2-02 行为不变）
    with worker(get) as (w, clk, ff):
        e = R.cal_entry("pce", "2026-09", w.now_ms(), "bea_schedule")
        w.store.save_calendar([e], w.now_ms(), "bea_schedule")
        w.watch_releases()
        clk.t += 61
        w.watch_releases()
        assert sum(c[0] == R.BEA_RSS for c in ff.calls) == 2
    ok("C3-02 共享 BEA RSS：来源 max-age 内只请求一次、GDP / PCE 都用同一份已核验副本找到发布页；"
       "没有缓存要求时照常条件请求（发布页更正复查不受影响）")


def _raw_path(w, ref):
    return Path(w.store.raw_dir) / ref[:2] / (ref + ".gz")


def c3_03():
    rss, get = _bea_routes()
    for damage in ("truncate", "garbage", "missing"):
        with worker(get) as (w, clk, ff):
            w._bea_rss(R.BEA_RSS)
            ref = w.store.meta("bea_rss_raw")
            p = _raw_path(w, ref)
            if damage == "truncate":
                p.write_bytes(p.read_bytes()[:15])
            elif damage == "garbage":
                p.write_bytes(b"broken gzip")
            else:
                p.unlink()
            assert w.store.read_raw(ref) is None                     # 截断 / 坏 gzip / 不见：都当作没有可用原文，不抛异常
            got = w._bea_rss(R.BEA_RSS)
            assert got == rss and ff.calls[-1][1] is None, (damage, ff.calls[-1])   # 立即不带条件完整重取
            assert w.store.read_raw(ref) == rss                      # 坏文件被安全替换，持久缓存修好了
            n = len(ff.calls)
            assert w._bea_rss(R.BEA_RSS) == rss and ff.calls[-1][1] == '"rss-v1"' and len(ff.calls) - n == 1
    # 有效期内的调度路径：副本坏了也不会一直用坏的
    with worker(get) as (w, clk, ff):
        w._bea_rss(R.BEA_RSS)
        _raw_path(w, w.store.meta("bea_rss_raw")).write_bytes(b"broken")
        assert w._bea_rss_fresh() is None
    ok("C3-03 BEA 缓存副本截断 / 坏 gzip / 不见：都按失效处理、立即完整重取，并原子替换坏文件；之后 304 用修好的副本")


def c3_04():
    data = fx("bea_rss.xml", "rb")
    h = R.content_hash(data)
    with tempfile.TemporaryDirectory() as td:
        st = ES.Store(os.path.join(td, "a.sqlite"), raw_dir=os.path.join(td, "raw"))
        st2 = ES.Store(os.path.join(td, "b.sqlite"), raw_dir=os.path.join(td, "raw"))   # 两个连接、同一原文目录
        real = os.replace
        bar = threading.Barrier(2)
        tmps, errors = [], []

        def held(src, dst):
            if src.endswith(h + ".gz.tmp"):
                tmps.append(src)
                bar.wait(timeout=5)                           # 两个写入者都写完临时文件后才改名
            return real(src, dst)

        def writer(s):
            try:
                s.save_raw(data, h)
            except Exception as e:
                errors.append(repr(e))
        # 先放一个坏文件：两个写入者同时修复
        p = Path(td) / "raw" / h[:2] / (h + ".gz")
        p.parent.mkdir(parents=True)
        p.write_bytes(b"corrupt")
        with patch.object(os, "replace", side_effect=held):
            ts = [threading.Thread(target=writer, args=(s,)) for s in (st, st2)]
            for t in ts:
                t.start()
            for t in ts:
                t.join(10)
        assert not errors and len(set(tmps)) == 2, (errors, tmps)    # 各用自己的临时文件，真的并发改名
        assert st.read_raw(h) == data and not [x for x in os.listdir(p.parent) if x.endswith(".tmp")]
        st.close()
        st2.close()
    ok("C3-04 主线程和新闻线程同时保存同一份原文（含修复坏文件）：各用唯一临时文件、都成功，最终文件完整，不留临时文件")


# ====================================================================== RR3-01 撤单追补生效同样做 post-only 检查
def rr3_01():
    scfg = {"scalp": {"target_step_pct": .1, "levels": 1, "usdt_per_level": 20, "max_inventory_usdt": 40}}
    spec = {"tick": .1, "lot": .01, "min_qty": .01, "cs": .01}
    fees = {"maker": .0002, "taker": .0005}
    base = "B,1000,1000,77600,5,77600.1,5\n"
    with tempfile.TemporaryDirectory() as td:
        def run(name, raw, protect=None):
            p = os.path.join(td, name)
            open(p, "w").write(raw)
            return SR.replay(SR.load_ticks([p]), scfg, spec, fees, latency_ms=100, protect=protect)
        # 买方：生效前卖一跌破买价 → 会吃单 → post-only 拒绝；撤单追补和普通生效结果一致
        down = base + "B,1050,1050,77400,5,77400.1,5\n"
        for name, raw, prot in (("n", down + "T,1120,1120,77500,1,sell\n", None),
                                ("g", down + "T,1120,1120,77500,1,sell\n", [(1050, 5000)]),
                                ("c", down + "T,1120,1200,77500,1,sell\n", [(1050, 5000)])):
            res = run(name, raw, prot)
            assert res["fills"] == 0 and res["end_inv"] == 0 and res["counts"]["postonly_reject"] >= 1, (name, res["log"])
        # 卖方镜像：生效前买一涨过卖价
        up = base + "B,1050,1050,77800,5,77800.1,5\n"
        res = run("s", up + "T,1120,1200,77900,1,buy\n", [(1050, 5000)])
        assert res["fills"] == 0 and res["end_inv"] == 0 and res["counts"]["postonly_reject"] >= 1, res["log"]
        # 不会吃单的挂单在撤单前生效：撤单前发生、之后才收到的成交照样算（不能靠丢弃迟到成交来「修」）
        res = run("k", base + "T,1120,1200,77500,1,sell\n", [(1050, 5000)])
        assert res["fills"] == 1 and res["counts"]["postonly_reject"] == 0, res["log"]
        # 撤单后才发生的成交碰不到
        res = run("a", base + "T,1160,1200,77500,1,sell\n", [(1050, 5000)])
        assert res["fills"] == 0
        assert res["method_version"] == 2
    ok("RR3-01 超短回放：撤单追补生效和普通生效共用同一 post-only 规则（买卖两侧，会吃单的都拒绝、0 成交）；"
       "不吃单的挂单撤单前迟到成交照样计入，撤单后的成交碰不到；回放方法版本 +1")


async def main():
    await rg3_01()
    await rg3_02()
    c3_01()
    c3_01_fomc()
    c3_02()
    c3_03()
    c3_04()
    rr3_01()
    print("第四次复核 7 项（不含 D3-01–D3-03，见 test_release_upgrade.py）修复回归全部通过")


if __name__ == "__main__":
    asyncio.run(main())
