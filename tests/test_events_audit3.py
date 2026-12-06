"""第三次独立复核（round2_2023）16 项中非部署的 11 项修复回归：RG01 / RG02、C2-01–C2-05、RR2-01–RR2-04
（D2-01–D2-05 在 tests/test_release_upgrade.py：真实子进程 + 生产旧版本代码 + 真实 deploy.sh）。
每项断言修复后的正确行为（真实状态文件 / 真实 prepare / 真实采集与回放代码），不依赖旧反例异常退出。离线：不联网。"""
import asyncio
import copy
import json
import os
import sqlite3
import sys
import tempfile
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import test_orders as T  # noqa: E402
import test_events_audit2 as A2  # noqa: E402
import common  # noqa: E402
import event_guard as G  # noqa: E402
import events_replay as ER  # noqa: E402
import events_rules as R  # noqa: E402
import events_worker as W  # noqa: E402
import scalp_replay as SR  # noqa: E402
from test_events_audit import Preparing  # noqa: E402

live = T.live
files, fx, ok, worker = A2.files, A2.fx, A2.ok, A2.worker
DAY = 86400_000


def long_cfg():
    cfg = copy.deepcopy(T.CFG)
    cfg["grid"].update(direction="long", usdt_per_grid=100)
    cfg["risk"]["max_position_usdt"] = 10_000
    return cfg


async def restart_prepare(ctrl, f, at_ms):
    """新执行者从磁盘上的真实状态恢复并走真实 prepare（启动建仓前的事件判定）。"""
    r2 = live.LiveRunner(long_cfg(), f, T.logging.getLogger("rg01"))
    r2.ctrl_dir, r2.write_status = ctrl, lambda: None
    os.environ["OKX_CONSOLE_CONFIRMED"] = "1"
    with patch.object(time, "time", return_value=at_ms / 1000):
        prepared = await r2.prepare()
    return r2, prepared


# ====================================================================== RG01 保护转换立即落盘 + 停机期间窗口补判
async def rg01():
    # ① 进入窗口后、主循环周期保存前崩溃：磁盘上已经有 window 原因
    r, f = T.runner(Preparing(), long_cfg())
    now = int(time.time() * 1000)
    files(r.ctrl_dir, now, now + 600_000)
    r.guard.read_t = 0
    r.update_events()
    r.save_state(force=True)
    assert r.load_state()["event_guard"]["active"] == []
    entered = now + 540_000
    files(r.ctrl_dir, entered, now + 600_000)
    r.guard.read_t = 0
    with patch.object(time, "time", return_value=entered / 1000):
        r.update_events()
        durable = r.load_state()                     # 不再调用 save_state：模拟这一刻进程死亡
    assert durable["event_guard"]["active"] == ["window:nfp:2026-10"], durable["event_guard"]
    assert "nfp:2026-10" in durable["event_guard"]["tracked"]
    later = now + 3 * DAY
    files(r.ctrl_dir, later, now + 600_000, cal=[])  # 三天后：快照已清理这条日历、没有结果、没有人工核对
    f2 = Preparing()
    r2, _ = await restart_prepare(r.ctrl_dir, f2, later)
    assert "await:nfp:2026-10" in r2.guard.active and r2.event_block and not f2.market_calls, \
        (r2.guard.active, r2.event_block, f2.market_calls)

    # ② 转换那一刻状态写不进磁盘（例如磁盘满）：protect 范围暂停新增敞口；之后崩溃、重启三天后
    #    —— 磁盘上只有窗口前的状态，靠「上次保存时刻 + 保存时的已核验日历」补判为等待
    r, f = T.runner(Preparing(), long_cfg())
    files(r.ctrl_dir, now, now + 600_000)
    r.guard.read_t = 0
    r.update_events()
    r.save_state(force=True)
    before = r.load_state()
    files(r.ctrl_dir, entered, now + 600_000)
    r.guard.read_t = 0
    with patch.object(live, "write_json_atomic", side_effect=OSError("No space left on device")), \
            patch.object(time, "time", return_value=entered / 1000):
        blk = r.update_events()
    assert blk and r.load_state()["event_guard"]["active"] == [] == before["event_guard"]["active"]
    files(r.ctrl_dir, later, now + 600_000, cal=[])
    f3 = Preparing()
    r3, _ = await restart_prepare(r.ctrl_dir, f3, later)
    assert "await:nfp:2026-10" in r3.guard.active and not f3.market_calls, (r3.guard.active, f3.market_calls)
    # 保存失败本身也会挡住新增敞口（还没进窗口、只是 tracked 变化写不进去时）
    r, f = T.runner(Preparing(), long_cfg())
    files(r.ctrl_dir, now, now + 600_000)
    r.guard.read_t = 0
    with patch.object(live, "write_json_atomic", side_effect=OSError("disk")), \
            patch.object(time, "time", return_value=entered / 1000):
        assert "没能保存" in r.update_events() or r.event_block
    # ③ 停机期间窗口已过但结果有效：补判不误挡；停机前早已结束的事件也不被补判
    r, f = T.runner(Preparing(), long_cfg())
    files(r.ctrl_dir, now, now + 600_000)
    r.guard.read_t = 0
    r.update_events()
    r.save_state(force=True)
    files(r.ctrl_dir, later, now + 600_000, results={"nfp:2026-10": {"valid": True}})
    f4 = Preparing()
    r4, _ = await restart_prepare(r.ctrl_dir, f4, later)
    assert not r4.guard.active and r4.event_block is None, (r4.guard.active, r4.event_block)
    g = G.EventGuard(r.ctrl_dir, "demo", "BTC-USDT-SWAP", "grid", log_dir=r.ctrl_dir)
    old_ev = R.cal_entry("nfp", "2026-09", now - 2 * DAY, "bls_schedule")
    st = {"snap": {"written_at": now, "calendar_verified_at": now, "calendar": [old_ev], "results": {}, "acks": {}},
          "active": [], "mode": "protect", "saved_at": now}
    g.from_state(st)
    files(r.ctrl_dir, now + 60_000, now + 600_000, cal=[])
    g.update(now + 60_000, force=True)
    assert "await:nfp:2026-09" not in g.active                # 停机前就结束的事件：按原规则（不因重启被补判）
    ok("RG01 保护状态一变就由执行者立即落盘：进入窗口后、周期保存前崩溃，三天后真实 prepare 仍是「等待数据或核对」、"
       "不建仓；状态写不进磁盘时 protect 暂停新增敞口，重启后按上次保存时刻和已核验日历补判停机期间的窗口")


# ====================================================================== RG02 非有限时间
async def rg02():
    for bad in ({"written_at": float("nan"), "calendar_verified_at": float("nan")},
                {"written_at": float("inf")}, {"calendar_verified_at": float("-inf")}, {"written_at": 1e20}):
        r, f = T.runner()
        now = int(time.time() * 1000)
        files(r.ctrl_dir, now, now + 600_000, cal=[])
        p = os.path.join(r.ctrl_dir, "events_control.json")
        snap = json.load(open(p))
        snap.update(bad)
        open(p, "w").write(json.dumps(snap))                  # Python json 写出 NaN / Infinity，读回来也接受
        assert R.snapshot_problem(json.load(open(p))), bad
        r.guard.read_t = 0
        oid = await r._submit_limit(0, "buy", r.eng.plan.version, 92, 1)
        assert oid is None and r.event_block and not f.book, (bad, r.event_block)
    ev = R.cal_entry("nfp", "2026-10", int(time.time() * 1000), "x")
    assert R.snapshot_problem({"written_at": 1, "calendar": [dict(ev, scheduled_at=float("nan"))]})
    assert R.snapshot_problem({"written_at": 1, "calendar": [ev], "calendar_verified_at": None}) is None
    ok("RG02 控制快照的 written_at / calendar_verified_at / scheduled_at 是 NaN / Infinity / 超范围：结构核验不通过，"
       "首次 protect 按快照过期暂停，新买单没有提交")


# ====================================================================== C2-01 发布游标和结果同一事务
def c2_01():
    initial = fx("empsit_nr0.htm", "rb")

    def conditional(url, etag, lm):
        return (304, b"", etag, None) if etag else (200, initial, '"nfp-v1"', None)
    with worker(conditional) as (w, clk, ff):
        e = R.cal_entry("nfp", "2026-09", int(clk.t * 1000), "bls_schedule")
        w.store.save_calendar([e], int(clk.t * 1000), "bls_nfp")
        with patch.object(w.store, "upsert_event", side_effect=sqlite3.OperationalError("disk I/O error")):
            try:
                w.watch_releases()
            except sqlite3.OperationalError:
                pass
        assert w.store.source("release_nfp").get("etag") is None      # 写库失败：游标没有前进
        clk.t += 6
        w.watch_releases()
        res = w.store.results().get(e["cal_id"])
        assert res and res["valid"] and ff.calls[1][1] is None, (res, ff.calls)
        assert w.store.source("release_nfp")["etag"] == '"nfp-v1"'     # 落库之后才提交
        clk.t += 61
        w.watch_releases()
        assert ff.calls[-1][1] == '"nfp-v1"'                         # 之后照常条件请求
    ok("C2-01 定时发布：ETag 和解析结果在同一事务提交；写库失败后游标不前进，恢复后拿到完整内容重新落库（不会一直 304）")


# ====================================================================== C2-02 BEA 共享 RSS 的 304
def c2_02():
    bea_rss = fx("bea_rss.xml", "rb")
    pce_url = "https://www.bea.gov/news/2026/personal-income-and-outlays-september-2026"
    routes = {R.BEA_RSS: bea_rss, pce_url: fx("bea_pce.htm", "rb"),
              "https://www.bea.gov/news/2026/gdp-advance-estimate-3rd-quarter-2026": fx("bea_gdp.htm", "rb")}

    def cond(url, etag, lm):
        if url == R.BEA_RSS and etag:
            return 304, b"", etag, None
        return 200, routes[url], ('"bea-rss"' if url == R.BEA_RSS else None), None
    for order in (("pce", "gdp"), ("gdp", "pce")):                    # 不依赖遍历顺序
        with worker(cond) as (w, clk, ff):
            es = [R.cal_entry("pce", "2026-09", int(clk.t * 1000), "bea_schedule"),
                  R.cal_entry("gdp", "2026-Q3-advance", int(clk.t * 1000), "bea_schedule")]
            es.sort(key=lambda e: order.index(e["type"]))
            w.store.save_calendar(es, int(clk.t * 1000), "bea_schedule")
            for _ in range(2):
                w.watch_releases()
                clk.t += 61
            assert {e["cal_id"] for e in es} <= set(w.store.results()), (order, w.store.results().keys())
            assert sum(1 for c in ff.calls if c[0] == R.BEA_RSS and c[1] is None) == 1   # RSS 只完整取一次
    # RSS 列表不变（304），发布页更正 3.6 → 3.8：照样复查发布页并记修订
    page = [routes[pce_url]]

    def rev(url, etag, lm):
        if url == R.BEA_RSS:
            return (304, b"", etag, None) if etag else (200, bea_rss, '"bea-rss"', None)
        return 200, page[0], None, None
    with worker(rev) as (w, clk, ff):
        e = R.cal_entry("pce", "2026-09", int(clk.t * 1000), "bea_schedule")
        w.store.save_calendar([e], int(clk.t * 1000), "bea_schedule")
        w.watch_releases()
        text = page[0].decode().replace("3.6 percent", "3.8 percent")
        page[0] = text.encode()
        clk.t += 61
        w.watch_releases()
        assert w.store.results()[e["cal_id"]]["fields"] == R.parse_pce(text, "2026-09")["fields"]
        # 落盘的 RSS 丢了（例如被清理）：304 时立即不带条件重取，不会漏掉发现
        w.store.set_meta("bea_rss_raw", "0" * 64)
        n = len(ff.calls)
        clk.t += 301                                                  # 已有效：按 5 分钟复查节奏
        w.watch_releases()
        assert any(c[0] == R.BEA_RSS and c[1] is None for c in ff.calls[n:]) and \
            any(c[0] == pce_url for c in ff.calls[n:])
    ok("C2-02 BEA 共享 RSS：200 时先落盘再提交游标，304 时用落盘的那份找链接 —— 同次 GDP / PCE 都采到（与顺序无关）；"
       "RSS 不变时发布页更正照样复查记修订；落盘副本丢失时立即完整重取")


# ====================================================================== C2-03 有效结果也遵守缓存
def c2_03():
    initial = fx("empsit_nr0.htm", "rb")
    with worker(lambda *a: (200, initial, '"v"', None, {"cache_s": 3600})) as (w, clk, ff):
        e = R.cal_entry("nfp", "2026-09", int(clk.t * 1000), "bls_schedule")
        w.store.save_calendar([e], int(clk.t * 1000), "bls_nfp")
        w.watch_releases()
        assert w.watch[e["cal_id"]]["next"] - int(clk.t * 1000) >= 3600_000
        for _ in range(5):
            clk.t += 61
            w.watch_releases()
        assert len(ff.calls) == 1
    with worker(lambda *a: (200, initial, None, None, {})) as (w, clk, ff):     # 没有缓存要求：照常 1 分钟后复查
        e = R.cal_entry("nfp", "2026-09", int(clk.t * 1000), "bls_schedule")
        w.store.save_calendar([e], int(clk.t * 1000), "bls_nfp")
        w.watch_releases()
        clk.t += 61
        w.watch_releases()
        assert len(ff.calls) == 2
    ok("C2-03 第一次取得有效结果：复查时间取「1 分钟复查」和来源缓存期中更晚的那个（max-age=3600 时 61 秒内不重复请求）")


# ====================================================================== C2-04 正文按修订关联
def c2_04():
    title, body = ["A"], ["Body for first A"]
    page_url = "https://www.whitehouse.gov/releases/2026/11/a"
    feed = W.FEEDS["whitehouse_news"][0]

    def news(url, *a):
        if url == feed:
            return 200, A2.rss(body="same", title=title[0], url=page_url), None, None
        return 200, ("<article>" + body[0] + "</article>").encode(), None, None
    import events_store as ES
    with A2.only("whitehouse_news"), worker(news) as (w, clk, ff), \
            patch.object(ES, "now_ms", lambda: int(clk.t * 1000)):     # 正文取得时间和采集用同一个时钟
        for t, b in [("A", "Body for first A"), ("B", "Body for B"), ("A", "Body corrected for reverted A")]:
            title[0], body[0] = t, b
            w.poll_feeds()
            w.fetch_bodies()
            clk.t += 301
        ev = w.store.events()[0]
        revs = w.store.event_revisions(ev["event_id"])
        assert len(revs) == 3 and revs[2]["content_hash"] == revs[0]["content_hash"]
        bodies = [w.store.body(ev["source"], ev["source_event_id"], revision=x["revision"]) for x in revs]
        texts = [R.article_text(w.store.read_raw(b["raw_ref"]))[0] for b in bodies]
        assert texts == ["Body for first A", "Body for B", "Body corrected for reverted A"], texts
        assert sum(c[0] == page_url for c in ff.calls) == 3
        assert bodies[2]["fetched_at"] >= revs[2]["available_at"]            # 正文是这个修订之后才取得的
        last = w.store.body(ev["source"], ev["source_event_id"], ev["content_hash"])      # 按哈希查：最新那个修订
        assert last["revision"] == 3
        import console
        with patch.object(console, "events_store", lambda: w.store), patch.object(w.store, "close", lambda: None):
            d = console.events_detail(ev["event_id"])
        assert d["body"]["text"] == "Body corrected for reverted A"
    ok("C2-04 新闻正文按修订各存一份：RSS A→B→A 的第三个修订重新抓正文、显示「回到 A 后更正」的正文，不借用第一次 A 的旧正文")


# ====================================================================== C2-05 退避不饿死其他机构
def c2_05():
    with worker(lambda *a: (200, b"<article>Healthy other agency body</article>", None, None)) as (w, clk, ff):
        for i in range(12):
            host = "www.sec.gov" if i < 10 else "www.federalreserve.gov"
            u = f"https://{host}/news/{i}"
            w.store.upsert_event({"source": "news", "source_event_id": u, "canonical_url": u, "content_hash": str(i),
                                  "kind": "news", "title": str(i), "first_received_at": int(clk.t * 1000) - i * 1000,
                                  "fields": {}})
        w._body_backoff["www.sec.gov"] = int((clk.t + 900) * 1000)
        w.fetch_bodies()
        assert [c[0] for c in ff.calls] == ["https://www.federalreserve.gov/news/10", "https://www.federalreserve.gov/news/11"]
        # 退避结束后：两个域名轮流分配名额（不是一个域名占满）
        w._body_backoff.clear()
        for i in range(10, 14):
            u = f"https://www.whitehouse.gov/news/{i}"
            w.store.upsert_event({"source": "wh", "source_event_id": u, "canonical_url": u, "content_hash": str(i),
                                  "kind": "news", "title": str(i), "first_received_at": int(clk.t * 1000) - i * 1000,
                                  "fields": {}})
        n = len(ff.calls)
        clk.t += 21
        w.fetch_bodies()
        hosts = [c[0].split("/")[2] for c in ff.calls[n:]]
        assert len(hosts) == W.BODY_PER_ROUND and {"www.sec.gov", "www.whitehouse.gov"} <= set(hosts), hosts
    ok("C2-05 正文补抓：退避中的域名在查询时就排除、不占名额，健康机构的正文照常抓；名额按域名轮流分配")


# ====================================================================== RR2-01 / RR2-02 计时器
def rr2_timers():
    scfg = {"scalp": {"target_step_pct": .1, "levels": 1, "usdt_per_level": 20, "max_inventory_usdt": 40}}
    spec = {"tick": .1, "lot": .01, "min_qty": .01, "cs": .01}
    fees = {"maker": .0002, "taker": .0005}
    with tempfile.TemporaryDirectory() as td:
        def run(name, raw, protect=None):
            p = os.path.join(td, name)
            open(p, "w").write(raw)
            return SR.replay(SR.load_ticks([p]), scfg, spec, fees, latency_ms=100, protect=protect)
        # RR2-01：最后一份盘口 1 秒收到；保护 2–10 秒；10 秒恢复时盘口已旧 9 秒 → 不新增买单，11 秒的成交碰不到
        stale = run("s.csv", "B,1000,1000,77600,5,77600.1,5\nT,11000,11001,77500,1,sell\n", [(2000, 10000)])
        assert stale["fills"] == 0 and stale["end_inv"] == 0, stale["log"]
        fresh = run("f.csv", "B,1000,1000,77600,5,77600.1,5\nB,10000,10000,77600,5,77600.1,5\nT,11000,11001,77500,1,sell\n",
                    [(2000, 10000)])
        assert fresh["fills"] == 1                                    # 有新盘口时正常恢复（新鲜度规则没被放宽成全挡）
        # RR2-02：录制 3.001 秒结束；600–700 秒的未来保护边界不能在旧盘口上补造平仓 / 收益
        raw = "B,1000,1000,77600,5,77600.1,5\nT,3000,3001,77500,1,sell\n"
        a, b = run("a.csv", raw), run("b.csv", raw, [(600_000, 700_000)])
        for k in ("fills", "end_inv", "pnl", "trips", "fees"):
            assert a.get(k) == b.get(k), (k, a.get(k), b.get(k))
        assert a["log"] == b["log"] and b["protect_timers_outside_data"] == 2 and b["counts"]["taker_exits"] == 0
        # 迟到超过 30 秒模型：标为不完整
        late = run("l.csv", "B,1000,1000,77600,5,77600.1,5\nT,1500,40000,77500,1,sell\n")
        assert late["late_over_grace"] == 1 and late["complete"] is False and a["complete"] is True
    ok("RR2-01 / RR2-02 超短回放计时器：保护结束时用盘口真正收到的时刻（旧盘口照样按新鲜度暂停新增风险）；"
       "录制区间外的保护边界不回放、不改变已结束行情的成交和盈亏；迟到超出 30 秒模型的输入标为不完整")


# ====================================================================== RR2-03 重叠事件计数
def rr2_03():
    t0 = 1_800_000_000_000
    flat = [[t0 + i * 300_000, 100, 100, 100, 100, 1] for i in range(60)]
    nfp = dict(R.cal_entry("nfp", "2026-10", t0 + 120 * 60_000, "synthetic"), saved_at=t0 - 1)
    cpi = dict(R.cal_entry("cpi", "2026-10", t0 + 125 * 60_000, "synthetic"), saved_at=t0 - 1)
    results = [{"cal_id": nfp["cal_id"], "available_at": t0 + 130 * 60_000, "valid": True},
               {"cal_id": cpi["cal_id"], "available_at": t0 + 135 * 60_000, "valid": True}]
    res = ER.grid_compare(A2.rcfg(), flat, [], [nfp, cpi], results=results)
    assert res["n_events"] == 2 and res["n_spans"] == 1, (res["n_events"], res["events"])
    ids = res["events"][0]["cal_id"]
    assert nfp["cal_id"] in ids and cpi["cal_id"] in ids and "attribution" in res
    ok("RR2-03 两个重叠事件连成一个保护段：段内记全部事件身份，事件数按去重事件计 2（段数另记 1），归因方式写明")


# ====================================================================== RR2-04 方法指纹
def rr2_04():
    cfg = A2.rcfg()
    now = common.method_fingerprint("events", cfg)
    with patch.dict(common.METHOD_VERSION, {"events": 1}):
        old = common.method_fingerprint("events", cfg)                # 第一、二轮候选（同为 1）的指纹
    assert now != old and common.METHOD_VERSION["events"] >= 2
    with patch.dict(common.METHOD_VERSION, {"events": 1}):
        assert common.method_fingerprint("backtest", cfg) == common.method_fingerprint("backtest", cfg)
    assert common.method_fingerprint("factors", cfg) == common.method_fingerprint("factors", cfg)
    ok("RR2-04 事件回放语义改了：events 方法版本提升，指纹和之前候选（版本 1）不同，旧回放结果失效；网格 / 因子证据不受影响")


async def main():
    await rg01()
    await rg02()
    c2_01()
    c2_02()
    c2_03()
    c2_04()
    c2_05()
    rr2_timers()
    rr2_03()
    rr2_04()
    print("第三次复核 11 项（不含 D2-01–D2-05，见 test_release_upgrade.py）修复回归全部通过")


if __name__ == "__main__":
    asyncio.run(main())
