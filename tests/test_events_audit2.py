"""第二次独立复核（round1_1737）20 项处置点的修复回归：G03-R / G06 / G05-R、RC01–RC06 / C04-R、RR01–RR04、U1
（D1–D5 在 tests/test_release_upgrade.py，用生产旧版本代码做端到端升级 / 失败恢复）。
每项断言修复后的正确行为，不依赖旧反例异常退出。离线：官方样例 + 假抓取器 + 假交易所 + 临时目录，不联网。"""
import asyncio
import contextlib
import copy
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
from unittest.mock import patch
from xml.sax.saxutils import escape

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import test_orders as T  # noqa: E402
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


def fx(name, mode="r"):
    with open(os.path.join(FX, name), mode, **({} if "b" in mode else {"encoding": "utf-8", "errors": "replace"})) as f:
        return f.read()


def ok(msg):
    print(msg + " ✓", flush=True)


def files(ctrl, now, t_event, results=None, cal=None, mode="protect", acks=None, enabled=True):
    os.makedirs(ctrl, exist_ok=True)
    ev = R.cal_entry("nfp", "2026-10", t_event, "bls_schedule")
    json.dump({"enabled": enabled, "protect": [{"environment": "demo", "symbol": "*"}] if mode == "protect" else [],
               "window": [-120, 600]}, open(os.path.join(ctrl, G.POLICY_FILE), "w"))
    json.dump({"written_at": now, "calendar_verified_at": now, "calendar": [ev] if cal is None else cal,
               "results": results or {}, "acks": acks or {}}, open(os.path.join(ctrl, "events_control.json"), "w"))
    return ev


# ====================================================================== G03-R 窗口内长停机
def g03r():
    with tempfile.TemporaryDirectory() as d:
        now = int(time.time() * 1000)
        g = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        files(d, now, now + 60_000)
        assert g.update(now, force=True) and "window:nfp:2026-10" in g.active
        saved = g.to_state()
        # ① 3 天后再启动，快照已不带这条日历
        later = now + 3 * 86400_000
        files(d, later, now + 60_000, cal=[])
        g2 = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        g2.from_state(saved)
        assert g2.update(later, force=True) and g2.active == {"await:nfp:2026-10"}
        # ② 13 小时后（日历还在）同一个执行者继续
        files(d, now + 13 * H, now + 60_000)
        assert g.update(now + 13 * H, force=True) and g.active == {"await:nfp:2026-10"}
        # ③ 旧版本（没有 tracked）保存的状态：只有 window 原因 + 快照 → 也转为等待
        old = dict(saved, tracked=None)
        g3 = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        g3.from_state(old)
        files(d, later, now + 60_000, cal=[])
        assert g3.update(later, force=True) and g3.active == {"await:nfp:2026-10"}
        # ④ 关闭功能后（sticky）同样不过期
        g4 = G.EventGuard(d, "demo", "BTC-USDT-SWAP", "grid", log_dir=d)
        g4.from_state(saved)
        files(d, later, now + 60_000, cal=[], enabled=False)
        assert g4.update(later, force=True) and g4.active == {"await:nfp:2026-10"} and g4.mode == "protect"
        # ⑤ 结果通过或人工核对才解除，解除后不再记住这条事件
        files(d, later, now + 60_000, cal=[], results={"nfp:2026-10": {"valid": True}})
        assert g2.update(later, force=True) is None and not g2.active and not g2.tracked
    ok("G03-R 保护窗口内停机 13 小时 / 3 天、日历已清理、旧版本状态、关闭功能后：都转为「等待数据或核对」，结果通过才解除")


# ====================================================================== G06 首次 protect + 结构坏快照
async def g06():
    for bad in ([{}], [{"cal_id": "nfp:2026-10", "type": "nfp", "scheduled_at": "soon"}], "x"):
        r, f = T.runner()
        now = int(time.time() * 1000)
        files(r.ctrl_dir, now, now + 60_000, cal=bad)
        r.guard.read_t = 0
        oid = await r._submit_limit(0, "buy", r.eng.plan.version, 92, 1)
        assert oid is None and r.event_block and not f.book, (bad, r.event_block)
        assert r.guard.snap_error and r.guard.mode == "protect"
    # 有效快照之后来了坏快照：沿用最近有效的，不被替换
    r, f = T.runner()
    files(r.ctrl_dir, now, now + 600_000)
    r.guard.read_t = 0
    r.update_events()
    good = r.guard.snap
    files(r.ctrl_dir, now + 1000, now + 600_000, cal=[{}])
    r.guard.read_t = 0
    r.update_events()
    assert r.guard.snap is good and r.guard.snap_error
    # 规则本身抛错：按当前策略（protect）保守暂停，观察模式不改订单
    r2, f2 = T.runner()
    files(r2.ctrl_dir, now, now + 600_000)
    r2.guard.read_t = 0
    with patch.object(R, "protection", side_effect=KeyError("boom")):
        assert r2.update_events() and "判定出错" in r2.event_block
    r3, f3 = T.runner()
    files(r3.ctrl_dir, now, now + 600_000, mode="observation")
    r3.guard.read_t = 0
    with patch.object(R, "protection", side_effect=KeyError("boom")):
        assert r3.update_events() is None
    ok("G06 首次 protect 遇到结构不对的快照：不替换最近有效状态、按当前策略保守暂停（不靠旧 observation 模式放行）；"
       "判定出错时 protect 暂停、observation 不改订单")


# ====================================================================== G05-R 撤单没确认不恢复
async def g05r():
    r, f = T.runner()
    r.cfg["risk"]["max_position_usdt"] = 1000
    oid = await r._submit_limit(0, "buy", r.eng.plan.version, 92, 1)
    now = int(time.time() * 1000)
    files(r.ctrl_dir, now, now + 60_000)
    r.guard.read_t = 0
    r.update_events()
    f.cancel_fails = True
    await r.sync()
    files(r.ctrl_dir, now, now - 700_000, results={"nfp:2026-10": {"valid": True}})
    r.guard.read_t = 0
    r.update_events()
    await r.reconcile()
    r.price_time = time.time()
    r.update_events()
    assert r.event_block and "撤单还没确认" in r.event_block
    assert await r._submit_limit(1, "buy", r.eng.plan.version, 94, 1) is None
    # 撤单期间成交了一部分，之后撤单成功：成交照常入账，确认终态后才恢复
    f.fill(oid, 0.3)
    f.cancel_fails = False
    await r.reconcile()                                     # 对账继续撤 → 交易所撤掉 → 终态查清
    for _ in range(2):
        r.orders.get(oid, {}).update(cancel_t=0)
        await r.reconcile()
    assert oid not in r.orders and abs(r.ledger.pos - 0.3) < 1e-9
    r.price_time = time.time()
    r.update_events()
    assert r.event_block is None, r.event_block
    ok("G05-R 撤单失败的旧单仍挂着：恢复门不放行；撤单中部分成交照常入账，撤单确认终态后才恢复")


# ====================================================================== 采集工具
class Clock:
    def __init__(self, t=1793538000.0):
        self.t = t

    def __call__(self):
        return self.t


class Fake:
    def __init__(self, action):
        self.action, self.calls = action, []

    def get(self, url, etag=None, last_modified=None):
        self.calls.append((url, etag, last_modified))
        return self.action(url, etag, last_modified)


@contextlib.contextmanager
def worker(action, clock=None):
    with tempfile.TemporaryDirectory() as td:
        clock = clock or Clock()
        ff = Fake(action)
        w = W.Worker(data_dir=os.path.join(td, "events"), ctrl_dir=os.path.join(td, "control"), fetcher=ff, clock=clock)
        try:
            yield w, clock, ff
        finally:
            w.store.close()


def rss(body="Original full policy", title="Policy title", summary="Unchanged summary", category="Executive Orders",
        url="https://www.whitehouse.gov/releases/2026/11/example/"):
    return (f'<rss xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel><item>'
            f'<title>{escape(title)}</title><link>{url}</link><guid>same-id</guid>'
            f'<pubDate>Sun, 01 Nov 2026 13:00:00 GMT</pubDate><description>{escape(summary)}</description>'
            f'<category>{escape(category)}</category><content:encoded>{escape(body)}</content:encoded></item></channel></rss>').encode()


def only(*names):
    return patch.object(W, "FEEDS", {n: W.FEEDS[n] for n in names})


# ====================================================================== RC01 宏观 A→B→A
def rc01():
    initial = fx("empsit_nr0.htm", "rb")
    resp = [initial]
    with worker(lambda *a: (200, resp[0], None, None)) as (w, clk, ff):
        w.store.save_calendar([R.cal_entry("nfp", "2026-09", int(clk.t * 1000), "bls_schedule")], int(clk.t * 1000), "bls_nfp")
        w.watch_releases()
        clk.t += 60
        resp[0] = initial.replace(b"(+29,000)", b"(+42,000)")
        w.watch_releases()
        clk.t += 300
        resp[0] = initial
        w.watch_releases()
        ev = w.store.latest_event("release_nfp", "nfp:2026-09")
        revs = w.store.event_revisions(ev["event_id"])
        assert [x["fields"]["nonfarm_change"] for x in revs] == [29000, 42000, 29000]
        assert revs[-1]["fields"]["reverted_to_revision"] == 1 and w.store.results()["nfp:2026-09"]["fields"]["nonfarm_change"] == 29000
    ok("RC01 官方更正 29000→42000→29000：三个版本按时间都保留，最新 = 29000，并标明回到第 1 版")


# ====================================================================== RC02 升级时的正文更正和分类
def rc02():
    with only("whitehouse_news"):
        new = rss(body="Corrected policy scope")
        with worker(lambda *a: (200, new, None, None)) as (w, clk, ff):
            oldraw = rss()
            it = R.parse_rss(oldraw, "whitehouse_news")[0]
            ref = w.store.save_raw(oldraw, R.content_hash(oldraw))
            w.store.upsert_event({"source": "whitehouse", "source_event_id": it["url"], "content_hash": "legacy",
                                  "title": it["title"], "kind": "news", "parser_version": 1, "valid": 1, "doc_type": "新闻",
                                  "fields": {"summary": it["summary"]}, "first_received_at": 1, "raw_ref": ref})
            w.store.update_source("whitehouse_news", initialized=1)
            w.poll_feeds()
            clk.t += 301
            w.poll_feeds()
            ev = w.store.events()[0]
            assert b"Corrected policy scope" in w.store.read_raw(ev["raw_ref"]) and ev["doc_type"] == "总统令"
            assert ev["is_backfill"] == 0 and not (ev["fields"] or {}).get("migration")      # 真实更正：照常是新修订
            assert len(w.store.event_revisions(ev["event_id"])) == 2
        # 内容没变、只是分类按新规则变了：迁移修订，不算新发布
        with worker(lambda *a: (200, oldraw, None, None)) as (w, clk, ff):
            ref = w.store.save_raw(oldraw, R.content_hash(oldraw))
            w.store.upsert_event({"source": "whitehouse", "source_event_id": it["url"], "content_hash": "legacy",
                                  "title": it["title"], "kind": "news", "parser_version": 1, "valid": 1, "doc_type": "新闻",
                                  "fields": {"summary": it["summary"]}, "first_received_at": 1, "raw_ref": ref})
            w.store.update_source("whitehouse_news", initialized=1)
            w.poll_feeds()
            ev = w.store.events()[0]
            assert ev["doc_type"] == "总统令" and "按新规则重新分类" in ev["fields"]["migration"] and ev["is_backfill"] == 1
    ok("RC02 升级时用旧记录保存的原文比对：正文真有更正 → 新修订；只是分类变了 → 标明迁移、不算新发布；分类刷新为总统令")


# ====================================================================== RC03 旧版本留下的坏游标
def rc03():
    with only("whitehouse_news"):
        with worker(lambda u, e, l: (304, b"", e, None) if e else (200, rss(), '"v1"', None)) as (w, clk, ff):
            w.store.update_source("whitehouse_news", etag='"v1"', initialized=0, state="ok_no_new")
            w.poll_feeds()
            assert ff.calls[0][1] is None and len(w.store.events()) == 1
            assert w.store.source("whitehouse_news")["initialized"] == 1
        # 已初始化但不是本版本完整抓过的（旧版本可能漏存）：升级后第一次也强制完整抓取一次
        with worker(lambda u, e, l: (304, b"", e, None) if e else (200, rss(), '"v1"', None)) as (w, clk, ff):
            w.store.update_source("whitehouse_news", etag='"v1"', initialized=1, state="ok_no_new")
            w.poll_feeds()
            assert ff.calls[0][1] is None and len(w.store.events()) == 1
            clk.t += 301
            w.poll_feeds()
            assert ff.calls[1][1] == '"v1"'                  # 之后才用条件请求
    ok("RC03 旧版本留下「有 ETag、内容没存」的游标：忽略它强制完整抓取并补存；每个来源升级后第一次都完整抓一次")


# ====================================================================== RC04 定时发布遵守缓存
def rc04():
    initial = fx("empsit_nr0.htm", "rb")
    old_report = initial.replace(b"SEPTEMBER 2026", b"AUGUST 2026").replace(b"September 2026", b"August 2026")
    with worker(lambda *a: (200, old_report, '"cached"', None, {"cache_s": 3600})) as (w, clk, ff):
        w.store.save_calendar([R.cal_entry("nfp", "2026-09", int(clk.t * 1000), "bls_schedule")], int(clk.t * 1000), "bls_nfp")
        w.watch_releases()
        for step in (5, 60, 1800):
            clk.t += step
            w.watch_releases()
        assert len(ff.calls) == 1
        clk.t += 1800
        w.watch_releases()
        assert len(ff.calls) == 2 and ff.calls[1][1] == '"cached"'          # 缓存到期才再请求，并带条件请求
    rssb = fx("bea_rss.xml", "rb")
    with worker(lambda *a: (200, rssb, None, None, {"cache_s": 600})) as (w, clk, ff):  # BEA 两段：RSS 的缓存也算
        w.store.save_calendar([R.cal_entry("pce", "2026-12", int(clk.t * 1000), "bea_schedule")], int(clk.t * 1000), "bea_schedule")
        w.watch_releases()
        clk.t += 31
        w.watch_releases()
        assert len(ff.calls) == 1
    ok("RC04 定时发布页和 BEA RSS 都遵守 Cache-Control：缓存期内不再请求，到期后带条件请求")


# ====================================================================== RC05 新闻线程不冒充必要心跳；不共用临时文件
def rc05():
    clk = Clock()
    stop = threading.Event()
    n = [0]
    with worker(lambda *a: None, clk) as (w, _, ff):
        start = int(clk.t * 1000)
        w.store.set_meta("calendar_verified", {k: start for k in ("bls_nfp", "bls_cpi", "fomc_calendar")})
        w.write_control()
        w.last_heartbeat = clk.t
        w.next_cal = start + 86400000
        w.optional_inline = False

        def fetch(*a):
            n[0] += 1
            if n[0] == 1:
                with patch.object(w, "watch_releases", side_effect=RuntimeError("broken")):
                    w.tick()
                clk.t += 40
            else:
                stop.set()
            return 200, rss(), None, None
        ff.action = fetch
        with only("whitehouse_news", "whitehouse_actions"), patch.object(W.time, "sleep", lambda _: None):
            w.optional_loop(stop)
        snap = json.load(open(os.path.join(w.ctrl_dir, "events_control.json")))
        assert int(clk.t * 1000) - snap["written_at"] >= 40_000
    with worker(lambda *a: (200, rss(), None, None)) as (w, clk, ff):
        w2 = W.Worker(data_dir=w.data_dir, ctrl_dir=w.ctrl_dir, fetcher=ff, clock=clk)
        gate, real, errs = threading.Barrier(2), os.replace, []

        def rep(src, dst):
            if "events_control.json" in src and src.endswith(".tmp"):
                gate.wait(timeout=3)
            return real(src, dst)

        def wr(x):
            try:
                x.write_control()
            except Exception as e:
                errs.append(repr(e))
        with patch.object(W.os, "replace", rep):
            ts = [threading.Thread(target=wr, args=(x,)) for x in (w, w2)]
            [t.start() for t in ts]
            [t.join(5) for t in ts]
        w2.store.close()
        assert not errs, errs
    names = {k: W.stale_after_s(k) for k in list(W.FEEDS) + list(W.CALENDARS) + ["release_nfp", "body_www.sec.gov"]}
    assert all(names[k] == max(900, 3 * W.FEEDS[k][1]) for k in W.FEEDS) and names["release_nfp"] is None
    assert names["fed_speeches"] == 900 and names["sec_statements"] == 900 and names["bls_nfp"] == 26 * 3600
    html = open(os.path.join(ROOT, "web", "console.html"), encoding="utf-8").read()
    assert "x.stale_s" in html and "rss|_press|monetary" not in html
    ok("RC05 必要主循环出错后新闻线程不再刷新控制快照（40 秒后执行者看到过期）；两个写入者不共用临时文件；"
       "来源健康阈值集中定义（新增讲话 / 声明源 15 分钟）")


# ====================================================================== RC06 只有确定是旧解析错位才标「更正」
def rc06():
    clk = Clock()
    old = R.cal_entry("nfp", "2026-10", int(clk.t * 1000) + 86400000, "bls_schedule")
    newer = dict(old, scheduled_at=old["scheduled_at"] + 86400000)
    with worker(lambda *a: (200, b"x", None, None), clk) as (w, _, ff):
        w.store.save_calendar([old], int(clk.t * 1000), "bls_nfp")
        with patch.object(W, "CALENDARS", {"bls_nfp": ("https://www.bls.gov/schedule/news_release/empsit.htm",
                                                       lambda h, n: [newer])}):
            w.sync_calendar()
        cur = w.store.calendar()[0]
        assert cur["status"] == "rescheduled" and cur["original_at"] == old["scheduled_at"]
    bea = fx("bea_schedule.htm", "rb")
    with worker(lambda *a: (200, bea, None, None), clk) as (w, _, ff):
        wrong = R.cal_entry("pce", "2026-10", R.et_to_utc_ms(2026, 12, 2, 8, 30), "bea_schedule")   # 旧解析错位得出的
        real = R.cal_entry("gdp", "2026-Q3-second", R.et_to_utc_ms(2026, 11, 20, 8, 30), "bea_schedule")  # 页面上真的改了
        w.store.save_calendar([wrong, real], int(clk.t * 1000), "bea_schedule")
        with patch.object(W, "CALENDARS", {"bea_schedule": W.CALENDARS["bea_schedule"]}):
            w.sync_calendar()
        cal = {e["cal_id"]: e for e in w.store.calendar()}
        assert cal["pce:2026-10"]["status"] == "scheduled" and "解析规则更正" in cal["pce:2026-10"]["reason"]
        assert cal["gdp:2026-Q3-second"]["status"] == "rescheduled" and cal["gdp:2026-Q3-second"]["original_at"] == real["scheduled_at"]
    ok("RC06 BLS 等来源的真实改期照常记改期；BEA 只有「旧时间 = 旧解析规则在同一页面上的结果」才标解析更正，其他差别仍记改期")


# ====================================================================== C04-R 新闻官方原文
def c04r():
    pages = {}
    for feed, fixture, page in (("fed_speeches", "fed_speeches.xml", "fed_speech_page.htm"),
                                ("sec_statements", "sec_statements.xml", "sec_statement_page.htm"),
                                ("sec_press", "sec_press.xml", "sec_press_page.htm"),
                                ("whitehouse_news", "wh_news.xml", "wh_release_page.htm")):
        items = R.parse_rss(fx(fixture, "rb"), feed)
        target = {"fed_speeches": "waller20261008a", "sec_statements": "atkins-statement-cross-trading",
                  "sec_press": "2026-108", "whitehouse_news": "reformation-day"}[feed]
        url = next(i["url"] for i in items if target in i["url"])
        pages[url] = fx(page, "rb")
    feeds = {"fed_speeches": fx("fed_speeches.xml", "rb"), "sec_statements": fx("sec_statements.xml", "rb"),
             "sec_press": fx("sec_press.xml", "rb"), "whitehouse_news": fx("wh_news.xml", "rb")}

    def act(u, *a):
        for k, v in feeds.items():
            if u == W.FEEDS[k][0]:
                return 200, v, None, None
        if u in pages:
            return 200, pages[u], None, None
        raise W.FetchError("HTTP 404", status=404)
    with only(*feeds), worker(act) as (w, clk, ff):
        w.poll_feeds()
        for _ in range(40):
            w.fetch_bodies(limit=10)
            clk.t += 700
        st = w.store
        got = {}
        for url in pages:
            ev = next(e for e in st.events(1000) if e["canonical_url"] == url)
            b = st.body(ev["source"], ev["source_event_id"], ev["content_hash"])
            got[url] = b
            assert b["status"] == "ok" and b["extracted"] and b["chars"] > 500, (url, b)
        speech = next(b for u, b in got.items() if "waller" in u)
        text, found = R.article_text(st.read_raw(speech["raw_ref"]))
        assert "Summary of Economic Projections" in text and found
        missing = [e for e in st.events(1000) if e["canonical_url"] not in pages and e["canonical_url"]]
        b = st.body(missing[0]["source"], missing[0]["source_event_id"], missing[0]["content_hash"])
        assert b["status"] == "failed" and b["tries"] >= 3 and "404" in b["error"]     # 有限次重试，失败原因写明
        # 429：整个域名按 Retry-After 退避，不计失败次数；单篇 404 不会挡住同域名的其他文章（上面讲话页已经抓到）
        st.db.execute("DELETE FROM bodies")
        n0 = len(ff.calls)
        feeds_429 = dict(pages)
        pages.clear()
        with patch.object(ff, "action", lambda u, *a: (_ for _ in ()).throw(W.FetchError("HTTP 429", retry_after=900, status=429))):
            w._body_t = -10 ** 15
            w.fetch_bodies(limit=10)
            first = len(ff.calls) - n0
            clk.t += 60
            w._body_t = -10 ** 15
            w.fetch_bodies(limit=10)
        hosts429 = [c[0].split("/")[2] for c in ff.calls[n0:]]
        assert first == len(set(hosts429)) == len(hosts429), hosts429      # 每个域名只碰一次 429，退避期内不再请求
        pages.update(feeds_429)
        bad = [c for c in ff.calls if not c[0].startswith("https://www.")]
        assert not bad
        hosts = {c[0].split("/")[2] for c in ff.calls}
        assert hosts <= R.ALLOWED_HOSTS
    # 详情：有原文显示原文，没有就明确是「仅 RSS 内容」
    import console
    with tempfile.TemporaryDirectory() as td:
        db = os.path.join(td, "events.sqlite")
        s = ES.Store(db)
        s.upsert_event({"source": "fed_speeches", "source_event_id": "u1", "content_hash": "h1", "kind": "news",
                        "title": "t", "canonical_url": "https://www.federalreserve.gov/x.htm", "valid": 1, "fields": {}})
        s.close()
        with patch.object(console, "EVENTS_DB", db):
            d = console.events_detail(ES.Store(db).events()[0]["event_id"])
        assert d["body"]["status"] == "pending"
    html = open(os.path.join(ROOT, "web", "console.html"), encoding="utf-8").read()
    assert "官方原文（链接页）" in html and "仅 RSS 内容" in html
    ok("C04-R 美联储讲话 / SEC 声明与新闻稿 / 白宫新闻：另抓官方链接页原文并存快照、提取正文；抓不到的写明原因、有限次重试；"
       "详情区分「官方原文」和「仅 RSS 内容」，只请求白名单官方域名")


# ====================================================================== RR01–RR04 回放
def rcfg(direction="neutral"):
    return {"symbol": "BTC-USDT-SWAP", "leverage": 3,
            "grid": {"range_mode": "fixed", "lower_price": 90, "upper_price": 110, "grid_count": 4, "min_step_pct": .1,
                     "direction": direction, "usdt_per_grid": 100},
            "trend": {"enabled": False, "timeframe": "1h"}, "follow": {"enabled": False}, "funding": {"enabled": False},
            "sentiment": {"enabled": False}, "risk": {"max_loss_usdt": 0, "take_profit_usdt": 0},
            "backtest": {"initial_capital": 1000, "maker_fee": 0, "taker_fee": 0, "slippage_pct": 0, "strict_fill": True}}


def rr():
    import backtest
    t0 = 1_800_000_000_000
    flat = [[t0 + i * 300_000, 100, 100, 100, 100, 1] for i in range(60)]
    opening = dict(R.cal_entry("nfp", "opening", t0 + 120_000, "synthetic"), saved_at=t0 - 1)
    # RR01：K 线开盘后 60 秒才收到的日历不改变开盘时的初始建仓
    base = ER.grid_compare(rcfg("long"), flat, [], [])
    late = ER.grid_compare(rcfg("long"), flat, [], [dict(opening, saved_at=t0 + 60_000)])
    assert late["protected"]["market_orders"] == base["protected"]["market_orders"] == 1
    assert ER.grid_compare(rcfg("long"), flat, [], [opening])["protected"]["market_orders"] == 0   # 开盘前已知：照样挡
    # RR02：被挡的 long 建仓目标在保护解除后补做；之后卖出不会翻空
    caps = []
    orig = backtest.simulate

    def cap(*a, **k):
        r = orig(*a, **k)
        caps.append(r)
        return r
    released = [{"cal_id": opening["cal_id"], "available_at": t0 + 600_000, "valid": True}]
    with patch.object(backtest, "simulate", cap):
        rec = ER.grid_compare(rcfg("long"), flat, [], [opening], results=released)
    assert caps[-1]["acc"].pos == 2 and rec["protected"]["market_orders"] == 1
    rises = copy.deepcopy(flat)
    for c in rises[4:]:
        c[1:5] = [106, 106, 106, 106]
    rises[3][2], rises[3][4] = 106, 106
    caps.clear()
    with patch.object(backtest, "simulate", cap):
        ER.grid_compare(rcfg("long"), rises, [], [opening], results=released)
    assert caps[-1]["trades"] and all(t[4] >= 0 for t in caps[-1]["trades"])
    # 还在等待结果时补做不发生；结果到了才补做
    with patch.object(backtest, "simulate", cap):
        ER.grid_compare(rcfg("long"), flat, [], [opening])
    assert caps[-1]["acc"].pos == 0
    # RR03 / RR04：超短回放的撤单前迟到成交、无新盘口的保护边界
    scfg = {"scalp": {"target_step_pct": .1, "levels": 1, "usdt_per_level": 20, "max_inventory_usdt": 40}}
    spec = {"tick": .1, "lot": .01, "min_qty": .01, "cs": .01}
    fees = {"maker": .0002, "taker": .0005}
    with tempfile.TemporaryDirectory() as td:
        def run(name, raw, protect=None):
            p = os.path.join(td, name)
            open(p, "w").write(raw)
            return SR.replay(SR.load_ticks([p]), scfg, spec, fees, latency_ms=100, protect=protect)
        timely = run("a.csv", "B,1000,1000,77600,5,77600.1,5\nT,1500,1501,77500,1,sell\nB,2000,2000,77600.1,5,77600.2,5\n",
                     [(2000, 5000)])
        delayed = run("b.csv", "B,1000,1000,77600,5,77600.1,5\nB,2000,2000,77600.1,5,77600.2,5\nT,1500,3000,77500,1,sell\n",
                      [(2000, 5000)])
        after = run("c.csv", "B,1000,1000,77600,5,77600.1,5\nB,2000,2000,77600.1,5,77600.2,5\nT,2200,3000,77500,1,sell\n",
                    [(2000, 5000)])
        assert timely["fills"] == delayed["fills"] == 1 and after["fills"] == 0       # 撤单生效（2.1 秒）后的成交碰不到
        no_book = run("d.csv", "B,1000,1000,77600,5,77600.1,5\nT,2500,2501,77500,1,sell\n", [(2000, 5000)])
        assert no_book["fills"] == 0 and no_book["counts"]["canceled"] >= 1
        inside = run("e.csv", "B,1000,1000,77600,5,77600.1,5\nT,1500,1501,77500,1,sell\n", [(2000, 5000)])
        assert inside["fills"] == 1                                                    # 保护前的成交照常
    ok("RR01–RR04 回放：K 线内迟到的日历不提前用；被挡的建仓目标解除后补做、long 不翻空；撤单前迟到成交不抹掉；"
       "保护边界作为独立时间事件撤单，不依赖新盘口")


# ====================================================================== U1 页面显示事件库错误
def u1():
    import console
    with tempfile.TemporaryDirectory() as td:
        with patch.object(console, "EVENTS_DB", td), patch.object(console, "CTRL", td):   # 目录当数据库：打不开
            d = console.events_info()
        assert d.get("error") and "事件库读取失败" in d["error"]
    html = open(os.path.join(ROOT, "web", "console.html"), encoding="utf-8").read()
    body = html[html.index("async function loadEvents"):html.index("async function evDetail")]
    assert body.index("if(d.error)") < body.index("即将公布")
    assert "保护配置读取失败：状态未知" in body
    ok("U1 事件库读不了：接口返回错误，页面显示「事件库读取失败」和重试，不当成没有事件；保护配置读不了时不显示「全部仅观察」")


async def main():
    g03r()
    await g06()
    await g05r()
    rc01()
    rc02()
    rc03()
    rc04()
    rc05()
    rc06()
    c04r()
    rr()
    u1()
    print("第二次复核 15 项（不含 D1–D5，见 test_release_upgrade.py）修复回归全部通过")


if __name__ == "__main__":
    asyncio.run(main())
