"""2026-11-12 服务器数据质量检查 + 量化专家复核后的修复（离线，不联网，所有文件写在临时目录）。
1. 事件收到时间：取同一事件所有修订里最早的「第一次收到」；延迟统计只看第一版；反应记录更正（保留原值）
3. 说明性字段（规则标记等）不产生新修订；没有说明性字段的历史记录哈希不变
"""
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import events_rules as R  # noqa: E402
import events_store as ES  # noqa: E402
import events_worker as W  # noqa: E402
import event_reactions as ERx  # noqa: E402

FX = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "events")
T0 = 1794317400000                       # 2026-11-10 21:30 +08（CPI 计划时间）


def old_hash(fields, valid, errors):
    """修复前的算法：整个 fields 一起算"""
    return R.content_hash(json.dumps([fields, valid, errors], sort_keys=True))


def cpi_rev(st, n, recv_ms, valid, fields, h=None):
    st.upsert_event({"source": "release_cpi", "source_event_id": "cpi:2026-10", "event_id": "release_cpi:cpi:2026-10",
                     "content_hash": h or old_hash(fields, bool(valid), []), "title": "CPI", "kind": "release",
                     "cal_id": "cpi:2026-10", "ref_period": "2026-10", "scheduled_at": T0,
                     "first_received_at": recv_ms, "parsed_at": recv_ms, "available_at": recv_ms,
                     "valid": valid, "fields": fields, "missing": [] if valid else ["cpi_yoy", "core_yoy"], "errors": []})


def three_revs(st):
    """复现服务器上的三个修订：21:30 无效（6.25 秒收到）→ 22:42 改规则后有效 → 01:53 加规则标记"""
    base = {"cpi_mom": 0.4, "core_mom": 0.3}
    np_ = dict(base, not_published=["cpi_yoy", "core_yoy"])
    cpi_rev(st, 1, T0 + 6254, 0, base)
    cpi_rev(st, 2, T0 + 4331182, 1, np_)
    cpi_rev(st, 3, T0 + 15810076, 1, dict(np_, not_published_rule="bls_no_12m:v1"))


# ---------------- 1. 收到时间
with tempfile.TemporaryDirectory() as td:
    st = ES.Store(os.path.join(td, "events", "events.sqlite"))
    three_revs(st)
    r = st.results()["cpi:2026-10"]
    assert r["valid"] and r["revision"] == 3
    assert r["first_received_at"] - T0 == 6254, r                    # 第一次收到原文
    assert r["first_valid_at"] - T0 == 4331182                       # 第一次得到有效结果
    first = [e for e in st.events(50, first=True) if e["cal_id"] == "cpi:2026-10"]
    assert len(first) == 1 and first[0]["revision"] == 1             # 延迟统计用第一版
    assert [e for e in st.events(50) if e["cal_id"] == "cpi:2026-10"][0]["revision"] == 3

    rp = ERx.result_part(r, T0)
    assert rp["receive_delay_ms"] == 6254 and rp["valid_delay_ms"] == 4331182
    assert ERx.result_part({"valid": True, "available_at": T0 + 9}, T0)["receive_delay_ms"] == 9   # 旧结果对象：退回可用时间

    # 已写入的错误记录：更正、保留原值、先备份
    path = os.path.join(td, "research", "event_reactions.jsonl")
    os.makedirs(os.path.dirname(path))
    rows = [{"cal_id": "cpi:2026-10", "inst": i, "scheduled_at": T0, "result": {"valid": True, "fields": {},
             "receive_delay_ms": 15810081}, "ret_15": 0.01} for i in ("BTC-USDT-SWAP", "ETH-USDT-SWAP")]
    rows.append({"cal_id": "nfp:2026-10", "inst": "BTC-USDT-SWAP", "scheduled_at": T0 - 4 * 86400_000,
                 "result": {"valid": True, "receive_delay_ms": 6438}})
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(json.dumps(x, ensure_ascii=False) for x in rows) + "\n" + '{"cal_id": "x", "sched')
    before = open(path, encoding="utf-8").read()
    n, bak = ERx.fix_delays(st, path)
    assert n == 2 and open(bak, encoding="utf-8").read() == before               # 原文件原样备份
    got = [json.loads(l) for l in open(path, encoding="utf-8") if l.startswith('{"cal_id": "cpi')]
    assert all(g["result"]["receive_delay_ms"] == 6254 and g["result"]["receive_delay_ms_orig"] == 15810081
               and g["result"]["valid_delay_ms"] == 4331182 and g["result"]["corrected"]["why"] for g in got)
    lines = open(path, encoding="utf-8").read().splitlines()
    assert any(l.startswith('{"cal_id": "nfp') and '"receive_delay_ms": 6438' in l and "orig" not in l for l in lines)  # 库里没有：不动
    assert lines[-1] == '{"cal_id": "x", "sched'                                  # 写了一半的行原样保留
    assert ERx.fix_delays(st, path) == (0, None)                                   # 再跑一次：没有要改的
    assert all(r["ret_15"] == 0.01 for r in ERx.recent(path) if r["cal_id"] == "cpi:2026-10")
    st.close()
print("收到时间：取所有修订里最早的第一次收到（6.25 秒，不是 4.4 小时）；已写入的记录更正时保留原值并先备份 ✓")


# ---------------- 3. 说明性字段不产生新修订
f0 = {"cpi_mom": 0.4, "core_mom": 0.3, "cpi_yoy": 3.0}
assert R.release_hash(f0, True, []) == old_hash(f0, True, [])           # 没有说明性字段：和旧算法完全一样（历史不变）
assert R.release_hash(f0, 1, []) == old_hash(f0, True, [])               # 库里存的 1 / 0 和解析结果的 True / False 等价
for k, v in (("not_published_rule", "x:v9"), ("reverted_to_revision", 2), ("conflict", "不一致")):
    assert R.release_hash(dict(f0, **{k: v}), True, []) == R.release_hash(f0, True, [])
assert R.release_hash(dict(f0, cpi_mom=0.5), True, []) != R.release_hash(f0, True, [])
assert R.release_hash(f0, False, []) != R.release_hash(f0, True, [])


class Fetch:
    def __init__(self, body):
        self.body, self.calls = body, 0

    def get(self, url, etag=None, last_modified=None):
        self.calls += 1
        return 200, self.body, None, None


def worker(td, body, t_s):
    clk = type("C", (), {"t": t_s, "__call__": lambda self: self.t})()
    w = W.Worker(data_dir=os.path.join(td, "events"), ctrl_dir=os.path.join(td, "control"), fetcher=Fetch(body), clock=clk)
    w.store.save_calendar([R.cal_entry("cpi", "2026-10", T0, "bls_cpi")], T0 - 86400_000, "bls_cpi")
    return w, clk


no_yoy = open(os.path.join(FX, "cpi_nr0_2026-10_no_yoy.htm"), "rb").read()
# 3a. 服务器现状（三个修订，第 3 个只多了规则标记）+ 新代码再取一次：不再产生第 4 个修订
with tempfile.TemporaryDirectory() as td:
    w, clk = worker(td, no_yoy, (T0 + 16_000_000) / 1000)
    three_revs(w.store)
    w.watch_releases()
    assert w.fetcher.calls == 1
    revs = w.store.event_revisions("release_cpi:cpi:2026-10")
    assert len(revs) == 3, [(r["revision"], r["fields"]) for r in revs]
# 3b. 没有规则标记的旧修订（rev2 是最新、旧算法哈希）：新代码取到带标记的结果也不算新修订
with tempfile.TemporaryDirectory() as td:
    w, clk = worker(td, no_yoy, (T0 + 5_000_000) / 1000)
    cpi_rev(w.store, 1, T0 + 6254, 0, {"cpi_mom": 0.4, "core_mom": 0.3})
    cpi_rev(w.store, 2, T0 + 4331182, 1, {"cpi_mom": 0.4, "core_mom": 0.3, "not_published": ["cpi_yoy", "core_yoy"]})
    w.watch_releases()
    assert len(w.store.event_revisions("release_cpi:cpi:2026-10")) == 2
# 3c. 公布数值真的变了：照常记新修订；新修订第一次收到时间不影响「最早收到」
with tempfile.TemporaryDirectory() as td:
    w, clk = worker(td, no_yoy.replace(b"0.4 percent", b"0.5 percent", 1), (T0 + 5_000_000) / 1000)
    three_revs(w.store)
    w.watch_releases()
    revs = w.store.event_revisions("release_cpi:cpi:2026-10")
    assert len(revs) == 4 and revs[-1]["fields"]["cpi_mom"] == 0.5, [(r["revision"], r["fields"]) for r in revs]
    assert w.store.results()["cpi:2026-10"]["first_received_at"] - T0 == 6254
# 3d. 第一次取得：照常落库，第二次同样内容 → 不重复
with tempfile.TemporaryDirectory() as td:
    w, clk = worker(td, no_yoy, (T0 + 7) / 1000)
    w.watch_releases()
    clk.t += 120
    w.watch_releases()
    revs = w.store.event_revisions("release_cpi:cpi:2026-10")
    assert len(revs) == 1 and revs[0]["valid"] and revs[0]["fields"]["not_published_rule"] == R.NOT_PUBLISHED_RULE
    assert w.fetcher.calls == 2
print("说明性字段（规则标记 / 回到哪一版 / 来源冲突）不产生新修订；历史记录哈希不变；数值真变了照常记修订 ✓")


# ---------------- 2. 主动买卖量 / 持仓量的 0
import sentiment as S  # noqa: E402
import data_repair as DR  # noqa: E402

H = 3_600_000
NOWH = int(time.time() * 1000) // H * H
assert not S.valid_value("oi", [0.0]) and not S.valid_value("taker", [0.0, 5.0]) and S.valid_value("taker", [1.0, 2.0])
assert S.valid_value("retail", [0.0])                                # 只管这两项


class FakeEx:
    """欧易统计接口：最新的在前、每页 100 条；zero = 这些小时持仓量给 0"""
    def __init__(self, zero=()):
        self.zero, self.calls = set(zero), 0
        self.markets = {"BTC/USDT:USDT": {"id": "BTC-USDT-SWAP", "symbol": "BTC/USDT:USDT", "base": "XBT", "quote": "USDT",
                                          "contractSize": 0.01}}
        self.hours = [NOWH - k * H for k in range(400)]           # 最新在前

    def _page(self, req, mk):
        self.calls += 1
        end = int(req.get("end", NOWH + H))
        return {"data": [mk(t) for t in self.hours if t < end][:int(req["limit"])]}

    def publicGetRubikStatContractsLongShortAccountRatioContract(self, req):
        return self._page(req, lambda t: [str(t), "1.5"])

    def publicGetRubikStatContractsLongShortPositionRatioContractTopTrader(self, req):
        return self._page(req, lambda t: [str(t), "0.9"])

    def publicGetRubikStatTakerVolumeContract(self, req):
        return self._page(req, lambda t: [str(t), "10", "12"])

    def publicGetRubikStatContractsOpenInterestHistory(self, req):
        return self._page(req, lambda t: [str(t), "1", "2", "0" if t in self.zero else "3000000000"])

    def fetch_ohlcv(self, *a, **k):
        return []

    def fetch_funding_rate_history(self, *a, **k):
        return []


S.time.sleep = lambda x: None
S.fetch_liquidations = lambda *a, **k: ({}, None)
S.fetch_fear_greed = lambda *a, **k: {}
with tempfile.TemporaryDirectory() as td:
    S.STORE = td                                                     # 不碰项目里真实的 data/sentiment
    old = {t: [3e9] for t in (NOWH - k * H for k in range(5, 300))}
    old[NOWH - 150 * H] = [0.0]                                      # 150 小时前存成了 0（旧代码写进去的）
    old[NOWH - 20 * H] = [2e9]                                       # 已收盘的小时，接口这次给了不同的值
    S.save_series("BTC-USDT-SWAP_oi.csv", S.SERIES["oi"], old)
    S.update_store({"symbol": "BTC-USDT-SWAP"}, ex=FakeEx(zero={NOWH - 2 * H, NOWH - 6 * H}), log=lambda *a: None,
                   max_pages=16)
    oi = S.load_series("BTC-USDT-SWAP_oi.csv")
    assert oi[NOWH - 150 * H] == [3e9], "增量采集回看 7 天：接口现在给的正常值覆盖本地的 0"
    assert NOWH - 2 * H not in oi, "接口给 0、本地也没有：不写入（算缺数据）"
    assert oi[NOWH - 6 * H] == [3e9], "本地有正常值、接口这次给 0：保留本地的正常值（11-12 查到的正是这种情况）"
    assert oi[NOWH - 20 * H] == [3e9]
    rv = [json.loads(l) for l in open(os.path.join(td, "_revisions_BTC-USDT-SWAP.jsonl"), encoding="utf-8")]
    assert [(x["series"], x["ts"], x["old"], x["new"]) for x in rv] == [("oi", NOWH - 20 * H, [2e9], [3e9])]
    assert oi[NOWH - 3 * H] == [3e9] and not any(v == [0.0] for v in oi.values())
    assert NOWH - 299 * H in oi                                      # 7 天以外的旧数据保留

    # 回补工具：查得到 → 换成正常值；查不到（超出保留期）→ 删掉这一行；先备份、留日志
    series = {NOWH - 10 * H: [0.0], NOWH - 9 * H: [5.0], NOWH - 500 * H: [0.0], NOWH - 20 * H: [0.0]}
    S.save_series("BTC-USDT-SWAP_oi.csv", S.SERIES["oi"], series)
    fetched = {NOWH - 10 * H: ["1", "2", "4000000000"], NOWH - 20 * H: ["1", "2", "0"]}
    ch = DR.plan(series, "oi", fetched, DR.JOBS["oi"][1])
    assert [(c[0], c[2]) for c in ch] == [(NOWH - 500 * H, None), (NOWH - 20 * H, None), (NOWH - 10 * H, [4e9])]
    assert "保留期" in ch[0][3] and "也是 0" in ch[1][3]
    bak = DR.apply("BTC-USDT-SWAP", "oi", ch, store_dir=td)
    assert os.path.exists(bak) and DR._load(bak) == series                     # 原文件备份
    now = DR._load(os.path.join(td, "BTC-USDT-SWAP_oi.csv"))
    assert now == {NOWH - 10 * H: [4e9], NOWH - 9 * H: [5.0]}
    log = [json.loads(l) for l in open(os.path.join(td, "_repairs.jsonl"), encoding="utf-8")]
    assert len(log) == 3 and all(x["old"] == [0.0] and x["why"] and x["backup"] for x in log)
    assert DR.apply("BTC-USDT-SWAP", "oi", [], store_dir=td) is None
    # 翻页上限内没翻到（没确认超出保留期）：不删，留给下次
    ch2 = DR.plan(series, "oi", fetched, DR.JOBS["oi"][1], exhausted=False)
    assert [c[0] for c in ch2] == [NOWH - 20 * H, NOWH - 10 * H]

    class Pages:
        def __init__(self, n):
            self.n = n

        def m(self, q):
            end = int(q.get("end", NOWH + H))
            return {"data": [[str(t), "1", "2", "3"] for t in (NOWH - k * H for k in range(self.n)) if t < end][:100]}
    rows, ex_ = DR.fetch_back(Pages(150), "m", "X", NOWH - 1000 * H)
    assert len(rows) == 150 and ex_                                   # 翻到头了
    rows, ex_ = DR.fetch_back(Pages(5000), "m", "X", NOWH - 4000 * H, max_pages=3)
    assert len(rows) == 300 and not ex_                               # 页数上限
print("主动买卖量 / 持仓量：接口给 0 不写入；增量采集回看 7 天能改正旧值；回补工具先备份、逐条留原值和原因 ✓")


# ---------------- 4. K 线归档：只追加、不截断、只要已收盘的、不重复
import kline_archive as KA  # noqa: E402
import direction as D  # noqa: E402

M5 = 300_000
with tempfile.TemporaryDirectory() as td:
    now = 1_800_000_000_000 // M5 * M5
    bar = lambda t, c=100.0: [t, c, c + 1, c - 1, c, 5.0]
    first = [bar(now - k * M5) for k in range(10, 0, -1)]              # 最后一根 now−5 分钟开盘，now 刚收盘
    assert KA.append("BTC-USDT-SWAP", M5, first + [bar(now)], base=td, now_ms=now) == 10   # 未收盘的 now 那根不写
    # 缓存滚动：前 5 根被截掉，又多了 2 根；重叠部分的值即使不同也不改写已归档的
    roll = [bar(t, 999.0) for t, *_ in first[5:]] + [bar(now), bar(now + M5)]
    assert KA.append("BTC-USDT-SWAP", M5, roll, base=td, now_ms=now + 2 * M5) == 2
    rows = KA.load("BTC-USDT-SWAP", base=td)
    assert len(rows) == 12 and rows[0][0] == now - 10 * M5 and rows[-1][0] == now + M5    # 被缓存截掉的仍在
    assert all(r[4] == 100.0 for r in rows)                                                  # 已归档的没被改写
    assert KA.append("BTC-USDT-SWAP", M5, roll, base=td, now_ms=now + 2 * M5) == 0          # 再来一次：不重复
    # 上次写到一半断了：先换行、半行读取时跳过，下一根照常写
    p = KA.path("BTC-USDT-SWAP", base=td)
    with open(p, "a") as f:
        f.write(f"{now + 2 * M5},100,10")
    assert KA.last_ts(p) == now + M5
    assert KA.append("BTC-USDT-SWAP", M5, [bar(now + 2 * M5)], base=td, now_ms=now + 3 * M5) == 1
    rows = KA.load("BTC-USDT-SWAP", base=td)
    assert len(rows) == 13 and rows[-1] == [now + 2 * M5, 100.0, 101.0, 99.0, 100.0, 5.0]
    assert KA.load("ETH-USDT-SWAP", base=td) == []

    # 方向看板优先读归档（比缓存长）；没有归档时读缓存
    os.makedirs(os.path.join(td, "data", "archive"))
    os.makedirs(os.path.join(td, "logs"))
    D.DATA, D.LOGS = os.path.join(td, "data"), os.path.join(td, "logs")
    H1 = 3_600_000
    t_end = int(time.time() * 1000) // H1 * H1
    arch = [bar(t_end - k * M5) for k in range(24 * 12 * 5, 0, -1)]                    # 5 天
    KA.append("BTC-USDT-SWAP", M5, arch, base=os.path.join(td, "data", "archive"))
    with open(os.path.join(td, "data", "cache_BTC-USDT-SWAP_5m.csv"), "w") as f:
        f.write("timestamp,open,high,low,close,volume\n" + "\n".join(",".join(map(str, r)) for r in arch[-24 * 12:]))
    assert len(D.hourly("BTC-USDT-SWAP")) >= 24 * 5 - 1
    os.remove(KA.path("BTC-USDT-SWAP", base=os.path.join(td, "data", "archive")))
    assert 23 <= len(D.hourly("BTC-USDT-SWAP")) <= 24
print("K 线归档：只追加已收盘的、不重复、不改写、缓存截掉的仍保留、断行能恢复；看板优先读归档 ✓")


# ---------------- 5. 信号记录：同一小时去重、UTC 毫秒、看板取每小时第一条、覆盖情况
import csv  # noqa: E402
import live  # noqa: E402

with tempfile.TemporaryDirectory() as td:
    D.LOGS = td
    H1 = 3_600_000
    base = 1_794_000_000_000 // H1 * H1
    # 旧文件（本地时间文本，同一小时多条：最后一条方向不同）
    from datetime import datetime as _dt
    loc = lambda ms, f="%Y-%m-%d %H:%M": _dt.fromtimestamp(ms / 1000).strftime(f)
    with open(os.path.join(td, "signals_demo_BTC-USDT-SWAP.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(live.SIGNAL_HEADER[:12])
        for k, d in ((0, "做多"), (15, "做多"), (45, "做空")):
            w.writerow([loc(base + H1 + k * 60000, "%Y-%m-%d %H:%M:%S"), loc(base), "", "", "", "0.5", "", "1", d, d, "", ""])
    # 新文件：用 live.record_signal 的写法
    class Eng:
        def __init__(self):
            self.d = "做多"

        def signal_explain(self, ts):
            return self.d, self.d, ""
    r = live.LiveRunner.__new__(live.LiveRunner)
    r.eng, r.cycle, r._sig_last = Eng(), {}, None
    r.okx = type("O", (), {"mode": "demo", "inst_id": "BTC-USDT-SWAP"})()
    live.BASE_DIR = os.path.join(td, "base")                 # live 写到 <BASE_DIR>/logs：放在这次的临时目录里
    os.makedirs(os.path.join(live.BASE_DIR, "logs"))
    p2 = os.path.join(live.BASE_DIR, "logs", "signals2_demo_BTC-USDT-SWAP.csv")
    meta = lambda cut: {"_meta": {"cutoff": cut, "source": "model", "model": "m1"}}
    for _ in range(4):                                        # 同一小时重算 4 次、方向没变：只记 1 条
        r.record_signal(0.5, meta(base + H1))
    r.eng.d = "做空"
    r.record_signal(-0.5, meta(base + H1))                    # 同一小时方向变了：记
    r.record_signal(-0.5, meta(base + 2 * H1))                # 新的一小时：记
    r2 = live.LiveRunner.__new__(live.LiveRunner)             # 重启后接着去重
    r2.eng, r2.cycle, r2._sig_last, r2.okx = r.eng, {}, None, r.okx
    r2.record_signal(-0.5, meta(base + 2 * H1))
    rows = list(csv.DictReader(open(p2, encoding="utf-8-sig")))
    assert [x["记录原因"] for x in rows] == ["本小时第一条", "本小时内建议 / 执行方向变了", "本小时第一条"], rows
    assert rows[0]["数据截止UTC毫秒"] == str(base + H1) and rows[0]["信号时间UTC毫秒"].isdigit()
    os.replace(p2, os.path.join(td, "signals2_demo_BTC-USDT-SWAP.csv"))
    sig = D.model_signals("BTC-USDT-SWAP")
    got = {t: d for t, d, *_ in sig}
    assert got[base + H1] == 1, "旧文件：同一小时取第一条（做多），不是最后一条（做空）"
    assert got[base + 2 * H1] == 1 and got[base + 3 * H1] == -1, got   # 新文件按 UTC 毫秒，同一小时第一条
    cov = D.coverage([(base + k * H1,) for k in (0, 1, 2, 7, 8, 20)])
    assert cov["hours"] == 6 and cov["span"] == 21 and cov["missing"] == 15
    assert cov["gaps"][0] == {"from": base + 9 * H1, "to": base + 20 * H1, "hours": 11} and cov["gaps"][1]["hours"] == 4
print("信号记录：同一小时只在第一次 / 方向变了时记，带 UTC 毫秒、重启后接着去重；看板取每小时第一条并标出缺口 ✓")


# ---------------- 5b. 因子到达记录：按序列和数据时间
before = {"oi": {1, 2}, "taker": {1}}
after = {"oi": {1, 2, 3, 4}, "taker": {1}, "liq": set(range(100, 160))}
a = S.arrivals_new(before, after)
assert a["oi"] == {"n": 2, "first": 3, "last": 4, "ts": [3, 4]} and "taker" not in a
assert a["liq"]["n"] == 60 and "ts" not in a["liq"]                # 太多时只记数量和首尾
print("因子到达记录：写明这次新拿到了哪个序列的哪些小时 ✓")


# ---------------- 6. 直接运行测试：自动改到临时副本
import common  # noqa: E402
assert os.environ.get("OKX_TEST_SANDBOX"), "run_all.sh 或 common._test_sandbox 都会设置"
assert os.path.realpath(common.BASE_DIR) != os.path.realpath(os.path.expanduser("~/Documents/okx量化/okx_grid_bot")), \
    "测试不在项目目录里跑"
print("测试一律在临时副本里运行，不写项目的 data/ logs/ ✓")
