"""
事件保护回放（M2）：同一份 K 线、同样的资金和成本，比较「原策略」和「加了事件保护的策略」。

· 无前视：每个决策时刻只用当时已经知道的信息 ——
  日历按版本的本地保存时间（saved_at）推进，晚到的改期 / 取消 / 补抓只影响它被知道之后的决策；
  发布结果按本地可用时间（available_at），人工核对按记录时间
· 同一判定规则：每个时刻调用和执行者相同的 events_rules.protection（窗口 + 缺结果等待 + 已生效等待不过期），
  不是自己另写的固定窗口
· 启动建仓、每根 K 线的趋势 / 情绪调仓、资金费、逐段撮合之前都先把回放时钟推进到该时刻再判定。
  一根 K 线内取保守近似时，只用 K 线开盘时已经知道的信息（K 线内稍后才收到的日历 / 结果不提前使用）
· 被保护挡住的调仓目标（启动建仓、重建、换向）和实盘一样先记下，保护解除后再补做；补做前不铺网格单
· 网格：保护期间不成交会增加敞口的网格单（减仓单照常），调仓只减不加
· 持仓路径：每个时刻都记录 |持仓|（含市价建仓、跨窗口带进来的持仓），不是只在有网格成交时采样
· 局限（报告里写明）：采集心跳 / 日历新鲜度没有历史记录，回放假设采集健康（不重放 control_stale / calendar_stale）；
  K 线级别（5 分钟）回放，窗口内秒级顺序无法还原；事件少时只能说明样本不足
"""
import copy
import hashlib
import json
import os
from datetime import datetime

import events_rules as R
from common import BASE_DIR, method_fingerprint, safe_sym, write_latest


class AsOf:
    """按决策时刻给出「当时已知」的日历、结果和人工核对，并像执行者一样保持已生效的等待原因。
    calendar：日历版本列表（带 saved_at；没有 saved_at 的视为一开始就知道，只用于合成测试）；
    results：发布结果修订列表 [{cal_id, available_at, valid, missing}]；acks：{cal_id: {"t": 秒}}。"""

    def __init__(self, calendar, results=None, acks=None, window=R.DEFAULT_WINDOW):
        rows = {}
        for e in calendar:                   # Store.calendar() 的最新版本带 history：展开成各个版本
            for h in e.get("history") or [e]:
                v = {k: x for k, x in dict(e, **h).items() if k != "history"}
                rows[(v["cal_id"], v.get("version"), v.get("saved_at"))] = v
        self.cal = sorted(rows.values(), key=lambda e: (e.get("saved_at") or 0, e.get("version") or 0))
        self.res = sorted(results or [], key=lambda r: (r.get("available_at") or 0, r.get("revision") or 0))
        self.acks = acks or {}
        self.window = window
        self.active = set()
        self.t = None
        self.log = []                       # 保护原因的变化：[(时刻, 原因列表)]

    def calendar_at(self, ts):
        cur = {}
        for e in self.cal:
            if (e.get("saved_at") or 0) <= ts:
                cur[e["cal_id"]] = e
        return list(cur.values())

    def results_at(self, ts):
        out = {}
        for r in self.res:
            if (r.get("available_at") or 0) > ts:
                break
            prev = out.get(r["cal_id"])
            if prev and prev["valid"] and not r["valid"]:
                continue                     # 和事件库一致：已取得有效结果后，后来的坏数据不覆盖
            out[r["cal_id"]] = {"valid": bool(r["valid"]), "missing": r.get("missing") or []}
        return out

    def acks_at(self, ts):
        return {k: v for k, v in self.acks.items() if float((v or {}).get("t") or 0) * 1000 <= ts}

    def reasons(self, ts, known_at=None):
        """ts = 判定的时刻；known_at = 用哪个时刻已经知道的信息（默认同 ts）。K 线内的保守近似用开盘时已知的信息
        判断收盘前一刻是否在保护里，不能把 K 线内稍后才收到的日历 / 结果提前拿来用。"""
        if self.t is not None and ts < self.t:
            ts = self.t                      # 回放时钟只向前走
        k = ts if known_at is None else min(known_at, ts)
        p = R.protection(ts, self.calendar_at(k), self.results_at(k), self.acks_at(k), self.window,
                         protect_scope=False, active=self.active)
        new = set(p["reasons"])
        if new != self.active:
            self.log.append((ts, sorted(new)))
        self.active, self.t = new, ts
        return new


def identity(calendar, results, acks):
    """回放输入的身份（日历各版本 + 结果修订 + 人工核对）：同样的输入 → 同样的哈希，方便事后核对报告依据。"""
    key = json.dumps([[(e["cal_id"], e.get("version"), e.get("saved_at"), e["scheduled_at"], e.get("status"))
                       for e in AsOf(calendar).cal],
                      [(r["cal_id"], r.get("revision"), r.get("available_at"), r["valid"]) for r in results or []],
                      sorted((k, (v or {}).get("t")) for k, v in (acks or {}).items())], sort_keys=True, default=str)
    return hashlib.sha256(key.encode()).hexdigest()[:16]


def grid_compare(cfg, candles, funding, events, window=R.DEFAULT_WINDOW, results=None, acks=None):
    import backtest
    import engine
    import sim_core
    t0, t1 = candles[0][0], candles[-1][0]
    bar_ms = (candles[1][0] - candles[0][0]) if len(candles) > 1 else 300_000
    prep = backtest.prepare(cfg, candles)
    base = backtest.simulate(copy.deepcopy(cfg), candles, funding, prep, record=True)
    guard = AsOf(events, results, acks, window)
    blocked = {"n": 0}
    clock = {"ts": t0}
    deferred = {"target": None}                                # 被保护挡住、等解除后补做的调仓目标（和实盘的 rebuild 一样）
    path = []                                                  # [(时刻, 是否保护中, |持仓|)]
    orig = {"start": sim_core.SimCore.start, "bar": sim_core.SimCore.bar, "sentiment": sim_core.SimCore.sentiment,
            "segment": sim_core.SimCore.segment, "allow": engine.GridEngine.allow, "mt": sim_core.SimAccount.market_to}

    memo = {}

    def guarded():
        # 一根 K 线内的决策：开盘和收盘前一刻任一时刻处于保护，就按保护处理（K 线内顺序无法还原，取保守）
        ts = clock["ts"]
        if ts not in memo:
            a = guard.reasons(ts)
            b = guard.reasons(ts + bar_ms - 1, known_at=ts)      # 只用开盘时已知的信息
            memo[ts] = bool(a or b)
        return memo[ts]

    def tick(ts):
        clock["ts"] = ts

    def start(self, price, ts, ind=None, score=None):
        tick(ts)
        r = orig["start"](self, price, ts, ind, score)
        path.append((ts, guarded(), abs(self.acc.pos)))
        return r

    def bar(self, ind, price, ts):
        tick(ts)
        return orig["bar"](self, ind, price, ts)

    def sentiment(self, score, price, ts):
        tick(ts)
        return orig["sentiment"](self, score, price, ts)

    def seg(self, a, b, ts):
        tick(ts)
        g = guarded()
        if deferred["target"] is not None and not g:           # 保护已解除：先补做被挡住的调仓（实盘 _retry_rebuild）
            tgt, deferred["target"] = deferred["target"], None
            orig["mt"](self.acc, tgt, a)
        path.append((ts, g, abs(self.acc.pos)))
        ok = orig["segment"](self, a, b, ts)
        path.append((ts, g, abs(self.acc.pos)))
        return ok

    def allow(self, side, pos):
        if deferred["target"] is not None:                      # 调仓没补做完：实盘这时不铺网格单
            blocked["n"] += 1
            return False
        if guarded():
            adds = (side == "buy" and pos >= 0) or (side == "sell" and pos <= 0)
            if adds:
                blocked["n"] += 1
                return False
        return orig["allow"](self, side, pos)

    def market_to(self, target, price):
        if guarded() and (abs(target) > abs(self.pos) or target * self.pos < 0):
            deferred["target"] = target                                   # 记下原目标，解除后补做
            target = 0.0 if target * self.pos < 0 else self.pos          # 保护期间只减不加
        else:
            deferred["target"] = None                                     # 新目标已完整执行：之前挡住的作废
        return orig["mt"](self, target, price)
    try:
        sim_core.SimCore.start, sim_core.SimCore.bar, sim_core.SimCore.sentiment = start, bar, sentiment
        sim_core.SimCore.segment, engine.GridEngine.allow, sim_core.SimAccount.market_to = seg, allow, market_to
        prot = backtest.simulate(copy.deepcopy(cfg), candles, funding, prep, start=base["start"], record=True)
    finally:
        sim_core.SimCore.start, sim_core.SimCore.bar, sim_core.SimCore.sentiment = orig["start"], orig["bar"], orig["sentiment"]
        sim_core.SimCore.segment, engine.GridEngine.allow = orig["segment"], orig["allow"]
        sim_core.SimAccount.market_to = orig["mt"]

    # 保护时段：由同一判定规则在回放过程中实际给出（含窗口后等待结果），按当时已知的日历
    spans, cur = [], None
    for ts, rs in guard.log:
        if rs and cur is None:
            cur = [ts, None, sorted({r.partition(":")[2] for r in rs})]
        elif rs:                                  # 连续保护段里新加入的事件（重叠窗口）也记上，不只记第一个
            cur[2] = sorted(set(cur[2]) | {r.partition(":")[2] for r in rs})
        elif not rs and cur is not None:
            cur[1] = ts
            spans.append(cur)
            cur = None
    if cur is not None:
        cur[1] = t1 + bar_ms
        spans.append(cur)
    spans = [s for s in spans if s[0] <= t1 + bar_ms and s[1] >= t0]

    def row(res):
        a = res["acc"]
        return {"pnl": res["pnl"], "ret": res["ret"], "max_dd": res["max_dd"], "fees": a.fees, "fills": a.fills,
                "market_orders": a.market_orders}
    per = []
    for a, b, cids in spans:
        fb = sum(1 for x in base["trades"] if a <= x[0] < b)
        fp = sum(1 for x in prot["trades"] if a <= x[0] < b)
        inside = [p for ts, g, p in path if a <= ts < b]
        per.append({"cal_id": "、".join(cids), "window": [a, b], "fills_base": fb, "fills_protected": fp,
                    "max_pos_protected": max(inside) if inside else 0.0,
                    "start_pos_protected": inside[0] if inside else 0.0})
    n_ev = len({c for s in spans for c in s[2]})          # 去重后的事件数（不是连续保护段数）
    return {"base": row(base), "protected": row(prot), "blocked_fill_attempts": blocked["n"], "events": per,
            "n_events": n_ev, "n_spans": len(spans), "input_id": identity(events, results, acks),
            "attribution": "重叠事件形成一个连续保护段时，该段的成交 / 持仓只计一次，归属段内全部事件（不按事件重复累加）",
            "sample_note": "样本不足：事件次数太少，不能得出保护是否有利的结论" if n_ev < 6 else
            "事件次数仍有限，结论只适用于这段行情",
            "limits": "K 线级别回放（5 分钟）：窗口内的秒级成交顺序无法还原；采集心跳 / 日历新鲜度没有历史记录，"
                      "回放假设采集健康（不重放「控制快照过期 / 日历过期」两类保护）"}


def run(cfg, candles=None, funding=None, events=None, say=print):
    import backtest
    if candles is None:
        candles, funding, _ = backtest.load_data(cfg, log=say, need_sentiment=False)
    results = acks = None
    if events is None:
        from events_store import Store
        st = Store(os.path.join(BASE_DIR, "data", "events", "events.sqlite"))
        events = st.calendar_history()                      # 全部版本，按当时已知推进（不是最新版本）
        results = st.results_history()
        acks = st.meta("acks", {}) or {}
        st.close()
    res = grid_compare(cfg, candles, funding or [], events, results=results, acks=acks)
    out = {"created": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "symbol": cfg.get("symbol"),
           "method": method_fingerprint("events", cfg), "rule_version": R.RULE_VERSION, "window": list(R.DEFAULT_WINDOW),
           **res}
    try:
        write_latest(f"events_replay_{safe_sym(cfg)}", out)
    except Exception:
        pass
    b, p = res["base"], res["protected"]
    say(f"事件保护回放（{res['n_events']} 个事件，输入 {res['input_id']}）：原策略 {b['ret']:+.3f}%（回撤 {b['max_dd']:.2f}%），"
        f"加保护 {p['ret']:+.3f}%（回撤 {p['max_dd']:.2f}%）；保护期间挡掉 {res['blocked_fill_attempts']} 次加仓成交。"
        f"{res['sample_note']}")
    return out
