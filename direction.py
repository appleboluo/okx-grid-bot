"""方向看板：把现有的几种方向判断放在一起，并且每一种都用过去的真实行情算历史命中率，说明靠不靠谱。

只读：读 5 分钟 K 线归档（data/archive/kline_<SYM>_5m.csv，只追加；没有归档时读回测缓存 data/cache_<SYM>_5m.csv）、模拟盘的信号记录（logs/signals_demo_<SYM>.csv）、
事件发布后币价反应（data/research/event_reactions.jsonl）、事件日历快照。不下单、不改任何参数。

判断方法：
  · 趋势：1 小时 K 线 EMA20 / EMA50 + ADX（和网格的趋势过滤同一套指标）。ADX 低于阈值 = 震荡、不给方向
  · 多因子 / 模型：模拟盘每小时记下的「建议方向」
历史命中率：只用当时已经收盘的数据做判断，再看之后 4 小时 / 24 小时的真实涨跌；样本按间隔取、不重叠
（每 4 小时取一次判断看之后 4 小时，每 24 小时取一次看之后 24 小时），避免同一段行情被重复计数。
靠不靠谱：样本少于 20 → 不能下结论；命中率和 50% 的差别统计上不显著 → 和抛硬币差不多；
显著高于 50% → 有一定依据；显著低于 50% → 反着灵，不要照做。显著性按两点收紧（2026-11-10 审查）：
  · 样本相关：趋势判断会连续多次同方向，相邻样本的对错也相关，按独立抛硬币算会高估把握。
    按命中序列的一阶自相关 ρ 把样本数折成有效样本数 n×(1−ρ)/(1+ρ)（ρ ≤ 0 不折）再做检验（近似）
  · 多次比较：同时看 币种数 × 2 种判断 × 2 个周期 组结果，碰巧有一两组「显著」很正常。
    门槛按组数做 Bonferroni 修正：p < 0.05 / 组数 才算显著
「综合方向」只采用「有一定依据」的判断；一个都没有就明确写「没有可靠方向」。
"""
import csv
import json
import math
import os
import time
from datetime import datetime

import indicators as ind
from common import BASE_DIR, safe_sym

DATA = os.path.join(BASE_DIR, "data")
LOGS = os.path.join(BASE_DIR, "logs")
H = 3_600_000
HORIZONS = (4, 24)            # 小时
MIN_N = 20
_CACHE = {"t": 0, "key": None, "v": None}


def _archive_rows(sym):
    import kline_archive
    return kline_archive.load(sym, "5m", os.path.join(DATA, "archive"))


def hourly(sym):
    """5 分钟 K 线（归档优先）合成 1 小时（只留已经收盘的小时）"""
    rows = _archive_rows(sym)                      # 有归档就用归档（只追加、不截断，结果可复现）；没有再读缓存
    if not rows:
        p = os.path.join(DATA, f"cache_{safe_sym(sym)}_5m.csv")
        try:
            with open(p, encoding="utf-8") as f:
                for r in csv.reader(f):
                    try:
                        rows.append([int(float(r[0])), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])])
                    except (ValueError, IndexError):
                        continue                    # 表头 / 写了一半的行
        except FileNotFoundError:
            return []
    rows.sort()
    hs = ind.aggregate(rows, H)
    now = time.time() * 1000
    return [h for h in hs if h[0] + H <= min(now, rows[-1][0] + 5 * 60_000)] if rows else []


def trend_dirs(hs, adx_thr=25.0):
    """每根小时线收盘时的趋势判断：1 上涨 / -1 下跌 / 0 震荡（ADX 不够），以及 ADX"""
    closes = [h[4] for h in hs]
    fast, slow = ind.ema(closes, 20), ind.ema(closes, 50)
    _, adx = ind.atr_adx(hs, 14)
    out = []
    for i in range(len(hs)):
        if fast[i] is None or slow[i] is None or adx[i] is None:
            out.append((None, None))
            continue
        d = (1 if fast[i] > slow[i] else -1) if adx[i] >= adx_thr else 0
        out.append((d, adx[i]))
    return out


def binom_p(hit, n):
    """双侧二项检验（正态近似 + 连续性修正）：命中率和 50% 的差别是不是偶然"""
    if n == 0:
        return 1.0
    z = (abs(hit - n / 2) - 0.5) / math.sqrt(n / 4)
    return min(1.0, math.erfc(max(z, 0) / math.sqrt(2)))


def n_effective(hits):
    """命中序列（1 对 / 0 错，按时间顺序）的有效样本数：一阶自相关为正时按 n×(1−ρ)/(1+ρ) 折算"""
    n = len(hits)
    if n < 3:
        return float(n), 0.0
    m = sum(hits) / n
    var = sum((h - m) ** 2 for h in hits)
    if var <= 0:
        return float(n), 0.0                        # 全对 / 全错：没有可估的相关
    rho = sum((hits[i] - m) * (hits[i + 1] - m) for i in range(n - 1)) / var
    rho = max(-0.99, min(0.99, rho))
    return (n * (1 - rho) / (1 + rho) if rho > 0 else float(n)), rho


def verdict(hit, n, n_eff=None, m=1):
    """n_eff = 有效样本数（样本相关时小于 n）；m = 同时比较的组数（Bonferroni）"""
    if n < MIN_N:
        return {"level": "info", "text": f"样本太少（{n} 次），不能下结论"}
    rate = hit / n
    ne = min(float(n), max(1.0, n_eff if n_eff is not None else n))
    p = binom_p(rate * ne, ne)
    alpha = 0.05 / max(1, m)
    if p >= alpha:
        if binom_p(hit, n) < 0.05:
            return {"level": "warn", "p": p, "alpha": alpha,
                    "text": f"命中 {rate:.0%}（{n} 次），单看像有规律，但考虑样本相关和多组同时比较后不显著"}
        return {"level": "warn", "p": p, "alpha": alpha, "text": f"命中 {rate:.0%}（{n} 次），和抛硬币差不多"}
    if rate > 0.5:
        return {"level": "good", "p": p, "alpha": alpha, "text": f"命中 {rate:.0%}（{n} 次），有一定依据"}
    return {"level": "bad", "p": p, "alpha": alpha, "text": f"命中 {rate:.0%}（{n} 次），反着灵，不要照做"}


def track(points, closes_at, horizon_h, m=1):
    """points = [(判断可用时刻毫秒, 方向 ±1 / 0)]；不重叠地取样，看之后 horizon 小时。返回命中统计"""
    hit = n = 0
    rets, hits = [], []
    last = None
    for t, d in sorted(points):
        if not d or (last is not None and t - last < horizon_h * H):
            continue
        p0, p1 = closes_at(t), closes_at(t + horizon_h * H)
        if p0 is None or p1 is None:
            continue
        r = d * (p1 / p0 - 1)
        n += 1
        hit += r > 0
        hits.append(1 if r > 0 else 0)
        rets.append(r)
        last = t
    n_eff, rho = n_effective(hits)
    out = {"n": n, "hit": hit, "rate": hit / n if n else None, "mean": sum(rets) / n if n else None,
           "n_eff": round(n_eff, 1), "rho": round(rho, 3)}
    out["verdict"] = verdict(hit, n, n_eff, m)
    return out


def _closes_lookup(hs):
    m = {h[0] + H: h[4] for h in hs}          # 小时线收盘时刻 → 收盘价

    def at(t):
        return m.get(int(t) // H * H)
    return at


def _local_ms(text):
    """旧记录里不带时区的本地时间文本（有没有秒都认）；读不出返回 None"""
    for f in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return int(datetime.strptime(str(text or ""), f).timestamp() * 1000)
        except ValueError:
            continue
    return None


def model_signals(sym):
    """模拟盘信号记录：[(可用时刻毫秒, 方向, 原始分, 信心, 记录时间文本)]，同一小时只留第一条
    （第一条 = 这一小时的数据刚出来时交易实际采用的判断；后面的只是重算）。
    读 signals2_*（带 UTC 毫秒时间戳，优先）和旧的 signals_*（时间不带时区，按服务器本地时间读）。"""
    by_hour = {}
    for name, utc in ((f"signals_demo_{safe_sym(sym)}.csv", False), (f"signals2_demo_{safe_sym(sym)}.csv", True)):
        try:
            with open(os.path.join(LOGS, name), encoding="utf-8-sig") as f:
                for r in csv.DictReader(f):
                    try:
                        if utc and str(r.get("数据截止UTC毫秒") or "").isdigit():
                            cut, t = int(r["数据截止UTC毫秒"]), int(r.get("信号时间UTC毫秒") or 0)
                        else:
                            cut = int(datetime.strptime(r["数据截止（最后一根小时线）"], "%Y-%m-%d %H:%M").timestamp() * 1000)
                            t = _local_ms(r.get("信号时间")) or cut + H
                    except (KeyError, ValueError, TypeError):
                        continue
                    d = {"做多": 1, "做空": -1}.get(r.get("建议方向"), 0)
                    k = cut + H
                    if k not in by_hour or t < by_hour[k][5]:
                        by_hour[k] = (k, d, r.get("原始分"), r.get("模型信心"), r.get("信号时间"), t)
        except FileNotFoundError:
            continue
    return [by_hour[k][:5] for k in sorted(by_hour)]


def coverage(points):
    """信号覆盖：有记录的小时数、应有的小时数（第一条到最后一条）、最长的几段缺口"""
    ts = sorted(p[0] for p in points)
    if not ts:
        return {"hours": 0, "span": 0, "gaps": []}
    gaps = [(a, b, (b - a) // H - 1) for a, b in zip(ts, ts[1:]) if b - a > H]
    gaps.sort(key=lambda g: -g[2])
    return {"hours": len(ts), "span": (ts[-1] - ts[0]) // H + 1, "missing": sum(g[2] for g in gaps),
            "gaps": [{"from": a + H, "to": b, "hours": n} for a, b, n in gaps[:5]]}


DIR_CN = {1: "偏涨", -1: "偏跌", 0: "震荡 / 不明", None: "数据不足"}


def symbol_board(sym, cfg=None, m=None):
    """m = 同时比较的组数；单独看一个币种时 = 2 种判断 × 周期数"""
    m = m or 2 * len(HORIZONS)
    adx_thr = float(((cfg or {}).get("trend") or {}).get("adx_threshold", 25))
    hs = hourly(sym)
    out = {"symbol": sym, "bars": len(hs)}
    if len(hs) < 80:
        out["error"] = "K 线缓存不够（回测还没跑过这个币种）"
        return out
    at = _closes_lookup(hs)
    last = hs[-1]
    out["price"], out["as_of"] = last[4], last[0] + H
    for k, hours in (("chg_24h", 24), ("chg_7d", 168)):
        p0 = at(last[0] + H - hours * H)
        out[k] = last[4] / p0 - 1 if p0 else None
    tds = trend_dirs(hs, adx_thr)
    d_now, adx_now = tds[-1]
    tpts = [(hs[i][0] + H, tds[i][0]) for i in range(len(hs)) if tds[i][0] is not None]
    out["trend"] = {"dir": d_now, "label": DIR_CN.get(d_now), "adx": adx_now, "adx_thr": adx_thr,
                    "days": round(len(hs) / 24),
                    "track": {str(h): track(tpts, at, h, m) for h in HORIZONS}}
    sig = model_signals(sym)
    if sig:
        t, d, raw, conf, when = sig[-1]
        fresh = time.time() * 1000 - t < 3 * H
        out["model"] = {"dir": d if fresh else None, "label": DIR_CN.get(d) if fresh else "信号已过时（模拟盘没在跑？）",
                        "raw": raw, "confidence": conf, "at": t,
                        "since": sig[0][0], "coverage": coverage(sig),
                        "track": {str(h): track([(s[0], s[1]) for s in sig], at, h, m) for h in HORIZONS}}
    # 综合：只采用 4 小时历史「有一定依据」的判断
    used = []
    for k in ("trend", "model"):
        s = out.get(k)
        if s and s.get("dir") and s["track"]["4"]["verdict"]["level"] == "good":
            used.append((k, s["dir"]))
    if not used:
        out["overall"] = {"dir": None, "level": "info",
                          "text": "没有可靠方向：现有判断的历史命中率都不足以采信，只能当作参考"}
    elif len({d for _, d in used}) > 1:
        out["overall"] = {"dir": None, "level": "warn", "text": "有依据的判断互相矛盾，方向不明"}
    else:
        d = used[0][1]
        names = "、".join({"trend": "趋势", "model": "多因子模型"}[k] for k, _ in used)
        out["overall"] = {"dir": d, "level": "good",
                          "text": f"{DIR_CN[d]}（依据：{names}；只是概率上略有优势，不保证）"}
    return out


def events_part(now_ms=None):
    now_ms = now_ms or time.time() * 1000
    out = {}
    try:
        with open(os.path.join(DATA, "control", "events_control.json"), encoding="utf-8") as f:
            cal = json.load(f).get("calendar") or []
        nxt = [c for c in cal if c.get("scheduled_at", 0) > now_ms and c.get("status") != "canceled"]
        out["next"] = min(nxt, key=lambda c: c["scheduled_at"]) if nxt else None
    except (OSError, ValueError):
        out["next"] = None
    try:
        import event_reactions as ER
        rows = ER.recent(os.path.join(DATA, "research", "event_reactions.jsonl"), 100000)
        out["reactions"] = ER.summary(rows)
        out["latest"] = rows[:4]
    except Exception as e:
        out["error"] = str(e)[:150]
    return out


def board(syms, cfg=None, ttl=120):
    key = tuple(syms)
    if _CACHE["key"] == key and time.time() - _CACHE["t"] < ttl:
        return _CACHE["v"]
    m = max(1, len(syms)) * 2 * len(HORIZONS)       # 页面上同时比较的组数（按最多可能的组数，偏保守）
    try:
        import symbols as _sy
        kinds = {s: _sy.kind_of(s) for s in syms}
    except Exception:
        kinds = {}
    v = {"t": time.time() * 1000, "symbols": [dict(symbol_board(s, cfg, m), kind=kinds.get(s, "crypto")) for s in syms],
         "events": events_part(),
         "method": {"min_n": MIN_N, "horizons": HORIZONS, "tests": m, "alpha": 0.05 / m}}
    _CACHE.update(t=time.time(), key=key, v=v)
    return v
