"""
研究数据层：冻结快照、数据质量、可用时间、成熟标签、时间切分、有限因子目录与训练内筛选。
纯计算 + 本地文件，不联网、不碰交易。所有机器时间都是 UTC 毫秒整数。

· 决策时间 t = 一根小时 K 线收盘的时刻（开盘时间 + 1 小时），只用 available_at <= t 的信息
· 目标：t 起未来 24 小时收益方向，按真实时间找 t+24h 那一根的收盘价；中间缺数据就没有标签（不会拿更远一行凑）
· 标签在 label_available_at = t + 24h 之后才算成熟，之前不能进训练
· 可用时间：本机实际采集时记录了接收时间的 → measured；旧历史数据 → modeled（K 线收盘 + 假设延迟），只能当历史研究证据
"""
import hashlib
import json
import math
import os

import numpy as np

H = 3_600_000
HORIZON_H = 24
MODELED_DELAY_MS = 5 * 60_000

# ---------------------------------------------------------------- 有限因子目录（不会自动生成任意公式）
CATALOG = [
    # id, 来源, 说明, 暖机小时, 最大陈旧小时
    ("fear_greed", "sentiment", "恐惧贪婪指数（反向）", 168, 26),
    ("retail_ratio", "sentiment", "散户多空人数比（反向）", 168, 3),
    ("top_trader", "sentiment", "大户多空持仓比", 168, 3),
    ("taker_flow", "sentiment", "主动买卖力量", 168, 3),
    ("oi_price", "sentiment", "持仓量 + 价格", 168, 3),
    ("funding", "sentiment", "资金费率（反向）", 168, 9),
    ("basis", "sentiment", "期现价差（反向）", 168, 3),
    ("liquidation", "sentiment", "爆仓数据（反向）", 168, 3),
    ("options_pc", "sentiment", "期权看涨 / 看跌比（反向）", 168, 9),
    ("ret_4h", "price", "过去 4 小时收益（滚动标准化）", 172, 0),
    ("ret_24h", "price", "过去 24 小时收益（滚动标准化）", 192, 0),
    ("vol_24h", "price", "过去 24 小时波动（滚动标准化）", 192, 0),
    ("ret_8h", "price", "过去 8 小时收益（预先登记的窗口变体）", 176, 0),
]
FACTOR_IDS = [c[0] for c in CATALOG]


def canon(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)


def digest(obj):
    return hashlib.sha256(canon(obj).encode()).hexdigest()[:16]


def write_atomic(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


# ---------------------------------------------------------------- 1. 原始小时价格 → 质量检查
def hourly_quality(rows, cutoff_ms, max_stale_h=3):
    """rows: [(开盘时间毫秒, 收盘价)]（可能有重复、乱序、未收盘、缺小时）。
    返回 (按小时排好、去重后的 {开盘时间: 收盘价}, 质量报告)。冲突值保留第一次出现的、并计数；不删除真实极端值。"""
    rep = {"rows": len(rows), "duplicates": 0, "conflicts": 0, "out_of_order": 0, "unclosed": 0, "bad_values": 0,
           "unit_fixed": 0, "missing_hours": 0, "reasons": []}
    out, last = {}, None
    for ts, px in rows:
        ts = int(ts)
        if ts < 10 ** 11:                                  # 秒级时间戳：统一成毫秒
            ts *= 1000
            rep["unit_fixed"] += 1
        if last is not None and ts < last:
            rep["out_of_order"] += 1
        last = ts if last is None else max(last, ts)
        if px is None or not (px > 0) or math.isinf(px):
            rep["bad_values"] += 1
            continue
        if ts + H > cutoff_ms:                              # 截点时还没收盘
            rep["unclosed"] += 1
            continue
        if ts in out:
            rep["duplicates"] += 1
            if abs(out[ts] - px) > 1e-12:
                rep["conflicts"] += 1
            continue
        out[ts] = float(px)
    if out:
        ks = sorted(out)
        rep["first"], rep["last"] = ks[0], ks[-1]
        rep["missing_hours"] = (ks[-1] - ks[0]) // H + 1 - len(ks)
        rep["coverage"] = len(ks) / ((ks[-1] - ks[0]) // H + 1)
        rep["stale_h"] = (cutoff_ms - (ks[-1] + H)) / H
        if rep["stale_h"] > max_stale_h:
            rep["reasons"].append("stale_data")
    else:
        rep["coverage"] = 0.0
        rep["reasons"].append("no_price_data")
    if rep["conflicts"]:
        rep["reasons"].append("conflicting_duplicates")
    return out, rep


# ---------------------------------------------------------------- 2. 冻结快照
def _roll_z(x, w=168):
    out = np.full(len(x), np.nan)
    for i in range(len(x)):
        seg = x[max(0, i - w + 1):i + 1]
        seg = seg[~np.isnan(seg)]
        if len(seg) >= 24 and seg.std() > 0 and not np.isnan(x[i]):
            out[i] = (x[i] - seg.mean()) / seg.std()
    return out


def build_snapshot(symbol, price_rows, factor_rows, cutoff_ms, arrivals=None, policy=None):
    """price_rows: [(开盘时间, 收盘价)]；factor_rows: {开盘时间: {因子: 值或 None}}（sentiment.compute 的结果）；
    arrivals: [本机采集完成的时间毫秒]（有的话这些时间之后的小时算 measured）。返回自包含快照 dict。"""
    pol = {"min_price_coverage": 0.95, "min_factor_coverage": 0.6, "max_stale_h": 3, **(policy or {})}
    prices, q = hourly_quality(price_rows, cutoff_ms, pol["max_stale_h"])
    if not prices:
        return {"symbol": symbol, "ok": False, "quality": q, "samples": []}
    ks = sorted(prices)
    grid = list(range(ks[0], ks[-1] + H, H))
    close = np.array([prices.get(t, np.nan) for t in grid])
    lr = np.full(len(grid), np.nan)
    lr[1:] = np.log(close[1:] / close[:-1])                   # 缺小时 → NaN，不跨缺口算收益

    def win(k, fn):
        out = np.full(len(grid), np.nan)
        for i in range(k - 1, len(grid)):
            seg = lr[i - k + 1:i + 1]
            if not np.isnan(seg).any():
                out[i] = fn(seg)
        return out
    price_f = {"ret_4h": _roll_z(win(4, np.sum)), "ret_24h": _roll_z(win(24, np.sum)),
               "vol_24h": _roll_z(win(24, np.std)), "ret_8h": _roll_z(win(8, np.sum))}
    arr = sorted(arrivals or [])
    samples = []
    for i, t in enumerate(grid):
        if np.isnan(close[i]):
            continue
        dt = t + H                                           # 决策时间 = 收盘时刻
        f = dict((factor_rows or {}).get(t) or {})
        feats = {}
        for fid, src, *_ in CATALOG:
            v = price_f[fid][i] if src == "price" else f.get(fid)
            feats[fid] = None if v is None or (isinstance(v, float) and math.isnan(v)) else float(v)
        j = next((a for a in arr if a >= dt), None) if arr else None
        basis, avail = ("measured", j) if j is not None else ("modeled", dt + MODELED_DELAY_MS)
        k = i + HORIZON_H
        lab = None
        if k < len(grid) and not np.isnan(close[k]):
            lab = float(close[k] / close[i] - 1)              # 正好 24 小时后那一根；缺了就没有标签
        samples.append({"t": dt, "close": float(close[i]), "f": feats, "available_at": avail,
                        "availability_basis": basis, "label": lab, "label_end": dt + HORIZON_H * H,
                        "label_available_at": dt + HORIZON_H * H if lab is not None else None})
    cov = {fid: sum(1 for s in samples if s["f"][fid] is not None) / len(samples) for fid in FACTOR_IDS}
    q["factor_coverage"] = cov
    q["disabled_factors"] = [k for k, v in cov.items() if v < pol["min_factor_coverage"]]
    q["no_label"] = sum(1 for s in samples if s["label"] is None)
    ok = q["coverage"] >= pol["min_price_coverage"] and "conflicting_duplicates" not in q["reasons"]
    if q["coverage"] < pol["min_price_coverage"]:
        q["reasons"].append("price_coverage_below_min")
    snap = {"symbol": symbol, "cutoff": cutoff_ms, "policy": pol, "quality": q, "ok": ok, "samples": samples,
            "horizon_h": HORIZON_H, "catalog": CATALOG}
    snap["data_hash"] = digest({"symbol": symbol, "cutoff": cutoff_ms, "samples": samples})
    snap["snapshot_id"] = f"snap-{snap['data_hash']}"
    return snap


def matured(samples, cutoff):
    """在 cutoff 时刻已经成熟的标签样本（label_available_at <= cutoff）。"""
    return [s for s in samples if s["label"] is not None and s["label_available_at"] <= cutoff]


# ---------------------------------------------------------------- 3. 时间切分（按标签真实起止清除重叠）
def purged_train(samples, test_start, gap_ms=0):
    """训练样本：标签结束时间严格早于测试开始（再留 gap），且标签已成熟（成熟时间也早于测试开始）。"""
    lim = test_start - gap_ms
    return [s for s in samples if s["label"] is not None and s["label_end"] < lim and s["label_available_at"] < lim]


def split_plan(samples, outer_folds, test_hours, holdout_hours, gap_ms=0):
    """外层滚动检验折 + 最后的保留区间。返回 {folds: [{test: [a,b), n_train, n_test}], holdout: [a,b)}；不足时 folds 为空。"""
    lab = [s for s in samples if s["label"] is not None]
    if not lab:
        return {"folds": [], "holdout": None, "reason": "no_labels"}
    end = lab[-1]["t"] + H
    ho = (end - holdout_hours * H, end) if holdout_hours else None
    folds = []
    b = ho[0] if ho else end
    for _ in range(outer_folds):
        a = b - test_hours * H
        tr = purged_train(samples, a, gap_ms)
        te = [s for s in lab if a <= s["t"] < b]
        if len(tr) < 24 * 7 or not te:
            break
        folds.append({"test": [a, b], "n_train": len(tr), "n_test": len(te)})
        b = a
    folds.reverse()
    return {"folds": folds, "holdout": list(ho) if ho else None, "gap_ms": gap_ms,
            "reason": None if len(folds) >= 2 else "too_few_folds"}


# ---------------------------------------------------------------- 4. 训练内处理器与因子筛选
def _ic(a, b):
    a, b = np.asarray(a, float), np.asarray(b, float)
    if len(a) < 10 or a.std() == 0 or b.std() == 0:
        return None
    return float(np.corrcoef(a, b)[0, 1])


def fit_processor(train, factors):
    """只用训练样本拟合：缺失填充值（中位数）、标准化 mu/sd、裁剪 ±4。缺失另有掩码列，和真实的 0 区分开。"""
    proc = {"factors": list(factors), "fill": {}, "mu": {}, "sd": {}, "mask": [], "clip": 4.0}
    for k in factors:
        v = np.array([s["f"][k] for s in train if s["f"][k] is not None], float)
        fill = float(np.median(v)) if len(v) else 0.0
        x = np.array([s["f"][k] if s["f"][k] is not None else fill for s in train], float)
        proc["fill"][k], proc["mu"][k], proc["sd"][k] = fill, float(x.mean()), float(x.std() or 1.0)
        if len(v) < len(train):
            proc["mask"].append(k)
    return proc


def transform(proc, samples):
    cols = []
    for k in proc["factors"]:
        x = np.array([s["f"][k] if s["f"][k] is not None else proc["fill"][k] for s in samples], float)
        cols.append(np.clip((x - proc["mu"][k]) / proc["sd"][k], -proc["clip"], proc["clip"]))
    for k in proc["mask"]:
        cols.append(np.array([1.0 if s["f"][k] is None else 0.0 for s in samples]))
    return np.column_stack(cols) if cols else np.zeros((len(samples), 0))


def screen_factors(train, pol, disabled=()):
    """训练内筛选：覆盖 → 常数 → 效用（|IC|）与稳定性（分块同号比例）→ 冗余（相关性分组，组内留 |IC| 最大、并列按目录顺序）
    → 数量上限。返回 (保留列表, 每个因子的记录)。规则来自冻结的 pol，不看外层检验。"""
    rec, keep = {}, []
    y = np.array([s["label"] for s in train], float)
    blocks = max(2, int(pol.get("stability_blocks", 4)))
    stats = {}
    for fid in FACTOR_IDS:
        v = [s["f"][fid] for s in train]
        cov = sum(x is not None for x in v) / max(1, len(v))
        if fid in disabled:
            rec[fid] = {"status": "insufficient_data", "reason": "快照里这个来源覆盖不足，已禁用"}
            continue
        if cov < pol.get("min_factor_coverage", 0.6):
            rec[fid] = {"status": "insufficient_data", "reason": f"训练期覆盖 {cov:.0%}"}
            continue
        x = np.array([a if a is not None else np.nan for a in v], float)
        ok = ~np.isnan(x)
        if np.nanstd(x) < 1e-12:
            rec[fid] = {"status": "rejected", "reason": "常数"}
            continue
        ic = _ic(x[ok], y[ok])
        signs = []
        for blk in np.array_split(np.where(ok)[0], blocks):
            b_ic = _ic(x[blk], y[blk]) if len(blk) >= 10 else None
            if b_ic is not None:
                signs.append(np.sign(b_ic))
        stab = (sum(1 for s in signs if ic is not None and s == np.sign(ic)) / len(signs)) if signs else 0.0
        stats[fid] = (ic, stab, x)
        if ic is None or abs(ic) < pol.get("min_abs_ic", 0.02):
            rec[fid] = {"status": "rejected", "reason": f"训练期 IC {ic if ic is None else round(ic, 4)} 太弱", "ic": ic}
        elif stab < pol.get("min_stability", 0.6):
            rec[fid] = {"status": "rejected", "reason": f"分块同号比例 {stab:.0%} 不稳定", "ic": ic, "stability": stab}
        else:
            rec[fid] = {"status": "candidate", "ic": ic, "stability": stab}
    cands = sorted([k for k in FACTOR_IDS if rec.get(k, {}).get("status") == "candidate"],
                   key=lambda k: (-abs(stats[k][0]), FACTOR_IDS.index(k)))
    thr = pol.get("max_corr", 0.8)
    for k in cands:
        dup = None
        for j in keep:
            a, b = stats[k][2], stats[j][2]
            m = ~np.isnan(a) & ~np.isnan(b)
            c = _ic(a[m], b[m]) if m.sum() >= 10 else None
            if c is not None and abs(c) >= thr:
                dup = j
                break
        if dup:
            rec[k] = dict(rec[k], status="rejected", reason=f"和 {dup} 高度相关（≥ {thr:g}），保留 |IC| 更大的 {dup}")
        elif len(keep) >= pol.get("max_factors", 6):
            rec[k] = dict(rec[k], status="rejected", reason="超过因子数量上限")
        else:
            keep.append(k)
            rec[k] = dict(rec[k], status="kept")
    return keep, rec
