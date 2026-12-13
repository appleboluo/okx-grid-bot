"""回测：用欧易历史 K 线 + 历史资金费率，模拟策略表现（含手续费、滑点、资金费）。"""
import bisect
import copy
import csv
import math
import os
from datetime import datetime

import indicators as ind_mod
from common import BASE_DIR, ConfigError, check_position_limit, coin_of, dwidth, pad, strategy_fingerprint, method_fingerprint, write_latest, safe_sym
import sentiment as sent_mod
from sim_core import SimAccount, SimCore  # noqa: F401



# ====================================================================== 数据
def _save(path, header, rows):
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    os.replace(tmp, path)


def _load(path):
    with open(path, encoding="utf-8") as f:
        r = csv.reader(f)
        next(r)
        return [[float(v) for v in x] for x in r if x]


def warmup_ms(cfg):
    t = cfg.get("trend", {})
    bars = max(int(t.get("ema_slow", 50)), 3 * int(t.get("adx_period", 14)),
               int(cfg.get("grid", {}).get("atr_period", 14)) * 2) + 5
    return bars * ind_mod.tf_to_ms(t.get("timeframe", "1h"))


def load_data(cfg, log=print, need_sentiment=None):
    """返回 (K线列表, 资金费率列表, 因子数据)。
    need_sentiment：是否需要因子数据（参数优化里有候选打开多因子时为 True）；默认看配置里的开关。"""
    bt = cfg.get("backtest", {})
    need = sent_on(cfg) if need_sentiment is None else need_sentiment
    if bt.get("data_file"):
        path = bt["data_file"] if os.path.isabs(bt["data_file"]) else os.path.join(BASE_DIR, bt["data_file"])
        if not os.path.exists(path):
            raise ConfigError(f"找不到数据文件 {path}")
        candles = [[int(r[0])] + r[1:6] for r in _load(path)]
        fpath = path.replace(".csv", "_funding.csv")
        funding = [(int(r[0]), r[1]) for r in _load(fpath)] if os.path.exists(fpath) else []
        log(f"使用本地数据：{len(candles)} 根 K 线，{len(funding)} 条资金费率记录")
        store = sent_mod.load_store(str(cfg.get("symbol", "")).upper()) if need else None
        return candles, funding, store

    from exchange import PublicOKX
    okx = PublicOKX(cfg)
    try:
        m = okx.ex.market(okx.symbol)
        CONTRACTS[okx.inst_id] = {"ctval": float(m.get("contractSize") or 0),
                                  "lot": float((m.get("precision") or {}).get("amount") or 0),
                                  "min": float(((m.get("limits") or {}).get("amount") or {}).get("min") or 0)}
    except Exception:
        pass
    tf = bt.get("timeframe", "5m")
    days = int(bt.get("days", 60))
    tf_ms = ind_mod.tf_to_ms(tf)
    now = okx.ex.milliseconds()
    since = now - days * 86_400_000 - warmup_ms(cfg)
    # 增量缓存：本地已有的 K 线不再重下，只补最新的（实时模式下每几分钟回测一次也很快）
    cache = os.path.join(BASE_DIR, "data", f"cache_{okx.inst_id}_{tf}.csv")
    rows = {}
    if os.path.exists(cache):
        rows = {int(r[0]): [int(r[0])] + r[1:6] for r in _load(cache)}
        rows = {k: v for k, v in rows.items() if k >= since}
    if rows and min(rows) <= since + tf_ms:
        cur = max(rows) - 2 * tf_ms                     # 最后两根重下一次（可能当时还没收盘）
        log(f"使用本地缓存 {len(rows)} 根 {tf} K 线，补下载最新部分...")
    else:
        rows = {}
        cur = since
        log(f"正在下载 {okx.inst_id} 最近 {days} 天的 {tf} K 线（另加指标预热数据）...")
    while cur < now:
        batch = okx.fetch_ohlcv(tf, cur, 100)
        if not batch:
            break
        for r in batch:
            rows[r[0]] = r[:6]
        nxt = batch[-1][0] + tf_ms
        if nxt <= cur:
            break
        cur = nxt
        if log is print:
            print(f"\r  已下载 {len(rows)} 根", end="", flush=True)
    if log is print:
        print()
    candles = [rows[k] for k in sorted(rows) if k + tf_ms <= now]
    if len(candles) < 100:
        raise ConfigError("下载到的数据太少，无法回测")
    have = (candles[-1][0] - candles[0][0]) / 86_400_000
    if have < days - 1:                                # 美股永续 2026-03 才上线，新币也一样：明确提示，不静默降级
        log(f"  ⚠️ {okx.inst_id} 只有约 {have:.0f} 天的 K 线（设定 {days} 天 + 指标预热）：回测 / 参数优化的样本比设定的少，"
            f"结论要打折扣")
    fcache = cache.replace(".csv", "_funding.csv")
    old_f = {int(r[0]): r[1] for r in _load(fcache)} if os.path.exists(fcache) else {}
    old_f = {k: v for k, v in old_f.items() if k >= since}
    try:
        if old_f and min(old_f) <= since + 8 * 3_600_000:
            new = okx.funding_history(max(old_f) - 3_600_000)
        else:
            log("正在下载历史资金费率...")
            new = okx.funding_history(since)
        old_f.update(dict(new))
        funding = sorted(old_f.items())
    except Exception as e:
        log(f"  资金费率下载失败，回测将不计资金费：{str(e)[:100]}")
        funding = sorted(old_f.items())
    if funding and funding[0][0] > candles[0][0] + 3 * 86_400_000:
        log(f"  注意：欧易只提供最近约 3 个月的资金费率，更早的部分不计资金费")

    os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)
    _save(cache, ["timestamp", "open", "high", "low", "close", "volume"], candles)
    _save(fcache, ["timestamp", "rate"], funding)
    try:                                               # 只追加、不截断的归档（研究和方向看板读它；缓存继续滚动）
        import kline_archive
        kline_archive.append(okx.inst_id, tf_ms, candles, tf)
    except Exception as e:
        log(f"  K 线归档写入失败（不影响回测）：{str(e)[:100]}")
    log(f"K 线 {len(candles)} 根（缓存在 {cache}），资金费率 {len(funding)} 条")
    store = sent_mod.update_store(cfg, okx.ex, log=log) if need else None
    return candles, funding, store


def sent_on(cfg):
    return bool((cfg.get("sentiment") or {}).get("enabled", False))


def prepare_sentiment(cfg, candles, funding, store):
    """算出整个回测期每小时的综合多空倾向分。"""
    if not sent_on(cfg) or store is None:
        return None, None
    store = dict(store)
    if not store.get("funding") and funding:
        store["funding"] = {t: [r] for t, r in funding}
    h1 = ind_mod.aggregate(candles, 3_600_000)
    hourly = [(k[0], k[4]) for k in h1[:-1]]
    return sent_mod.compute(store, hourly, cfg), hourly


CONTRACTS = {}       # 币种 -> {ctval, lot, min}：下载数据时从欧易合约规格取得；没有时按目标数量（合成数据测试）


def contract_qty(cfg, qty_coin):
    """按合约面值和数量步长向下取整后的真实每格数量（币）。不足最小下单量时报错，而不是假装能下单。"""
    sp = CONTRACTS.get(str(cfg.get("symbol", "")).upper())
    if not sp or not sp.get("ctval"):
        return qty_coin
    lot = sp.get("lot") or 1
    n = math.floor(qty_coin / sp["ctval"] / lot + 1e-9) * lot
    if n < (sp.get("min") or lot) - 1e-12:
        raise ConfigError(f"每格金额太小：按合约规格最少 {sp.get('min') or lot:g} 张（约 "
                          f"{(sp.get('min') or lot) * sp['ctval']:g} 币），请调大 usdt_per_grid")
    return n * sp["ctval"]


def prepare(cfg, candles):
    """预先算好大周期指标。返回 (每根小K线对应的'已收盘大K线指标'下标列表, 指标列表)。"""
    tf_ms = ind_mod.tf_to_ms(cfg.get("trend", {}).get("timeframe", "1h"))
    htf = ind_mod.aggregate(candles, tf_ms)
    inds = ind_mod.compute(htf, cfg)
    pos_of = {k[0]: j for j, k in enumerate(htf)}
    # 第 i 根小 K 线开盘时，已经收盘的最新大 K 线下标 = 所在大K线下标 - 1
    last_closed = [pos_of[c[0] // tf_ms * tf_ms] - 1 for c in candles]
    return last_closed, inds


# ====================================================================== 回测主体
def simulate(cfg, candles, funding, prep, start=0, end=None, record=True, sent=None):
    last_closed, inds = prep
    end = len(candles) if end is None else end
    need_ind = cfg.get("trend", {}).get("enabled", True) or cfg.get("grid", {}).get("range_mode", "atr") == "atr"

    # 等指标预热完成再开始
    while need_ind and start < end and (last_closed[start] < 0 or inds[last_closed[start]] is None):
        start += 1
    if end - start < 50:
        raise ConfigError("有效数据太少（指标需要预热），请增加回测天数")

    p0 = candles[start][1]
    qty_target = float(cfg["grid"].get("usdt_per_grid", 20)) / p0
    qty = contract_qty(cfg, qty_target)
    core = SimCore(cfg, qty, record=record)
    eng, acc = core.eng, core.acc
    capital = core.capital
    fi = bisect.bisect_right([f[0] for f in funding], candles[start][0])
    core.last_rate = funding[fi - 1][1] if fi > 0 else 0.0
    core.start(p0, candles[start][0],
               inds[last_closed[start]] if last_closed[start] >= 0 else None,
               sent_mod.score_at(sent, candles[start][0]) if sent is not None else None)
    first_plan = (eng.plan.lower, eng.plan.upper, eng.plan.n)

    curve = []
    trend_bars = 0
    cur_bar = last_closed[start]
    session_rule = stock_session_rule(cfg)
    blocked_bars = 0

    for ci in range(start, end):
        ts, o, h, l, c, _ = candles[ci]
        if session_rule:                                 # 美股永续：休市规则 / 股票事件 → 这根 K 线里只允许减仓
            eng.session_block = session_rule(ts)
            blocked_bars += bool(eng.session_block)
        # 大周期 K 线收盘 → 趋势判断 + 情绪倾向
        if last_closed[ci] != cur_bar:
            cur_bar = last_closed[ci]
            core.bar(inds[cur_bar], o, ts)
            if sent is not None:
                core.sentiment(sent_mod.score_at(sent, ts), o, ts)
        # 资金费（正费率：多头付钱给空头）
        while fi < len(funding) and funding[fi][0] <= ts:
            core.funding(funding[fi][1], o)
            fi += 1
        # 按 K 线内价格路径撮合
        path = [o, l, h, c] if c >= o else [o, h, l, c]
        for a, b in zip(path, path[1:]):
            if not core.segment(a, b, ts):
                break

        if eng.regime != "range":
            trend_bars += 1
        eq = acc.equity(c)
        if record:
            pl = eng.plan
            curve.append((ts, c, eq, pl.lower if pl else None, pl.upper if pl else None, eng.regime))
        if core.stop_reason:
            break

    last_close = candles[min(ci, end - 1)][4]
    final = acc.equity(last_close)
    return {
        "acc": acc, "engine": eng, "trades": core.trades, "curve": curve, "events": core.events,
        "stop_reason": core.stop_reason, "max_dd": acc.max_dd * 100, "final": final,
        "pnl": final - capital, "ret": (final - capital) / capital * 100, "capital": capital,
        "start": start, "end_idx": ci, "trend_pct": trend_bars / max(1, ci - start + 1) * 100,
        "first_plan": first_plan, "qty": qty, "qty_target": qty_target, "p0": p0, "p1": last_close,
        "margin_rejects": core.acc.margin_rejects,
        "session_blocked_pct": blocked_bars / max(1, ci - start + 1) * 100 if session_rule else None,
    }


def stock_session_rule(cfg):
    """美股永续品种：返回 ts → 'no_add' / None（回测把「暂停挂新单」也按只减仓处理，见 CLAUDE.md）；加密币返回 None"""
    if cfg.get("asset") != "stock":
        return None
    import tradfi
    events = tradfi.load_events(tradfi.events_path(os.path.join(BASE_DIR, "data", "control")))
    sym, cache = cfg.get("symbol"), {}

    def rule(ts):
        k = ts // 900_000                                 # 同一个 15 分钟内结果相同（时段边界都在整点 / 半点）
        if k not in cache:
            act, _ = tradfi.action(ts, cfg, events, sym)
            cache[k] = None if act == "normal" else "no_add"
        return cache[k]
    return rule


def stock_summary(cfg, candles, res, days_wanted):
    """美股永续回测附加信息：实际历史天数、周末跳空分布、休市规则下只减仓的时间占比"""
    if cfg.get("asset") != "stock" or not candles:
        return None
    import tradfi
    have = (candles[-1][0] - candles[0][0]) / 86_400_000
    return {"history_days": have, "days_wanted": days_wanted, "short_history": have < days_wanted - 1,
            "session_rules": tradfi.rules(cfg), "blocked_pct": res.get("session_blocked_pct"),
            "weekend_gaps": tradfi.gap_summary(tradfi.weekend_gaps(candles)),
            "open_moves": tradfi.open_summary(tradfi.open_moves(candles))}


def baseline_cfg(cfg):
    """基础网格（升级前的逻辑）：不过滤趋势、不跟随、不看资金费、固定百分比区间。"""
    b = copy.deepcopy(cfg)
    b.setdefault("trend", {})["enabled"] = False
    b.setdefault("follow", {})["enabled"] = False
    b.setdefault("funding", {})["enabled"] = False
    b["grid"]["range_mode"] = "pct"
    return b


# ====================================================================== 报告
def make_chart(res, path):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.dates import DateFormatter
    except ImportError:
        return None
    cv = res["curve"]
    if not cv:
        return None
    t = [datetime.fromtimestamp(x[0] / 1000) for x in cv]
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(13, 7.5), sharex=True, gridspec_kw={"height_ratios": [3, 2]})
    ax1.plot(t, [x[1] for x in cv], color="#2563eb", lw=0.9, label="Price")
    ax1.plot(t, [x[3] for x in cv], color="#9ca3af", lw=0.8, ls="--", label="Grid range")
    ax1.plot(t, [x[4] for x in cv], color="#9ca3af", lw=0.8, ls="--")
    # 趋势时段着色
    colors = {"up": "#16a34a", "down": "#dc2626"}
    seg_start = None
    for k in range(len(cv) + 1):
        rg = cv[k][5] if k < len(cv) else "range"
        prev = cv[k - 1][5] if k > 0 else "range"
        if rg != prev:
            if prev != "range" and seg_start is not None:
                ax1.axvspan(t[seg_start], t[k - 1], color=colors[prev], alpha=0.08)
            seg_start = k if rg != "range" else None
    ax1.set_title("Price & grid range  (green/red shading = up/down trend detected)")
    ax1.legend(loc="upper left", fontsize=8)
    ax2.plot(t, [x[2] for x in cv], color="#059669", lw=1.2, label="Upgraded")
    if res.get("baseline_curve"):
        bc = res["baseline_curve"]
        ax2.plot([datetime.fromtimestamp(x[0] / 1000) for x in bc], [x[2] for x in bc],
                 color="#f59e0b", lw=1, label="Basic grid")
    ax2.axhline(res["capital"], color="#6b7280", lw=0.8, ls=":")
    ax2.set_title("Account equity (USDT)")
    ax2.legend(loc="upper left", fontsize=8)
    ax2.xaxis.set_major_formatter(DateFormatter("%m-%d"))
    for ax in (ax1, ax2):
        ax.grid(alpha=0.2)
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def print_sensitivity(cfg, candles, funding, prep, sent, start, levels=(0, 0.02, 0.05, 0.1)):
    """成交质量敏感度：同一策略在「成交越来越难」时收益怎么变。"""
    cur = float(cfg.get("backtest", {}).get("fill_through_pct", 0) or 0)
    print("\n  成交质量敏感度（实盘排队成交比模拟盘难，看策略能扛多差的成交）")
    print("  " + pad("穿价要求", 12) + pad("收益", 12, True) + pad("回撤", 9, True) + pad("网格成交", 10, True) + "   说明")
    rows = []
    for lvl in levels:
        c = copy.deepcopy(cfg)
        c["backtest"]["fill_through_pct"] = lvl
        r = simulate(c, candles, funding, prep, start=start, record=False, sent=sent)
        rows.append((lvl, r))
        note = {0: "理想成交（接近模拟盘）", 0.02: "适中", 0.05: "保守", 0.1: "很差的成交"}.get(lvl, "")
        if abs(lvl - cur) < 1e-9:
            note += " ← 你当前设置"
        print("  " + pad(f"{lvl:g}%", 12) + pad(f"{r['ret']:+.2f}%", 12, True) + pad(f"{r['max_dd']:.2f}%", 9, True)
              + pad(r["acc"].fills, 10, True) + f"   {note}")
    ok = [lvl for lvl, r in rows if r["ret"] > 0]
    if not ok:
        verdict = "任何成交条件下都不赚钱。"
    elif max(ok) >= 0.05:
        verdict = "成交变差时依然赚钱，策略对执行质量不敏感，比较稳健。"
    elif min(ok) == 0 and len(ok) == 1:
        verdict = "⚠️ 只在理想成交下赚钱。模拟盘可能显示赚钱，但实盘很可能亏，不建议上实盘。"
    else:
        verdict = "成交稍差还能赚，再差就亏了。实盘收益大概率比模拟盘低，请用小资金验证。"
    print("  → " + verdict)
    return {"current": cur, "verdict": verdict,
            "rows": [{"level": lvl, "ret": r["ret"], "max_dd": r["max_dd"], "fills": r["acc"].fills} for lvl, r in rows]}


def no_sentiment_cfg(cfg):
    c = copy.deepcopy(cfg)
    c.setdefault("sentiment", {})["enabled"] = False
    return c


def summary_row(res):
    a = res["acc"]
    return {
        "收益": f"{res['pnl']:+,.2f} USDT ({res['ret']:+.2f}%)",
        "最大回撤": f"{res['max_dd']:.2f}%",
        "网格成交": f"{a.fills} 次",
        "手续费": f"-{a.fees:,.2f}",
        "资金费": f"{-a.funding:+,.2f}",
        "重建/暂停": f"{res['engine'].stats['rebuild']} / {res['engine'].stats['pause'] + res['engine'].stats['flatten'] + res['engine'].stats.get('follow', 0)}",
        "情绪换向": f"{res['engine'].stats['rebias']} 次",
        "提前停止": res["stop_reason"] or "无",
    }


def _thin(curve, n=600):
    step = max(1, len(curve) // n)
    out = curve[::step]
    if curve and out[-1] is not curve[-1]:
        out.append(curve[-1])
    return out


def _latest_json(cfg, res, base, cols, sens, sent, ev_rows, tpath, chart):
    import sentiment as sm
    def col(name, r):
        a, st = r["acc"], r["engine"].stats
        return {"name": name, "pnl": r["pnl"], "ret": r["ret"], "max_dd": r["max_dd"], "fills": a.fills,
                "fees": a.fees, "funding": -a.funding, "rebuild": st["rebuild"],
                "pause": st["pause"] + st["flatten"] + st.get("follow", 0), "rebias": st["rebias"], "stop": r["stop_reason"] or ""}
    trades = sorted(res["trades"], key=lambda t: t[0])
    return {
        "created": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "symbol": cfg.get("symbol"),
        "fingerprint": strategy_fingerprint(cfg), "method": method_fingerprint("backtest", cfg),
        "start": res["curve"][0][0] if res["curve"] else None, "end": res["curve"][-1][0] if res["curve"] else None,
        "capital": res["capital"], "p0": res["p0"], "p1": res["p1"], "trend_pct": res["trend_pct"],
        "plan": list(res["first_plan"]), "qty": res["qty"], "qty_target": res.get("qty_target"),
        "margin_rejects": res.get("margin_rejects", 0), "with_sentiment": bool(sent),
        "trend_on": bool((cfg.get("trend") or {}).get("enabled", True)),
        "columns": [col(n, r) for n, r in cols],
        "curve": [[c[0], c[2], c[1]] for c in _thin(res["curve"])],
        "baseline_curve": [[c[0], c[2]] for c in _thin(base["curve"])],
        "events": [[t, txt] for t, txt in res["events"][:300]],
        "trades": [[t[0]] + [round(x, 6) if isinstance(x, float) else x for x in t[1:]] for t in trades[-500:]],
        "trade_count": len(trades), "sensitivity": sens,
        "evaluation": [dict(r, name=sm.FACTORS[r["key"]][0] if r["key"] in sm.FACTORS else r["key"]) for r in ev_rows]
        if ev_rows else None,
        "trades_csv": tpath, "chart": chart, "stock": res.get("stock"),
    }


def run_backtest(cfg, candles=None, funding=None, store=None):
    if candles is None:
        candles, funding, store = load_data(cfg)
    funding = funding or []
    prep = prepare(cfg, candles)
    sent, hourly = prepare_sentiment(cfg, candles, funding, store)
    if sent_on(cfg) and (sent is None or all(v is None for v in sent["score"])):
        print("⚠️ 没有可用的情绪数据，本次回测不含情绪判断")
        sent = None
    res = simulate(cfg, candles, funding, prep, sent=sent)
    cols = [("升级版+情绪" if sent else "升级版", res)]
    if sent:
        cols.append(("不含情绪", simulate(no_sentiment_cfg(cfg), candles, funding, prep, start=res["start"])))
    base = simulate(baseline_cfg(cfg), candles, funding, prep, start=res["start"])
    cols.append(("基础网格", base))
    res["baseline_curve"] = base["curve"]
    coin = coin_of(cfg)
    eng, acc = res["engine"], res["acc"]

    check_position_limit(eng, res["p0"], cfg)
    lo, up, n = res["first_plan"]
    res["stock"] = stock_summary(cfg, candles, res, int((cfg.get("backtest") or {}).get("days", 60)))
    if res["stock"]:
        st = res["stock"]
        g = st["weekend_gaps"] or {}
        print(f"  美股永续：K 线实际覆盖 {st['history_days']:.0f} 天" +
              (f"（少于设定的 {st['days_wanted']} 天，结果的样本偏少）" if st["short_history"] else "") +
              f"；休市规则下只减仓的时间 {st['blocked_pct'] or 0:.0f}%" +
              (f"；周末跳空 {g['n']} 次，绝对值中位 {g['median_abs'] * 100:.2f}%、最大 {g['max_abs'] * 100:.2f}%" if g else ""))
        om = st.get("open_moves") or {}
        for k, cn in (("after_closed", "休市后第一天"), ("normal", "普通交易日")):
            if om.get(k):
                print(f"    开盘前后（09:25 → 09:45 美东）{cn} {om[k]['n']} 天：绝对值中位 {om[k]['median_abs'] * 100:.2f}%、"
                      f"P90 {om[k]['p90_abs'] * 100:.2f}%、最大 {om[k]['max_abs'] * 100:.2f}%")

    out_dir = os.path.join(BASE_DIR, "backtest_results")
    os.makedirs(out_dir, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    tpath = os.path.join(out_dir, f"trades_{stamp}.csv")
    with open(tpath, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["时间", "类型", "价格", "数量", "成交后持仓", "累计盈亏USDT"])
        rows = [(r[0], r) for r in res["trades"]] + [(e[0], [e[0], e[1], "", "", "", ""]) for e in res["events"]]
        for _, r in sorted(rows, key=lambda x: x[0]):
            w.writerow([datetime.fromtimestamp(r[0] / 1000).strftime("%Y-%m-%d %H:%M")] +
                       [round(x, 6) if isinstance(x, float) else x for x in r[1:]])
    chart = make_chart(res, os.path.join(out_dir, f"chart_{stamp}.png"))

    d0 = datetime.fromtimestamp(candles[res["start"]][0] / 1000)
    d1 = datetime.fromtimestamp(candles[res["end_idx"]][0] / 1000)
    sums = [(name, summary_row(r)) for name, r in cols]
    widths = [max(dwidth(name), *(dwidth(v) for v in sm.values())) + 3 for name, sm in sums]
    width = 12 + sum(widths)
    print("\n" + "=" * width)
    print("  回测结果")
    print("=" * width)
    print(f"  时间：{d0:%Y-%m-%d %H:%M} → {d1:%Y-%m-%d %H:%M}    本金 {res['capital']:,.0f} USDT")
    print(f"  价格：{res['p0']:,.6g} → {res['p1']:,.6g}（{(res['p1'] / res['p0'] - 1) * 100:+.2f}%）")
    print(f"  初始网格：{lo:,.6g} ~ {up:,.6g}，{n} 格，每格 {res['qty']:.6g} {coin}")
    print(f"  处于趋势状态的时间：{res['trend_pct']:.1f}%")
    print("-" * width)
    print("  " + " " * 10 + "".join(pad(name, w) for (name, _), w in zip(sums, widths)))
    for k in sums[0][1]:
        if k == "情绪换向" and not sent:
            continue
        print("  " + pad(k, 10) + "".join(pad(sm[k], w) for (_, sm), w in zip(sums, widths)))
    print("-" * width)
    if res["events"]:
        print("  主要事件（最多显示 12 条）：")
        for ts, txt in res["events"][:12]:
            print(f"    {datetime.fromtimestamp(ts / 1000):%m-%d %H:%M}  {txt}")
        if len(res["events"]) > 12:
            print(f"    ……共 {len(res['events'])} 条，完整记录见成交明细")
    if acc.max_margin > res["capital"]:
        print(f"  ⚠️ 最大保证金占用 {acc.max_margin:,.0f} 超过本金，实盘可能下单失败或爆仓")
    print(f"  已计入：挂单手续费、吃单手续费+滑点 {float(cfg['backtest'].get('slippage_pct', 0.03)):g}%、资金费率")
    sens = print_sensitivity(cfg, candles, funding, prep, sent, res["start"])
    ev_rows = None
    if sent:
        ev_rows = sent_mod.evaluate(sent, hourly)
        sent_mod.print_evaluation(ev_rows, sent)
        import learner
        learner.describe(sent)
    try:
        write_latest(f"backtest_{safe_sym(cfg)}", _latest_json(cfg, res, base, cols, sens, sent, ev_rows, tpath, chart))
    except Exception as e:      # 网页控制台用的附加输出，失败不影响回测
        print(f"  （保存网页数据失败：{e}）")
    print("=" * width)
    print(f"  成交明细：{tpath}")
    if chart:
        print(f"  走势图：  {chart}")
    return res, base


# ====================================================================== 预先定义的策略对照（P2-4）
def run_compare(cfg, candles=None, funding=None, store=None, test_frac=0.3, say=print):
    """同一份数据、同样的资金和成本：多因子开 / 关 × 趋势过滤开 / 关 四种组合。
    只在最后 test_frac 的独立区间上比较（前面只作暖机），报告净收益、回撤、换向次数和费用、
    相邻网格数（±2 格）的稳定性、最差一周。允许的结论是「没有发现稳定优势」。"""
    if candles is None:
        candles, funding, store = load_data(cfg, log=say, need_sentiment=True)
    funding = funding or []
    start = int(len(candles) * (1 - test_frac))
    rows = []
    for sent_flag in (False, True):
        for trend_flag in (False, True):
            c = copy.deepcopy(cfg)
            c.setdefault("sentiment", {})["enabled"] = sent_flag
            c.setdefault("trend", {})["enabled"] = trend_flag
            prep = prepare(c, candles)
            sent, _ = prepare_sentiment(c, candles, funding, store)
            note = ""
            if sent_flag and (sent is None or all(v is None for v in sent["score"])):
                rows.append({"sentiment": sent_flag, "trend": trend_flag, "ok": False, "note": "没有可用的多因子数据"})
                continue
            r = simulate(c, candles, funding, prep, start=start, record=True, sent=sent)
            neigh = []
            for dg in (-2, 2):
                cc = copy.deepcopy(c)
                cc["grid"]["grid_count"] = max(2, int(c["grid"].get("grid_count", 10)) + dg)
                try:
                    neigh.append(simulate(cc, candles, funding, prepare(cc, candles), start=start, record=False,
                                          sent=sent)["ret"])
                except ConfigError:
                    pass
            curve = r.get("curve") or []
            worst, j = None, 0
            for i in range(len(curve)):                  # 最差的连续 7 天（权益变化）
                while j < len(curve) and curve[j][0] - curve[i][0] < 7 * 86_400_000:
                    j += 1
                if j >= len(curve):
                    break
                d = curve[j][2] - curve[i][2]
                worst = d if worst is None or d < worst else worst
            st = r["engine"].stats
            rows.append({"sentiment": sent_flag, "trend": trend_flag, "ok": True, "ret": r["ret"], "pnl": r["pnl"],
                         "max_dd": r["max_dd"], "fees": r["acc"].fees, "funding": -r["acc"].funding,
                         "fills": r["acc"].fills, "rebias": st["rebias"], "market_orders": r["acc"].market_orders,
                         "neighbors": neigh, "neighbor_spread": (max(neigh + [r["ret"]]) - min(neigh + [r["ret"]])) if neigh else None,
                         "worst_week": worst, "margin_rejects": r.get("margin_rejects", 0), "note": note})
    ok = [x for x in rows if x["ok"]]
    base = next((x for x in ok if not x["sentiment"] and not x["trend"]), None)
    verdict = "没有发现稳定优势"
    if base:
        better = [x for x in ok if x is not base and x["ret"] > base["ret"] and x["max_dd"] <= base["max_dd"] * 1.2
                  and all(n > base["ret"] for n in x["neighbors"])]
        if better:
            b = max(better, key=lambda x: x["ret"])
            verdict = (f"{'多因子开' if b['sentiment'] else '多因子关'} + {'趋势过滤开' if b['trend'] else '趋势过滤关'} "
                       f"在独立区间收益更高，且相邻参数也更好（仍需前向验证）")
    out = {"created": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "symbol": cfg.get("symbol"),
           "fingerprint": strategy_fingerprint(cfg), "method": method_fingerprint("backtest", cfg),
           "test_range": [candles[start][0], candles[-1][0]], "rows": rows, "verdict": verdict,
           "note": "同一数据、同样资金和成本；只比较最后的独立区间。只保留这几种预先定义的组合，没有反复试参。"}
    say(f"\n策略对照（独立区间 {len(candles) - start} 根 K 线）：{verdict}")
    for x in rows:
        tag = f"多因子{'开' if x['sentiment'] else '关'} / 趋势{'开' if x['trend'] else '关'}"
        say(f"  {tag}：" + (f"收益 {x['ret']:+.2f}%  回撤 {x['max_dd']:.2f}%  换向 {x['rebias']} 次  费用 {x['fees']:.2f}"
                          if x["ok"] else x["note"]))
    try:
        write_latest(f"compare_{safe_sym(cfg)}", out)
    except Exception:
        pass
    return out
