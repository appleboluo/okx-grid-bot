"""
参数优化 —— 三道关卡防止"过拟合"（参数只是碰巧适合过去）：

  第 1 关  训练 / 验证：前 70% 数据挑参数，后 30% 检验
  第 2 关  参数平原：好参数"旁边"的参数也应该不错；只有一个点好、旁边都差 = 碰巧
  第 3 关  滚动验证（walk-forward）：模拟真实使用——每次只用"当时以前"的数据挑参数，
           在接下来一段从没见过的行情里检验，滚动做好几轮
"""
import copy
import csv
import itertools
import json
import math
import os
from datetime import datetime

from backtest import load_data, prepare, prepare_sentiment, simulate
from common import BASE_DIR, ConfigError, pad, strategy_fingerprint, method_fingerprint, write_latest, safe_sym

SHORT = {"grid.grid_count": "格数", "grid.range_atr_mult": "ATR倍数", "trend.enabled": "趋势过滤",
         "trend.timeframe": "趋势周期", "trend.adx_threshold": "ADX", "trend.on_trend": "趋势处理",
         "sentiment.enabled": "多因子", "sentiment.threshold": "因子阈值", "sentiment.mode": "因子模式",
         "grid.usdt_per_grid": "每格U", "sentiment.adaptive": "体检", "follow.enabled": "跟随"}
SENT_ENGINE_KEYS = {"enabled", "mode", "threshold", "exit_threshold", "min_hold_hours", "tilt_grids"}


def _set(cfg, dotted, value):
    d = cfg
    keys = dotted.split(".")
    for k in keys[:-1]:
        d = d.setdefault(k, {})
    d[keys[-1]] = value


def _hidden(c, k):
    sec = k.split(".")[0]
    return c.get(f"{sec}.enabled") is False and k != f"{sec}.enabled"


def _sig(c):
    return tuple(sorted((k, str(v)) for k, v in c.items()))


def _normalize(c, params):
    c = dict(c)
    for sec in ("trend", "sentiment", "follow", "funding"):
        if c.get(f"{sec}.enabled") is False:     # 功能关闭时，它的其他参数没意义
            for k in params:
                if k.startswith(sec + ".") and k != f"{sec}.enabled":
                    c[k] = params[k][0]
    return c


def combos(params):
    keys = list(params)
    seen, out = set(), []
    for vals in itertools.product(*(params[k] for k in keys)):
        c = _normalize(dict(zip(keys, vals)), params)
        if _sig(c) not in seen:
            seen.add(_sig(c))
            out.append(c)
    return out


def score(r):
    s = r["ret"] / max(r["max_dd"], 0.5)        # 收益 / 回撤：赚得多且波动小才算好
    if r["stop_reason"] and "亏损" in r["stop_reason"]:
        s -= 5
    return s


def short_params(c):
    return " ".join(f"{SHORT.get(k, k.split('.')[-1])}={'开' if v is True else '关' if v is False else v}"
                    for k, v in c.items() if not _hidden(c, k))


class Runner:
    """缓存指标和因子计算，跑一组参数在某个时间段的回测。"""

    def __init__(self, cfg, candles, funding, store):
        self.cfg, self.candles, self.funding, self.store = cfg, candles, funding, store
        self.cache = {}

    def cfg_of(self, c):
        cc = copy.deepcopy(self.cfg)
        for k, v in c.items():
            _set(cc, k, v)
        return cc

    def run(self, c, start, end):
        candidate = isinstance(c, dict) and bool(c) and "." in next(iter(c))
        cc = self.cfg_of(c) if candidate else c
        t = cc.get("trend", {})
        key = (t.get("timeframe"), t.get("ema_fast"), t.get("ema_slow"), t.get("adx_period"),
               cc["grid"].get("atr_period"))
        if key not in self.cache:
            self.cache[key] = prepare(cc, self.candles)
        se = cc.get("sentiment", {}) or {}
        skey = ("sent", se.get("enabled"),
                json.dumps({k: v for k, v in se.items() if k not in SENT_ENGINE_KEYS}, sort_keys=True))
        if skey not in self.cache:
            self.cache[skey] = prepare_sentiment(cc, self.candles, self.funding, self.store)[0]
        sent = self.cache[skey]
        if candidate and se.get("enabled") and (sent is None or all(v is None for v in sent["score"])):
            # 打开多因子却没有可用的因子数据：这组参数没法真正评估，不能参与评选
            raise ConfigError("这组参数打开了多因子，但没有可用的因子数据")
        return simulate(cc, self.candles, self.funding, self.cache[key], start, end, record=False,
                        sent=self.cache[skey])


def run_optimize(cfg, candles=None, funding=None, store=None, say=print):
    opt = cfg.get("optimize", {})
    params = opt.get("params") or {}
    if not params:
        raise ConfigError("config.yaml 里 optimize → params 没有设置要测试的参数")
    need_sent = bool((cfg.get("sentiment") or {}).get("enabled")) or True in (params.get("sentiment.enabled") or [])
    if candles is None:
        candles, funding, store = load_data(cfg, log=say, need_sentiment=need_sent)
    elif store is None and need_sent:
        import sentiment as sent_mod
        store = sent_mod.load_store(str(cfg.get("symbol", "")).upper())
    funding = funding or []
    ratio = float(opt.get("train_ratio", 0.7))
    folds = int(opt.get("walk_forward_folds", 4))
    R = Runner(cfg, candles, funding, store)
    d = lambda i: datetime.fromtimestamp(candles[min(i, len(candles) - 1)][0] / 1000).strftime("%m-%d")

    todo = combos(params)
    first = R.run(cfg, 0, None)["start"]
    N = len(candles) - first
    split = first + int(N * ratio)

    # ================================================================ 第 1 关
    say(f"\n【第 1 关】训练 / 验证：共 {len(todo)} 组参数")
    results = []
    for n, c in enumerate(todo, 1):
        try:
            results.append((c, R.run(c, 0, split), R.run(c, split, None)))
        except ConfigError as e:
            say(f"  第 {n} 组跳过：{e}")
        if say is print:
            print(f"\r  进度 {n}/{len(todo)}", end="", flush=True)
    say()
    if not results:
        raise ConfigError("没有可用的结果")
    by_sig = {_sig(c): (tr, te) for c, tr, te in results}
    results.sort(key=lambda x: score(x[1]), reverse=True)

    say("=" * 80)
    say(f"  训练期 {d(first)} ~ {d(split - 1)}    验证期 {d(split)} ~ {d(len(candles) - 1)}")
    say("  按训练期「收益÷回撤」排名前 10：")
    say("  " + pad("#", 4) + pad("训练收益", 10, True) + pad("回撤", 8, True) + pad("验证收益", 11, True)
          + pad("回撤", 8, True) + "    参数")
    for rank, (c, tr, te) in enumerate(results[:10], 1):
        flag = "✓" if te["ret"] > 0 else "✗"
        say("  " + pad(rank, 4) + pad(f"{tr['ret']:+.2f}%", 10, True) + pad(f"{tr['max_dd']:.2f}%", 8, True)
              + pad(f"{te['ret']:+.2f}%", 11, True) + pad(f"{te['max_dd']:.2f}%", 8, True) + f" {flag}  "
              + short_params(c))
    say("  ✓ = 验证期也赚钱   ✗ = 验证期亏钱（可能只是碰巧适合训练期）")

    # ================================================================ 第 2 关
    def neighbors(c):
        out = []
        for k, vals in params.items():
            if _hidden(c, k) or c[k] not in vals:
                continue
            i = vals.index(c[k])
            for j in (i - 1, i + 1):
                if 0 <= j < len(vals):
                    nc = _normalize(dict(c, **{k: vals[j]}), params)
                    if _sig(nc) in by_sig and _sig(nc) != _sig(c):
                        out.append(by_sig[_sig(nc)][0])
        return out

    def plateau(c, tr):
        nb = neighbors(c)
        if not nb:
            return None, None
        avg = sum(x["ret"] for x in nb) / len(nb)
        return avg, tr["ret"] > 0 and avg > 0 and avg >= 0.4 * tr["ret"]

    cand = [x for x in results[:10] if x[1]["ret"] > 0 and x[2]["ret"] > 0]
    chosen = None
    plat_rows = []
    say(f"\n【第 2 关】参数平原检查（相邻参数的训练收益平均值）")
    for c, tr, te in cand[:5]:
        avg, ok = plateau(c, tr)
        tag = "稳定 ✓" if ok else "不稳定 ✗" if ok is False else "无相邻参数"
        say(f"  {short_params(c)}")
        say(f"      自己 {tr['ret']:+.2f}%   相邻平均 {avg:+.2f}%   → {tag}" if avg is not None else f"      → {tag}")
        plat_rows.append({"params": short_params(c), "train": tr["ret"], "neighbors": avg, "ok": ok})
        if ok and chosen is None:
            chosen = (c, tr, te)
    if not cand:
        say("  前 10 名里没有训练期和验证期都赚钱的参数，跳过。")

    # ================================================================ 第 3 关
    wf_total, wf_win = None, 0
    rows, mult_cur, chosen_sigs = [], 1.0, []
    if folds >= 2:
        say(f"\n【第 3 关】滚动验证：分 {folds} 轮，每轮只用之前的数据挑参数，再用之后没见过的行情检验")
        first_train = 0.5
        test_len = int(N * (1 - first_train) / folds)
        rows, chosen_sigs, mult, mult_cur = [], [], 1.0, 1.0
        for f in range(folds):
            tr_end = first + int(N * first_train) + f * test_len
            te_end = tr_end + test_len if f < folds - 1 else len(candles)
            best, best_s = None, -1e9
            for n, c in enumerate(todo, 1):
                try:
                    r = R.run(c, 0, tr_end)
                except ConfigError:
                    continue
                if score(r) > best_s:
                    best, best_s = c, score(r)
                if say is print:
                    print(f"\r  第 {f + 1} 轮 进度 {n}/{len(todo)}", end="", flush=True)
            if best is None:                       # 这一轮没有能评估的参数
                continue
            te = R.run(best, tr_end, te_end)
            cur = R.run(cfg, tr_end, te_end)
            mult *= 1 + te["ret"] / 100
            mult_cur *= 1 + cur["ret"] / 100
            wf_win += te["ret"] > 0
            chosen_sigs.append(_sig(best))
            rows.append((f + 1, d(tr_end), d(te_end - 1), best, te, cur))
        say("\r" + " " * 40)
        say("  " + pad("轮", 4) + pad("检验期", 14) + pad("检验收益", 10, True) + pad("你当前配置", 12, True)
              + "    当轮挑出的参数")
        for k, a, b, best, te, cur in rows:
            say("  " + pad(k, 4) + pad(f"{a}~{b}", 14) + pad(f"{te['ret']:+.2f}%", 10, True)
                  + pad(f"{cur['ret']:+.2f}%", 12, True) + "    " + short_params(best))
        wf_total = (mult - 1) * 100
        say(f"  滚动验证合计：{wf_total:+.2f}%（{wf_win}/{folds} 轮赚钱）   "
              f"你当前配置合计：{(mult_cur - 1) * 100:+.2f}%")
        say(f"  参数稳定性：{folds} 轮里挑出了 {len(set(chosen_sigs))} 种不同参数"
              + ("（很稳定）" if len(set(chosen_sigs)) == 1 else "（较稳定）" if len(set(chosen_sigs)) <= folds // 2
                 else "（每轮都在变，说明没有一组参数长期最优）"))

    # ================================================================ 结论
    say("\n" + "=" * 80)
    say("  结论")
    say("=" * 80)
    # 滚动验证没执行（折数不足 / 没有可评估的参数）不能算通过
    wf_ok = wf_total is not None and len(rows) >= 2 and wf_total > 0 and wf_win >= math.ceil(len(rows) / 2)
    if wf_total is None:
        say("  ⚠️ 滚动验证没有执行（数据或折数不足），第 3 关不能算通过。")
    if chosen and wf_ok:
        c = chosen[0]
        say("  ✅ 三关都通过。推荐参数（改到 config.yaml 对应位置）：")
        for k, v in c.items():
            if _hidden(c, k):
                continue
            sec, name = k.rsplit(".", 1)
            v = ("true" if v else "false") if isinstance(v, bool) else f'"{v}"' if isinstance(v, str) else v
            say(f"       {sec} → {name}: {v}")
        say("  下一步：用这组参数在模拟盘跑至少一周。")
    elif chosen:
        say("  ⚠️ 第 1、2 关通过，但滚动验证表现不好：策略在不同时间段时好时坏。")
        say("     可以先上模拟盘观察，暂不建议实盘。")
    elif wf_total is not None and wf_ok:
        say("  ⚠️ 滚动验证整体赚钱，但找不到一组「训练、验证都赚钱且相邻参数也稳定」的参数。")
        say("     建议多积累数据（更长的回测天数）后再优化。")
    else:
        say("  ❌ 没有通过检验。说明这段行情不适合当前策略，或者参数范围要调整。不建议上实盘。")

    out_dir = os.path.join(BASE_DIR, "backtest_results")
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"optimize_{datetime.now():%Y%m%d_%H%M%S}.csv")
    with open(path, "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(list(results[0][0]) + ["训练收益%", "训练回撤%", "训练停止原因", "验证收益%", "验证回撤%", "验证停止原因"])
        for c, tr, te in results:
            w.writerow(list(c.values()) + [round(tr["ret"], 3), round(tr["max_dd"], 3), tr["stop_reason"] or "",
                                           round(te["ret"], 3), round(te["max_dd"], 3), te["stop_reason"] or ""])
    say(f"\n  全部结果：{path}")
    verdict = ("pass" if chosen and wf_ok else "partial" if chosen or (wf_total is not None and wf_ok) else "fail")
    try:
        write_latest(f"optimize_{safe_sym(cfg)}", {
            "created": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "verdict": verdict,
            "symbol": cfg.get("symbol"), "fingerprint": strategy_fingerprint(cfg), "method": method_fingerprint("optimize", cfg),
            "passed": bool(chosen and wf_ok), "combos": len(todo),
            "train_range": f"{d(first)} ~ {d(split - 1)}", "valid_range": f"{d(split)} ~ {d(len(candles) - 1)}",
            "params": {k: v for k, v in chosen[0].items() if not _hidden(chosen[0], k)} if chosen else None,
            "params_text": short_params(chosen[0]) if chosen else None,
            "top": [{"params": short_params(c), "train": tr["ret"], "train_dd": tr["max_dd"], "valid": te["ret"],
                     "valid_dd": te["max_dd"]} for c, tr, te in results[:10]],
            "plateau": plat_rows,
            "walk_forward": [{"fold": k, "range": f"{a}~{b}", "ret": te["ret"], "current": cur["ret"],
                              "params": short_params(best)} for k, a, b, best, te, cur in rows],
            "wf_total": wf_total, "wf_win": wf_win, "folds": folds,
            "wf_current": (mult_cur - 1) * 100 if rows else None,
            # 三种研究对象分开：①每折重新选参的「选择流程」②你当前的固定配置（同样的折）③最终候选参数
            "objects": {
                "process": {"label": "每折重新选参的流程", "ret": wf_total, "win": wf_win, "folds": len(rows),
                            "note": "每折只用之前的数据重新挑参数；是选择流程的成绩，不是某一组固定参数的成绩"},
                "current": {"label": "当前固定配置（同样的检验折）", "ret": (mult_cur - 1) * 100 if rows else None},
                "candidate": {"label": "最终候选参数", "params": short_params(chosen[0]) if chosen else None,
                              "train": chosen[1]["ret"] if chosen else None, "valid": chosen[2]["ret"] if chosen else None,
                              "note": "验证集参与了挑选，不是独立的最终检验；需要之后的新数据前向验证"},
            },
            "fold_reset": True,
            "fold_note": "每折单独从初始本金、空仓开始，各折收益连乘是汇总口径，不是一条连续的实盘净值曲线；期末持仓按收盘价估值",
            "distinct_params": len(set(chosen_sigs)) if rows else None, "report": path,
        })
    except Exception as e:
        say(f"  （保存网页数据失败：{e}）")
    return {"passed": bool(chosen and wf_ok), "params": chosen[0] if chosen else None,
            "wf_total": wf_total, "wf_win": wf_win, "folds": folds, "report": path, "results": results}
