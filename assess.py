"""
综合判断：把最近一次回测、参数优化、多因子分析和模拟盘记录汇总成「现在该怎么做」。

只用已有的结果文件做规则判断，不预测行情、不承诺收益。
level：good（绿）/ warn（黄）/ bad（红）/ info（灰，数据不足）
"""
import csv
import glob
import os
import time

from cfgedit import get_value, key_status
from common import BASE_DIR, method_fingerprint, safe_sym, strategy_fingerprint

LOGS = os.path.join(BASE_DIR, "logs")
RANK = {"bad": 3, "warn": 2, "info": 1, "good": 0}


def _item(area, level, text, action=None):
    return {"area": area, "level": level, "text": text, "action": action}


def _age_h(created):
    try:
        return (time.time() - time.mktime(time.strptime(created, "%Y-%m-%d %H:%M:%S"))) / 3600
    except Exception:
        return None


def _times(pattern, width):
    """日志里出现过的不同时间点（按前 width 个字符去重，例如精确到分钟）。"""
    out = set()
    for p in glob.glob(os.path.join(LOGS, pattern)):
        try:
            with open(p, encoding="utf-8-sig") as f:
                next(f, None)
                out.update(line[:width] for line in f if line[:4].isdigit())
        except OSError:
            pass
    return out


def demo_history(mode="demo", sym=None, fp=None):
    """模拟盘有效运行时长（按有记录的不同分钟去重，不按行数），以及最近一次会话的盈亏和成交。
    fp：只统计「当时运行的策略指纹 = fp」的记录（影子日志第 9 列）。没有指纹的旧记录只算进 legacy_hours，
    不能当作当前参数的证据。影子账户每分钟记一行，只有在运行（有心跳）时才会写。"""
    tag = f"{mode}_{safe_sym(sym)}_" if sym else f"{mode}_"
    minutes, legacy, last, last_t = set(), set(), None, ""
    for p in glob.glob(os.path.join(LOGS, f"shadow_{tag}*.csv")):
        try:
            with open(p, encoding="utf-8-sig") as f:
                rows = list(csv.reader(f))[1:]
        except OSError:
            continue
        for r in rows:
            if not r or not r[0][:4].isdigit():
                continue
            row_fp = r[8] if len(r) > 8 else ""
            if fp is not None and row_fp != fp:
                if not row_fp:
                    legacy.add(r[0][:16])
                continue
            minutes.add(r[0][:16])                     # "2026-11-01 05:23"
            try:
                rec = {"time": r[0], "pnl": float(r[1]), "shadow": float(r[2]), "fills": int(float(r[3])),
                       "shadow_fills": int(float(r[4])), "session": r[7] if len(r) > 7 else "", "points": len(rows)}
            except (IndexError, ValueError):
                continue                               # 写了一半的行
            if r[0] >= last_t:
                last, last_t = rec, r[0]
    hours = len(minutes) // 60
    if not minutes and fp is None:
        hours = len(_times(f"journal_{tag}*.csv", 13))
    return {"hours": hours, "last": last, "legacy_hours": len(legacy) // 60}


def evidence_problem(kind, d, cfg):
    """研究结果能不能当作「当前配置」的证据（不看是否过期）：品种、策略指纹、方法指纹都要一致。
    返回 None 表示可用，否则返回原因。"""
    if not d:
        return "还没有结果"
    if not d.get("symbol") or not d.get("method"):
        return "结果是旧版本生成的，没有记录对应的品种和分析方法"
    if str(d.get("symbol", "")).upper() != str(cfg.get("symbol", "")).upper():
        return f"结果是 {d.get('symbol')} 的，当前品种是 {cfg.get('symbol')}"
    if kind != "factors" and d.get("fingerprint") != strategy_fingerprint(cfg):
        return "结果对应的参数和当前配置不同（参数改过）"
    if d.get("method") != method_fingerprint(kind, cfg):
        return {"factors": "多因子 / 学习设置或分析方法改过", "optimize": "参数搜索范围、费用假设或优化方法改过",
                "backtest": "回测方法改过"}[kind]
    return None


def _valid(kind, d, cfg, max_age_h):
    """证据可用（品种、参数、方法一致）且没有过期。返回 None 表示可用，否则返回原因。"""
    why = evidence_problem(kind, d, cfg)
    if why:
        return why
    age = _age_h(d.get("created"))
    if age is None or age > max_age_h:
        return f"结果已过期（{'—' if age is None else f'{age:.0f}'} 小时前，超过 {max_age_h:.0f} 小时）"
    return None


def assess(cfg, bt, op, fc, bots, every_h=None):
    """every_h：各研究任务的自动更新间隔（小时），用来判断结果是否过期。"""
    items = []
    ev = every_h or {}
    stale = {"backtest": _valid("backtest", bt, cfg, max(12, 2 * ev.get("backtest", 6))),
             "optimize": _valid("optimize", op, cfg, max(48, 2 * ev.get("optimize", 24))),
             "factors": _valid("factors", fc, cfg, max(3, 3 * ev.get("sentiment", 1)))}
    for kind, cn, d in (("backtest", "回测", bt), ("optimize", "参数优化", op), ("factors", "多因子", fc)):
        if d and stale[kind]:
            items.append(_item(cn, "info", f"{stale[kind]}，不能作为判断依据，等待重新运行。"))
    bt = None if stale["backtest"] else bt
    op = None if stale["optimize"] else op
    fc = None if stale["factors"] else fc

    # ---------------- 回测
    if not bt:
        if stale["backtest"] == "还没有结果":
            items.append(_item("回测", "info", "还没有回测结果，客户端会自动运行。"))
    else:
        c = bt["columns"][0]
        sens = {round(r["level"], 4): r["ret"] for r in (bt.get("sensitivity") or {}).get("rows", [])}
        base = next((x for x in bt["columns"] if x["name"] == "基础网格"), None)
        if c["ret"] > 0 and sens.get(0.05, -1) > 0:
            items.append(_item("回测", "good", f"按当前参数最近 {_days(bt)} 天收益 {c['ret']:+.2f}%，成交变差（保守）时仍赚钱。"))
        elif c["ret"] > 0:
            items.append(_item("回测", "warn", f"最近 {_days(bt)} 天收益 {c['ret']:+.2f}%，但成交变差时就不赚钱了，实盘收益会明显低于回测。"))
        else:
            items.append(_item("回测", "bad", f"按当前参数最近 {_days(bt)} 天收益 {c['ret']:+.2f}%（最大回撤 {c['max_dd']:.2f}%），不赚钱。"))
        if base and base["ret"] > c["ret"] + 0.3:
            items.append(_item("回测", "warn", f"普通网格（{base['ret']:+.2f}%）比当前升级版（{c['ret']:+.2f}%）表现更好，升级功能这段行情里没帮上忙。"))

    # ---------------- 参数优化
    if not op:
        if stale["optimize"] == "还没有结果":
            items.append(_item("参数优化", "info", "还没有参数优化结果，客户端会自动运行。"))
    else:
        if op["verdict"] == "pass":
            lv, txt = "good", "三关都通过"
        elif op["verdict"] == "partial":
            lv, txt = "warn", "只通过部分检验，策略在不同时间段时好时坏"
        else:
            lv, txt = "bad", "没有通过检验，这段行情不适合当前策略"
        wf = f"，滚动验证合计 {op['wf_total']:+.2f}%（{op['wf_win']}/{op['folds']} 轮赚钱）" if op.get("wf_total") is not None else ""
        if op["verdict"] == "pass" and op.get("wf_total") is not None and op["wf_total"] < 1:
            lv, txt = "warn", "三关都通过，但赚的幅度很小（可能只是运气）"
        items.append(_item("参数优化", lv, txt + wf + "。"))
        top = op.get("top") or []
        if len(top) >= 2 and all(abs(top[0][k] - top[1][k]) < 1e-9 for k in ("train", "valid", "train_dd", "valid_dd")):
            items.append(_item("参数优化", "warn", "排名前几的参数组合结果完全一样，推荐参数里只有它们共同的部分可信，"
                                                 "其余（例如多因子开关、阈值）对结果没有影响，不要据此改动。"))
        diff = []
        for k, v in (op.get("params") or {}).items():
            cur = get_value(cfg, k)
            if cur is not None and cur != v and not (isinstance(v, (int, float)) and isinstance(cur, (int, float))
                                                     and abs(cur - v) < 1e-9):
                diff.append(k)
        if diff and op["verdict"] == "pass":
            items.append(_item("参数优化", "info", f"推荐参数与当前配置有 {len(diff)} 项不同（{'、'.join(diff)}）。"
                                                  "推荐会随行情变化，不必每次都换；连续几次推荐一致再考虑采用。", "optimize"))

    # ---------------- 多因子
    sent_on = bool((cfg.get("sentiment") or {}).get("enabled", False))
    if not fc:
        if stale["factors"] == "还没有结果":
            items.append(_item("多因子", "info", "还没有多因子分析结果，客户端会自动运行。"))
    else:
        good = [f["name"] for f in fc["factors"] if f["health"] == "有效"]
        comb = next((r for r in fc.get("evaluation") or [] if r["key"] == "combined"), None)
        ic, hit = (comb or {}).get("corr"), (comb or {}).get("hit")
        desc = f"综合信号历史 IC {ic:+.3f}、命中率 {hit:.1f}%" if ic is not None and hit is not None else "综合信号检验数据不足"
        if sent_on and ic is not None and ic <= 0:
            items.append(_item("多因子", "bad", f"多因子方向判断已打开，但{desc}，最近是反着灵的，建议关闭。", "settings"))
        elif sent_on:
            items.append(_item("多因子", "good" if (ic or 0) >= 0.05 else "warn", f"多因子已打开：{desc}；9 个因子里 {len(good)} 个有效。"))
        elif ic is not None and ic >= 0.05 and (hit or 0) >= 55:
            items.append(_item("多因子", "warn", f"多因子目前关闭，但最近表现不错（{desc}）。可以考虑先在模拟盘打开试试。", "settings"))
        else:
            items.append(_item("多因子", "info", f"多因子关闭中（{desc}，{len(good)} 个因子有效），保持关闭；数据继续积累。"))

    # ---------------- 模拟盘 / 实盘运行
    fp = strategy_fingerprint(cfg)
    dh = demo_history("demo", cfg.get("symbol"), fp)
    for mode, b in bots.items():
        s = b.get("status") or {}
        if not b.get("running") or s.get("state") != "running":
            continue
        cn = "模拟盘" if mode == "demo" else "实盘"
        if mode == "demo" and s.get("fingerprint") and s["fingerprint"] != fp:
            items.append(_item(cn, "warn", f"正在运行的{cn}用的不是当前配置（参数改过还没重启），"
                                          f"它的运行记录不算当前参数的证据；重启后按新参数运行。"))
        if b.get("health") not in (None, "ok"):
            items.append(_item(cn, "bad", f"{cn}运行异常：{b.get('health_why')}。"))
        if (s.get("fills") or 0) < 10:
            items.append(_item(cn, "info", f"{cn}运行中，成交 {s.get('fills') or 0} 次，还太少，多跑几天再看。"))
        elif s.get("shadow_pnl") is not None:
            if s["shadow_pnl"] <= 0 < (s.get("pnl") or 0):
                items.append(_item(cn, "bad", f"{cn}显示盈利 {s['pnl']:+.2f}，但按真实行情估算是 {s['shadow_pnl']:+.2f}，实盘大概率不赚钱。"))
            elif s["shadow_pnl"] > 0:
                items.append(_item(cn, "good", f"{cn}盈亏 {s.get('pnl', 0):+.2f}，真实行情估算 {s['shadow_pnl']:+.2f}，方向一致。"))
            else:
                items.append(_item(cn, "warn", f"{cn}盈亏 {s.get('pnl', 0):+.2f}，真实行情估算 {s['shadow_pnl']:+.2f}。"))
        if s.get("cautious"):
            items.append(_item(cn, "warn", "战绩护栏已暂停方向判断（最近 7 天命中率太低），目前按中性网格运行。"))

    # ---------------- 上实盘前检查清单
    sens = {round(r["level"], 4): r["ret"] for r in ((bt or {}).get("sensitivity") or {}).get("rows", [])}
    last = dh["last"]
    max_loss = float(get_value(cfg, "risk.max_loss_usdt") or 0)
    checklist = [
        {"name": "模拟盘累计运行满 7 天（当前参数）", "ok": dh["hours"] >= 168, "kind": "evidence",
         "detail": f"已运行 {dh['hours']} 小时 / 168" + (f"（另有 {dh['legacy_hours']} 小时旧记录没有参数身份，不计入）"
                                                       if dh.get("legacy_hours") else "")},
        {"name": "真实行情估算（影子账户）盈利", "kind": "evidence", "ok": bool(last and last["shadow"] > 0 and last["shadow_fills"] >= 10),
         "detail": f"最近一次：{last['shadow']:+.2f} USDT，成交 {last['shadow_fills']} 次" if last else "还没有模拟盘记录"},
        {"name": "回测在保守成交下仍赚钱", "kind": "evidence", "ok": sens.get(0.05, -1) > 0,
         "detail": f"穿价 0.05% 时收益 {sens[0.05]:+.2f}%" if 0.05 in sens else "还没有回测结果"},
        {"name": "参数优化通过三关", "kind": "evidence", "ok": bool(op and op["verdict"] == "pass"),
         "detail": {"pass": "通过", "partial": "部分通过", "fail": "未通过"}.get((op or {}).get("verdict"), "还没有结果")},
        {"name": "已设置最大亏损自动停机", "kind": "prep", "ok": max_loss > 0, "detail": f"{max_loss:g} USDT" if max_loss > 0 else "未设置"},
        {"name": "已填写实盘 API 密钥（操作准备，不是盈利证据）", "kind": "prep", "ok": key_status(cfg)["live"]["set"], "detail": "设置页填写，只勾选「交易」权限"},
    ]
    passed = sum(1 for c in checklist if c["ok"])
    ev_passed = sum(1 for c in checklist if c["ok"] and c["kind"] == "evidence")
    ev_total = sum(1 for c in checklist if c["kind"] == "evidence")

    worst = max((RANK[i["level"]] for i in items), default=1)
    if worst >= 3:
        level, head = "bad", "不建议上实盘：有关键指标不达标"
    elif passed == len(checklist) and ev_passed == ev_total:
        level, head = "good", "检查清单全部通过，可以考虑用小资金试实盘"
    elif worst == 2 or passed < len(checklist):
        level, head = "warn", "继续模拟盘观察，暂不建议实盘"
    else:
        level, head = "info", "数据还不够，先让客户端自动跑一段时间"
    items.sort(key=lambda i: -RANK[i["level"]])
    # 能不能自动开始模拟盘交易：当前参数的回测在「保守成交」下赚钱，且参数优化三关都通过（结果都要有效、未过期）
    why_not = []
    if not bt:
        why_not.append("没有有效的回测结果")
    elif sens.get(0.05, -1) <= 0:
        why_not.append(f"保守成交下回测 {sens.get(0.05, 0):+.2f}%，不赚钱")
    if not op:
        why_not.append("没有有效的参数优化结果")
    elif op["verdict"] != "pass":
        why_not.append("参数优化没有通过三关")
    return {"level": level, "headline": head, "items": items, "checklist": checklist,
            "demo_ok": not why_not, "demo_why": "；".join(why_not) or "回测（保守成交）赚钱，参数优化三关通过",
            "symbol": cfg.get("symbol"),
            "passed": passed, "total": len(checklist), "evidence_passed": ev_passed, "evidence_total": ev_total,
            "demo_hours": dh["hours"], "legacy_hours": dh.get("legacy_hours", 0), "fingerprint": fp, "updated": time.time(),
            "ages": {"backtest": _age_h(bt["created"]) if bt else None, "optimize": _age_h(op["created"]) if op else None,
                     "factors": _age_h(fc["created"]) if fc else None}}


def _days(bt):
    try:
        return round((bt["end"] - bt["start"]) / 86_400_000)
    except Exception:
        return "?"
