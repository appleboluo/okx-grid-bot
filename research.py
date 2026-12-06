"""
独立研究流程（自学习闭环）：冻结快照 → 数据质量 → 训练内筛因子与调参 → 分层时间验证 → 冻结完整候选
→ 一次性保留区间检验 + 同源执行估计 → 共同新数据上的前向比较 → 研究冠军晋升 / 回退 → 按预算再触发。

边界（重要）：
· 只读写 data/research/<币种>/ 和 backtest_results/latest_research_<币种>.json；不读写交易配置覆盖、
  symbols 参数、运行状态，不调用任何下单 / 启停 / 自动采纳函数。研究冠军只用于研究影子，不参与真实交易
· 研究配置单独放在 research.yaml（不放进 config.yaml，不改变旧策略指纹）；默认不自动运行
· 运行状态（job_status）和证据结论（validation_status）分开：completed + insufficient 是正常结果
· 合成数据的测试只证明流程正确，不是市场有效性证据

命令：python main.py research run|status|forward|promote|rollback --symbol BTC-USDT-SWAP
      [--research-config research.yaml] [--snapshot 快照目录] [--output-dir 输出根目录]
"""
import copy
import glob
import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

import numpy as np

import research_data as D
from common import BASE_DIR

METHOD_VERSION = 1
H = D.H
SYMBOL_RE = re.compile(r"^[A-Z0-9]+-[A-Z0-9]+-SWAP$")
JOB = ("queued", "running", "completed", "failed", "cancelled", "budget_exhausted")
VALID = ("not_evaluated", "insufficient", "rejected", "eligible_for_forward", "forward_pending",
         "eligible_for_research_promotion")
LIFE = ("candidate", "shadow", "champion", "retired", "quarantined")
STATUS_CN = {"insufficient": "证据不足", "rejected": "被拒绝", "eligible_for_forward": "可进入前向验证",
             "forward_pending": "等待前向证据", "eligible_for_research_promotion": "可晋升为研究冠军",
             "not_evaluated": "未评估"}

DEFAULT_RC = {
    "auto_enabled": False, "execution_scope": "research_shadow",
    "target": {"horizon_h": 24},
    "data": {"min_price_coverage": 0.95, "min_factor_coverage": 0.6, "max_stale_h": 3, "min_matured_samples": 504},
    "split": {"outer_folds": 4, "test_hours": 168, "holdout_hours": 168, "gap_hours": 0, "inner_valid_hours": 168},
    "factors": {"min_factor_coverage": 0.6, "min_abs_ic": 0.02, "min_stability": 0.6, "max_corr": 0.8,
                "max_factors": 6, "stability_blocks": 4},
    "model": {"l2": [1.0, 5.0, 20.0]},
    "cost": {"maker": 0.0002, "taker": 0.0005, "slippage_pct": 0.03, "stress_mult": 2.0},
    "strategy": {"grid_count": 10, "range_pct": 8.0, "usdt_per_grid": 20, "threshold": 0.3, "capital": 1000},
    "budget": {"max_trials": 200, "max_wall_s": 900, "max_runs_per_day": 4},
    "promotion": {"min_common": 72, "min_span_h": 72, "margin_ic": 0.01, "require_measured": True, "min_holdout": 72},
    "trigger": {"min_new_matured": 24, "cooldown_h": 24},
}


class ResearchError(Exception):
    pass


def now_ms():
    return int(time.time() * 1000)


def utc(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC") if ms else "—"


# ====================================================================== 配置与身份
def _merge(base, over):
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        if k not in base:
            raise ResearchError(f"研究配置里有不认识的项：{k}")
        if isinstance(base[k], dict):
            if not isinstance(v, dict):
                raise ResearchError(f"研究配置 {k} 应该是一组设置")
            for kk in v:
                if kk not in base[k]:
                    raise ResearchError(f"研究配置里有不认识的项：{k}.{kk}")
            out[k].update(v)
        else:
            out[k] = v
    return out


def load_rc(path=None):
    """读取并校验研究配置（不含任何密钥）。不存在时用默认值。"""
    import yaml
    over = {}
    p = path or os.path.join(BASE_DIR, "research.yaml")
    if path and not os.path.exists(path):
        raise ResearchError(f"找不到研究配置 {path}")
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            over = yaml.safe_load(f) or {}
    rc = _merge(DEFAULT_RC, over)
    if rc["target"]["horizon_h"] != 24:
        raise ResearchError("首期只支持 24 小时预测期限")
    if rc["execution_scope"] != "research_shadow":
        raise ResearchError("研究任务只能在研究影子范围内运行")
    if not rc["model"]["l2"] or any(float(x) <= 0 for x in rc["model"]["l2"]):
        raise ResearchError("model.l2 要是一组正数")
    if rc["split"]["outer_folds"] < 0 or rc["split"]["test_hours"] < 24:
        raise ResearchError("时间切分设置不合理")
    return rc


def code_hash():
    h = hashlib.sha256()
    for n in ("research.py", "research_data.py", "learner.py", "sim_core.py", "engine.py"):
        with open(os.path.join(BASE_DIR, n), "rb") as f:
            h.update(f.read())
    return h.hexdigest()[:16]


def check_symbol(sym):
    sym = str(sym or "").upper()
    if not SYMBOL_RE.match(sym):
        raise ResearchError(f"币种格式不对：{sym!r}（要写成 BTC-USDT-SWAP）")
    return sym


class Registry:
    """data/research/<币种>/ 下的研究注册库。工件一旦写入不再修改；指针原子替换；事件只追加。"""

    def __init__(self, root, symbol):
        self.symbol = check_symbol(symbol)
        self.root = os.path.realpath(root)
        self.dir = os.path.join(self.root, self.symbol)
        if not os.path.realpath(self.dir).startswith(self.root + os.sep):
            raise ResearchError("输出路径不合法")
        os.makedirs(self.dir, exist_ok=True)

    def path(self, *parts):
        p = os.path.realpath(os.path.join(self.dir, *parts))
        if not p.startswith(os.path.realpath(self.dir) + os.sep) and p != os.path.realpath(self.dir):
            raise ResearchError("路径越界")
        return p

    def event(self, kind, **kw):
        os.makedirs(self.dir, exist_ok=True)
        with open(self.path("events.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps({"t": now_ms(), "kind": kind, "symbol": self.symbol, **kw}, ensure_ascii=False,
                               default=str) + "\n")

    def events(self, n=200):
        try:
            with open(self.path("events.jsonl"), encoding="utf-8") as f:
                return [json.loads(x) for x in f.readlines()[-n:] if x.strip()]
        except OSError:
            return []

    def read(self, *parts, default=None):
        try:
            with open(self.path(*parts), encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return default

    # ---------------- 模型工件
    def save_model(self, art):
        pid = art["pipeline_id"]
        if pipeline_id(art) != pid:
            raise ResearchError("工件内容和身份不符，拒绝保存")
        p = self.path("models", pid, "pipeline.json")
        if os.path.exists(p):
            return p                                     # 不可变：同身份已存在就不重写
        D.write_atomic(p, art)
        return p

    def load_model(self, pid):
        art = self.read("models", pid, "pipeline.json")
        if not art or art.get("pipeline_id") != pid or pipeline_id(art) != pid:
            return None                                  # 损坏 / 半写 / 被改过：拒绝使用
        return art

    def models(self):
        out = []
        for p in sorted(glob.glob(self.path("models") + "/*/pipeline.json")):
            pid = os.path.basename(os.path.dirname(p))
            art = self.load_model(pid)
            if art:
                out.append(art)
        return out

    def lifecycle(self):
        return self.read("lifecycle.json", default={}) or {}

    def set_life(self, pid, state, why):
        lc = self.lifecycle()
        lc[pid] = {"state": state, "t": now_ms(), "why": why}
        D.write_atomic(self.path("lifecycle.json"), lc)
        self.event("lifecycle", pipeline_id=pid, state=state, why=why)

    def active(self):
        return self.read("active.json", default={}) or {}

    def set_active(self, obj):
        D.write_atomic(self.path("active.json"), obj)


def pipeline_id(art):
    """完整预测流水线的身份：特征顺序、缺失处理、标准化、模型系数、信心缩放、平滑规则、目标语义都算在内。"""
    keys = ("symbol", "factors", "proc", "beta", "mu", "sd", "l2", "scale", "smoothing", "target", "method_version")
    return "pl-" + D.digest({k: art.get(k) for k in keys})


# ====================================================================== 拟合与预测（纯函数）
def fit_pipeline(train, factors, l2, symbol):
    import learner
    proc = D.fit_processor(train, factors)
    X = D.transform(proc, train)
    y = np.array([1.0 if s["label"] > 0 else 0.0 for s in train])
    if X.shape[1] == 0 or len(set(y)) < 2:
        return None
    beta, mu, sd = learner.fit_logit(X, y, np.ones(len(y)), float(l2))
    z = 2 * learner.predict((beta, mu, sd), X) - 1
    art = {"symbol": symbol, "factors": list(factors), "proc": proc, "beta": [float(x) for x in beta],
           "mu": [float(x) for x in mu], "sd": [float(x) for x in sd], "l2": float(l2),
           "scale": float(np.std(z) or 1.0), "smoothing": {"type": "none"},
           "target": {"kind": "direction", "horizon_h": D.HORIZON_H, "ref": "close"}, "method_version": METHOD_VERSION}
    art["feature_schema_id"] = D.digest({"factors": art["factors"], "mask": proc["mask"]})
    art["pipeline_id"] = pipeline_id(art)
    return art


def predict(art, samples):
    import learner
    X = D.transform(art["proc"], samples)
    if X.shape[1] != len(art["mu"]):
        raise ResearchError("特征数量和模型不符（不兼容）")
    p = learner.predict((np.array(art["beta"]), np.array(art["mu"]), np.array(art["sd"])), X)
    return [float(np.tanh((2 * x - 1) / art["scale"] / 1.5)) for x in p]


def metrics(pred, samples):
    y = np.array([s["label"] for s in samples], float)
    p = np.array(pred, float)
    n = len(y)
    if n == 0:
        return {"n": 0}
    ic = D._ic(p, y)
    hit = float(np.mean(np.sign(p[p != 0]) == np.sign(y[p != 0]))) if (p != 0).any() else None
    sub = slice(0, n, D.HORIZON_H)                               # 不重叠的子样本：24 小时标签互相重叠
    ic_no = D._ic(p[sub], y[sub]) if n >= 10 * D.HORIZON_H else None
    return {"n": n, "n_effective": n // D.HORIZON_H, "ic": ic, "hit": hit, "ic_nonoverlap": ic_no,
            "span_h": (samples[-1]["t"] - samples[0]["t"]) / H if n else 0}


BASELINES = {
    "weighted": ("现有加权因子分", lambda s: s.get("w")),
    "momentum": ("固定基线：过去 24 小时动量", lambda s: s["f"].get("ret_24h")),
}


def baseline_preds(samples, name):
    fn = BASELINES[name][1]
    return [fn(s) for s in samples]


def common_compare(samples, preds):
    """preds: {名字: [分数或 None]}（和 samples 对齐）。只在所有方法都有预测的共同样本上比较。"""
    idx = [i for i in range(len(samples)) if all(v[i] is not None for v in preds.values())]
    sub = [samples[i] for i in idx]
    return {k: dict(metrics([v[i] for i in idx], sub), common=len(idx)) for k, v in preds.items()}, idx


# ====================================================================== 选择流程（只用开发 / 内层数据）
def select(train, rc, symbol, disabled, trials, budget):
    """内层：在训练期末尾留出验证块，筛因子 + 选 L2；然后用整个训练期按选定规则重新拟合。返回 (工件, 选择记录)。"""
    sp, fp = rc["split"], rc["factors"]
    vstart = train[-1]["t"] - sp["inner_valid_hours"] * H
    inner = D.purged_train(train, vstart, sp["gap_hours"] * H)
    valid = [s for s in train if s["t"] >= vstart]
    rec = {"n_inner": len(inner), "n_valid": len(valid)}
    if len(inner) < 24 * 7 or len(valid) < 24:
        rec["reason"] = "inner_too_small"
        return None, rec
    keep, frec = D.screen_factors(inner, fp, disabled)
    rec["factors"] = frec
    if not keep:
        rec["reason"] = "no_factor_passed"
        return None, rec
    best = None
    for l2 in rc["model"]["l2"]:
        if len(trials) >= budget["max_trials"]:
            rec["reason"] = "budget_exhausted"
            break
        art = fit_pipeline(inner, keep, l2, symbol)
        m = metrics(predict(art, valid), valid) if art else {"n": 0}
        trials.append({"stage": "inner", "factors": keep, "l2": l2, "valid": m, "ok": bool(art)})
        if art and m.get("ic") is not None and (best is None or m["ic"] > best[1]):
            best = (l2, m["ic"])
    if best is None:
        rec.setdefault("reason", "no_valid_trial")
        return None, rec
    keep2, frec2 = D.screen_factors(train, fp, disabled)       # 用整个训练期按同一规则重新筛选（不看外层）
    keep2 = keep2 or keep
    art = fit_pipeline(train, keep2, best[0], symbol)
    rec.update(chosen_l2=best[0], inner_ic=best[1], final_factors=keep2, final_factor_records=frec2)
    return art, rec


# ====================================================================== 同源执行估计（GridEngine + SimCore）
def execution_eval(samples, scores, rc, funding_events):
    """把方向分送进现有网格引擎（情绪 switch 模式）和 SimCore，在小时收盘路径上做受限模拟。
    每个方法独立账户；手续费 / 滑点按研究配置，压力场景费用翻倍；资金费按真实事件时间。"""
    from sim_core import SimCore
    st, cost = rc["strategy"], rc["cost"]
    res = {"limits": ["只有小时收盘价路径（受限模拟），不是逐笔撮合，结果是影子估计"]}
    if not samples:
        return dict(res, ok=False, reason="no_samples")
    t0, t1 = samples[0]["t"], samples[-1]["t"]
    fe = [(t, r) for t, r in (funding_events or []) if t0 <= t <= t1]
    gaps = np.diff([t0] + [t for t, _ in fe] + [t1]) / H if fe else [((t1 - t0) / H)]
    res["funding_events"] = len(fe)
    res["cost_complete"] = bool(fe) and max(gaps) <= 9
    if not res["cost_complete"]:
        res["reason"] = "funding_events_missing"
    for scen, mult in (("base", 1.0), ("stress", float(cost["stress_mult"]))):
        for name, sc in scores.items():
            cfg = {"grid": {"grid_count": st["grid_count"], "range_mode": "pct", "range_pct": st["range_pct"],
                            "min_step_pct": 0}, "trend": {"enabled": False}, "funding": {"enabled": False},
                   "sentiment": {"enabled": name != "none", "threshold": st["threshold"], "mode": "switch",
                                 "min_hold_hours": 12, "governor": {"enabled": False}},
                   "risk": {"max_loss_usdt": 0}, "leverage": 3,
                   "backtest": {"initial_capital": st["capital"], "maker_fee": cost["maker"] * mult,
                                "taker_fee": cost["taker"] * mult, "slippage_pct": cost["slippage_pct"] * mult,
                                "fill_through_pct": 0.02}}
            qty = st["usdt_per_grid"] / samples[0]["close"]
            core = SimCore(cfg, qty)
            core.start(samples[0]["close"], t0, None, sc[0] if name != "none" else None)
            fi = 0
            for i in range(1, len(samples)):
                a, b = samples[i - 1], samples[i]
                if b["t"] - a["t"] > H:                         # 断流：不把缺口两边的价格当成可信成交路径
                    continue
                while fi < len(fe) and fe[fi][0] <= b["t"]:
                    core.funding(fe[fi][1], b["close"])
                    fi += 1
                core.segment(a["close"], b["close"], b["t"])
                if name != "none" and sc[i] is not None:
                    core.sentiment(sc[i], b["close"], b["t"])
            px = samples[-1]["close"]
            acc = core.acc
            res.setdefault(scen, {})[name] = {"pnl": acc.pnl(px), "fees": acc.fees, "funding": acc.funding,
                                              "fills": acc.fills, "end_pos": acc.pos}
    return dict(res, ok=True)


# ====================================================================== 一次完整研究运行
def run(symbol, snap, rc, root, now=None, run_id=None, strategy_context=None):
    reg = Registry(root, symbol)
    now = now or now_ms()
    t_start = time.time()
    rid = run_id or f"run-{datetime.utcnow():%Y%m%d%H%M%S}-{D.digest([symbol, snap.get('data_hash'), now])[:6]}"
    rdir = reg.path("runs", rid)
    os.makedirs(rdir, exist_ok=True)
    rch = D.digest(rc)
    man = {"run_id": rid, "symbol": reg.symbol, "snapshot_id": snap.get("snapshot_id"), "data_hash": snap.get("data_hash"),
           "code_hash": code_hash(), "research_config_hash": rch, "method_version": METHOD_VERSION,
           "target_spec": rc["target"], "fit_cutoff": min(now, snap.get("cutoff") or now), "evaluation_cutoff": now,
           "started_at": now_ms(), "job_status": "running", "validation_status": "not_evaluated", "reason_codes": [],
           "strategy_context_hash": D.digest(strategy_context or rc["strategy"]),
           "cost_spec_id": D.digest(rc["cost"]), "budget": rc["budget"], "seed": 0}
    D.write_atomic(os.path.join(rdir, "manifest.json"), man)
    D.write_atomic(os.path.join(rdir, "config.resolved.json"), rc)
    reg.event("run_started", run_id=rid, snapshot_id=man["snapshot_id"])
    trials, report = [], {"run_id": rid, "symbol": reg.symbol}

    def finish(job, valid, reasons, **extra):
        man.update(job_status=job, validation_status=valid, reason_codes=reasons, finished_at=now_ms(),
                   wall_s=round(time.time() - t_start, 2), trials=len(trials), **extra)
        with open(os.path.join(rdir, "trials.jsonl"), "w", encoding="utf-8") as f:
            for t in trials:
                f.write(json.dumps(t, ensure_ascii=False, default=str) + "\n")
        report.update(manifest=man, status_cn=STATUS_CN.get(valid, valid))
        D.write_atomic(os.path.join(rdir, "report.json"), report)
        D.write_atomic(os.path.join(rdir, "manifest.json"), man)
        reg.event("run_finished", run_id=rid, job_status=job, validation_status=valid, reasons=reasons)
        write_latest(reg, report)
        return report

    try:
        D.write_atomic(os.path.join(rdir, "data_quality.json"), snap.get("quality") or {})
        report["quality"] = snap.get("quality")
        if not snap.get("ok"):
            return finish("completed", "insufficient", ["data_quality"] + list((snap.get("quality") or {}).get("reasons") or []))
        samples = D.matured(snap["samples"], man["fit_cutoff"])
        if len(samples) < rc["data"]["min_matured_samples"]:
            return finish("completed", "insufficient", ["too_few_matured_samples"], n_matured=len(samples))
        disabled = (snap.get("quality") or {}).get("disabled_factors") or []
        sp = rc["split"]
        plan = D.split_plan(samples, sp["outer_folds"], sp["test_hours"], sp["holdout_hours"], sp["gap_hours"] * H)
        plan["split_plan_id"] = D.digest(plan)
        man["split_plan_id"] = plan["split_plan_id"]
        D.write_atomic(os.path.join(rdir, "split_plan.json"), plan)
        report["split_plan"] = plan
        if plan["reason"]:
            return finish("completed", "insufficient", [plan["reason"]])
        # ---------- 外层滚动检验：评价「选择流程」，不是某一个固定模型
        folds = []
        for k, fd in enumerate(plan["folds"]):
            if time.time() - t_start > rc["budget"]["max_wall_s"] or len(trials) >= rc["budget"]["max_trials"]:
                return finish("budget_exhausted", "insufficient", ["budget_exhausted"], folds_done=k)
            a, b = fd["test"]
            train = D.purged_train(samples, a, sp["gap_hours"] * H)
            test = [s for s in samples if a <= s["t"] < b]
            art, rec = select(train, rc, reg.symbol, disabled, trials, rc["budget"])
            row = {"fold": k, "test": [a, b], "n_train": len(train), "n_test": len(test), "selection": rec}
            if art:
                preds = {"candidate": predict(art, test), **{n: baseline_preds(test, n) for n in BASELINES}}
                row["compare"], _ = common_compare(test, preds)
                row["factors"] = art["factors"]
                trials.append({"stage": "outer", "fold": k, "factors": art["factors"], "l2": art["l2"],
                               "test": row["compare"]["candidate"]})
            folds.append(row)
        report["folds"] = folds
        ok_f = [f for f in folds if f.get("compare")]
        report["policy"] = {
            "folds": len(ok_f),
            "mean_ic": float(np.mean([f["compare"]["candidate"]["ic"] or 0 for f in ok_f])) if ok_f else None,
            "positive_folds": sum(1 for f in ok_f if (f["compare"]["candidate"]["ic"] or 0) > 0),
            "note": "每折重新筛因子 / 选参数的「选择流程」成绩，不是最终固定模型的独立确认"}
        if len(ok_f) < 2:
            return finish("completed", "insufficient", ["too_few_valid_folds"])
        # ---------- 最终候选：只用保留区间之前的数据选择并冻结
        ho = plan["holdout"]
        dev = D.purged_train(samples, ho[0], sp["gap_hours"] * H)
        art, rec = select(dev, rc, reg.symbol, disabled, trials, rc["budget"])
        report["final_selection"] = rec
        if not art:
            return finish("completed", "rejected" if rec.get("reason") == "no_factor_passed" else "insufficient",
                          [rec.get("reason") or "selection_failed"])
        art.update(run_id=rid, snapshot_id=snap["snapshot_id"], data_hash=snap["data_hash"], code_hash=man["code_hash"],
                   research_config_hash=rch, fit_cutoff=ho[0], training_finished_at=now_ms(),
                   parent_pipeline_id=(reg.active() or {}).get("champion"))
        art["model_available_at"] = now_ms()          # 工件写盘并校验通过的时刻；之后的数据才算前向
        reg.save_model(art)
        if not reg.load_model(art["pipeline_id"]):
            return finish("failed", "not_evaluated", ["artifact_verify_failed"])
        report["pipeline_id"] = art["pipeline_id"]
        report["factors"] = {"kept": art["factors"], "records": rec.get("final_factor_records")}
        # ---------- 保留区间：只看一次；同一区间被别的流水线用过 → 不再算独立检验
        test = [s for s in samples if ho[0] <= s["t"] < ho[1]]
        ledger = reg.read("holdout_ledger.json", default={}) or {}
        key = f"{ho[0]}-{ho[1]}"
        prev = ledger.get(key)
        reused = prev is not None and prev["pipeline_id"] != art["pipeline_id"]
        if prev is None:
            ledger[key] = {"pipeline_id": art["pipeline_id"], "run_id": rid, "t": now_ms()}
            D.write_atomic(reg.path("holdout_ledger.json"), ledger)
        preds = {"candidate": predict(art, test), **{n: baseline_preds(test, n) for n in BASELINES}}
        cmp_, idx = common_compare(test, preds)
        report["holdout"] = {"range": ho, "compare": cmp_, "reused": reused,
                             "evidence_role": "development" if reused else "holdout_independent",
                             "note": "历史未见留出（历史数据，可用时间多为假设值），不是实际同期前向证据"}
        # ---------- 同源执行估计
        sub = [test[i] for i in idx]
        ex = execution_eval(sub, {"candidate": [preds["candidate"][i] for i in idx],
                                  "weighted": [preds["weighted"][i] for i in idx], "none": [None] * len(idx)},
                            rc, snap.get("funding_events"))
        report["execution"] = ex
        D.write_atomic(os.path.join(rdir, "execution_evaluation.json"), ex)
        D.write_atomic(os.path.join(rdir, "evaluation.json"), {"folds": folds, "holdout": report["holdout"]})
        # ---------- 证据结论（门槛来自冻结的研究配置）
        c, w = cmp_["candidate"], cmp_["weighted"]
        reasons = []
        if c.get("common", 0) < rc["promotion"]["min_holdout"]:
            reasons.append("holdout_too_small")
        if reused:
            reasons.append("holdout_reused")
        if not ex.get("cost_complete"):
            reasons.append("cost_evidence_incomplete")
        if c.get("ic") is None or c["ic"] <= 0:
            reasons.append("holdout_ic_not_positive")
        elif w.get("ic") is not None and c["ic"] <= w["ic"] + rc["promotion"]["margin_ic"]:
            reasons.append("not_better_than_weighted")
        if ex.get("ok") and ex["stress"]["candidate"]["pnl"] < ex["stress"]["none"]["pnl"]:
            reasons.append("stress_cost_worse_than_neutral")
        if not reasons:
            valid = "eligible_for_forward"
            reg.set_life(art["pipeline_id"], "shadow", "保留区间和成本检验通过，进入研究影子前向验证")
        else:
            hard = {"holdout_ic_not_positive", "not_better_than_weighted", "stress_cost_worse_than_neutral"}
            valid = "rejected" if hard & set(reasons) else "insufficient"
            reg.set_life(art["pipeline_id"], "candidate" if valid == "insufficient" else "retired", "；".join(reasons))
        return finish("completed", valid, reasons, pipeline_id=art["pipeline_id"],
                      model_available_at=art["model_available_at"])
    except ResearchError as e:
        return finish("failed", "not_evaluated", ["error"], error=str(e))


def write_latest(reg, report):
    """backtest_results/latest_research_<币种>.json：只是最近一次报告的索引，不是冠军指针。"""
    out = os.path.join(os.path.dirname(reg.root.rstrip(os.sep)), "..", "backtest_results") \
        if os.path.basename(reg.root.rstrip(os.sep)) == "research" else os.path.join(reg.root, "_latest")
    out = os.path.realpath(out)
    try:
        D.write_atomic(os.path.join(out, f"latest_research_{reg.symbol}.json"),
                       {"created": time.strftime("%Y-%m-%d %H:%M:%S"), "symbol": reg.symbol,
                        "run_id": report.get("run_id"), "manifest": report.get("manifest"),
                        "status_cn": report.get("status_cn"), "pipeline_id": report.get("pipeline_id"),
                        "holdout": report.get("holdout"), "policy": report.get("policy"),
                        "factors": report.get("factors"), "execution": report.get("execution"),
                        "quality": report.get("quality")})
    except OSError:
        pass


# ====================================================================== 前向比较、晋升、回退
def forward(symbol, snap, rc, root, now=None):
    """对研究影子 / 冠军模型：只用模型可用之后、本机实际接收（measured）的新数据产生预测并追加保存（不改写）；
    再在共同的、已成熟的样本上比较。返回每个候选的结论。"""
    reg = Registry(root, symbol)
    now = now or now_ms()
    lc = reg.lifecycle()
    act = reg.active()
    champ = act.get("champion")
    live = [a for a in reg.models() if lc.get(a["pipeline_id"], {}).get("state") in ("shadow", "champion")]
    need_measured = rc["promotion"]["require_measured"]
    store = {}
    for art in live + [None]:
        pid = art["pipeline_id"] if art else "baseline-weighted"
        avail_from = art["model_available_at"] if art else 0
        pfile = reg.path("forward", pid, "predictions.jsonl")
        have = {}
        if os.path.exists(pfile):
            with open(pfile, encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        r = json.loads(line)
                        have[r["prediction_id"]] = r
        new = []
        cand = [s for s in snap["samples"] if s["t"] >= avail_from and s["available_at"] <= now
                and (s["availability_basis"] == "measured" or not need_measured)]
        if cand:
            scores = predict(art, cand) if art else baseline_preds(cand, "weighted")
            for s, v in zip(cand, scores):
                prid = D.digest([pid, s["t"]])
                if prid in have or v is None:
                    continue                                 # 已保存的预测不重算、不覆盖（重启也不会重复计数）
                r = {"prediction_id": prid, "pipeline_id": pid, "decision_time": s["t"], "predicted_at": now,
                     "score": v, "input_cutoff": s["t"], "available_at": s["available_at"],
                     "label_end": s["label_end"], "evidence_role": "forward"}
                new.append(r)
                have[prid] = r
        if new:
            os.makedirs(os.path.dirname(pfile), exist_ok=True)
            with open(pfile, "a", encoding="utf-8") as f:
                for r in new:
                    f.write(json.dumps(r) + "\n")
        store[pid] = {r["decision_time"]: r["score"] for r in have.values()}
    labels = {s["t"]: s for s in snap["samples"] if s["label"] is not None and s["label_available_at"] <= now}
    out = {}
    pol = rc["promotion"]
    for art in live:
        pid = art["pipeline_id"]
        if pid == champ:
            continue
        ref = champ if champ and champ in store else "baseline-weighted"
        common = sorted(t for t in store[pid] if t in store.get(ref, {}) and t in labels)
        sub = [labels[t] for t in common]
        mc = metrics([store[pid][t] for t in common], sub)
        mr = metrics([store[ref][t] for t in common], sub)
        span = (common[-1] - common[0]) / H if common else 0
        if len(common) < pol["min_common"] or span < pol["min_span_h"] or mc.get("ic") is None or mr.get("ic") is None:
            st, why = "forward_pending", f"共同成熟样本 {len(common)} / {pol['min_common']}，跨度 {span:.0f} / {pol['min_span_h']} 小时"
        elif mc["ic"] > mr["ic"] + pol["margin_ic"]:
            st, why = "eligible_for_research_promotion", f"前向 IC {mc['ic']:+.3f} 优于{'冠军' if ref == champ else '加权基线'} {mr['ic']:+.3f}"
        else:
            st, why = "rejected", f"前向 IC {mc['ic']:+.3f} 没有优于{'冠军' if ref == champ else '加权基线'} {mr['ic']:+.3f}"
        out[pid] = {"status": st, "why": why, "against": ref, "common": len(common), "span_h": span,
                    "candidate": mc, "reference": mr, "bootstrap": ref != champ}
        reg.event("forward_compare", pipeline_id=pid, status=st, why=why, against=ref, common=len(common))
    D.write_atomic(reg.path("forward", "latest_compare.json"), {"t": now, "results": out})
    return out


def promote(symbol, pid, root, why=""):
    reg = Registry(root, symbol)
    art = reg.load_model(pid)
    if not art:
        raise ResearchError("模型工件不存在或已损坏，不能晋升")
    cmp_ = (reg.read("forward", "latest_compare.json", default={}) or {}).get("results", {}).get(pid)
    if not cmp_ or cmp_["status"] != "eligible_for_research_promotion":
        raise ResearchError("这个模型还没有足够的前向证据，不能晋升（只有前向比较通过才能晋升）")
    act = reg.active()
    old = act.get("champion")
    reg.set_active({"champion": pid, "prev": old, "promotion_effective_at": now_ms(), "why": why or cmp_["why"],
                    "feature_schema_id": art["feature_schema_id"], "target": art["target"]})
    if old:
        reg.set_life(old, "retired", f"被 {pid} 取代")
    reg.set_life(pid, "champion", why or cmp_["why"])
    reg.event("promoted", pipeline_id=pid, prev=old, why=why or cmp_["why"])
    return reg.active()


def compatible(art):
    return bool(art) and art.get("target", {}).get("horizon_h") == D.HORIZON_H and \
        all(f in D.FACTOR_IDS for f in art.get("factors", []))


def rollback(symbol, root, why="手动回退"):
    """回到上一个研究冠军；它不存在 / 已损坏 / 不兼容时暂停研究预测（不会强行输出 0 当中性）。不影响任何交易。"""
    reg = Registry(root, symbol)
    act = reg.active()
    prev = act.get("prev")
    art = reg.load_model(prev) if prev else None
    if compatible(art):
        reg.set_active({"champion": prev, "prev": None, "promotion_effective_at": now_ms(), "why": why,
                        "feature_schema_id": art["feature_schema_id"], "target": art["target"]})
        if act.get("champion"):
            reg.set_life(act["champion"], "quarantined", why)
        reg.set_life(prev, "champion", f"回退：{why}")
        reg.event("rollback", to=prev, why=why)
    else:
        reg.set_active({"champion": None, "prev": act.get("champion"), "paused": f"没有可用的兼容版本：{why}",
                        "promotion_effective_at": now_ms()})
        reg.event("paused", why=why)
    return reg.active()


def research_predict(symbol, root, samples):
    """研究影子推断：只读已验证的冠军工件；暂停 / 不兼容时返回 (None, 原因)。不训练、不联网、不碰交易。"""
    reg = Registry(root, symbol)
    act = reg.active()
    if not act.get("champion"):
        return None, act.get("paused") or "还没有研究冠军"
    art = reg.load_model(act["champion"])
    if not compatible(art):
        return None, "研究冠军工件损坏或和当前数据不兼容，已暂停研究预测"
    return predict(art, samples), act["champion"]


# ====================================================================== 自动触发（默认关闭）
def check_trigger(symbol, snap, rc, root, now=None):
    """返回 (动作, 原因)：skip / blocked / queue。只在研究配置 auto_enabled 时才可能 queue。"""
    reg = Registry(root, symbol)
    now = now or now_ms()
    if not rc["auto_enabled"]:
        return "skip", "研究自动运行没有开启（research.yaml → auto_enabled）"
    if not snap.get("ok"):
        return "blocked", "数据质量不合格：先修数据，不用重新训练掩盖"
    st = reg.read("schedule.json", default={}) or {}
    runs = [t for t in st.get("runs", []) if now - t < 86_400_000]
    if len(runs) >= rc["budget"]["max_runs_per_day"]:
        return "skip", "今天的研究次数已用完"
    if st.get("last") and now - st["last"] < rc["trigger"]["cooldown_h"] * H:
        return "skip", "冷却期内"
    if st.get("pending"):
        return "skip", "已有一个待处理的研究周期"
    m = D.matured(snap["samples"], now)
    new = sum(1 for s in m if s["label_available_at"] > st.get("last_cutoff", 0))
    if new < rc["trigger"]["min_new_matured"]:
        return "skip", f"新成熟样本 {new} / {rc['trigger']['min_new_matured']}"
    st.update(pending=True, queued_at=now)
    D.write_atomic(reg.path("schedule.json"), st)
    reg.event("trigger", action="queue", new_matured=new)
    return "queue", f"新成熟样本 {new} 个，排队研究"


def mark_run_done(symbol, root, cutoff, now=None):
    reg = Registry(root, symbol)
    st = reg.read("schedule.json", default={}) or {}
    now = now or now_ms()
    st.update(pending=False, last=now, last_cutoff=cutoff, runs=[t for t in st.get("runs", []) if now - t < 86_400_000] + [now])
    D.write_atomic(reg.path("schedule.json"), st)


def status(symbol, root):
    reg = Registry(root, symbol)
    lc = reg.lifecycle()
    runs = sorted(glob.glob(reg.path("runs") + "/*/manifest.json"))
    last = None
    if runs:
        with open(runs[-1], encoding="utf-8") as f:
            last = json.load(f)
    return {"symbol": reg.symbol, "active": reg.active(), "lifecycle": lc, "last_run": last,
            "forward": (reg.read("forward", "latest_compare.json", default={}) or {}).get("results"),
            "events": reg.events(30), "schedule": reg.read("schedule.json", default={})}


# ====================================================================== 从本机已有数据做快照（只读本地文件，不联网）
def local_snapshot(symbol, cutoff=None):
    import backtest
    import indicators as im
    import sentiment as sm
    from common import load_config
    cutoff = cutoff or now_ms()
    paths = sorted(glob.glob(os.path.join(BASE_DIR, "data", f"cache_{symbol}_5m.csv")) +
                   glob.glob(os.path.join(BASE_DIR, "data", f"{symbol}_5m_*.csv")))
    paths = [p for p in paths if "funding" not in p]
    if not paths:
        raise ResearchError(f"本机没有 {symbol} 的 K 线缓存，先让回测跑一次")
    rows = backtest._load(paths[0]) or []
    import kline_archive
    arch = kline_archive.load(symbol, "5m")
    if arch:
        rows = arch                                     # 有归档就用归档（只追加、不截断，结果可复现）
    hourly = im.aggregate([r[:6] for r in rows], H)
    store = sm.load_store(symbol)
    cfg = load_config()
    cfg["symbol"] = symbol
    cfg.setdefault("learning", {})["model"] = False
    sent = sm.compute(store, [(k[0], k[4]) for k in hourly[:-1]], cfg)
    frows = {t - 0: dict(f, _score=sc) for t, f, sc in zip(sent.get("ts") or [], sent.get("factors") or [],
                                                            sent.get("score") or [])}
    arr_path = os.path.join(BASE_DIR, "data", "sentiment", f"_arrivals_{symbol}.jsonl")
    arrivals = []
    if os.path.exists(arr_path):
        with open(arr_path, encoding="utf-8") as f:
            arrivals = [json.loads(x)["received_at"] for x in f if x.strip()]
    fund = []
    for t, v in ((store.get("funding") or {}).items() if isinstance(store.get("funding"), dict) else []):
        v = v[0] if isinstance(v, (list, tuple)) else v
        if v is not None:
            fund.append((int(t), float(v)))
    return make_snapshot(symbol, [(k[0], k[4]) for k in hourly], frows, cutoff, arrivals, fund)


def make_snapshot(symbol, price_rows, factor_rows, cutoff, arrivals=None, funding_events=None, policy=None):
    """factor_rows 的键是小时开盘时间（和 sentiment.compute 的 ts 对齐），可带 _score（现有加权分）。"""
    snap = D.build_snapshot(symbol, price_rows, factor_rows, cutoff, arrivals, policy)
    for s in snap.get("samples", []):
        f = (factor_rows or {}).get(s["t"] - H) or {}
        s["w"] = f.get("_score")
    snap["funding_events"] = sorted(funding_events or [])
    snap["data_hash"] = D.digest({"symbol": symbol, "cutoff": cutoff, "samples": snap.get("samples"),
                                  "funding": snap["funding_events"]})
    snap["snapshot_id"] = f"snap-{snap['data_hash']}"
    return snap


def save_snapshot(snap, root):
    reg = Registry(root, snap["symbol"])
    p = reg.path("snapshots", snap["snapshot_id"], "snapshot.json")
    if not os.path.exists(p):
        D.write_atomic(p, snap)
        D.write_atomic(reg.path("snapshots", snap["snapshot_id"], "manifest.json"),
                       {k: snap[k] for k in ("symbol", "cutoff", "data_hash", "snapshot_id", "policy")})
    return os.path.dirname(p)


def load_snapshot(path):
    p = os.path.join(path, "snapshot.json") if os.path.isdir(path) else path
    with open(p, encoding="utf-8") as f:
        snap = json.load(f)
    want = D.digest({"symbol": snap["symbol"], "cutoff": snap["cutoff"], "samples": snap["samples"],
                     "funding": snap.get("funding_events", [])})
    if want != snap.get("data_hash"):
        raise ResearchError("快照内容和哈希不符（被改过或损坏）")
    return snap


# ====================================================================== 命令行
def cli(argv):
    """python main.py research <run|status|forward|promote|rollback> --symbol X [...]。返回退出码。"""
    if not argv or argv[0] not in ("run", "status", "forward", "promote", "rollback"):
        print("用法：python main.py research run|status|forward|promote|rollback --symbol BTC-USDT-SWAP "
              "[--research-config 文件] [--snapshot 目录] [--output-dir 目录] [--pipeline 模型ID]")
        return 2
    op, args = argv[0], {}
    i = 1
    while i < len(argv):
        if not argv[i].startswith("--") or i + 1 >= len(argv):
            print(f"参数不对：{argv[i]}")
            return 2
        args[argv[i][2:]] = argv[i + 1]
        i += 2
    try:
        sym = check_symbol(args.get("symbol"))
        rc = load_rc(args.get("research-config"))
        root = args.get("output-dir") or os.path.join(BASE_DIR, "data", "research")
        if op == "status":
            print(json.dumps(status(sym, root), ensure_ascii=False, indent=1, default=str))
            return 0
        if op in ("promote", "rollback"):
            res = promote(sym, args.get("pipeline", ""), root) if op == "promote" else rollback(sym, root)
            print(json.dumps(res, ensure_ascii=False, default=str))
            return 0
        snap = load_snapshot(args["snapshot"]) if args.get("snapshot") else local_snapshot(sym)
        if snap["symbol"] != sym:
            raise ResearchError(f"快照是 {snap['symbol']} 的，不是 {sym}")
        save_snapshot(snap, root)
        if op == "forward":
            print(json.dumps(forward(sym, snap, rc, root), ensure_ascii=False, default=str))
            return 0
        rep = run(sym, snap, rc, root)
        m = rep["manifest"]
        print(f"研究运行 {m['run_id']}：任务 {m['job_status']}，证据结论：{rep['status_cn']}"
              f"（{'、'.join(m['reason_codes']) or '无'}）")
        if m["job_status"] == "completed":
            mark_run_done(sym, root, m["fit_cutoff"])
        return 0 if m["job_status"] in ("completed", "budget_exhausted") else 1
    except (ResearchError, KeyError, OSError, ValueError) as e:
        print(f"❌ {e}")
        return 1


if __name__ == "__main__":
    sys.exit(cli(sys.argv[1:]))
