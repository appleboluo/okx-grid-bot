"""
机器学习方向模型 —— 让程序自己从数据里学会「怎么组合因子判断方向」，并持续更新。

模型：带正则化的逻辑回归（简单、稳定、不容易过拟合；可以直接看出学到了什么）
输入：9 个因子得分 + 价格特征（近 4 小时 / 24 小时涨跌、波动率）
目标：未来 24 小时是涨还是跌

持续学习（滚动训练，严格不偷看未来）：
  · 每 24 小时用「最近 N 天、结果已经揭晓的数据」重新训练一次
  · 冠军 / 挑战者机制：新训练的模型（挑战者）必须在最近 7 天的「留出数据」上
    比当前模型（冠军）表现更好，才会替换它；否则继续用旧模型
  · 信心系数：冠军在留出数据上的 IC 越高，输出越果断；IC ≤ 0 时输出 0（不下判断）
"""
import math
import time

import numpy as np

from sentiment import FACTORS

H = 3_600_000
PRICE_FEATS = ["ret_4h", "ret_24h", "vol_24h"]
FEATS = list(FACTORS) + PRICE_FEATS
FEAT_CN = {**{k: v[0] for k, v in FACTORS.items()},
           "ret_4h": "近4小时涨跌", "ret_24h": "近24小时涨跌", "vol_24h": "24小时波动率"}


def _rolling_z(x, w=168):
    out = np.zeros_like(x)
    for i in range(len(x)):
        seg = x[max(0, i - w + 1):i + 1]
        sd = seg.std()
        out[i] = (x[i] - seg.mean()) / sd if sd > 1e-12 else 0.0
    return np.clip(out, -4, 4)


def build_features(sent, hourly):
    closes = np.array([c for _, c in hourly], dtype=float)
    n = len(closes)
    X = np.zeros((n, len(FEATS)))
    for i, f in enumerate(sent["factors"]):
        for j, k in enumerate(FACTORS):
            v = f.get(k)
            X[i, j] = 0.0 if v is None else v
    lr = np.zeros(n)
    lr[1:] = np.log(closes[1:] / closes[:-1])
    r4 = np.array([lr[max(0, i - 3):i + 1].sum() for i in range(n)])
    r24 = np.array([lr[max(0, i - 23):i + 1].sum() for i in range(n)])
    v24 = np.array([lr[max(0, i - 23):i + 1].std() for i in range(n)])
    base = len(FACTORS)
    X[:, base] = np.tanh(_rolling_z(r4) / 1.5)
    X[:, base + 1] = np.tanh(_rolling_z(r24) / 1.5)
    X[:, base + 2] = np.tanh(_rolling_z(v24) / 1.5)
    return X, closes


def fit_logit(X, y, w, l2=1.0, iters=25):
    """带 L2 正则的逻辑回归（牛顿法）。返回 (系数, 均值, 标准差)。"""
    mu, sd = X.mean(0), X.std(0)
    sd[sd < 1e-9] = 1.0
    Z = np.hstack([np.ones((len(X), 1)), (X - mu) / sd])
    beta = np.zeros(Z.shape[1])
    reg = np.eye(Z.shape[1]) * l2
    reg[0, 0] = 0
    for _ in range(iters):
        p = 1 / (1 + np.exp(-np.clip(Z @ beta, -30, 30)))
        g = Z.T @ (w * (p - y)) + reg @ beta
        Hm = (Z * (w * p * (1 - p))[:, None]).T @ Z + reg
        try:
            step = np.linalg.solve(Hm, g)
        except np.linalg.LinAlgError:
            break
        beta -= step
        if np.abs(step).max() < 1e-6:
            break
    return beta, mu, sd


def predict(model, X):
    beta, mu, sd = model
    Z = np.hstack([np.ones((len(X), 1)), (X - mu) / sd])
    return 1 / (1 + np.exp(-np.clip(Z @ beta, -30, 30)))


def _ic(a, b):
    if len(a) < 30 or np.std(a) < 1e-12 or np.std(b) < 1e-12:
        return None
    return float(np.corrcoef(a, b)[0, 1])


def walk_forward(sent, hourly, cfg):
    """
    按时间顺序滚动训练，返回每小时的模型分数（-1 ~ +1，None = 还没有可用模型）和训练记录。
    第 i 小时的分数只用到第 i 小时为止已经知道的信息。
    """
    lc = cfg.get("learning", {}) or {}
    horizon = 24
    every = int(lc.get("retrain_hours", 24))
    window = int(lc.get("train_days", 60)) * 24
    hold = int(lc.get("holdout_days", 7)) * 24
    min_train = int(lc.get("min_train_hours", 360))
    l2 = float(lc.get("l2", 5.0))
    half = float(lc.get("half_life_days", 20)) * 24
    margin = float(lc.get("replace_margin", 0.01))
    ic_ref = float(lc.get("ic_ref", 0.05))

    X, closes = build_features(sent, hourly)
    n = len(closes)
    fwd = np.full(n, np.nan)
    fwd[:n - horizon] = closes[horizon:] / closes[:n - horizon] - 1
    y = (fwd > 0).astype(float)

    scores = [None] * n
    live = np.full(n, np.nan)          # 每小时当时实际给出的预测（只用当时已有的冠军，事后不改）
    log = []
    champ, champ_scale, conf = None, 1.0, 0.0
    for i in range(n):
        # 重训时刻按真实时间对齐（UTC 小时数整除 every），不随输入数据的起点变化而漂移
        if (hourly[i][0] // H) % every == 0:
            lab_end = i - horizon                     # 0..lab_end 的样本，结果已经揭晓
            if lab_end + 1 >= min_train + hold:
                h0 = lab_end - hold + 1                # 留出期：[h0, lab_end]
                t1 = h0 - horizon                      # 训练期结束（隔开 24 小时，防止信息泄漏）
                t0 = max(0, t1 - window)
                if t1 - t0 >= min_train:
                    tr = slice(t0, t1)
                    age = (t1 - np.arange(t0, t1))
                    w = 0.5 ** (age / half)
                    chall = fit_logit(X[tr], y[tr], w, l2)
                    hx, hf = X[h0:lab_end + 1], fwd[h0:lab_end + 1]
                    pc = 2 * predict(chall, hx) - 1
                    ic_c = _ic(pc, hf)
                    # 旧冠军用它「当时实时给出的预测」考试：那些预测都在结果揭晓前做出，没见过答案。
                    # （直接拿现在的冠军重算留出期不公平：冠军是用包含这段时间的数据训练的）
                    lp = live[h0:lab_end + 1]
                    ok = ~np.isnan(lp)
                    ic_k = _ic(lp[ok], hf[ok]) if champ is not None and ok.sum() >= hold // 2 else None
                    accept = ic_c is not None and ic_c > 0 and (champ is None or ic_k is None or ic_c > ic_k + margin)
                    if accept:
                        # 用训练 + 留出期的全部数据重新训练，成为新冠军
                        full = slice(t0, lab_end + 1)
                        age = (lab_end + 1 - np.arange(t0, lab_end + 1))
                        champ = fit_logit(X[full], y[full], 0.5 ** (age / half), l2)
                        ref_ic = ic_c
                    else:
                        ref_ic = ic_k
                    if champ is not None:
                        s_hold = 2 * predict(champ, hx) - 1
                        champ_scale = float(np.std(s_hold)) or 1.0
                        conf = 0.0 if ref_ic is None or ref_ic <= 0 else min(1.0, ref_ic / ic_ref)
                    log.append({"i": i, "ts": hourly[i][0] + H, "challenger_ic": ic_c, "champion_ic": ic_k,
                                "accepted": accept, "confidence": conf})
        if champ is not None:
            s = float(2 * predict(champ, X[i:i + 1])[0] - 1)
            live[i] = s
            scores[i] = math.tanh(s / champ_scale / 1.5) * conf
    return scores, log, champ


def model_version(sent):
    """当前冠军模型的版本号：最近一次被采用的训练时间 + 系数摘要。没有模型返回 None。"""
    import hashlib
    champ, log = sent.get("model"), sent.get("model_log") or []
    if champ is None:
        return None
    acc = [r for r in log if r["accepted"]]
    t = acc[-1]["ts"] if acc else 0
    h = hashlib.sha256(np.asarray(champ[0], dtype=float).round(10).tobytes()).hexdigest()[:8]
    return f"m{time.strftime('%m%d%H', time.gmtime(t / 1000))}-{h}"


def apply(sent, hourly, cfg):
    """把模型分数放进 sent：sent['score'] 换成模型分（没有模型时保留加权分），原加权分存在 score_weighted。"""
    lc = cfg.get("learning", {}) or {}
    if not lc.get("model", False) or not sent.get("ts"):
        return sent
    raw, log, champ = walk_forward(sent, hourly, cfg)
    smooth = max(1, int((cfg.get("sentiment", {}) or {}).get("smooth_hours", 3)))
    k = 2 / (smooth + 1)
    sm, e = [], None
    for v in raw:
        if v is None:
            sm.append(None)
            e = None
            continue
        e = v if e is None else v * k + e * (1 - k)
        sm.append(e)
    sent["score_weighted"] = sent["score"]
    sent["score_source"] = ["model" if m is not None else "weighted" for m in sm]   # 模型分 / 模型没就绪时的加权分回退
    sent["score"] = [m if m is not None else w for m, w in zip(sm, sent["score"])]
    sent["model_log"] = log
    sent["model"] = champ
    return sent


def describe(sent, log=print):
    """打印模型状态和学到的东西。"""
    ml = sent.get("model_log")
    if ml is None:
        return
    log("\n  机器学习模型（持续学习）")
    if not ml:
        log("    数据还不够，模型尚未开始训练（至少需要约 22 天数据），暂用加权综合分")
        return
    acc = sum(1 for r in ml if r["accepted"])
    last = ml[-1]
    ic = lambda v: f"{v:+.3f}" if v is not None else "-"
    log(f"    已滚动训练 {len(ml)} 次，其中 {acc} 次新模型胜出并替换旧模型")
    log(f"    最近一次：新模型留出期 IC {ic(last['challenger_ic'])}，旧模型 {ic(last['champion_ic'])}，"
        f"{'替换' if last['accepted'] else '保留旧模型'}；当前信心 {last['confidence']:.2f}")
    if last["confidence"] == 0:
        log("    → 模型认为最近没有可靠的规律，输出为 0（不做方向判断，保持中性）")
    champ = sent.get("model")
    if champ is not None:
        beta = champ[0][1:]
        order = np.argsort(-np.abs(beta))[:5]
        log("    模型目前最看重的特征（正数 = 越大越看涨，负数 = 越大越看跌）：")
        for j in order:
            log(f"      {FEAT_CN[FEATS[j]]:<10} {beta[j]:+.3f}")


def info(sent):
    """模型状态（给网页控制台）。没有模型时返回 None。"""
    ml = sent.get("model_log")
    if ml is None:
        return None
    if not ml:
        return {"trained": 0}
    last, champ = ml[-1], sent.get("model")
    top = []
    if champ is not None:
        beta = champ[0][1:]
        top = [{"name": FEAT_CN[FEATS[j]], "weight": float(beta[j])} for j in np.argsort(-np.abs(beta))[:6]]
    return {"trained": len(ml), "accepted": sum(1 for r in ml if r["accepted"]),
            "challenger_ic": last["challenger_ic"], "champion_ic": last["champion_ic"],
            "last_accepted": last["accepted"], "confidence": last["confidence"], "top": top}
