"""独立研究流程的离线测试（合成数据，只证明流程和门槛正确，不是市场有效性证据）。
对应任务书「自学习与因子研究集成」第四节关键断言 R01–R16。"""
import copy
import json
import os
import subprocess
import sys
import tempfile
import time

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import research as RS  # noqa: E402
import research_data as D  # noqa: E402

H = D.H
NOW = (int(time.time() * 1000) // H) * H
DAYS = 80


def synth(days=DAYS, seed=3, strength=2.0, start=None, measured_from=None, noise_only=False):
    """合成：一个慢变信号 s 决定未来收益；taker_flow ≈ s，top_trader 是它的完全复制，basis 是常数，
    options_pc 全缺失，fear_greed 是噪声并有 30% 缺失。"""
    rng = np.random.default_rng(seed)
    n, N = days * 24, 100 * 24                     # 先生成固定长度的整条路径再截取：加长时前面完全不变
    t0 = start if start is not None else NOW - DAYS * 24 * H
    s = np.zeros(N)
    eps = rng.normal(0, 0.17, N)
    for i in range(1, N):
        s[i] = 0.985 * s[i - 1] + eps[i]
    r = (0 if noise_only else 0.0006 * strength) * s + rng.normal(0, 0.004, N)
    close = 30000 * np.exp(np.cumsum(r))
    noise = rng.normal(size=(N, 8))
    miss = rng.random(N)
    prices, frows = [], {}
    for i in range(n):
        ts = t0 + i * H
        prices.append((ts, float(close[i - 1] if i else 30000.0)))
        flow = float(s[i - 1] + 0.3 * noise[i, 0]) if i else 0.0
        frows[ts] = {"taker_flow": flow, "top_trader": flow, "basis": 0.5, "options_pc": None,
                     "fear_greed": None if miss[i] < 0.3 else float(noise[i, 1]),
                     "retail_ratio": float(noise[i, 2]), "funding": float(noise[i, 3]), "oi_price": float(noise[i, 4]),
                     "liquidation": float(noise[i, 5]), "_score": float(noise[i, 6])}
    fund = [(t0 + k * 8 * H, 0.0001) for k in range(n // 8)]
    arr = [t0 + i * H + H + 60_000 for i in range(n) if measured_from is not None and t0 + i * H >= measured_from]
    return prices, frows, fund, arr


def snap_of(days=DAYS, cutoff=None, **kw):
    p, f, fund, arr = synth(days, **kw)
    cutoff = cutoff or (p[-1][0] + H)
    return RS.make_snapshot("BTC-USDT-SWAP", p, f, cutoff, arr, fund)


RC = RS.load_rc(None)
RC = RS._merge(RS.DEFAULT_RC, {"split": {"outer_folds": 3, "test_hours": 168, "holdout_hours": 240},
                               "promotion": {"min_common": 48, "min_span_h": 48}})

# ====================================================================== 数据质量 / 标签（R01 R02）
B0 = 1_790_000_000_000 // H * H
rows = [(B0, 100.0), (B0 + H, 101.0), (B0 + H, 101.0), (B0 + 2 * H, 102.0), (B0 + 2 * H, 999.0), (B0 + 4 * H, 104.0),
        (B0 + 3 * H, 103.0), ((B0 + 5 * H) // 1000, 105.0), (B0 + 6 * H, -1.0), (B0 + 7 * H, 107.0)]
prices, q = D.hourly_quality(rows, cutoff_ms=B0 + 7 * H + H // 2)
assert q["duplicates"] == 2 and q["conflicts"] == 1 and q["out_of_order"] == 1 and q["unit_fixed"] == 1, q
assert q["unclosed"] == 1 and q["bad_values"] == 1, q
_, qg = D.hourly_quality([(B0, 1.0), (B0 + 2 * H, 1.0), (B0 + 3 * H, 1.0)], cutoff_ms=B0 + 4 * H)
assert qg["missing_hours"] == 1 and abs(qg["coverage"] - 0.75) < 1e-9
assert prices[B0 + 2 * H] == 102.0 and "conflicting_duplicates" in q["reasons"]          # 冲突保留第一次出现的值并标记
_, q2 = D.hourly_quality([(B0, 1.0), (B0 + H, 1.0)], cutoff_ms=B0 + 20 * H)
assert "stale_data" in q2["reasons"]
print("R02 质量：重复 / 冲突 / 乱序 / 秒级时间戳 / 未收盘 / 坏值 / 缺小时 / 陈旧都准确计数 ✓")

p, f, fund, arr = synth(20)
gap_t = p[200][0]
p2 = [x for x in p if x[0] != gap_t]                                    # 中间删掉一小时
sn = RS.make_snapshot("BTC-USDT-SWAP", p2, f, p2[-1][0] + H, [], fund)
by_t = {s["t"]: s for s in sn["samples"]}
hit = by_t[gap_t + H - 24 * H]
assert hit["label"] is None and hit["label_available_at"] is None       # 正好 24 小时后缺数据 → 没有标签（不变成 25 小时）
assert all(s["label_end"] - s["t"] == 24 * H for s in sn["samples"])
s0 = sn["samples"][0]
assert s0["availability_basis"] == "modeled" and s0["available_at"] > s0["t"]   # 旧数据：可用时间是假设值
m = D.matured(sn["samples"], s0["label_available_at"] - 1)
assert s0 not in m and s0 in D.matured(sn["samples"], s0["label_available_at"])   # 成熟前 1 毫秒不进训练
long = RS.make_snapshot("BTC-USDT-SWAP", p + [(p[-1][0] + k * H, p[-1][1]) for k in range(1, 49)], f,
                        p[-1][0] + 49 * H, [], fund)
short = RS.make_snapshot("BTC-USDT-SWAP", p, f, p[-1][0] + H, [], fund)
lt = {s["t"]: s for s in long["samples"]}
assert all(lt[s["t"]]["f"] == s["f"] and lt[s["t"]]["close"] == s["close"] for s in short["samples"])   # R01
print("R01/R02 追加未来数据不改变过去的特征；24 小时标签不漂移；未成熟标签不训练；旧数据可用时间标为假设 ✓")

# ====================================================================== 因子筛选 / 处理器（R03 R04 R05）
snap = snap_of()
samples = D.matured(snap["samples"], snap["cutoff"])
train = samples[:24 * 50]
keep, rec = D.screen_factors(train, RC["factors"], snap["quality"]["disabled_factors"])
assert "taker_flow" in keep or "top_trader" in keep
dup = [k for k in ("taker_flow", "top_trader") if rec[k]["status"] == "rejected"]
assert len(dup) == 1 and "高度相关" in rec[dup[0]]["reason"]                    # 互为复制：按冻结规则只留一个
assert rec["basis"]["status"] == "rejected" and rec["basis"]["reason"] == "常数"
assert rec["options_pc"]["status"] == "insufficient_data"
proc = D.fit_processor(train, ["fear_greed"])
z = dict(train[0], f=dict(train[0]["f"], fear_greed=0.0))
miss = dict(train[0], f=dict(train[0]["f"], fear_greed=None))
X = D.transform(proc, [z, miss])
assert "fear_greed" in proc["mask"] and X[0, -1] == 0.0 and X[1, -1] == 1.0                  # R04 真 0 和缺失可区分
a = 24 * 60 * H + samples[0]["t"]
tr = D.purged_train(samples, a)
assert all(s["label_end"] < a for s in tr)                                  # R06 跨边界标签被清除
art1, _ = RS.select(tr, RC, "BTC-USDT-SWAP", [], [], RC["budget"])
poisoned = [dict(s, label=-s["label"]) if s["t"] >= a else s for s in samples]   # 改外层检验标签
art2, _ = RS.select(D.purged_train(poisoned, a), RC, "BTC-USDT-SWAP", [], [], RC["budget"])
assert art1["pipeline_id"] == art2["pipeline_id"] and art1["proc"] == art2["proc"]          # R03
print("R03/R04/R05 复制因子 / 常数 / 全缺失按规则处理；缺失掩码；改外层标签不影响训练内选择 ✓")

# ====================================================================== 身份（R08）
b = dict(art1, proc=copy.deepcopy(art1["proc"]))
b["proc"]["mu"][b["factors"][0]] += 0.1
assert RS.pipeline_id(b) != art1["pipeline_id"]
c = dict(art1, factors=list(reversed(art1["factors"])))
assert len(art1["factors"]) == 1 or RS.pipeline_id(c) != art1["pipeline_id"]
assert RS.pipeline_id(dict(art1, target={"kind": "direction", "horizon_h": 12})) != art1["pipeline_id"]
assert snap_of(seed=4)["data_hash"] != snap["data_hash"] and snap_of()["data_hash"] == snap["data_hash"]
sn2 = RS.load_snapshot(RS.save_snapshot(snap, tempfile.mkdtemp()))
assert sn2["data_hash"] == snap["data_hash"]
print("R08 改数据 / 标准化参数 / 特征顺序 / 目标期限 → 身份都变；相同输入可复现 ✓")

# ====================================================================== 完整链路（合成强信号）
import autoopt  # noqa: E402
import console  # noqa: E402
import live  # noqa: E402
import symbols  # noqa: E402


def boom(*a, **k):
    raise AssertionError("研究流程不能调用交易 / 参数采纳接口")


for mod, name in ((symbols, "set_params"), (autoopt, "apply_override"), (autoopt, "mark_handled"),
                  (live.LiveRunner, "reconfigure"), (console.Jobs, "_adopt_demo_params"), (console.Jobs, "start_bot"),
                  (console.Jobs, "stop_bot")):
    setattr(mod, name, boom)                                                    # R14 spy

root = tempfile.mkdtemp()
rep = RS.run("BTC-USDT-SWAP", snap, RC, root, now=snap["cutoff"])
man = rep["manifest"]
assert man["job_status"] == "completed", man
print("  合成强信号：", rep["status_cn"], man["reason_codes"], "保留区间 IC",
      round(rep["holdout"]["compare"]["candidate"]["ic"], 3), "加权基线", round(rep["holdout"]["compare"]["weighted"]["ic"], 3))
assert man["validation_status"] == "eligible_for_forward", man
pid = rep["pipeline_id"]
reg = RS.Registry(root, "BTC-USDT-SWAP")
assert reg.lifecycle()[pid]["state"] == "shadow" and not reg.active().get("champion")
for fn in ("manifest.json", "trials.jsonl", "split_plan.json", "evaluation.json", "execution_evaluation.json",
           "data_quality.json", "report.json", "config.resolved.json"):
    assert os.path.exists(reg.path("runs", man["run_id"], fn)), fn
assert rep["execution"]["cost_complete"] and rep["holdout"]["evidence_role"] == "holdout_independent"
ex = rep["execution"]
assert ex["stress"]["none"]["pnl"] <= ex["base"]["none"]["pnl"] + 1e-9                     # R12 同一路径成本更高不会更赚
seen = set()
for st_ in (0.5, 1.0, 1.5):
    weak = snap_of(strength=st_)
    rw = RS.run("BTC-USDT-SWAP", weak, RC, tempfile.mkdtemp(), now=weak["cutoff"])
    exw = rw.get("execution") or {}
    if exw.get("ok"):
        worse = exw["stress"]["candidate"]["pnl"] < exw["stress"]["none"]["pnl"]
        assert worse == ("stress_cost_worse_than_neutral" in rw["manifest"]["reason_codes"])
        assert not worse or rw["manifest"]["validation_status"] == "rejected"
        seen.add(worse)
print(f"  成本门槛：压力成本下不如中性网格就拒绝（不管方向预测 IC 多高）✓（本次样例里出现过：{sorted(seen)}）")
print("完整链路①：快照 → 质量 → 筛因子 → 时间验证 → 冻结 → 保留区间 + 成本 → 研究影子 ✓")

# 前向：模型可用之后才有前向预测；旧数据（假设可用时间）不能当前向证据
fw = RS.forward("BTC-USDT-SWAP", snap, RC, root, now=snap["cutoff"])
assert fw[pid]["status"] == "forward_pending" and fw[pid]["bootstrap"] and fw[pid]["common"] == 0     # R09 R10
art = reg.load_model(pid)
ext_days = 12
p3, f3, fund3, arr3 = synth(DAYS + ext_days, measured_from=NOW)         # 同一条合成路径，往后多 12 天，新数据有本机接收时间
assert p3[:len(synth()[0])] == synth()[0]
later = p3[-1][0] + 26 * H
snap3 = RS.make_snapshot("BTC-USDT-SWAP", p3, f3, later, arr3, fund3)
assert all(s["availability_basis"] == "measured" for s in snap3["samples"] if s["t"] - H >= NOW)
try:
    RS.promote("BTC-USDT-SWAP", pid, root)
    raise AssertionError("没有前向证据不能晋升")
except RS.ResearchError:
    pass
fw = RS.forward("BTC-USDT-SWAP", snap3, RC, root, now=later)
pf = reg.path("forward", pid, "predictions.jsonl")
lines = open(pf).read().splitlines()
assert lines and all(json.loads(x)["decision_time"] >= art["model_available_at"] for x in lines)
fw2 = RS.forward("BTC-USDT-SWAP", snap3, RC, root, now=later)                 # 重复执行：不重复保存、不重复计数
assert open(pf).read().splitlines() == lines and fw2[pid]["common"] == fw[pid]["common"]
print("  前向：", fw[pid]["status"], fw[pid]["why"])
assert fw[pid]["status"] == "eligible_for_research_promotion", fw
act = RS.promote("BTC-USDT-SWAP", pid, root)
assert act["champion"] == pid and reg.lifecycle()[pid]["state"] == "champion"
sc, used = RS.research_predict("BTC-USDT-SWAP", root, snap3["samples"][-5:])
assert used == pid and len(sc) == 5
print("完整链路②：新数据逐批到达 → 标签成熟 → 共同样本比较（无冠军时和加权基线比）→ 晋升研究冠军 ✓")

# 故障：工件损坏 → 不能用、暂停研究预测；回退没有兼容旧版 → 暂停（不输出 0 冒充中性）
mp = reg.path("models", pid, "pipeline.json")
good = open(mp).read()
open(mp, "w").write(good[:len(good) // 2])                                   # 半写
assert reg.load_model(pid) is None
sc, why = RS.research_predict("BTC-USDT-SWAP", root, snap3["samples"][-5:])
assert sc is None and "暂停" in why
act = RS.rollback("BTC-USDT-SWAP", root, "工件损坏")
assert act["champion"] is None and act["paused"]
open(mp, "w").write(good)
assert reg.load_model(pid) is not None and lines == open(pf).read().splitlines()          # 历史预测不被改写
print("R11 半写工件被拒绝；没有兼容版本时暂停研究预测；历史预测保留 ✓")

# ====================================================================== 拒绝链（R05 R06 R07 R09 R12）
r = RS.run("BTC-USDT-SWAP", snap, RS._merge(RC, {"split": {"outer_folds": 1}}), tempfile.mkdtemp(), now=snap["cutoff"])
assert r["manifest"]["validation_status"] == "insufficient" and "too_few_folds" in r["manifest"]["reason_codes"]
noise = snap_of(noise_only=True, seed=9)
r = RS.run("BTC-USDT-SWAP", noise, RS._merge(RC, {"factors": {"min_abs_ic": 0.3}}), tempfile.mkdtemp(), now=noise["cutoff"])
assert r["manifest"]["validation_status"] in ("insufficient", "rejected") and r["manifest"]["job_status"] == "completed"
bad = dict(snap, ok=False)
r = RS.run("BTC-USDT-SWAP", bad, RC, tempfile.mkdtemp(), now=snap["cutoff"])
assert r["manifest"]["validation_status"] == "insufficient" and "data_quality" in r["manifest"]["reason_codes"]
nofund = dict(snap, funding_events=[])
r = RS.run("BTC-USDT-SWAP", nofund, RC, tempfile.mkdtemp(), now=snap["cutoff"])
assert "cost_evidence_incomplete" in r["manifest"]["reason_codes"] and r["manifest"]["validation_status"] != "eligible_for_forward"
r = RS.run("BTC-USDT-SWAP", snap, RS._merge(RC, {"budget": {"max_trials": 2}}), tempfile.mkdtemp(), now=snap["cutoff"])
assert r["manifest"]["job_status"] == "budget_exhausted" and r["manifest"]["trials"] <= 3
r2 = RS.run("BTC-USDT-SWAP", snap, RS._merge(RC, {"model": {"l2": [2.0, 50.0]}}), root, now=snap["cutoff"])   # 同一保留区间、换方案
assert r2["holdout"]["reused"] and "holdout_reused" in r2["manifest"]["reason_codes"]                    # R07
assert r2["manifest"]["validation_status"] != "eligible_for_forward"
tr_lines = open(reg.path("runs", r2["manifest"]["run_id"], "trials.jsonl")).read().splitlines()
assert len(tr_lines) == r2["manifest"]["trials"] and tr_lines
print("拒绝链：折数不足 / 没有有效因子 / 数据质量 / 成本证据缺失 / 预算耗尽 / 保留区间重用，都不能绕过门槛 ✓")

# ====================================================================== 自动触发（R13）
r0 = tempfile.mkdtemp()
assert RS.check_trigger("BTC-USDT-SWAP", snap, RC, r0, now=snap["cutoff"])[0] == "skip"      # 默认关闭
on = RS._merge(RC, {"auto_enabled": True})
assert RS.check_trigger("BTC-USDT-SWAP", bad, on, r0, now=snap["cutoff"])[0] == "blocked"   # 质量问题只阻断
RS.mark_run_done("BTC-USDT-SWAP", r0, snap["cutoff"], now=snap["cutoff"])
assert RS.check_trigger("BTC-USDT-SWAP", snap, on, r0, now=snap["cutoff"] + 25 * H)[1].startswith("新成熟样本 0")
assert RS.check_trigger("BTC-USDT-SWAP", snap3, on, r0, now=later)[0] == "queue"            # 新成熟样本够了：入队一次
assert RS.check_trigger("BTC-USDT-SWAP", snap3, on, r0, now=later)[0] == "skip"             # 已有待处理周期：不重复入队
print("R13 默认不自动训练；质量故障只阻断；新成熟样本够了才入队，且只入队一次 ✓")

# ====================================================================== 隔离（R15）与命令行
assert RS.Registry(root, "ETH-USDT-SWAP").dir != reg.dir
for badsym in ("../etc", "BTC/../../x", "btc", ""):
    try:
        RS.Registry(root, badsym)
        raise AssertionError(badsym)
    except RS.ResearchError:
        pass
tmp = tempfile.mkdtemp()
sp = RS.save_snapshot(snap, tmp)
cfgp = os.path.join(tmp, "research.yaml")
open(cfgp, "w").write("split:\n  outer_folds: 3\n  holdout_hours: 240\n")
main = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "main.py")
env = {k: v for k, v in os.environ.items() if not k.startswith(("OKX_", "API"))}
out = os.path.join(tmp, "out")
r = subprocess.run([sys.executable, main, "research", "run", "--symbol", "BTC-USDT-SWAP", "--research-config", cfgp,
                    "--snapshot", sp, "--output-dir", out], capture_output=True, text=True, env=env, stdin=subprocess.DEVNULL)
assert r.returncode == 0 and "研究运行" in r.stdout, (r.stdout, r.stderr)
r = subprocess.run([sys.executable, main, "research", "run", "--symbol", "bad", "--output-dir", out],
                   capture_output=True, text=True, env=env)
assert r.returncode != 0
r = subprocess.run([sys.executable, main, "research", "run", "--symbol", "BTC-USDT-SWAP", "--snapshot",
                    os.path.join(tmp, "nope"), "--output-dir", out], capture_output=True, text=True, env=env)
assert r.returncode != 0
open(cfgp, "w").write("api:\n  key: x\n")
r = subprocess.run([sys.executable, main, "research", "status", "--symbol", "BTC-USDT-SWAP", "--research-config", cfgp,
                    "--output-dir", out], capture_output=True, text=True, env=env)
assert r.returncode != 0 and "不认识" in r.stdout                                     # 研究配置不接受密钥等未知项
print("R15 币种隔离、非法币种 / 路径被拒；命令行：正常运行 / 错误币种 / 缺快照 / 非法配置 都有明确退出码 ✓")
print("（以上全部是合成数据：只证明流程和门槛正确，不代表真实市场有效）")
