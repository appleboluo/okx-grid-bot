"""方向看板：离线（合成 K 线 / 合成信号），不联网。"""
import csv
import math
import os
import random
import sys
import tempfile
import time
from datetime import datetime

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import direction as D  # noqa: E402

H = 3_600_000
SYM = "BTC-USDT-SWAP"


def write_cache(td, path_fn, hours=24 * 60):
    """按 path_fn(第几小时) 生成 5 分钟 K 线缓存，最后一根在「现在」之前收盘"""
    os.makedirs(os.path.join(td, "data"), exist_ok=True)
    end = int(time.time() * 1000) // H * H
    start = end - hours * H
    with open(os.path.join(td, "data", f"cache_{SYM}_5m.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["timestamp", "open", "high", "low", "close", "volume"])
        for k in range(hours * 12):
            t = start + k * 300_000
            a, b = path_fn(k / 12), path_fn((k + 1) / 12)
            w.writerow([t, a, max(a, b) * 1.0005, min(a, b) * 0.9995, b, 1])
    return start, end


def write_signals(td, rows):
    os.makedirs(os.path.join(td, "logs"), exist_ok=True)
    with open(os.path.join(td, "logs", f"signals_demo_{SYM}.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["信号时间", "数据截止（最后一根小时线）", "数据起点", "分数来源", "模型版本", "原始分", "加权分", "模型信心",
                    "建议方向", "实际执行方向", "没有采用的原因", "验证会话"])
        for cut_ms, d in rows:
            cut = datetime.fromtimestamp(cut_ms / 1000).strftime("%Y-%m-%d %H:%M")
            w.writerow([cut, cut, "", "机器学习模型", "m1", "0.5", "0.1", "1.0", d, d, "", ""])


def use(td):
    D.DATA, D.LOGS = os.path.join(td, "data"), os.path.join(td, "logs")
    D._CACHE.update(t=0, key=None, v=None)


# 1. 统计判断
assert D.verdict(10, 15)["level"] == "info"                     # 样本太少
assert D.verdict(52, 100)["level"] == "warn"                    # 和抛硬币差不多
assert D.verdict(70, 100)["level"] == "good"
assert D.verdict(30, 100)["level"] == "bad"
assert D.binom_p(50, 100) == 1.0 and D.binom_p(70, 100) < 0.001
print("可靠性：样本少 / 差不多 / 有依据 / 反着灵 ✓")

# 1b. 收紧：多组同时比较、样本相关
assert D.verdict(62, 100)["level"] == "good"                    # 单独一组：p≈0.02 算显著
v = D.verdict(62, 100, m=16)
assert v["level"] == "warn" and "多组同时比较" in v["text"], v   # 同时比较 16 组：不算
assert D.verdict(62, 100, n_eff=40)["level"] == "warn"          # 样本相关、有效样本少：不算
ne, rho = D.n_effective([1] * 30 + [0] * 30)                     # 一长段全对接一长段全错：强正相关
assert rho > 0.8 and ne < 10, (ne, rho)
ne, rho = D.n_effective([1, 0] * 30)                             # 对错交替：不折算
assert ne == 60 and rho < 0
assert D.verdict(20, 20)["level"] == "good"                      # 全对：没有相关可估，照常
print("显著性按样本相关和多组同时比较收紧 ✓")

# 2. 一路上涨：趋势判断偏涨、历史命中高 → 综合偏涨；模型信号没有记录也不影响
with tempfile.TemporaryDirectory() as td:
    rnd = random.Random(1)
    noise = [rnd.gauss(0, 0.002) for _ in range(24 * 61)]
    write_cache(td, lambda h: 100 * math.exp(0.002 * h + noise[int(h)]))
    use(td)
    b = D.symbol_board(SYM, {"trend": {"adx_threshold": 20}})
    assert b["trend"]["dir"] == 1 and b["trend"]["track"]["4"]["verdict"]["level"] == "good", b["trend"]
    assert b["overall"]["dir"] == 1 and "model" not in b
    assert b["chg_24h"] > 0 and b["chg_7d"] > b["chg_24h"]
print("明显趋势：趋势判断有依据 → 综合方向跟随 ✓")

# 3. 随机行情：没有可靠方向；模型「每次都对」→ 有依据，「每次都反」→ 反着灵、不进综合
with tempfile.TemporaryDirectory() as td:
    rnd = random.Random(2)
    steps, x = [], 0.0
    for _ in range(24 * 61 + 2):
        x += rnd.gauss(0, 0.01)
        steps.append(x)
    start, end = write_cache(td, lambda h: 100 * math.exp(steps[int(h)] + (h - int(h)) * (steps[int(h) + 1] - steps[int(h)])))
    use(td)
    hs = D.hourly(SYM)
    at = D._closes_lookup(hs)
    assert D.symbol_board(SYM)["overall"]["dir"] is None
    # 「先知」信号：按之后 4 小时真实涨跌给方向（数据截止 = 信号前一小时）
    rows = []
    for i in range(len(hs) - 5):
        t = hs[i][0] + H
        r = at(t + 4 * H) / at(t) - 1
        rows.append((hs[i][0], "做多" if r > 0 else "做空"))
    write_signals(td, rows[-400:])
    b = D.symbol_board(SYM)
    m = b["model"]
    assert m["track"]["4"]["rate"] == 1.0 and m["track"]["4"]["verdict"]["level"] == "good"
    assert m["track"]["4"]["n"] <= 400 // 4 + 1                    # 不重叠取样
    write_signals(td, [(t, "做空" if d == "做多" else "做多") for t, d in rows[-400:]])
    b = D.symbol_board(SYM)
    assert b["model"]["track"]["4"]["verdict"]["level"] == "bad" and b["overall"]["dir"] is None
    # 信号停了 3 小时以上：当前方向标为过时，不进综合
    write_signals(td, rows[-400:-30])
    b = D.symbol_board(SYM)
    assert b["model"]["dir"] is None and "过时" in b["model"]["label"]
print("随机行情：没有可靠方向；模型信号按真实结果打分（对 / 反 / 过时），不重叠取样 ✓")

# 4. 缓存不够：给出原因；看板整体（含事件部分）不出错
with tempfile.TemporaryDirectory() as td:
    use(td)
    b = D.board([SYM])
    assert b["symbols"][0]["error"] and "next" in b["events"]
    assert b["method"]["tests"] == 4 and abs(b["method"]["alpha"] - 0.0125) < 1e-12
print("数据不够时明确说明 ✓")
