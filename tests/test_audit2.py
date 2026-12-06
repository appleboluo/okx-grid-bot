"""第二轮调研报告其余场景的回归测试（离线，不联网，不改项目配置）。"""
import copy
import json
import os
import sys
import tempfile
import threading
from unittest.mock import mock_open, patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import assess  # noqa: E402
import cfgedit  # noqa: E402
from common import ConfigError, load_config, method_fingerprint, strategy_fingerprint  # noqa: E402
from engine import GridEngine  # noqa: E402
from sim_core import SimCore  # noqa: E402
from testcfg import TEST_CFG  # noqa: E402

# ---------------- 1. 影子撮合：价格被拆成多段也不漏单
SIM = {"grid": {"range_mode": "pct", "range_pct": 10, "grid_count": 4}, "trend": {"enabled": False},
       "follow": {"enabled": False}, "funding": {"enabled": False}, "sentiment": {"enabled": False},
       "risk": {"max_loss_usdt": 0},
       "backtest": {"initial_capital": 1000, "fill_through_pct": 0.02, "maker_fee": 0, "taker_fee": 0, "slippage_pct": 0}}


def fills(prices):
    c = SimCore(copy.deepcopy(SIM), qty=1)
    c.start(prices[0], 0)
    for i, (a, b) in enumerate(zip(prices, prices[1:]), 1):
        c.segment(a, b, i)
    return c.acc.fills


for one, split in (([100, 94.97], [100, 94.99, 94.97]), ([100, 105.03], [100, 105.01, 105.03]),
                   ([100, 94.97], [100, 95.5, 94.99, 94.985, 94.97])):
    assert fills(one) == fills(split) == 1, (one, split, fills(one), fills(split))
assert fills([100, 94.99, 95.2]) == 0          # 没到穿价触发点：不成交
print("影子撮合：拆分价格路径结果一致 ✓")

# ---------------- 2. 综合判断：过期 / 跨品种 / 参数不符的证据不能亮绿灯
cfg = load_config(TEST_CFG)
cfg["risk"]["max_loss_usdt"] = 50
cfg["api"] = {"live": {"api_key": "x", "secret": "x", "passphrase": "x"}, "demo": {}}
fp = strategy_fingerprint(cfg)
now = "2099-01-01 00:00:00"
good_bt = {"created": now, "symbol": cfg["symbol"], "fingerprint": fp, "method": method_fingerprint("backtest", cfg), "start": 0, "end": 60 * 86_400_000,
           "columns": [{"name": "升级版", "ret": 1.0, "max_dd": 0.5}],
           "sensitivity": {"rows": [{"level": l, "ret": 0.5} for l in (0, 0.02, 0.05, 0.1)]}}
good_op = {"created": now, "symbol": cfg["symbol"], "fingerprint": fp, "method": method_fingerprint("optimize", cfg), "verdict": "pass", "wf_total": 5.0, "wf_win": 4,
           "folds": 4, "top": [], "params": {}}
hist = {"hours": 200, "last": {"shadow": 5.0, "shadow_fills": 30, "pnl": 6.0, "fills": 30, "points": 1, "time": ""}}
with patch.object(assess, "_age_h", return_value=1.0), patch.object(assess, "demo_history", return_value=hist):
    v = assess.assess(cfg, good_bt, good_op, None, {})
    assert v["level"] == "good" and v["passed"] == 6, (v["level"], v["passed"])        # 证据都有效时才是绿灯
    other = copy.deepcopy(cfg); other["symbol"] = "ETH-USDT-SWAP"
    v = assess.assess(other, good_bt, good_op, None, {})
    assert v["level"] != "good" and v["passed"] < 6, "跨品种证据不应通过"
    changed = copy.deepcopy(cfg); changed["grid"]["grid_count"] = 37
    v = assess.assess(changed, good_bt, good_op, None, {})
    assert v["level"] != "good", "参数改过后旧证据不应通过"
with patch.object(assess, "_age_h", return_value=1000.0), patch.object(assess, "demo_history", return_value=hist):
    v = assess.assess(cfg, good_bt, good_op, None, {})
    assert v["level"] != "good", "过期证据不应通过"
print("综合判断：只有当前品种 + 当前参数 + 未过期的证据才能通过 ✓")

# ---------------- 3. 模拟盘时长：按不同时间点去重，不按行数
rows = "时间,x\n" + "2026-11-01 00:00:00,1\n" * 168
with patch("assess.glob.glob", side_effect=lambda p: ["s.csv"] if "shadow_" in p else []), \
        patch("builtins.open", mock_open(read_data=rows)), patch("assess.os.path.getmtime", return_value=0):
    assert assess.demo_history()["hours"] == 0
print("模拟盘时长：168 行相同时间戳不再算成 168 小时 ✓")

# ---------------- 4. 同时保存配置不丢更新
d = tempfile.mkdtemp()
p = os.path.join(d, "c.yaml")
with open(p, "w") as f:
    f.write("leverage: 3\ngrid:\n  grid_count: 20\n")
errs = []


def w(vals):
    try:
        for _ in range(30):
            cfgedit.set_config_values(vals, path=p)
    except Exception as e:
        errs.append(e)


ts = [threading.Thread(target=w, args=({"leverage": 5},)), threading.Thread(target=w, args=({"grid.grid_count": 10},))]
[t.start() for t in ts]
[t.join() for t in ts]
import yaml  # noqa: E402
final = yaml.safe_load(open(p))
assert not errs and final == {"leverage": 5, "grid": {"grid_count": 10}}, (errs, final)
print("同时保存配置：两处修改都保留 ✓")

# ---------------- 5. 负的区间倍数不会生成倒置网格
e = GridEngine({"grid": {"range_mode": "atr", "range_atr_mult": -2, "grid_count": 10}, "trend": {"enabled": False}}, 1)
e.ind = {"atr": 10}
try:
    e.build(100)
    raise AssertionError("应该拒绝倒置网格")
except ConfigError:
    pass
print("倒置网格：已拒绝 ✓")
