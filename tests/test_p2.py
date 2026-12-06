"""任务书 P2 的离线测试：合约步长取整、保证金约束、可手算账本、成本敏感性、预先定义的策略对照。"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import backtest  # noqa: E402
from common import ConfigError, load_config  # noqa: E402
from sim_core import SimAccount  # noqa: E402
from synth import make  # noqa: E402
from synth_sent import make_store  # noqa: E402
from testcfg import TEST_CFG  # noqa: E402

# 1. 每格 20 USDT 是目标金额：按合约面值 / 数量步长取整后的真实数量更小；不够最小下单量就报错
backtest.CONTRACTS["BTC-USDT-SWAP"] = {"ctval": 0.01, "lot": 0.01, "min": 0.01}
cfg = {"symbol": "BTC-USDT-SWAP"}
q = backtest.contract_qty(cfg, 20 / 77600)
assert abs(q - 0.0002) < 1e-12, q                                     # 0.000258 BTC → 0.02 张 = 0.0002 BTC
try:
    backtest.contract_qty(cfg, 0.5 / 77600)
    raise AssertionError("不够最小下单量应该报错")
except ConfigError:
    pass
assert backtest.contract_qty({"symbol": "XYZ-USDT-SWAP"}, 0.123) == 0.123   # 没有规格（合成数据）时按目标数量
backtest.CONTRACTS.clear()
print("P2-3 合约步长：20 USDT 目标按 0.01 张步长取整为 0.0002 BTC；不足最小量报错 ✓")

# 2. 已知成交序列逐笔复算：买 1 @100、卖 1 @110，挂单费 0.02%
a = SimAccount(1000, {"maker_fee": 0.0002, "taker_fee": 0.0005, "slippage_pct": 0}, 3)
a.fill("buy", 1, 100)
a.fill("sell", 1, 110)
assert abs(a.realized - 10) < 1e-12 and abs(a.fees - (100 + 110) * 0.0002) < 1e-12
assert abs(a.pnl(110) - (10 - 0.042)) < 1e-9
b = SimAccount(1000, {"maker_fee": 0.0004, "taker_fee": 0.001, "slippage_pct": 0}, 3)
b.fill("buy", 1, 100)
b.fill("sell", 1, 110)
assert b.pnl(110) < a.pnl(110)                                        # 同一成交路径，费用更高净收益只会更低
print("P2-3 账本：已知成交逐笔可复算（+10 − 0.042）；同一路径费用更高净收益更低 ✓")

# 3. 保证金不足不能当作正常成交
c = SimAccount(10, {"maker_fee": 0, "taker_fee": 0, "slippage_pct": 0}, 3)
assert c.can_open("buy", 0.2, 100)                                    # 需要 6.67 保证金 ≤ 10
assert not c.can_open("buy", 0.4, 100)                                # 需要 13.3 > 10
c.fill("buy", 0.2, 100)
assert c.can_open("sell", 0.2, 100)                                   # 减仓永远允许
print("P2-3 保证金：加仓超过权益不成交（记为拒绝），减仓不受限 ✓")

# 4. 预先定义的四组对照：同一数据和成本，只比较独立区间，允许「没有发现稳定优势」
tc = load_config(TEST_CFG)
candles, funding = make(days=30, seed=11)
store = make_store(candles, predictive=True, strength=0.5)
out = backtest.run_compare(tc, candles, funding, store, say=lambda *a: None)
assert len(out["rows"]) == 4 and {(r["sentiment"], r["trend"]) for r in out["rows"]} == \
    {(False, False), (False, True), (True, False), (True, True)}
ok = [r for r in out["rows"] if r["ok"]]
assert ok and all("worst_week" in r and "rebias" in r and len(r["neighbors"]) == 2 for r in ok)
assert out["verdict"] and out["test_range"][0] > candles[0][0]
print(f"P2-4 策略对照：4 组同条件比较、相邻参数和最差一周都有；结论：{out['verdict']}（合成数据）✓")
