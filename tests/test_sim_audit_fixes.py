"""模拟审核回归：纯本地价格、无交易所连接、无用户配置/数据写入。"""
import asyncio
import copy
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backtest import simulate
from shadow import Shadow
from sim_core import SimAccount, SimCore


CFG = {
    "leverage": 3,
    "grid": {"range_mode": "pct", "range_pct": 10, "grid_count": 4, "min_step_pct": 0},
    "trend": {"enabled": False},
    "funding": {"enabled": False},
    "follow": {"enabled": False},
    "risk": {"stop_loss_buffer_pct": 2},
    "backtest": {"strict_fill": True, "maker_fee": 0, "taker_fee": 0, "slippage_pct": 0},
}


def run_path(prices, cfg=None):
    core = SimCore(copy.deepcopy(cfg or CFG), qty=1, record=True)
    core.start(prices[0], 0)
    for a, b in zip(prices, prices[1:]):
        if not core.segment(a, b, 1000):
            break
    return core


class SimulationAuditFixes(unittest.TestCase):
    def test_touch_then_cross_both_directions_and_through(self):
        for through in (0, 0.02):
            cfg = copy.deepcopy(CFG)
            cfg["backtest"]["fill_through_pct"] = through
            for level, sign in ((95, -1), (105, 1)):
                trigger = level * (1 + sign * through / 100)
                end = trigger + sign * 0.01
                with self.subTest(through=through, sign=sign):
                    direct = run_path([100, end], cfg)
                    split = run_path([100, trigger, end], cfg)
                    self.assertEqual(direct.acc.fills, 1)
                    self.assertEqual(split.acc.fills, 1)
                    self.assertEqual(split.acc.__dict__, direct.acc.__dict__)
                    self.assertEqual(run_path([100, trigger, 100], cfg).acc.fills, 0)

    def test_non_strict_touch_does_not_duplicate_fill(self):
        cfg = copy.deepcopy(CFG)
        cfg["backtest"]["strict_fill"] = False
        core = run_path([100, 95, 94], cfg)
        self.assertEqual(core.acc.fills, 1)

    def test_touch_bounds_tolerate_multiply_divide_roundoff(self):
        cfg = copy.deepcopy(CFG)
        cfg["grid"].update(range_pct=1.2751616306188907, grid_count=2)
        cfg["backtest"]["fill_through_pct"] = 0.1
        cfg["backtest"]["initial_capital"] = 10_000_000   # 本例每格 1 BTC：给足保证金，只检验触价边界（保证金约束另有测试）
        start = 64648.61429727097
        core = run_path([start], cfg)
        trigger = core.eng.plan.levels[-1] * 1.001
        direct = run_path([start, trigger + 1], cfg)
        split = run_path([start, trigger, trigger + 1], cfg)
        self.assertEqual(direct.acc.fills, 1)
        self.assertEqual(split.acc.fills, 1)
        self.assertEqual(direct.acc.__dict__, split.acc.__dict__)

    def test_all_rebuilds_and_daily_limit_within_one_segment(self):
        cfg = copy.deepcopy(CFG)
        cfg["follow"] = {"enabled": True, "max_rebuilds_per_day": 4}
        cfg["risk"]["stop_loss_buffer_pct"] = 0
        for end in (50, 170):
            direct = run_path([100, end], cfg)
            split = run_path([100, (100 + end) / 2, end], cfg)
            with self.subTest(end=end):
                self.assertEqual(direct.eng.stats["rebuild"], 4)
                self.assertIn("次数已用完", direct.stop_reason)
                self.assertEqual(direct.acc.pos, 0)
                self.assertEqual(direct.acc.fills, split.acc.fills)
                self.assertAlmostEqual(direct.acc.pnl(end), split.acc.pnl(end))
                self.assertAlmostEqual(direct.acc.max_dd, split.acc.max_dd)
                self.assertEqual(len(direct.events), 5)

    def test_exact_boundary_does_not_loop_or_process_tail_twice(self):
        cfg = copy.deepcopy(CFG)
        cfg["follow"] = {"enabled": True, "max_rebuilds_per_day": 4}
        cfg["risk"]["stop_loss_buffer_pct"] = 0
        core = run_path([100, 90], cfg)
        self.assertEqual(core.eng.stats["rebuild"], 1)
        self.assertTrue(core.segment(90, 90, 1000))
        self.assertEqual(core.eng.stats["rebuild"], 1)
        self.assertTrue(core.segment(90, 80, 1000))
        self.assertEqual(core.eng.stats["rebuild"], 2)
        self.assertIsNone(core.stop_reason)

    def test_invalid_non_advancing_boundary_stops(self):
        cfg = copy.deepcopy(CFG)
        cfg["follow"]["enabled"] = True
        cfg["risk"]["stop_loss_buffer_pct"] = -12
        core = run_path([100, 98], cfg)
        self.assertIn("没有向价格方向推进", core.stop_reason)
        self.assertEqual(core.acc.pos, 0)
        self.assertEqual(core.eng.stats["rebuild"], 1)

    def test_loss_stops_before_later_fills_or_rebuild(self):
        for direction, end in (("long", 50), ("short", 150)):
            cfg = copy.deepcopy(CFG)
            cfg["grid"]["direction"] = direction
            cfg["follow"]["enabled"] = True
            cfg["risk"]["max_loss_usdt"] = 15
            core = run_path([100, end], cfg)
            with self.subTest(direction=direction):
                self.assertIn("总亏损", core.stop_reason)
                self.assertEqual(core.acc.fills, 1)
                self.assertEqual(core.eng.stats["rebuild"], 0)
                self.assertEqual(core.acc.pos, 0)
                self.assertAlmostEqual(core.acc.pnl(end), -15)

    def test_take_profit_and_liquidation_are_earliest_events(self):
        cfg = copy.deepcopy(CFG)
        cfg["grid"]["direction"] = "long"
        cfg["risk"]["take_profit_usdt"] = 15
        core = run_path([100, 150], cfg)
        self.assertIn("止盈目标", core.stop_reason)
        self.assertAlmostEqual(core.acc.pnl(150), 15)
        self.assertEqual(core.acc.pos, 0)
        cfg["risk"].pop("take_profit_usdt")
        cfg["backtest"]["initial_capital"] = 10
        core = run_path([100, 50], cfg)
        self.assertIn("爆仓", core.stop_reason)
        self.assertEqual(core.acc.fills, 0)  # 爆仓价高于第一张 95 买单
        self.assertEqual(core.acc.pos, 0)
        self.assertGreater(core.acc.equity(50), 0)

    def test_fill_fees_can_stop_immediately(self):
        cfg = copy.deepcopy(CFG)
        cfg["backtest"]["maker_fee"] = 0.2
        cfg["risk"]["max_loss_usdt"] = 10
        core = run_path([100, 80], cfg)
        self.assertIn("总亏损", core.stop_reason)
        self.assertEqual(core.acc.fills, 1)
        self.assertEqual(core.acc.pos, 0)
        self.assertAlmostEqual(core.acc.fees, 19)
        self.assertAlmostEqual(core.acc.max_dd, 0.019)

    def test_backtest_reports_intrabar_drawdown(self):
        cfg = copy.deepcopy(CFG)
        cfg["grid"].update(direction="long", range_pct=50, grid_count=2, usdt_per_grid=100)
        cfg["backtest"]["initial_capital"] = 100
        candles = [[i * 300_000, 100, 100, 80 if i == 1 else 100, 100, 1] for i in range(50)]
        result = simulate(cfg, candles, [], ([-1] * 50, []))
        self.assertAlmostEqual(result["ret"], 0)
        self.assertAlmostEqual(result["max_dd"], 20)
        self.assertEqual(result["acc"].fills, 0)

    def test_drawdown_tracks_peak_fees_slippage_and_funding(self):
        acc = SimAccount(100, {"maker_fee": 0, "taker_fee": 0.01, "slippage_pct": 0.1}, 3)
        acc.market_to(1, 100)
        self.assertAlmostEqual(acc.max_dd, 0.01101)
        acc.mark(120)
        peak = acc.equity(120)
        acc.mark(100)
        self.assertAlmostEqual(acc.max_dd, (peak - acc.equity(100)) / peak)
        cfg = copy.deepcopy(CFG)
        cfg["grid"]["direction"] = "long"
        core = run_path([100], cfg)
        core.funding(0.1, 100)
        self.assertAlmostEqual(core.acc.max_dd, 0.02)

    def test_stopped_core_and_shadow_cannot_reopen(self):
        cfg = copy.deepcopy(CFG)
        cfg["sentiment"] = {"enabled": True, "min_hold_hours": 0}
        cfg["learning"] = {"governor": False}
        core = run_path([100, 80], cfg)
        self.assertTrue(core.stop_reason)
        self.assertEqual(core.acc.pos, 0)
        before = dict(core.acc.__dict__)
        engine = core.eng
        core.start(80, 2000, score=1)
        core.sentiment(1, 80, 2000)
        core.bar({"adx": 50, "ema_fast": 2, "ema_slow": 1, "atr": 1}, 80, 2000)
        core.funding(0.1, 80)
        self.assertFalse(core.segment(80, 1, 3000))
        shadow = Shadow.__new__(Shadow)
        shadow.core, shadow.price, shadow.started, shadow.next_funding = core, 80, True, 1
        shadow.bar({"adx": 0, "ema_fast": 2, "ema_slow": 1, "atr": 1})
        shadow.sentiment(1)
        shadow.reconfigure(cfg)
        shadow.apply_funding(0.1)
        asyncio.run(shadow.start(None, 1, 0.1))
        self.assertFalse(shadow.funding_due())
        self.assertEqual(shadow.next_funding, 1)
        self.assertIs(core.eng, engine)
        self.assertEqual(core.acc.__dict__, before)


if __name__ == "__main__":
    unittest.main()
