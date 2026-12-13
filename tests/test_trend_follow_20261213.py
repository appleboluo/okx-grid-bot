"""测试 2026-12-13 新增的 trend.on_trend == 'follow'（顺势单边网格）模式。"""
import copy
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))

from common import ConfigError, load_config
from engine import GridEngine
from sim_core import SimCore
from testcfg import TEST_CFG


def _cfg(**overrides):
    cfg = load_config(TEST_CFG)
    cfg["grid"]["grid_count"] = 10
    cfg["grid"]["direction"] = "neutral"
    cfg["grid"]["range_mode"] = "pct"
    cfg["grid"]["range_pct"] = 10
    cfg["trend"]["enabled"] = True
    cfg["trend"]["adx_threshold"] = 25
    cfg["trend"]["adx_exit_gap"] = 5
    cfg["trend"]["on_trend"] = "follow"
    cfg["funding"]["enabled"] = False
    cfg["sentiment"]["enabled"] = False
    for k, v in overrides.items():
        d = cfg
        parts = k.split(".")
        for p in parts[:-1]:
            d = d.setdefault(p, {})
        d[parts[-1]] = v
    return cfg


def test_engine_follow_transitions():
    eng = GridEngine(_cfg(), qty=1.0)
    # 1. 震荡建网 -> 中性，目标仓位 0
    assert eng.effective_direction() == "neutral"
    target = eng.build(100.0)
    assert target == 0.0

    # 2. 进入上涨趋势 -> 返回 follow，切做多单边网格（center == n）
    ev = eng.on_bar({"adx": 30, "ema_fast": 105, "ema_slow": 100, "atr": 2.0})
    assert ev == "follow"
    assert eng.regime == "up"
    assert eng.effective_direction() == "long"
    assert eng.stats["follow"] == 1
    target = eng.build(100.0)
    assert target > 0 and eng.plan.center == eng.plan.n

    # 3. 趋势直接反转为下跌 -> 返回 follow，切做空单边网格（center == 0）
    ev = eng.on_bar({"adx": 32, "ema_fast": 95, "ema_slow": 100, "atr": 2.0})
    assert ev == "follow"
    assert eng.regime == "down"
    assert eng.effective_direction() == "short"
    assert eng.stats["follow"] == 2
    target = eng.build(100.0)
    assert target < 0 and eng.plan.center == 0

    # 4. 回到震荡 -> 返回 resume，且 resume 必须切回中性重建（不返回 None）
    ev = eng.on_bar({"adx": 15, "ema_fast": 98, "ema_slow": 100, "atr": 2.0})
    assert ev == "resume"
    assert eng.regime == "range"
    assert eng.effective_direction() == "neutral"
    target = eng.resume(100.0)
    assert target == 0.0 and eng.plan.center == eng.plan.start


def test_max_notional_and_validation():
    eng_follow = GridEngine(_cfg(**{"trend.on_trend": "follow"}), qty=1.0)
    eng_pause = GridEngine(_cfg(**{"trend.on_trend": "pause"}), qty=1.0)
    # follow 模式可能切换为单边网格，最坏持仓按 n 格估算，大于 pause 的 n//2
    assert eng_follow.max_notional(100.0) > eng_pause.max_notional(100.0)

    # 非法 on_trend 报错
    try:
        GridEngine(_cfg(**{"trend.on_trend": "invalid"}), qty=1.0)
        assert False, "expected ConfigError"
    except ConfigError:
        pass


def test_simcore_follow_and_stop_at_boundary():
    core = SimCore(_cfg(), qty=1.0, capital=5000, record=True)
    core.start(100.0, 0, {"adx": 15, "ema_fast": 100, "ema_slow": 100, "atr": 2.0})
    assert core.acc.pos == 0.0

    # 进入下跌趋势 -> 立刻切做空单边网格并建立空仓
    ev = core.bar({"adx": 30, "ema_fast": 95, "ema_slow": 100, "atr": 2.0}, 100.0, 3_600_000)
    assert ev == "follow"
    assert core.acc.pos < 0
    assert any("切换顺势单边网格" in msg for _, msg in core.events)

    # 价格继续顺势跌破下限 -> 触发平仓观望落袋为安（flat_wait = True，持仓归零）
    ok = core.segment(100.0, 85.0, 7_200_000)
    assert ok is True
    assert core.eng.flat_wait is True
    assert abs(core.acc.pos) < 1e-9
    assert core.acc.pnl(85.0) > 0

    # 回到震荡 -> 重新以中性建网
    ev = core.bar({"adx": 15, "ema_fast": 86, "ema_slow": 90, "atr": 2.0}, 85.0, 10_800_000)
    assert ev == "resume"
    assert core.eng.flat_wait is False
    assert core.eng.effective_direction() == "neutral"
    assert abs(core.acc.pos) < 1e-9


if __name__ == "__main__":
    test_engine_follow_transitions()
    test_max_notional_and_validation()
    test_simcore_follow_and_stop_at_boundary()
    print("OK: test_trend_follow_20261213")
