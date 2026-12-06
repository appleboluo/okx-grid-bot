"""欧易美股永续（第一期，只做永续）：离线测试，不联网、不用真实配置。"""
import asyncio
import copy
import json
import os
import sys
import tempfile
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import tradfi as TF  # noqa: E402

U = lambda *a: int(datetime(*a, tzinfo=timezone.utc).timestamp() * 1000)
H = 3_600_000

# ---------------- 1. 品种分类：只看交易所给的 instCategory
assert TF.kind_of({"instCategory": "3"}) == "stock" and TF.kind_of({"instCategory": "1"}) == "crypto"
assert TF.kind_of({"instCategory": "4"}) == "commodity" and TF.kind_of({}) == "crypto"
assert TF.kind_of({"instId": "AAPL-USDT-SWAP"}) == "crypto"           # 不靠名字猜
print("品种分类按交易所的 instCategory（1 加密币 / 3 美股 / 4 大宗商品）✓")

# ---------------- 2. 美股交易日历：夏令时、提前收盘、假期、周末
s = TF.session(U(2026, 3, 6, 14, 30))                   # 3-6 周五，冬令时：09:30 EST = 14:30 UTC
assert s["state"] == "regular", s
assert TF.session(U(2026, 3, 6, 14, 29))["state"] == "extended"      # 周五开盘前（周四也是交易日）：盘前
assert TF.session(U(2026, 3, 10, 13, 30))["state"] == "regular"       # 3-8 起夏令时：09:30 EDT = 13:30 UTC
assert TF.session(U(2026, 3, 10, 13, 29))["state"] == "extended"
assert TF.session(U(2026, 3, 9, 13, 29))["state"] == "closed"         # 周一开盘前：还在周末休市段里
assert TF.session(U(2026, 11, 3, 14, 29))["state"] == "extended"      # 11-1 起回到冬令时
assert TF.session(U(2026, 11, 3, 14, 30))["state"] == "regular"
assert TF.session(U(2026, 11, 17, 22, 0))["label"] == "美股盘后"       # 相邻交易日之间的夜间
assert TF.session(U(2026, 11, 18, 12, 0))["label"] == "美股盘前"
assert TF.session(U(2026, 11, 25, 22, 0))["label"] == "美股假期休市"   # 感恩节前一天收盘后
assert TF.session(U(2026, 11, 27, 12, 0))["label"] == "美股假期休市"   # 感恩节后一天开盘前
assert TF.session(U(2026, 11, 26, 16, 0))["state"] == "closed"        # 感恩节
s = TF.session(U(2026, 11, 27, 17, 59))                                 # 感恩节次日提前收盘 13:00 EST = 18:00 UTC
assert s["state"] == "regular" and s["early_close"] and s["next_close"] == U(2026, 11, 27, 18, 0)
assert TF.session(U(2026, 11, 27, 18, 0))["state"] == "closed"      # 周五提前收盘后：周末休市开始
s = TF.session(U(2026, 11, 21, 15, 0))                                 # 周六
assert s["state"] == "closed" and "周末" in s["label"] and s["next_open"] == U(2026, 11, 23, 14, 30)
s = TF.session(U(2026, 11, 20, 21, 30))                                 # 周五 16:30 EST：周末休市已经开始
assert s["state"] == "closed" and "周末" in s["label"] and s["next_open"] == U(2026, 11, 23, 14, 30)
assert TF.session(U(2026, 11, 20, 20, 59))["state"] == "regular"
assert TF.session(U(2026, 7, 3, 15, 0))["state"] == "closed"          # 独立日（7-4 周六，7-3 补休）
assert TF.session(U(2027, 6, 18, 15, 0))["state"] == "closed"         # 2027 Juneteenth 补休
assert TF.session(U(2028, 1, 3, 15, 0))["state"] == "regular"         # 2028 元旦是周六、不补休
assert not TF.session(U(2028, 7, 3, 16, 0))["calendar_missing"] and TF.session(U(2028, 7, 3, 16, 0))["early_close"]
assert TF.session(U(2029, 1, 3, 16, 0))["calendar_missing"]           # 表没覆盖的年份：标出来
print("美股日历：夏令时切换、提前收盘、假期 / 补休、周末、下次开盘时间；表外年份会标出 ✓")

# ---------------- 3. 休市规则 + 股票事件 + 交易所公布的参数变更
cfg = {"stock": {}}
assert TF.action(U(2026, 11, 21, 15, 0), cfg)[0] == "no_add"           # 默认：周末不加仓
assert TF.action(U(2026, 11, 20, 21, 30), cfg)[0] == "no_add"          # 周五收盘后就开始只减仓
assert TF.action(U(2026, 11, 23, 14, 0), cfg)[0] == "no_add"           # 周一开盘前仍只减仓
assert TF.action(U(2026, 11, 17, 22, 0), cfg)[0] == "normal"           # 默认：工作日盘后照常
assert TF.action(U(2026, 11, 20, 15, 0), cfg)[0] == "normal"
c2 = {"stock": {"session_rules": {"extended": "no_add", "closed": "pause", "bad": "x"}}}
assert TF.rules(c2) == {"regular": "normal", "extended": "no_add", "closed": "pause"}
assert TF.action(U(2026, 11, 21, 15, 0), c2)[0] == "pause"
ev = [{"symbol": "NVDA-USDT-SWAP", "type": "earnings", "date": "2026-11-19"},
      {"symbol": "NVDA-USDT-SWAP", "type": "split", "date": "2026-12-10"},
      {"symbol": "QQQ-USDT-SWAP", "type": "dividend", "date": "2026-11-18"}]
a, why = TF.action(U(2026, 11, 19, 15, 0), cfg, ev, "NVDA-USDT-SWAP")  # 财报当天
assert a == "no_add" and "财报" in why
assert TF.action(U(2026, 11, 18, 17, 30), cfg, ev, "NVDA-USDT-SWAP")[0] == "no_add"   # 前一天 12:00 EST 起
assert TF.action(U(2026, 11, 18, 16, 30), cfg, ev, "NVDA-USDT-SWAP")[0] == "normal"
assert TF.action(U(2026, 11, 19, 15, 0), cfg, ev, "QQQ-USDT-SWAP")[0] == "normal"     # 别的品种不受影响
assert TF.action(U(2026, 12, 10, 15, 0), cfg, ev, "NVDA-USDT-SWAP")[0] == "pause"     # 拆股
assert TF.action(U(2026, 11, 21, 15, 0), cfg, ev, "NVDA-USDT-SWAP")[0] == "no_add"
upc = [{"param": "ctVal", "newValue": "10", "effTime": str(U(2026, 11, 25, 0, 0))}, {"param": "tickSz", "newValue": "0.1",
       "effTime": str(U(2026, 11, 25, 0, 0))}]
a, why = TF.action(U(2026, 11, 24, 15, 0), cfg, [], "X", upc)
assert a == "pause" and "ctVal" in why
assert TF.action(U(2026, 11, 20, 15, 0), cfg, [], "X", upc)[0] == "normal"        # 生效前 24 小时以外照常
assert TF.action(U(2026, 11, 24, 15, 0), cfg, [], "X", upc[1:])[0] == "normal"    # 改最小价格单位不影响
print("休市规则（默认周末 / 假期只减仓）、财报 / 除息 / 拆股窗口、交易所公告的面值变更，取最严格的动作 ✓")

# ---------------- 4. 启动前检查
base = {"grid": {"usdt_per_grid": 20}, "stock": {"min_volume_usdt": 20_000_000}}
nvda = {"ctVal": "1", "minSz": "0.01", "ruleType": "normal"}
p, n = TF.precheck("stock", nvda, 157.75, 350e6, base, "demo", inst_live=nvda)
assert not p and any("1 张 = 1 股" in x for x in n), (p, n)
p, _ = TF.precheck("stock", nvda, 739.5, 10.2e6, base, "demo")           # SPY 成交太薄
assert p and "成交额" in p[0]
aapl_demo, aapl_live = {"ctVal": "100", "minSz": "1"}, {"ctVal": "1", "minSz": "0.01"}
p, n = TF.precheck("stock", aapl_demo, 270, 1e9, base, "demo", inst_live=aapl_live)
assert any("远大于每格资金" in x for x in p) and any("模拟盘和实盘规格不同" in x for x in n), (p, n)
assert TF.precheck("stock", aapl_live, 270, 1e9, base, "live")[0] == []
assert TF.precheck("stock", {"ruleType": "pre_market", "ctVal": "1", "minSz": "0.01"}, 10, 1e9, base, "demo")[0]
assert TF.precheck("commodity", {}, 1, 1e9, base, "demo")[0]
assert TF.precheck("crypto", {}, 1, 0, base, "demo") == ([], [])
print("启动前检查：未上市盘前合约、成交额太低、模拟盘最小一笔远大于每格资金 → 拒绝；规格不同写进说明 ✓")

# ---------------- 5. 币种类别、有效配置、加密币指纹不变
import symbols as SY  # noqa: E402
import common  # noqa: E402
with tempfile.TemporaryDirectory() as td:
    SY.FILE = os.path.join(td, "symbols.json")
    cfg0 = {"symbol": "BTC-USDT-SWAP", "grid": {"grid_count": 10}, "sentiment": {"enabled": True}}
    SY.add("BTC-USDT-SWAP", cfg0)
    fp_before = common.strategy_fingerprint(SY.symbol_config(cfg0, "BTC-USDT-SWAP"))
    cfg1 = dict(cfg0, stock={"min_volume_usdt": 5e7})
    c_btc = SY.symbol_config(cfg1, "BTC-USDT-SWAP")
    assert "stock" not in c_btc and "asset" not in c_btc
    assert common.strategy_fingerprint(c_btc) == fp_before, "加 stock 设置不能改变加密币的策略指纹"
    SY.add("NVDA-USDT-SWAP", cfg1, kind="stock")
    SY.set_params("NVDA-USDT-SWAP", {"sentiment.enabled": True}, cfg1)
    c = SY.symbol_config(cfg1, "NVDA-USDT-SWAP")
    assert c["asset"] == "stock" and c["sentiment"]["enabled"] is False
    assert c["stock"]["min_volume_usdt"] == 5e7 and c["stock"]["session_rules"]["closed"] == "no_add"
    assert SY.kind_of("NVDA-USDT-SWAP") == "stock" and SY.kind_of("BTC-USDT-SWAP") == "crypto"
    try:
        SY.add("XAU-USDT-SWAP", cfg1, kind="commodity")
        raise AssertionError("大宗商品不应能添加")
    except ValueError:
        pass
    assert SY.portfolio(cfg1)["auto_stocks"] is False
    SY.set_portfolio({"auto_stocks": True}, cfg1)
    assert SY.portfolio(cfg1)["auto_stocks"] is True
print("美股品种：强制关闭多因子、带上美股设置；加密币配置和策略指纹完全不变；大宗商品不能添加；自动选币默认不选美股 ✓")

# ---------------- 6. 引擎 / 回测：休市只减仓；周末跳空
import engine  # noqa: E402
e = engine.GridEngine({"grid": {"grid_count": 10, "range_mode": "pct", "range_pct": 8}, "trend": {"enabled": False},
                       "funding": {"enabled": False}, "sentiment": {"enabled": False}}, 1.0)
assert e.allow("buy", 0) and e.allow("sell", 0)
e.session_block = "no_add"
assert not e.allow("buy", 0) and not e.allow("sell", 0)          # 空仓：两边都是加仓
assert e.allow("sell", 1.0) and not e.allow("buy", 1.0)           # 持多：只能卖（减仓）
assert e.allow("buy", -2.0) and not e.allow("sell", -2.0)


def bars(t0, n, f):
    return [[t0 + k * 300_000, f(k), f(k) * 1.001, f(k) * 0.999, f(k), 1.0] for k in range(n)]
# 2026-11-16（周一）~ 11-24：周五收盘（21:00 UTC）前价格 100，周末涨到 105，下周一开盘价 105
t0 = U(2026, 11, 16, 0, 0)
fri_close, mon_open = U(2026, 11, 20, 21, 0), U(2026, 11, 23, 14, 30)
cand = bars(t0, 12 * 24 * 8, lambda k: 100.0 if t0 + k * 300_000 < fri_close else 105.0)
g = TF.weekend_gaps(cand)
assert len(g) == 1 and g[0][0] == fri_close and g[0][1] == mon_open and abs(g[0][2] - 0.05) < 1e-9, g
sm = TF.gap_summary(g)
assert sm["n"] == 1 and abs(sm["max_abs"] - 0.05) < 1e-9
assert TF.gap_summary([]) is None
# 回测：股票配置在周末只减仓
import backtest as BT  # noqa: E402
sc = {"symbol": "NVDA-USDT-SWAP", "asset": "stock", "stock": {}, "grid": {"grid_count": 10, "range_mode": "pct",
      "range_pct": 8, "usdt_per_grid": 20, "min_step_pct": 0}, "trend": {"enabled": False}, "funding": {"enabled": False},
      "sentiment": {"enabled": False}, "risk": {"max_position_usdt": 1000, "max_loss_usdt": 1000},
      "backtest": {"maker_fee": 0, "taker_fee": 0, "days": 8}}
import math  # noqa: E402
wave = bars(t0, 12 * 24 * 8, lambda k: 100 * (1 + 0.03 * math.sin(k / 20)))
r = BT.simulate(sc, wave, [], BT.prepare(sc, wave), record=True)
assert r["session_blocked_pct"] and 25 < r["session_blocked_pct"] < 45, r["session_blocked_pct"]   # 周五收盘~周一开盘
we = [t for t in r["trades"] if TF.session(t[0])["state"] == "closed"]
pos_ok = all(abs(t[4]) <= abs(prev[4]) + 1e-9 for prev, t in zip(r["trades"], r["trades"][1:]) if t in we)
assert pos_ok, "休市期间的成交只能让持仓绝对值变小"
rc = BT.simulate(dict(sc, asset=None), wave, [], BT.prepare(sc, wave), record=True)
assert rc["session_blocked_pct"] is None
st = BT.stock_summary(sc, wave, r, 60)
assert st["short_history"] and st["weekend_gaps"]["n"] == 1
# 开盘前后：09:25 → 09:45 美东；周一（休市后第一天）开盘后价格从 105 回到 100，普通日不变
mon = U(2026, 11, 23, 14, 30)
cand2 = bars(t0, 12 * 24 * 8, lambda k: 105.0 if fri_close <= t0 + k * 300_000 < mon + 10 * 60_000 else 100.0)
om = TF.open_moves(cand2)
first = [m for m in om if m[1]]                                   # 11-16、11-23 两个周一都是休市后第一天
assert [m[0] for m in first] == [U(2026, 11, 16, 14, 30), mon], om
assert abs(first[1][2] - (100 / 105 - 1)) < 1e-9 and abs(first[0][2]) < 1e-12
assert all(abs(m[2]) < 1e-12 for m in om if not m[1]) and len(om) == 6
osum = TF.open_summary(om)
assert osum["after_closed"]["n"] == 2 and osum["normal"]["n"] == 4 and osum["normal"]["max_abs"] == 0
print("回测：美股品种周末只减仓（加密币不受影响）、周末跳空统计、历史不足会标出 ✓")

# ---------------- 7. 实盘：不加仓走事件保护，暂停走 risk_block
import test_orders as T  # noqa: E402
live = T.live


async def live_paths():
    cfgs = copy.deepcopy(T.CFG)
    cfgs.update(asset="stock", stock={})
    r, f = T.runner(cfg=cfgs)
    r.price = 100
    seq = iter([("no_add", "美股周末休市：不加仓（只减仓）"), ("pause", "拆股 / 合股（2026-12-10）：暂停挂新单"),
                ("normal", "")])
    r.tradfi_action = lambda: next(seq)
    r.update_events()
    assert r.event_block == "美股周末休市：不加仓（只减仓）" and r.tradfi_pause is None
    r.update_events()
    assert r.tradfi_pause and r.risk_block() == r.tradfi_pause
    r.update_events()
    assert r.tradfi_pause is None and not r.risk_block()
    # 只减仓结束时，提示语按原因区分（美股休市不是「结果通过校验」）
    msgs = []
    r3, _ = T.runner(cfg=cfgs)
    r3.price = 100
    r3.info = msgs.append
    seq3 = iter([("no_add", "美股周末休市：不加仓（只减仓）"), ("normal", "")])
    r3.tradfi_action = lambda: next(seq3)
    r3.resume_unmet = lambda: None
    r3.update_events()
    r3.update_events()
    assert r3.event_block is None and any("美股休市" in m for m in msgs) and not any("结果已通过校验" in m for m in msgs), msgs
    # 合约面值变更（拆股）：读到的面值和启动时不同 → 停下待核对，写明要按新规格重启
    class Ex:
        def __init__(self, cs):
            self.cs = cs

        async def load_markets(self, reload=False):
            return {}

        def market(self, sym):
            return {"contractSize": self.cs, "info": {"upcChg": [{"param": "ctVal", "newValue": "0.1",
                                                                    "effTime": str(int(time.time() * 1000) - 60_000)}]}}
    r4, f4 = T.runner(cfg=cfgs)
    f4.ex, f4.symbol = Ex(1), "X"
    await r4.refresh_upc()
    assert r4.review is None and r4._ct_change_near()                  # 面值没变：照常（但之后每 10 分钟查一次）
    f4.ex.cs = 0.1
    r4._upc_t = time.time() - 601
    await r4.refresh_upc()
    assert r4.review and "合约面值已变更" in r4.review and "按新规格重启" in r4.review, r4.review
    r2, _ = T.runner()                                                   # 加密币：不判断美股时段
    r2.tradfi_action = lambda: (_ for _ in ()).throw(AssertionError("加密币不该调用"))
    r2.update_events()
    print("实盘：美股休市「不加仓」并入事件保护（只减仓）、「暂停」挡住新挂单；加密币不受影响 ✓")
asyncio.run(live_paths())

# ---------------- 8. 多因子采集：美股跳过不适用的序列，不报错
import sentiment as S  # noqa: E402
S.time.sleep = lambda x: None
S.fetch_liquidations = lambda *a, **k: (_ for _ in ()).throw(AssertionError("美股不该取爆仓"))
S.fetch_fear_greed = lambda *a, **k: (_ for _ in ()).throw(AssertionError("美股不该取恐贪"))


class FakeEx:
    def __init__(self):
        self.markets = {"NVDA/USDT:USDT": {"id": "NVDA-USDT-SWAP", "symbol": "NVDA/USDT:USDT", "base": "NVDA",
                                           "quote": "USDT", "contractSize": 1}}

    def _p(self, req, n):
        end = int(req.get("end", 10 ** 13))
        return {"data": [[str(t)] + ["1"] * n for t in (1794900000000 - k * H for k in range(5)) if t < end]}

    def publicGetRubikStatContractsLongShortAccountRatioContract(self, req):
        return self._p(req, 1)

    def publicGetRubikStatContractsLongShortPositionRatioContractTopTrader(self, req):
        return self._p(req, 1)

    def publicGetRubikStatTakerVolumeContract(self, req):
        return self._p(req, 2)

    def publicGetRubikStatContractsOpenInterestHistory(self, req):
        return self._p(req, 3)

    def fetch_ohlcv(self, *a, **k):
        raise AssertionError("美股不该取现货")

    def fetch_funding_rate_history(self, *a, **k):
        return [{"timestamp": 1794900000000, "fundingRate": 0.0}]


with tempfile.TemporaryDirectory() as td:
    S.STORE = td
    logs = []
    st = S.update_store({"symbol": "NVDA-USDT-SWAP", "asset": "stock"}, ex=FakeEx(), log=logs.append, max_pages=2)
    assert st["retail"] and st["taker"] and st["oi"] and st["funding"], {k: len(v) for k, v in st.items()}
    assert not st["liq"] and not st["spot"] and not any("失败" in x for x in logs), logs
print("美股多因子采集：只采多空比 / 主动买卖量 / 持仓量 / 资金费，跳过现货基差、爆仓、恐贪，不报错 ✓")

# ---------------- 9. 控制台：不排多因子任务；录入股票事件
import console as C  # noqa: E402
with tempfile.TemporaryDirectory() as td:
    C.CTRL = td
    SY.FILE = os.path.join(td, "symbols.json")
    cfg9 = {"symbol": "BTC-USDT-SWAP"}
    SY.add("BTC-USDT-SWAP", cfg9)
    SY.add("NVDA-USDT-SWAP", cfg9, kind="stock")
    names = SY.names(cfg9)
    C.stock_events_edit({"symbol": "NVDA-USDT-SWAP", "type": "earnings", "date": "2026-11-19", "note": "Q3"}, names)
    C.stock_events_edit({"symbol": "NVDA-USDT-SWAP", "type": "earnings", "date": "2026-11-19", "note": "改"}, names)
    evs = TF.load_events(TF.events_path(td))
    assert len(evs) == 1 and evs[0]["note"] == "改"
    for bad in ({"symbol": "BTC-USDT-SWAP", "type": "earnings", "date": "2026-11-19"},
                {"symbol": "NVDA-USDT-SWAP", "type": "ipo", "date": "2026-11-19"},
                {"symbol": "NVDA-USDT-SWAP", "type": "split", "date": "11/19"}):
        try:
            C.stock_events_edit(bad, names)
            raise AssertionError(bad)
        except ValueError:
            pass
    info = C.stock_info("NVDA-USDT-SWAP", U(2026, 11, 18, 15, 0))
    assert info["events"] and info["events"][0]["type"] == "earnings" and info["state"] == "regular"
    C.stock_events_edit({"op": "remove", "symbol": "NVDA-USDT-SWAP", "type": "earnings", "date": "2026-11-19"}, names)
    assert TF.load_events(TF.events_path(td)) == []
print("控制台：录入 / 删除财报等股票事件（只能给美股品种、类型和日期要对）；页面显示当前美股时段 ✓")
