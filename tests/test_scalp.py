"""超短周期模式（任务书 S 节）的离线测试：假交易所，不联网。"""
import asyncio
import copy
import logging
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_orders as T  # noqa: E402
import scalp as S  # noqa: E402
import scalp_replay as R  # noqa: E402
from scalp_live import ScalpRunner  # noqa: E402

FEES = {"maker": 0.0002, "taker": 0.0005, "verified": False}
SPEC = {"tick": 0.1, "lot": 0.01, "min_qty": 0.01, "cs": 0.01}         # 类似 BTC-USDT-SWAP
PX = 77600.0


def planner(**kw):
    return S.ScalpPlanner({"scalp": kw}, SPEC, FEES)


# ====================================================================== S-2 成本、精度、预算
rows = []
for step in (0.05, 0.08, 0.10, 0.15, 0.20):
    pv = planner(target_step_pct=step).preview(PX)
    rows.append((step, pv["ok"], round(pv.get("actual_step_pct") or 0, 4)))
assert rows[0][1] is False                                             # 0.05%：低于成本下限，拒绝
assert all(ok for _, ok, _ in rows[1:]), rows                          # 0.08% 起：通过，且按自己的目标生成
assert abs(rows[1][2] - 0.08) < 0.001 and abs(rows[2][2] - 0.10) < 0.001   # 不会被旧的 min_step_pct=0.15 改写
pv = planner(target_step_pct=0.05).preview(PX)
assert "成本下限" in pv["reason"] and "手续费" in pv["reason"]
wide = planner(target_step_pct=0.05, allow_widen=True).preview(PX)
assert wide["ok"] and wide["widened"] and wide["actual_step_pct"] >= wide["cost_floor_pct"] and wide["notes"]
coarse = S.ScalpPlanner({"scalp": {"target_step_pct": 0.1}}, dict(SPEC, tick=200), FEES).preview(PX)
assert not coarse["ok"] and "精度" in coarse["reason"]
small = planner(usdt_per_level=0.5).preview(PX)
assert not small["ok"] and "最少" in small["reason"]
pv = planner(target_step_pct=0.10, usdt_per_level=20).preview(PX)
assert abs(pv["qty"] - 0.02) < 1e-12 and abs(pv["notional"] - 0.02 * 0.01 * PX) < 1e-9   # 按取整后的实际数量算成本
assert pv["levels"] == 2 and pv["max_exposure"] <= 60
print("S-2 0.05% 被拒（低于成本下限）、0.08%~0.20% 按目标生成；精度不足 / 预算不够有原因；成本按取整后的实际数量 ✓")

# ====================================================================== 报价、库存、超时
pl = planner(target_step_pct=0.10, levels=3, usdt_per_level=20, max_inventory_usdt=40)
book = {"bid": 77600.0, "ask": 77600.1, "recv": 1000.0}
q = pl.quotes(book, 0, None, None, 1000.0)
bids = [x["price"] for x in q["quotes"] if x["side"] == "buy"]
asks = [x["price"] for x in q["quotes"] if x["side"] == "sell"]
assert bids == sorted(bids, reverse=True) and len(set(bids)) == len(bids) and max(bids) < book["ask"]
assert asks == sorted(asks) and len(set(asks)) == len(asks) and min(asks) > book["bid"]
assert len(bids) == 2, bids                                            # 库存上限 40 → 每侧只能挂 2 档（不是设置的 3 档）
assert all(abs(round(b / 0.1) * 0.1 - b) < 1e-6 for b in bids + asks)
q = pl.quotes(book, 0.02, 77600.0, 10, 1000.0)                         # 库存 0.02 张 ≈ 15.5 USDT：只剩 1 档同向
assert len([x for x in q["quotes"] if x["role"] == "add"]) == 1
red = [x for x in q["quotes"] if x["role"] == "reduce"][0]
assert red["side"] == "sell" and red["qty"] == 0.02 and red["price"] >= 77600.0 * 1.001 - 0.1   # 有利润才卖
q = pl.quotes(book, 0.04, 77600.0, 10, 1000.0)                         # 约 31 USDT，再挂一档就超 40：只允许减仓
assert all(x["role"] == "reduce" for x in q["quotes"])
q = pl.quotes(book, 0.02, 77700.0, 301, 1000.0)                           # 超过最长持仓：停加仓，减仓挂在盘口
assert q["exit"] and all(x["role"] == "reduce" for x in q["quotes"]) and q["quotes"][0]["price"] == book["ask"]
q = pl.quotes(book, 0.02, 77700.0, 335, 1000.0)                           # 宽限期也过了：市价减仓
assert q["taker_exit"] == 0.02
q = pl.quotes(dict(book, recv=990.0), 0, None, None, 1000.0)           # 盘口 10 秒没更新
assert q["pause"] and "没更新" in q["pause"]
print("S-2/S-4 报价有序不重复、贴近盘口；库存上限限制同向；超时先挂盘口再市价；盘口过期暂停 ✓")

# 报价更新规则
cur = [{"oid": "a", "slot": 0, "side": "buy", "price": 77561.2, "qty": 0.02, "t": 999.5, "canceling": False}]
want = [{"slot": 0, "side": "buy", "price": 77561.3, "qty": 0.02}]
assert pl.diff(cur, want, 1000.0) == ([], [])                          # 只差 1 tick：不撤，保住排队位置
want = [{"slot": 0, "side": "buy", "price": 77560.0, "qty": 0.02}]
assert pl.diff(cur, want, 1000.0) == ([], [])                          # 需要改价但报价刚挂 0.5 秒：先不撤
assert pl.diff(cur, want, 1002.0) == (["a"], [])                       # 满 2 秒：撤，确认撤掉后下一轮再挂
assert pl.diff(cur, [], 1000.0) == (["a"], [])                         # 不再需要的加仓单：马上撤
busy = [dict(cur[0], canceling=True)]
assert pl.diff(busy, want, 1003.0) == ([], [])                         # 旧单没确认撤掉：不补新单
print("S-3 报价更新：小偏移不撤、最短存活、撤掉确认前不补单 ✓")

# 持仓批次：撤单重挂不重置计时；完整往返
lots = S.Lots()
lots.fill(0.0002, 100.0, 0.0)
lots.fill(0.0002, 99.0, 10.0)
assert lots.oldest_age(50.0) == 50.0
lots.fill(-0.0003, 101.0, 60.0)                                        # 部分减仓：先配对最早的
assert len(lots.trips) == 2 and lots.trips[0]["hold"] == 60.0 and abs(lots.net() - 0.0001) < 1e-12
assert lots.oldest_age(70.0) == 60.0
lots.fill(-0.0003, 102.0, 80.0)                                        # 反向：平掉剩余后开空
assert abs(lots.net() + 0.0002) < 1e-12 and lots.lots[0][0] == 80.0
print("S-4 持仓批次先进先出、部分减仓、反向，持仓计时正确 ✓")


# ====================================================================== 实盘流程（假交易所）
class Fake(T.Fake):
    tick, lot = 0.1, 0.01
    contract_size, min_contracts = 0.01, 0.01

    def __init__(self):
        super().__init__()
        self.mark = PX
        self.bk = {"bid": PX, "ask": PX + 0.1}

    def round_contracts(self, c):
        return round(c + 1e-12, 2)

    async def load(self):
        pass

    async def price(self):
        return self.mark

    async def trade_fee(self):
        return {"maker": 0.0002, "taker": 0.0005}

    async def setup(self, lev):
        return []

    async def watch_book(self):
        await asyncio.Event().wait()


def runner(f=None, d=None):
    f = f or Fake()
    cfg = copy.deepcopy(T.CFG)
    cfg["scalp"] = {"enabled": True, "target_step_pct": 0.1, "levels": 2, "usdt_per_level": 20,
                    "max_inventory_usdt": 40, "record_ticks": False, "min_quote_life_s": 0}
    cfg["risk"]["max_loss_usdt"] = 50
    r = ScalpRunner(cfg, f, logging.getLogger("test_scalp"))
    r.ctrl_dir = d or tempfile.mkdtemp()
    r.write_status = lambda: None
    os.environ["OKX_CONSOLE_CONFIRMED"] = "1"
    return r, f


async def flow():
    r, f = runner()
    assert await r.prepare()
    r.book = dict(f.bk, recv=time.time())
    await r.sync()
    buys = [o for o in f.book.values() if o["side"] == "buy" and o["status"] == "open"]
    sells = [o for o in f.book.values() if o["side"] == "sell" and o["status"] == "open"]
    assert len(buys) == 2 and len(sells) == 2, f.book
    n0 = len(f.book)
    r.book = dict(f.bk, bid=PX + 0.1, ask=PX + 0.2, recv=time.time())  # 行情跳 1 tick：不撤单重挂
    await r.sync()
    assert len(f.book) == n0 and all(o["status"] == "open" for o in f.book.values())
    # 买一成交 → 马上挂出「持仓均价 + 格距」的减仓单，不重复加仓
    oid = next(k for k, o in r.orders.items() if o["side"] == "buy" and o["i"] == 0)
    px = r.orders[oid]["price"]
    f.fill(oid, 0.02)
    r.on_order(oid, "closed", {"filled": 0.02, "average": px, "fee": 0})
    assert abs(r.lots.net() - 0.0002) < 1e-12 and r._fill_trigger
    await r.sync()
    await r.reconcile()
    await r.sync()
    red = [o for o in r.orders.values() if o["i"] == S.SLOT_REDUCE]
    assert len(red) == 1 and red[0]["side"] == "sell" and red[0]["price"] >= px * 1.001 - 0.1, red
    assert r.lat.summary().get("fill_to_request"), "成交 → 补单延迟要有记录"
    # 状态保存后重启：持仓计时接着算（不因重启或撤单重挂重置）
    r.lots.lots[0][0] -= 200
    age_before = r.lots.oldest_age(time.time())
    r.save_state(force=True)
    r2, _ = runner(f, r.ctrl_dir)
    assert await r2.prepare()
    assert abs(r2.lots.oldest_age(time.time()) - age_before) < 2, (r2.lots.lots, age_before)
    # 超时：宽限期过后撤掉全部挂单，再用只减仓市价单退出；不重复平仓、不反向开仓
    r2.lots.lots[0][0] -= 200
    r2.book = dict(f.bk, recv=time.time())
    await r2.sync()
    await r2.sync()
    assert f.pos == 0 and abs(r2.ledger.pos) < 1e-12, (f.pos, r2.ledger.pos)
    mk = [c for c in f.market_calls]
    assert len(mk) == 1 and mk[0]["reduce_only"] and mk[0]["side"] == "sell", mk
    assert not [o for o in f.book.values() if o["status"] == "open" and o["side"] == "sell" and o["qty"] == 0.02
                and o.get("cid", "").endswith("i20n")], "退出时旧减仓单必须先撤掉"
    st = {}
    r2.status_extra(st)
    m = st["scalp"]["metrics"]
    assert m["round_trips"] == 1 and m["counts"]["taker_exits"] == 1 and st["scalp"]["fees"]["verified"]
    print("S-3/S-4 实盘流程：成交后补减仓单、小波动不重挂、重启后持仓计时延续、超时市价退出只一次且不反向 ✓")
    # 0.05% 低于成本：拒绝启动，并说明原因
    r3, f3 = runner()
    r3.cfg["scalp"]["target_step_pct"] = 0.05
    r3.sp = S.params(r3.cfg)
    assert await r3.prepare() is False and r3.exit_reason == "rejected" and not f3.book
    print("S-2 成本不够的参数：拒绝启动、不下任何单 ✓")


asyncio.run(flow())

# ====================================================================== S-5 逐笔回放
pt = 0


def ev_book(t, bid, ask):
    return ("B", t, bid, 5.0, ask, 5.0)


def ev_trade(t, px, side):
    return ("T", t, px, 1.0, side)


def path(order):
    """同一分钟：开 77600、高 77700、低 77500、收 77600，但先跌还是先涨不同。"""
    ev, t = [ev_book(0, 77600.0, 77600.1)], 0
    for px in order:
        t += 2000
        ev += [ev_book(t, px - 0.1, px), ev_trade(t + 1, px, "sell" if px < 77600 else "buy")]
    return ev


down_first = path([77550, 77500, 77600, 77700, 77600])
up_first = path([77650, 77700, 77600, 77500, 77600])
cfg = {"scalp": {"target_step_pct": 0.1, "levels": 1, "usdt_per_level": 20, "max_inventory_usdt": 40}}
a = R.replay(down_first, cfg, SPEC, FEES, latency_ms=100)
b = R.replay(up_first, cfg, SPEC, FEES, latency_ms=100)
assert [x[1] for x in a["log"]] != [x[1] for x in b["log"]], (a["log"], b["log"])   # 同一根 K 线，成交顺序不同
assert a["log"] and a["log"][0][1] == "buy" and b["log"][0][1] == "sell"
cut = len(down_first) // 2
early = R.replay(down_first[:cut], cfg, SPEC, FEES, latency_ms=100)
assert a["log"][:len(early["log"])] == early["log"]                   # 追加未来数据不改写已有成交
strict = R.replay(down_first, cfg, SPEC, FEES, latency_ms=100, through_only=True)
assert strict["fills"] <= a["fills"]                                   # 只认穿价：成交只会更少
print("S-5 回放：同一根分钟 K 线不同逐笔路径 → 不同成交顺序；追加数据不改写过去；只认穿价更保守 ✓")
