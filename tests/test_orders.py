"""订单生命周期回归测试（假交易所，不联网）。对应第二轮调研报告里的复现场景，这里断言修复后的正确结果：
部分成交 + 对账、下单超时、撤单失败、平仓竞态 / 部分成交、收尾失败状态、换参数风控、策略独立账本。"""
import asyncio
import copy
import logging
import os
import socket
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import ccxt  # noqa: E402

import live  # noqa: E402
from engine import GridEngine  # noqa: E402

live.asyncio.sleep = (lambda real: (lambda s: real(0)))(asyncio.sleep)       # 测试里不真的等待


def no_network(*a, **k):
    raise AssertionError("测试不允许联网")


socket.socket.connect = no_network

CFG = {
    "grid": {"grid_count": 2, "range_mode": "pct", "range_pct": 8, "min_step_pct": 0},
    "trend": {"enabled": False}, "funding": {"enabled": False, "bias_grids": 0},
    "sentiment": {"enabled": False}, "risk": {"max_position_usdt": 150, "max_loss_usdt": 50},
    "run": {"shadow": False}, "backtest": {"maker_fee": 0, "taker_fee": 0},
}


class Fake:
    """带客户端订单号、累计成交量、只减仓语义的假交易所。contract_size=1。"""
    mode, coin, inst_id, contract_size, min_contracts = "demo", "BTC", "BTC-USDT-SWAP", 1, 0.01

    def __init__(self):
        self.book, self.pos, self.n, self.cash = {}, 0.0, 0, 1000.0
        self.market_calls, self.cancel_fails = [], False

    def round_contracts(self, c):
        return round(c + 1e-12, 4)

    async def position(self):
        return self.pos

    async def equity(self):
        return self.cash

    async def funding_rate(self):
        return 0.0

    async def place_limit(self, side, qty, price, client_id=None):
        self.n += 1
        oid = str(self.n)
        self.book[oid] = {"side": side, "qty": qty, "price": price, "filled": 0.0, "cid": client_id, "status": "open"}
        return oid

    def fill(self, oid, amount):
        o = self.book[oid]
        o["filled"] += amount
        self.pos += amount if o["side"] == "buy" else -amount
        if o["filled"] >= o["qty"] - 1e-12:
            o["status"] = "closed"

    async def open_orders(self):
        return [{"id": k, "filled": o["filled"], "client_id": o["cid"], "status": "open", "average": o["price"], "fee": 0}
                for k, o in self.book.items() if o["status"] == "open"]

    async def open_order_ids(self):
        return {o["id"] for o in await self.open_orders()}

    async def order_info(self, oid=None, client_id=None):
        for k, o in self.book.items():
            if (oid and k == oid) or (client_id and o["cid"] == client_id):
                return {"id": k, "status": o["status"], "filled": o["filled"], "average": o["price"], "fee": 0,
                        "client_id": o["cid"]}
        raise ccxt.OrderNotFound("not found")

    async def cancel(self, oid):
        if self.cancel_fails:
            return False
        if oid in self.book and self.book[oid]["status"] == "open":
            self.book[oid]["status"] = "canceled"
        return True

    async def cancel_all(self):
        ids = await self.open_order_ids()
        return sum([await self.cancel(i) for i in ids])

    mark = 100.0                       # 市价单成交价

    def record_market(self, side, qty, filled, client_id):
        self.n += 1
        oid = str(self.n)
        self.book[oid] = {"side": side, "qty": qty, "price": self.mark, "filled": filled, "cid": client_id,
                          "status": "closed"}
        self.pos += filled if side == "buy" else -filled
        return oid

    async def place_market(self, side, qty, reduce_only=False, client_id=None):
        self.market_calls.append({"side": side, "qty": qty, "reduce_only": reduce_only, "cid": client_id})
        if reduce_only:
            if self.pos == 0 or (side == "sell") != (self.pos > 0):
                raise ccxt.InvalidOrder("reduce-only rejected: no position to reduce")
            qty = min(qty, abs(self.pos))
        return self.record_market(side, qty, qty, client_id)


def runner(fake=None, cfg=None):
    f = fake or Fake()
    log = logging.getLogger("test_orders")
    log.addHandler(logging.NullHandler())
    r = live.LiveRunner(copy.deepcopy(cfg or CFG), f, log)
    r.price, r.contracts = 100.0, 1
    r.eng = GridEngine(r.cfg, 1)
    r.eng.build(100)
    r.ctrl_dir = tempfile.mkdtemp()
    r.write_status = lambda: None
    r.begin_cycle(0, "测试")
    return r, f


async def partial_fill_then_reconcile():
    r, f = runner()
    await r._place(0, "buy", r.eng.plan.version)
    oid = next(iter(r.orders))
    f.fill(oid, 0.4)
    r.on_order(oid, "open", {"filled": 0.4})          # 推送带累计成交量
    assert abs(r.pos - 0.4) < 1e-9
    await r.reconcile()
    assert abs(r.pos - 0.4) < 1e-9
    f.fill(oid, 0.6)
    r.on_order(oid, "closed", {"filled": 1.0})
    r.on_order(oid, "closed", {"filled": 1.0})        # 重复推送
    assert abs(r.pos - 1.0) < 1e-9 and r.fills == 1, (r.pos, r.fills)
    # 推送里没有成交量（只有状态）、对账已经把持仓设成 0.4 的情况
    r2, f2 = runner()
    await r2._place(0, "buy", r2.eng.plan.version)
    oid = next(iter(r2.orders))
    f2.fill(oid, 0.4)
    await r2.reconcile()                               # 对账时记下这笔单已成交 0.4
    f2.fill(oid, 0.6)
    r2.on_order(oid, "closed")                         # 只有状态的完成推送：只补剩下的 0.6
    assert abs(r2.pos - 1.0) < 1e-9, r2.pos
    print("部分成交 + 对账：持仓 1.0（不再是 1.4）✓")


async def accepted_order_response_timeout():
    class AcceptedThenTimeout(Fake):
        async def place_limit(self, side, qty, price, client_id=None):
            await super().place_limit(side, qty, price, client_id)
            if self.n == 1:
                raise ccxt.RequestTimeout("交易所已受理，但响应丢了")
            return str(self.n)

    r, f = runner(AcceptedThenTimeout())
    ver = r.eng.plan.version
    await r._place(0, "buy", ver)
    assert not r.orders and r.pending                  # 记为「结果不确定」
    await r.sync()                                     # 查清之前不在这一格重下
    buys_at_0 = [o for o in f.book.values() if o["side"] == "buy" and o["price"] == r.eng.plan.levels[0]]
    assert len(buys_at_0) == 1, len(buys_at_0)
    await r.reconcile()                                # 按客户端订单号找回并接管
    assert not r.pending and len(r.orders) == len(f.book)
    await r.sync()
    buys_at_0 = [o for o in f.book.values() if o["side"] == "buy" and o["price"] == r.eng.plan.levels[0]
                 and o["status"] == "open"]
    assert len(buys_at_0) == 1, len(buys_at_0)
    print("下单超时：同一格只有 1 张买单，本地全部跟踪 ✓")


async def cancel_failure_keeps_tracking():
    r, f = runner()
    await r._place(0, "buy", r.eng.plan.version)
    f.cancel_fails = True
    try:
        await r.reset_orders()
        raise AssertionError("撤单失败应该报错")
    except live.CleanupError:
        pass
    assert len(r.orders) == 1 and all(o["canceling"] for o in r.orders.values())
    f.cancel_fails = False
    await r.reset_orders()
    assert not r.orders and not await f.open_order_ids()
    print("撤单失败：本地继续跟踪并报错，恢复后撤干净 ✓")


async def flatten_safety():
    class ConcurrentClose(Fake):
        async def place_market(self, side, qty, reduce_only=False, client_id=None):
            self.pos = 0                                # 读完持仓后，别处已经平掉了
            return await super().place_market(side, qty, reduce_only, client_id)

    r, f = runner(ConcurrentClose())
    f.pos = 1
    r.ledger.start(1, 100)
    try:
        await r.move_position_to(0)
    except live.CleanupError as e:
        assert "对不上" in str(e), str(e)               # 别处平掉了：标记对不上，不再下单猜测修正
    assert f.market_calls[0]["reduce_only"] is True and f.pos == 0 and len(f.market_calls) == 1, (f.market_calls, f.pos)

    class PartialMarketFill(Fake):
        async def place_market(self, side, qty, reduce_only=False, client_id=None):
            self.market_calls.append({"side": side, "qty": qty, "reduce_only": reduce_only})
            return self.record_market(side, qty, round(qty * 0.4, 4), client_id)

    r2, f2 = runner(PartialMarketFill())
    f2.pos = 1
    r2.ledger.start(1, 100)
    try:
        await r2.move_position_to(0, tries=10)
    except live.CleanupError:
        pass
    assert abs(f2.pos) < 0.01, f2.pos                  # 多次只减仓直到接近 0
    assert abs(r2.ledger.pos - f2.pos) < 1e-9          # 每笔部分成交都按实际成交量记账

    class NeverFills(Fake):
        async def place_market(self, side, qty, reduce_only=False, client_id=None):
            self.market_calls.append({"side": side, "qty": qty, "reduce_only": reduce_only})
            return self.record_market(side, qty, 0.0, client_id)

    r3, f3 = runner(NeverFills())
    f3.pos = 1
    r3.ledger.start(1, 100)
    msgs = []
    r3.log = type("L", (), {"info": lambda self, m: msgs.append(m)})()
    await r3.shutdown(close_position=True)
    assert r3.cleanup_error and "平仓没有完成" in r3.cleanup_error and not any("已平仓" in m for m in msgs)
    print("平仓：只减仓、核实到 0；没平掉时不谎报「已平仓」✓")


async def failed_risk_cleanup_status():
    class CancelLookupFails(Fake):
        async def cancel_all(self):
            raise ccxt.NetworkError("查不到挂单")

    r, f = runner(CancelLookupFails())
    f.pos = 1
    r.ledger.start(1, 100)
    states = []
    r.write_status = lambda: states.append(r.state)

    async def risk():
        return "risk"

    async def idle():
        await asyncio.Event().wait()

    r.main_loop, r.ws_price, r.ws_orders = risk, idle, idle
    await r.run()
    assert f.pos == 0, f.pos                            # 撤单失败也照样尝试平仓
    assert states[-1] == "cleanup_failed" and "撤单没有完成" in r.cleanup_error, (states, r.cleanup_error)
    print("风控收尾失败：仍尝试平仓，状态为「收尾失败」✓")


async def reconfigure_guards():
    r, f = runner()
    new = copy.deepcopy(r.cfg)
    new["grid"]["grid_count"] = 20
    new["sentiment"]["enabled"] = True
    old = r.eng
    ok = await r.reconfigure(new, "测试")
    assert ok is False and r.eng is old and not r.sent_on   # 超过仓位上限：不采用
    new2 = copy.deepcopy(r.cfg)
    new2["sentiment"]["enabled"] = True
    new2["risk"]["max_position_usdt"] = 100000
    ok = await r.reconfigure(new2, "测试")
    assert ok is True and r.sent_on and r.eng.sent_on       # 开关同步
    print("换参数：超仓位上限不采用；多因子开关同步 ✓")


async def ledger_ignores_transfers():
    r, f = runner()
    r.ledger.start(0, 100)
    await r._place(0, "buy", r.eng.plan.version)
    oid = next(iter(r.orders))
    lv = r.eng.plan.levels[0]
    f.fill(oid, 1)
    r.on_order(oid, "closed", {"filled": 1, "average": lv, "fee": 0})
    r.price = lv - 100                                   # 亏 100
    f.cash += 200                                        # 期间转入 200
    pnl = r.ledger.pnl(r.price)
    assert abs(pnl + 100) < 1e-6, pnl
    res = r.eng.check(r.price, pnl, int(time.time() * 1000))
    assert res and res[0] == "stop", res                 # 50 止损按策略亏损触发
    print("策略账本：转账不影响盈亏，止损照常触发 ✓")


async def main():
    for t in (partial_fill_then_reconcile, accepted_order_response_timeout, cancel_failure_keeps_tracking,
              flatten_safety, failed_risk_cleanup_status, reconfigure_guards, ledger_ignores_transfers):
        await t()


asyncio.run(main())
