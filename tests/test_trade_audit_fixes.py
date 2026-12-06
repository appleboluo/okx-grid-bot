"""审核修复回归：通过真实订单入口、主循环、恢复入口及跨进程锁验证；不联网。"""
import asyncio
import copy
import json
import os
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_orders as T

from botlock import trading_lock
from common import ConfigError
from engine import GridEngine

live, Fake, runner = T.live, T.Fake, T.runner


async def partial_cancel_reposts_remaining():
    r, f = runner()
    await r.sync()
    for fill, expected in ((0.4, 0.6), (0.3, 0.3)):
        oid = next(o for o, x in r.orders.items() if x["side"] == "buy")
        f.fill(oid, fill)
        r.on_order(oid, "open", await f.order_info(oid))
        r.price = 91
        await r.sync()
        await r.reconcile()
        r.price = 100
        await r.sync()
        buy = next(o for o in f.book.values() if o["status"] == "open" and o["side"] == "buy")
        assert abs(buy["qty"] - expected) < 1e-9, buy
        assert abs(f.pos + buy["qty"] - 1) < 1e-9
    oid = next(o for o, x in r.orders.items() if x["side"] == "buy")
    f.fill(oid, 0.3)
    r.on_order(oid, "closed", await f.order_info(oid))
    assert abs(f.pos - 1) < 1e-9 and r.fills == 1 and r.eng.slots.get(1) == "sell"
    assert not r.slot_filled
    print("部分成交反复撤单：仅补剩余量，整格完成只触发一次反向单 ✓")


async def outstanding_orders_count_towards_limit():
    cfg = copy.deepcopy(T.CFG)
    cfg["grid"]["grid_count"] = 6
    r, f = runner(cfg=cfg)
    await r.sync()
    for side in ("buy", "sell"):
        amount = sum(o["qty"] for o in f.book.values() if o["status"] == "open" and o["side"] == side)
        assert amount * r.price <= cfg["risk"]["max_position_usdt"]
    r2, f2 = runner()
    r2.ledger.start(2, 100)
    f2.pos = 2
    await r2._place(0, "buy", r2.eng.plan.version)
    assert not f2.book
    await r2._place(2, "sell", r2.eng.plan.version)
    assert len(f2.book) == 1 and next(iter(f2.book.values()))["side"] == "sell"
    try:
        await r2._market("buy", 1, False)
        raise AssertionError("超限市价加仓必须拒绝")
    except live.CleanupError:
        pass
    assert not f2.market_calls
    r3, f3 = runner()
    r3.ledger.start(2, 100)
    f3.pos = 2
    assert not r3.within_position_limit("sell", 4), "不能把超限多仓反向变成同等超限空仓"
    print("并发挂单计入最坏持仓；超限拒绝增加风险，仍可减仓 ✓")


class Crash(BaseException):
    pass


async def persist_before_submit_and_recover():
    class CrashAfterAcceptance(Fake):
        async def place_limit(self, side, qty, price, client_id=None):
            with open(self.r._ctrl("state")) as fh:
                saved = json.load(fh)
            assert saved["pending"][client_id]["amount"] == qty
            oid = await super().place_limit(side, qty, price, client_id)
            self.fill(oid, qty)
            raise Crash()

    r, f = runner(CrashAfterAcceptance())
    f.r = r
    r.eng.slots = {0: "buy"}
    try:
        await r.sync()
    except Crash:
        pass
    else:
        raise AssertionError("必须经过真实下单路径模拟崩溃")
    state = r.load_state()
    assert len(state["pending"]) == 1
    r2, _ = runner(f)
    r2.ctrl_dir = r.ctrl_dir
    await r2.recover(state)
    assert r2.cycle["id"] == state["cycle"]["id"]
    assert r2.ledger.pos == 1 and r2.ledger.cash == -92 and not r2.pending
    assert r2.eng.slots == {0: "buy", 2: "sell"}
    # 升级前状态没有新字段也必须保留原风险周期和亏损。
    legacy = r2.load_state()
    legacy.pop("completed", None)
    r3, _ = runner(f)
    r3.ctrl_dir = r2.ctrl_dir
    r3.price = 80
    await r3.recover(legacy)
    assert r3.cycle["id"] == state["cycle"]["id"] and r3.ledger.pnl(80) == -12
    r4, f4 = runner()
    r4.save_state = lambda **kwargs: False
    await r4.sync()
    assert not f4.book and not r4.pending
    print("真实提交前意图已落盘；提交后崩溃恢复完整；写盘失败零下单；旧状态保留亏损 ✓")


async def late_fees_through_production_entry():
    class Fees(Fake):
        fee = 0.05

        async def order_info(self, oid=None, client_id=None):
            info = await super().order_info(oid, client_id)
            info["fee"] = self.fee
            return info

    r, f = runner(Fees())
    await r._place(0, "buy", r.eng.plan.version)
    oid = next(iter(r.orders))
    f.fill(oid, 1)
    info = await f.order_info(oid)
    r.on_order(oid, "closed", dict(info, fee=0.03))
    r.on_order(oid, "closed", info)
    r.on_order(oid, "closed", dict(info, fee=0.03))
    assert r.ledger.fees == 0.05 and r.fills == 1 and r.ledger.pos == 1
    await r.refresh_completed(force=True)
    assert r.completed[oid]["fee_verified"]
    r.save_state(force=True)
    r2, _ = runner(f)
    r2.ctrl_dir = r.ctrl_dir
    await r2.recover(r.load_state())
    r2.on_order(oid, "closed", dict(info, fee=0.07))
    assert abs(r2.ledger.fees - 0.07) < 1e-12 and r2.ledger.pos == 1
    # 没收到费用补报的 WS 消息时，REST 对账也能补齐。
    r3, f3 = runner(Fees())
    await r3._place(0, "buy", r3.eng.plan.version)
    oid = next(iter(r3.orders))
    f3.fill(oid, 1)
    r3.on_order(oid, "closed", dict(await f3.order_info(oid), fee=0.03))
    r3.completed[oid]["terminal_t"] = 0
    await r3.reconcile()
    assert abs(r3.ledger.fees - 0.05) < 1e-12
    print("终态后费用补报经过 on_order 生效，重复/旧消息不重记，REST及重启后继续核对 ✓")


async def unavailable_fee_records_do_not_starve_others():
    class MissingFirstTwenty(Fake):
        async def order_info(self, oid=None, client_id=None):
            if oid != "21":
                raise T.ccxt.OrderNotFound("暂时查不到")
            return {"id": oid, "status": "closed", "filled": 1, "average": 92, "fee": 0.05}

    r, _ = runner(MissingFirstTwenty())
    for n in range(1, 22):
        r.completed[str(n)] = {"side": "buy", "filled": 1, "fee": 0.03, "cost": 92,
                               "terminal_t": 0, "fee_est": False}
    await r.refresh_completed(force=True)
    await r.refresh_completed(force=True)
    assert r.completed["21"]["fee_verified"] and abs(r.ledger.fees - 0.02) < 1e-12
    assert all(not r.completed[str(n)].get("fee_verified") for n in range(1, 21))
    print("前20笔最终费用查不到也不会阻塞后续订单的费用核对 ✓")


class BalanceFails(Fake):
    balance_calls = 0

    async def equity(self):
        self.balance_calls += 1
        raise T.ccxt.NetworkError("balance endpoint unavailable")


class Ticks:
    def __init__(self, on_tick=lambda n: None):
        self.n, self.on_tick = 0, on_tick

    async def get(self):
        self.n += 1
        self.on_tick(self.n)
        return ("tick",)

    def empty(self):
        return True


async def idle():
    await asyncio.Event().wait()


async def safety_independent_of_balance():
    r, f = runner(BalanceFails())
    f.pos = 1
    f.mark = r.price = 40
    r.ledger.start(1, 100)
    r.price_time = time.time()
    r.equity_s = -1
    r.q = Ticks()
    r.ws_price = r.ws_orders = idle
    # 同时收到“保留持仓/换参数”请求，也不能覆盖已经触发的硬止损。
    with open(r._ctrl("stop"), "w") as fh:
        json.dump({"close": False, "keep_cycle": True}, fh)
    await r.run()
    assert r.exit_reason == "risk" and f.pos == 0 and len(f.market_calls) == 1
    assert f.market_calls[0]["reduce_only"]

    r, f = runner(BalanceFails())
    r.price_time = time.time()
    r.equity_s = -1
    r.need_sync = False

    async def noop():
        pass

    def request_stop(n):
        if n == 2:
            with open(r._ctrl("stop"), "w") as fh:
                json.dump({"close": True, "keep_cycle": True}, fh)

    r.q = Ticks(request_stop)
    r.check_sentiment = r.check_auto_optimize = noop
    result = await r.main_loop()
    assert result == "stop" and r.stop_close and r.keep_cycle and f.balance_calls == 1
    print("余额接口失败不阻断止损平仓，也不阻断下一轮网页停止指令 ✓")


async def prepare_recovery_honors_existing_risk_limit():
    class Preparing(Fake):
        async def load(self):
            pass

        async def price(self):
            return 40.0

        async def closed_candles(self, timeframe, limit=200):
            return []

        async def setup(self, leverage):
            return []

        def coin_to_contracts(self, qty):
            return self.round_contracts(qty / self.contract_size)

    for pnl in (-60, 60):
        cfg = copy.deepcopy(T.CFG)
        cfg["grid"].update(direction="long", usdt_per_grid=40)
        cfg["risk"]["take_profit_usdt"] = 50
        old, f = runner(Preparing(), cfg)
        old.ledger.cash = pnl       # 已平仓的旧周期损益，重启仍必须接着算
        old.save_state(force=True)
        cyc = old.cycle["id"]
        r, _ = runner(f, cfg)
        r.ctrl_dir = old.ctrl_dir
        with patch.dict(os.environ, {"OKX_CONSOLE_CONFIRMED": "1"}):
            assert await r.prepare()
        assert r.target > 0 and r.startup_risk
        assert not f.book and not f.market_calls, "恢复已达硬风控时不可先调仓或挂单"
        assert r.cycle["id"] == cyc and r.ledger.pnl(r.price) == pnl
        r.ws_price = r.ws_orders = idle
        await r.run()
        assert r.exit_reason == "risk" and r.state == "stopped"
        assert not f.book and not f.market_calls and r.load_state()["closed"]
    print("真实 prepare 恢复已达止损/止盈的旧周期：零加仓零挂单，直接统一风控收尾 ✓")


class SlowMarket(Fake):
    """开仓市价单先停留 open；只减仓市价单立即完成，便于验证停止收尾。"""
    def __init__(self):
        super().__init__()
        self.cancels = []

    async def place_market(self, side, qty, reduce_only=False, client_id=None):
        if reduce_only:
            return await super().place_market(side, qty, reduce_only, client_id)
        self.market_calls.append({"side": side, "qty": qty, "reduce_only": False, "cid": client_id})
        return await super().place_limit(side, qty, self.mark, client_id)

    async def cancel(self, oid):
        self.cancels.append(oid)
        return await super().cancel(oid)


async def slow_market_is_not_a_stray_grid_order():
    r, f = runner(SlowMarket())
    r.rebuild = {"target": 1, "why": "启动时调整持仓", "t": time.time(), "tries": 0}
    assert not await r._retry_rebuild(force=True)
    oid = next(iter(f.book))
    assert len(r.intents) == 1 and len(f.market_calls) == 1
    for _ in range(3):
        await r.reconcile()
        assert not await r._retry_rebuild(force=True)
    assert not f.cancels and len(f.market_calls) == 1 and not r.orders
    f.fill(oid, 0.4)
    r.on_order(oid, "open", await f.order_info(oid))
    for _ in range(3):
        await r.reconcile()
        assert not await r._retry_rebuild(force=True)
    assert not r.mismatch and not r.review and abs(r.ledger.pos - 0.4) < 1e-12
    assert len(r.intents) == 1 and len(f.market_calls) == 1 and not f.cancels
    f.fill(oid, 0.6)
    await r.reconcile()
    assert await r._retry_rebuild(force=True)
    assert not r.intents and not r.rebuild and abs(r.ledger.pos - 1) < 1e-12
    assert len(f.market_calls) == 1 and not f.cancels
    r.on_order(oid, "closed", dict(await f.order_info(oid), fee=0.03))
    assert abs(r.ledger.fees - 0.03) < 1e-12 and r.ledger.pos == 1
    # 没有 intent 的本周期遗留单仍按既有规则撤销，不能把所有陌生单都豁免。
    stray = await f.place_limit("buy", 1, 90, r.cycle_tag + "stray")
    await r.reconcile()
    assert stray in f.cancels
    print("慢市价单 open→partial→filled：对账/重建不乱撤不重下，部分成交不误报，终态不重记 ✓")


async def slow_market_shutdown_settles_before_optional_close():
    for close in (False, True):
        r, f = runner(SlowMarket())
        assert await r._market("buy", 1, False) is None
        oid = next(iter(f.book))
        f.fill(oid, 0.4)
        await r.shutdown(close)
        assert oid in f.cancels and not r.intents and not r.cleanup_error
        expected = 0 if close else 0.4
        assert abs(r.ledger.pos - expected) < 1e-12 and abs(f.pos - expected) < 1e-12
        assert sum(not o["reduce_only"] for o in f.market_calls) == 1
        if close:
            assert len(f.market_calls) == 2 and f.market_calls[-1]["reduce_only"]
    print("停止仍撤销慢市价单并核对部分成交；保仓/平仓均无残留意图、无重复开仓 ✓")


async def slow_market_restart_continues_cumulative_accounting():
    r, f = runner(SlowMarket())
    assert await r._market("buy", 1, False) is None
    oid = next(iter(f.book))
    f.fill(oid, 0.4)
    await r.reconcile()
    saved = r.load_state()
    assert abs(saved["ledger"]["pos"] - 0.4) < 1e-12
    f.fill(oid, 0.6)
    r2, _ = runner(f)
    r2.ctrl_dir = r.ctrl_dir
    await r2.recover(copy.deepcopy(saved))
    assert r2.ledger.pos == 1 and r2.ledger.cash == -100 and not r2.intents
    assert len(f.market_calls) == 1 and not f.cancels
    # 原版 intent 没有 accounted，但订单曾被原版 reconcile 误收进网格记录。
    legacy = copy.deepcopy(saved)
    it = next(iter(legacy["intents"].values()))
    recorded = it.pop("accounted")
    legacy["orders"][oid] = dict(recorded, i=-1, ver=-1, canceling=True)
    r3, _ = runner(f)
    r3.ctrl_dir = tempfile.mkdtemp()
    await r3.recover(legacy)
    assert r3.ledger.pos == 1 and r3.ledger.cash == -100 and not r3.intents
    assert len(f.market_calls) == 1
    print("慢市价单中途重启接续累计成交；兼容无accounted的旧意图及误归类记录，不重复记账/下单 ✓")


async def observed_market_cannot_become_never_submitted():
    class TimeoutThenVisible(SlowMarket):
        hidden = False

        async def place_market(self, side, qty, reduce_only=False, client_id=None):
            await super().place_market(side, qty, reduce_only, client_id)
            raise T.ccxt.RequestTimeout("accepted but response lost")

        async def order_info(self, oid=None, client_id=None):
            if self.hidden:
                raise T.ccxt.OrderNotFound("temporary lookup lag")
            return await super().order_info(oid, client_id)

    r, f = runner(TimeoutThenVisible())
    assert await r._market("buy", 1, False) is None
    oid = next(iter(f.book))
    f.fill(oid, 0.4)
    await r.reconcile()
    cid, it = next(iter(r.intents.items()))
    assert it["state"] == "submitted" and it["miss"] == 0
    f.hidden = True
    f.pos = it["pos_before"]       # 其他成交抵消后净仓位相同，也不能否认已经查见过的订单
    it["t"] = time.time() - 120
    assert await r._resolve_intent(cid, polls=3) is None
    assert cid in r.intents and len(f.market_calls) == 1
    print("超时后已查见的慢单，后续查询暂失/净仓位抵消也不会被误判未执行或允许重下 ✓")


def exclusive_process_lock():
    directory = tempfile.mkdtemp()
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    code = """
import sys
sys.path.insert(0, sys.argv[1])
from botlock import trading_lock
from common import ConfigError
try:
    with trading_lock(sys.argv[3], sys.argv[4], sys.argv[2]):
        if len(sys.argv) > 5:
            print('locked', flush=True)
            sys.stdin.read()
except ConfigError:
    sys.exit(3)
"""

    def command(mode="demo", symbol="BTC-USDT-SWAP"):
        return [sys.executable, "-c", code, root, directory, mode, symbol]

    with trading_lock("demo", "BTC-USDT-SWAP", directory):
        assert subprocess.run(command(), check=False).returncode == 3
        assert subprocess.run(command(symbol="ETH-USDT-SWAP"), check=False).returncode == 0
        assert subprocess.run(command(mode="live"), check=False).returncode == 0
    assert subprocess.run(command(), check=False).returncode == 0
    holder = subprocess.Popen(command() + ["hold"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout.readline().strip() == "locked"
        assert subprocess.run(command(), check=False).returncode == 3
        holder.terminate()
        holder.wait(timeout=5)
        assert subprocess.run(command(), check=False).returncode == 0
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait()
        holder.stdin.close()
        holder.stdout.close()
    print("跨进程同模式同币种排他，其他品种/模式互不影响，进程异常退出自动释放锁 ✓")


async def main_entry_takes_lock():
    cfg = dict(T.CFG, symbol=Fake.inst_id)
    with trading_lock("demo", cfg["symbol"]):
        try:
            await live._main(cfg, "demo", Fake())
            raise AssertionError("主入口必须在访问交易所前拒绝重复进程")
        except ConfigError as e:
            assert "重复启动" in str(e)
    print("交易主入口在任何交易所操作和状态写入之前取得排他锁 ✓")


async def main():
    for test in (partial_cancel_reposts_remaining, outstanding_orders_count_towards_limit,
                 persist_before_submit_and_recover, late_fees_through_production_entry,
                 unavailable_fee_records_do_not_starve_others, safety_independent_of_balance, main_entry_takes_lock):
        await test()
    await prepare_recovery_honors_existing_risk_limit()
    await slow_market_is_not_a_stray_grid_order()
    await slow_market_shutdown_settles_before_optional_close()
    await slow_market_restart_continues_cumulative_accounting()
    await observed_market_cannot_become_never_submitted()
    exclusive_process_lock()


if __name__ == "__main__":
    asyncio.run(main())
