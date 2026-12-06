"""任务书 P0 四项的回归测试（假交易所，不联网，不读真实配置和密钥）。
和归档复现脚本 reproduce_composite_paths.py 是同样的场景，但这里断言的是修复后的正确行为：
P0-1 重建没完成时不补新单；P0-2 结果不确定的市价单不重复提交；P0-3 先补记成交和费用再移除订单；
P0-4 意外重启接着原风险周期，亏损和剩余止损额度不清零。"""
import asyncio
import itertools
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ccxt  # noqa: E402
import test_orders as T  # noqa: E402  导入时会顺带跑一遍 test_orders（很快）

live, runner, Fake = T.live, T.runner, T.Fake


class Crash(BaseException):
    """模拟进程在某一步突然死掉（不会被程序里的 except Exception 接住）。"""


def open_orders(f):
    return [o for o in f.book.values() if o["status"] == "open"]


# ====================================================================== P0-1
async def p0_1_rebuild_blocks_new_orders():
    r, f = runner()
    await r.sync()
    assert len(open_orders(f)) == 2
    f.cancel_fails = True
    target = r.eng.build(100)
    assert await r._clear_and_move(target, "测试重建") is False
    for _ in range(5):                                  # 撤单失败期间反复同步
        r.rebuild_next = 0
        await r.sync()
        await r.reconcile()
    assert len(open_orders(f)) == 2 and len(f.book) == 2, f.book     # 仍是原来 2 个，没有新增
    assert r.risk_block() and "重建" in r.risk_block()
    f.cancel_fails = False                              # 故障解除
    r.rebuild_next = 0
    await r.sync()
    await r.sync()
    live_now = open_orders(f)
    assert not r.rebuild and len(live_now) == 2, live_now           # 只有一套目标网格
    assert {o["price"] for o in live_now} == set(r.eng.plan.levels[i] for i in r.eng.desired(r.pos, r.price))
    print("P0-1 撤单失败：反复同步仍是原 2 个挂单；恢复后只产生一套网格 ✓")


async def p0_1_partial_cancel_partial_fill():
    """部分撤成、部分成交、剩余撤不掉。"""
    class Sticky(Fake):
        stuck = set()

        async def cancel(self, oid):
            if oid in self.stuck:
                return False
            return await super().cancel(oid)

    r, f = runner(Sticky())
    await r.sync()
    a, b = sorted(r.orders)                             # a = 买单、b = 卖单
    f.fill(a, 0.5)                                      # a 成交一半（推送没收到）
    f.stuck = {b}
    assert await r._clear_and_move(0, "测试重建") is False
    assert f.book[a]["status"] == "canceled" and abs(r.ledger.pos - 0.5) < 1e-9   # a 撤掉，成交的 0.5 已补记
    for _ in range(3):
        r.rebuild_next = 0
        await r.sync()
    assert len(f.book) == 2, "剩余单撤不掉期间不能有新单"
    f.stuck = set()
    r.rebuild_next = 0
    await r.sync()                                      # 撤干净 → 先补记 → 核对持仓 → 调到目标 0
    assert not r.rebuild and f.pos == 0 and abs(r.ledger.pos) < 1e-9, (f.pos, r.ledger.pos)
    await r.sync()
    assert len(open_orders(f)) == 2, (open_orders(f), r.risk_block(), r.orders, r.fail_until, r.eng.desired(r.pos, r.price))
    print("P0-1 部分撤成 + 部分成交 + 剩余撤不掉：期间不下新单，恢复后成交已入账、只建一套网格 ✓")


# ====================================================================== P0-2
class LostMarket(Fake):
    """市价单：交易所受理并成交，但响应丢了；可以设置前几次查询查不到、持仓快照滞后几次。"""

    def __init__(self, hide=0, lag=0, crash_before=False, crash_after=False):
        super().__init__()
        self.hide, self.lag, self.crash_before, self.crash_after = hide, lag, crash_before, crash_after
        self.shown_pos = None

    async def place_market(self, side, qty, reduce_only=False, client_id=None):
        self.market_calls.append({"side": side, "qty": qty, "cid": client_id})
        if self.crash_before:
            raise Crash()
        before = self.pos
        self.record_market(side, qty, qty, client_id)
        if self.lag:
            self.shown_pos, self.lag_left = before, self.lag
        if self.crash_after:
            raise Crash()
        raise ccxt.RequestTimeout("交易所已受理，但响应超时")

    async def order_info(self, oid=None, client_id=None):
        if self.hide > 0:
            self.hide -= 1
            raise ccxt.OrderNotFound("暂时查不到")
        return await super().order_info(oid, client_id)

    async def position(self):
        if self.shown_pos is not None and self.lag_left > 0:
            self.lag_left -= 1
            return self.shown_pos
        return self.pos


async def p0_2_market_never_duplicates():
    # 1) 已受理但超时：按客户端订单号查回，只下 1 次，持仓 1 张
    r, f = runner(LostMarket())
    await r.move_position_to(1)
    assert len(f.market_calls) == 1 and f.pos == 1 and f.market_calls[0]["cid"], f.market_calls
    assert abs(r.ledger.pos - 1) < 1e-9 and not r.intents
    # 2) 订单暂时查不到：不重下，保持「未确认」并阻断新增风险；查到后入账
    r, f = runner(LostMarket(hide=5))
    try:
        await r.move_position_to(1)
        raise AssertionError("结果未确认时应该报错")
    except live.CleanupError:
        pass
    assert r.intents and r.risk_block()
    await r.sync()
    assert len(f.book) == 1, "调仓单未确认期间不能挂网格单"
    for _ in range(3):
        try:
            await r.move_position_to(1)
        except live.CleanupError:
            pass
    assert len(f.market_calls) == 1 and f.pos == 1 and not r.intents and abs(r.ledger.pos - 1) < 1e-9
    # 3) 持仓快照落后于成交：等快照跟上，不补单
    r, f = runner(LostMarket(lag=6))
    for _ in range(3):
        try:
            await r.move_position_to(1)
        except live.CleanupError:
            pass
    assert len(f.market_calls) == 1 and f.pos == 1, (f.market_calls, f.pos)
    # 4) 一直查不到：不无限重试，持续阻断并说明原因
    r, f = runner(LostMarket(hide=10 ** 6))
    for _ in range(5):
        try:
            await r.move_position_to(1)
        except live.CleanupError:
            pass
    assert len(f.market_calls) == 1 and r.intents and "调仓单" in r.risk_block()
    print("P0-2 市价单超时 / 暂时查不到 / 持仓滞后 / 一直查不到：都只提交 1 次（目标 1 张不会变 4 张）✓")


async def p0_2_crash_around_submit():
    # 提交后、拿到响应前崩溃：重启后按订单号查回并入账，不再提交
    f = LostMarket(crash_after=True)
    r, _ = runner(f)
    try:
        await r.move_position_to(1)
    except Crash:
        pass
    st = r.load_state()
    assert list(st["intents"].values())[0]["state"] == "submitting"       # 提交前已经存盘
    r2 = new_runner_like(r, f)
    await r2.recover(r2.load_state())
    assert len(f.market_calls) == 1 and abs(r2.ledger.pos - 1) < 1e-9 and not r2.intents
    # 提交前崩溃（交易所没收到）：多次、跨越 60 秒查不到且持仓没变，才确认没执行
    f = LostMarket(crash_before=True)
    r, _ = runner(f)
    try:
        await r.move_position_to(1)
    except Crash:
        pass
    path = r._ctrl("state")
    st = json.load(open(path))
    for it in st["intents"].values():
        it["t"] -= 120                                  # 崩溃发生在 2 分钟前
    json.dump(st, open(path, "w"))
    r2 = new_runner_like(r, f)
    await r2.recover(r2.load_state())
    assert not r2.intents and f.pos == 0 and len(f.market_calls) == 1
    print("P0-2 提交前 / 提交后崩溃：重启后先查清，不重复提交 ✓")


# ====================================================================== P0-3
async def p0_3_unseen_fill_booked_at_stop():
    r, f = runner()
    await r._place(0, "buy", r.eng.plan.version)
    oid = next(iter(r.orders))
    entry = f.book[oid]["price"]
    f.fill(oid, 1)                                      # 成交了，但推送没处理
    r.price = f.mark = 90
    await r.shutdown(close_position=True)
    pnl = r.ledger.pnl(90)
    assert entry == 92 and abs(pnl - (90 - 92)) < 1e-9 and f.pos == 0 and not r.cleanup_error, (pnl, r.cleanup_error)
    print(f"P0-3 停止时漏掉的成交：买 92 卖 90 记为 {pnl:+g}（不再是 0）✓")


async def p0_3_message_order_and_late_fee():
    msgs = [("open", {"filled": 0.4, "average": 92.0, "fee": 0.01}),
            ("closed", {"filled": 1.0, "average": 92.3, "fee": 0.03}),
            ("closed", {"filled": 1.0, "average": 92.3, "fee": 0.05}),          # 手续费补报（成交量不变）
            ("closed", {"filled": 1.0, "average": 92.3, "fee": 0.05})]          # 重复投递
    results = set()
    for perm in itertools.permutations(msgs):
        r, f = runner()
        await r._place(0, "buy", r.eng.plan.version)
        oid = next(iter(r.orders))
        rec = r.orders[oid]                             # 同一笔订单的跟踪记录（推送 / 对账 / 终态查询都会更新它）
        for st, info in perm:
            r._apply_fill(oid, rec, info["filled"], dict(info), book_pos=True)
        results.add((round(r.ledger.cash, 9), round(r.ledger.fees, 9), round(r.ledger.pos, 9)))
    assert results == {(-92.3, 0.05, 1.0)}, results
    # 累计均价变化：第二段成交价按累计金额差分 = (92.3 − 0.4 × 92) / 0.6 = 92.5
    r, f = runner()
    await r._place(0, "buy", r.eng.plan.version)
    oid = next(iter(r.orders))
    r.on_order(oid, "open", {"filled": 0.4, "average": 92.0})
    cash1 = r.ledger.cash
    r.on_order(oid, "closed", {"filled": 1.0, "average": 92.3})
    assert abs((cash1 - r.ledger.cash) / 0.6 - 92.5) < 1e-9
    print("P0-3 重复 / 乱序推送、手续费补报、累计均价变化：24 种顺序结果完全一致 ✓")


async def p0_3_cancel_fill_race_and_lookup_failure():
    # 撤单请求被受理时订单其实已经成交了一部分：撤单受理 ≠ 删除，终态查清后补记
    r, f = runner()
    await r.sync()
    oid = next(o for o, x in r.orders.items() if x["side"] == "buy")
    f.fill(oid, 0.3)
    r.eng.build(100)                                    # 网格版本变化 → 同步时撤旧单
    await r.sync()
    assert oid in r.orders and r.orders[oid]["canceling"], "撤单受理后不能马上删除跟踪"
    await r.reconcile()
    assert oid not in r.orders and abs(r.ledger.pos - 0.3) < 1e-9 and abs(f.pos - 0.3) < 1e-9
    # 终态暂时查不到：留在待查列表、阻断新增风险、收尾不报成功；查到后补记
    class Flaky(Fake):
        down = True

        async def order_info(self, oid=None, client_id=None):
            if self.down:
                raise ccxt.NetworkError("查询失败")
            return await super().order_info(oid, client_id)

    r, f = runner(Flaky())
    await r._place(0, "buy", r.eng.plan.version)
    oid = next(iter(r.orders))
    f.fill(oid, 1)
    await r.reconcile()
    assert oid in r.unsettled and r.risk_block()
    await r.shutdown(close_position=False)
    assert r.cleanup_error and "账本还不完整" in r.cleanup_error, r.cleanup_error
    f.down = False
    r.cleanup_error = None
    await r.reconcile()
    assert not r.unsettled and abs(r.ledger.pos - 1) < 1e-9 and not r.risk_block()
    print("P0-3 撤单与成交竞争、终态暂时查不到：成交照样补记，查清前不报收尾成功 ✓")


async def p0_3_no_silent_true_up():
    r, f = runner()
    f.pos = 1                                           # 账户里有手动交易（策略不知道）
    for _ in range(3):
        await r.reconcile()
        r.mismatch["t"] -= 31
    assert r.ledger.pos == 0 and abs(r.ledger.cash) < 1e-12, "不能按现价把差额悄悄补进账本"
    assert r.review and "对不上" in r.review and r.risk_block()
    print("P0-3 持仓对不上：不按现价补平，标记待核对并阻断加仓 ✓")


# ====================================================================== P0-4
def new_runner_like(old, f):
    """模拟进程重启：同一个状态目录、同一个交易所，新的 LiveRunner。"""
    r, _ = runner(f)
    os.replace(old._ctrl("state"), r._ctrl("state")) if old.ctrl_dir != r.ctrl_dir else None
    return r


def fresh_runner(f, ctrl_dir):
    import copy
    import logging
    from engine import GridEngine
    r = live.LiveRunner(copy.deepcopy(T.CFG), f, logging.getLogger("test_p0"))
    r.price, r.contracts = 100.0, 1
    r.eng = GridEngine(r.cfg, 1)
    r.eng.build(100)
    r.ctrl_dir = ctrl_dir
    r.write_status = lambda: None
    return r


async def p0_4_restart_keeps_risk_cycle():
    d = tempfile.mkdtemp()
    f = Fake()
    r = fresh_runner(f, d)
    r.begin_cycle(0, "测试")
    await r._place(0, "buy", r.eng.plan.version)
    oid = next(iter(r.orders))
    r.orders[oid]["price"] = 100
    f.book[oid]["price"] = 100
    f.fill(oid, 1)
    r.on_order(oid, "closed", {"filled": 1, "average": 100, "fee": 0})
    r.save_state(force=True)
    assert r.ledger.pnl(60) == -40
    cyc = r.cycle["id"]
    # 进程意外退出 → 重启（重复两次：重复恢复不重复记账、不重复下单）
    for _ in range(2):
        r2 = fresh_runner(f, d)
        r2.price = 60
        await r2.recover(r2.load_state())
        assert r2.cycle["id"] == cyc and abs(r2.ledger.pnl(60) + 40) < 1e-9, r2.ledger.pnl(60)
        assert not [c for c in f.market_calls]
    res = r2.eng.check(49, r2.ledger.pnl(49), int(time.time() * 1000))
    assert res and res[0] == "stop", res                # 再亏到 50 止损边界照常停止
    print("P0-4 重启前 −40、止损 50：重启后仍是 −40，再亏到 −51 触发止损；重复恢复不重复记账 ✓")


async def p0_4_bad_state_is_not_silent():
    d = tempfile.mkdtemp()
    f = Fake()
    r = fresh_runner(f, d)
    r.begin_cycle(0, "测试")
    path = r._ctrl("state")
    good = open(path).read()
    # 写入中断：只留下半个临时文件，正式文件完好 → 正常读到
    open(path + ".tmp", "w").write(good[:10])
    assert fresh_runner(f, d).load_state()["cycle"]["id"] == r.cycle["id"]
    # 文件损坏 → 待核对，不静默从头开始
    open(path, "w").write(good[:-5])
    try:
        fresh_runner(f, d).load_state()
        raise AssertionError("损坏的状态文件应该报错")
    except live.StateError as e:
        assert "损坏" in str(e)
    # 品种不符
    st = json.loads(good)
    st["symbol"] = "ETH-USDT-SWAP"
    open(path, "w").write(json.dumps(st))
    try:
        fresh_runner(f, d).load_state()
        raise AssertionError("品种不符应该报错")
    except live.StateError as e:
        assert "不符" in str(e)
    # 手动交易造成差异：恢复时持仓对不上 → 报错（启动流程据此进入「需要核对」）
    open(path, "w").write(good)
    f.pos = 2
    r3 = fresh_runner(f, d)
    try:
        await r3.recover(r3.load_state())
        raise AssertionError("持仓对不上时不能继续")
    except live.CleanupError as e:
        assert "对不上" in str(e)
    print("P0-4 写入中断 / 文件损坏 / 品种不符 / 手动交易差异：明确报错，不静默新建账本 ✓")


async def p0_4_pending_order_at_crash():
    """崩溃时有一笔挂单结果未确认，它其实已经成交：重启后查回并入账。"""
    d = tempfile.mkdtemp()
    f = Fake()
    r = fresh_runner(f, d)
    r.begin_cycle(0, "测试")
    cid = r._new_cid(r.eng.plan.version, 0)
    r.pending[cid] = {"i": 0, "side": "buy", "ver": r.eng.plan.version, "t": time.time(), "price": 92,
                      "state": "submitting", "miss": 0}
    r.save_state(force=True)
    oid = await f.place_limit("buy", 1, 92, client_id=cid)  # 交易所受理了
    f.fill(oid, 1)
    r2 = fresh_runner(f, d)
    await r2.recover(r2.load_state())
    assert abs(r2.ledger.pos - 1) < 1e-9 and abs(r2.ledger.cash + 92) < 1e-9 and not r2.pending
    print("P0-4 崩溃时结果未确认的挂单：重启后按订单号查回、成交入账 ✓")


async def p0_4_clean_stop_closes_cycle():
    d = tempfile.mkdtemp()
    f = Fake()
    r = fresh_runner(f, d)
    r.begin_cycle(0, "测试")

    async def stop():
        r.stop_close, r.keep_cycle = False, False
        return "stop"

    async def idle():
        await asyncio.Event().wait()

    r.main_loop, r.ws_price, r.ws_orders = stop, idle, idle
    await r.run()
    assert r.load_state()["closed"] is True             # 你点了停止且收尾完整 → 周期结束
    r = fresh_runner(f, d)
    r.begin_cycle(0, "测试")

    async def handoff():
        r.stop_close, r.keep_cycle = False, True        # 换参数重启：周期不结束
        return "stop"

    r.main_loop, r.ws_price, r.ws_orders = handoff, idle, idle
    await r.run()
    assert r.load_state()["closed"] is False
    print("P0-4 你点停止 → 周期结束；换参数重启 → 周期延续 ✓")


async def main():
    for t in (p0_1_rebuild_blocks_new_orders, p0_1_partial_cancel_partial_fill,
              p0_2_market_never_duplicates, p0_2_crash_around_submit,
              p0_3_unseen_fill_booked_at_stop, p0_3_message_order_and_late_fee,
              p0_3_cancel_fill_race_and_lookup_failure, p0_3_no_silent_true_up,
              p0_4_restart_keeps_risk_cycle, p0_4_bad_state_is_not_silent, p0_4_pending_order_at_crash,
              p0_4_clean_stop_closes_cycle):
        await t()


asyncio.run(main())


# ---------------- 市价单一直挂着不成交：说清原因，不无限重试
async def p0_market_never_fills():
    class Stuck(Fake):
        async def place_market(self, side, qty, reduce_only=False, client_id=None):
            self.market_calls.append({"side": side, "qty": qty, "cid": client_id})
            self.n += 1
            self.book[str(self.n)] = {"side": side, "qty": qty, "price": None, "filled": 0.0, "cid": client_id,
                                      "status": "open"}
            return str(self.n)

    r, f = runner(Stuck())
    ok = await r._clear_and_move(1, "启动时调整持仓")
    assert not ok and r.rebuild
    for _ in range(10):
        r.rebuild_next = 0
        await r.sync()
    assert r.review and "连续" in r.review, r.review
    stuck = [o for o in f.book.values() if o["status"] == "open" and o["price"] is None]
    assert f.pos == 0 and len(stuck) <= 1, stuck                 # 旧的市价单都撤掉了，最多只剩最后一笔
    print("P0-2 市价单一直不成交：撤掉后重试，连续 8 次做不完就停下等核对，不无限重试 ✓")


asyncio.run(p0_market_never_fills())
