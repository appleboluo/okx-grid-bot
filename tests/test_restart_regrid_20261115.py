"""2026-11-15 修复（假交易所，不联网、不用真实配置）：
1. 停着的时候换了格数（BTC 20 格 → 10 格），带着旧周期的挂单重启：不崩溃；旧单停机期间的成交 / 部分成交 / 撤销照常补记；
   不按旧格子挂反向单；恢复后按新网格挂单。（11-14 起 BTC 每次启动都在恢复时 IndexError）
2. 交易所临时不可用（50013 系统繁忙 / 50001 维护 / 限频 / 断网）：不按「连续出错 30 次」停机；暂停挂新单、退避重试，
   恢复后先完整对账再挂单；持续超过上限才停下（exchange_down），守护冷却后再试；程序自身的错误仍按 30 次停。
"""
import asyncio
import copy
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(__file__))
import test_startup_recovery as SR  # noqa: E402  （导入时会先跑 test_orders 自己的测试）

T, live = SR.T, SR.live
CFG20 = copy.deepcopy(SR.CFG)
CFG20["grid"].update(grid_count=20, usdt_per_grid=20)
CFG10 = copy.deepcopy(SR.CFG)
CFG10["grid"].update(grid_count=10, usdt_per_grid=20)


def fresh(f, directory, cfg):
    r = live.LiveRunner(copy.deepcopy(cfg), f, SR.logging.getLogger("regrid"))
    r.ctrl_dir = directory
    r.write_status = lambda: None
    f.runner = r
    return r


async def regrid_restart():
    with tempfile.TemporaryDirectory() as d:
        f = SR.Exchange()
        r = fresh(f, d, CFG20)                                  # 停机前：20 格，引擎版本号 1（旧代码就是这样）
        r.price, r.contracts = 100, .2
        r.eng = T.GridEngine(r.cfg, .2)
        r.eng.build(100)
        r.begin_cycle(0, "已有风险周期")
        await r.sync()
        old = dict(f.book)
        assert len(old) >= 12 and r.eng.plan.version == 1          # 受仓位上限，挂 14 笔
        ver_i = sorted((o["ver"], o["i"]) for o in r.orders.values())
        assert max(i for _, i in ver_i) > 10                   # 旧单里有 i = 11 ~ 20 的
        assert r.save_state(force=True)
        before = copy.deepcopy(r.load_state()["ledger"])
        # 停机期间：一笔买单全部成交、一笔买单部分成交、一笔卖单被撤（如 11-13 收尾时的撤单）
        buys = sorted((k for k, o in f.book.items() if o["side"] == "buy"), key=lambda k: -f.book[k]["price"])
        sells = [k for k, o in f.book.items() if o["side"] == "sell"]
        full, part = buys[0], buys[1]
        f.fill(full, f.book[full]["qty"])
        f.fill(part, .05)
        f.book[sells[0]]["status"] = "canceled"
        px_full, px_part, q_full = f.book[full]["price"], f.book[part]["price"], f.book[full]["qty"]

        r2 = fresh(f, d, CFG10)                                 # 停着的时候参数改成 10 格，再启动
        assert await r2.prepare(), "换了格数接着旧周期启动：不能崩溃"
        at = f.at_setup                                         # 设杠杆前（旧单都处理完）的账本
        assert abs(at["ledger"]["pos"] - (before["pos"] + q_full + .05)) < 1e-9
        assert abs(at["ledger"]["cash"] - (before["cash"] - q_full * px_full - .05 * px_part)) < 1e-9
        assert abs(at["ledger"]["fees"] - (before["fees"] + .03 + .03)) < 1e-9      # 两笔有成交的各 0.03
        assert r2.cycle["id"] == r.cycle["id"]                  # 风险周期不变
        assert all(o["status"] != "open" for k, o in f.book.items() if k in old)  # 旧单全部处理掉
        assert len(r2.eng.plan.levels) == 11 and r2.eng.plan.version != 1
        for rec in list(r.orders.values()):
            assert r2._level_price(rec) is None                 # 旧网格的记录不会被当成新网格的格子
        # 恢复后按新网格挂单：只挂新网格价位上的单
        r2.price = f.mark
        await r2.sync()
        new = {k: o for k, o in f.book.items() if k not in old and o["status"] == "open" and "market" not in o}
        levels = set(round(x, 9) for x in r2.eng.plan.levels)
        assert new and all(round(o["price"], 9) in levels for o in new.values()), new
        assert all(rec["ver"] == r2.eng.plan.version for rec in r2.orders.values())
    print("停着时 20 格改 10 格、带旧周期挂单重启：不崩溃；全部成交 / 部分成交 / 撤销照常补记；按新网格挂单 ✓")


def unique_versions():
    f = SR.Exchange()
    r = fresh(f, tempfile.mkdtemp(), CFG10)
    e1 = r._new_engine(r.cfg, .2)
    e2 = r._new_engine(r.cfg, .2)
    e1.build(100)
    e2.build(100)
    assert e1.plan.version != e2.plan.version and e1.plan.version > 10 ** 12
    e3 = T.GridEngine(r.cfg, .2)                                  # 回测 / 影子的引擎不受影响：仍从 1 开始
    e3.build(100)
    assert e3.plan.version == 1
    # 记录格号越界 / 版本不同：都不是当前网格
    r.eng = e1
    assert r._level_price({"ver": e1.plan.version, "i": 3}) == e1.plan.levels[3]
    assert r._level_price({"ver": e1.plan.version, "i": 99}) is None
    assert r._level_price({"ver": 1, "i": 3}) is None
    assert r._level_price({"ver": e1.plan.version, "i": -1}) is None
    print("每次新建引擎的网格版本号都不重复；格号越界 / 版本不同 → 不是当前网格 ✓")


class Flaky(T.Fake):
    """前 down_n 次查持仓 / 对账接口返回交易所临时错误"""
    def __init__(self, err, down_n):
        super().__init__()
        self.err, self.down_n, self.calls = err, down_n, 0

    async def position(self):
        self.calls += 1
        if self.calls <= self.down_n:
            raise self.err
        return await super().position()


async def run_loop(r, stop_when, limit_s=10):
    """跑主循环，stop_when() 为真（或超过 limit_s 秒）时发停止指令。sleep 已被测试改成不等待，不能按时间停"""
    t0 = time.time()
    r.stop_requested = lambda: {"close": False} if (stop_when() or time.time() - t0 > limit_s) else None
    return await r.main_loop()


def loop_runner(f, max_s=None):
    r, f = T.runner(f)
    r.price, r.price_time = 100, time.time() + 10 ** 6          # 价格推送「一直新鲜」，主循环不去 REST 取价
    r.status = r.write_status = r.save_state = lambda *a, **k: True
    r.reconcile_s = 0.01
    r.loop_wait = 0.001
    async def no(*a, **k):
        return False
    r.handle_risk = r.check_bar = r.check_sentiment = r.check_auto_optimize = no
    r.update_events = lambda: None
    r._exch_backoff = lambda n: 0                                 # 测试不真的等退避
    if max_s is not None:
        r.exch_down_max_s = max_s
    orig = r.reconcile

    async def rec():
        await f.position()                                    # 对账一开始就查持仓：交易所不可用时在这里报错
        return await orig()
    r.reconcile = rec
    return r


async def exchange_busy():
    real_sleep = asyncio.sleep
    live.asyncio.sleep = lambda s: real_sleep(0)              # 退避不真的等
    try:
        # 1. 连续 40 次 50013（超过旧的 30 次上限）：不停机；期间不挂新单；恢复后先对账再挂
        f = Flaky(T.ccxt.ExchangeNotAvailable('okx {"code":"50013","msg":"Systems are busy"}'), 40)
        r = loop_runner(f)
        blocks, placed_while_down = [], []
        orig_sync = r.sync

        async def sync():
            if r.exch_down_since:
                blocks.append(r.risk_block())
                n0 = len(f.book)
                await orig_sync()
                placed_while_down.append(len(f.book) - n0)
            else:
                await orig_sync()
        r.sync = sync
        synced_after = []
        orig_sync2 = r.sync

        async def sync2():
            await orig_sync2()
            if not r.exch_down_since and f.calls > 40:
                synced_after.append(len(f.book))
        r.sync = sync2
        why = await run_loop(r, lambda: len(synced_after) >= 2)
        assert why == "stop", why
        assert f.calls > 40 and r.exch_down_since is None and r.exch_down_n == 0, (f.calls, r.exch_down_since)
        assert synced_after[-1] > 0                                    # 恢复后照常挂单
        assert not any(placed_while_down)
        assert all("交易所暂时不可用" in b for b in blocks)
        # 2. 50001 维护持续超过上限：停下，原因 exchange_down
        f2 = Flaky(T.ccxt.OnMaintenance('okx {"code":"50001","msg":"Service temporarily unavailable"}'), 10 ** 9)
        r2 = loop_runner(f2, max_s=0.02)
        why2 = await run_loop(r2, lambda: False)
        assert why2 == "exchange_down", why2
        # 3. 程序自身的错误：仍按连续 30 次停
        r3 = loop_runner(T.Fake())

        async def boom():
            raise ValueError("程序自己的错误")
        r3.reconcile = boom
        why3 = await run_loop(r3, lambda: False)
        assert why3 == "error"
    finally:
        live.asyncio.sleep = real_sleep
    print("交易所繁忙 / 维护：不停机、暂停挂新单、恢复后先对账；超过上限停下（exchange_down）；程序错误仍按 30 次停 ✓")


async def exchange_busy_stop_and_health():
    import console as C
    real_sleep = asyncio.sleep
    slept = []

    class Clock:                                                  # 假时钟：sleep 只把时间往前拨，不真的等
        now = time.time()

        def time(self):
            return Clock.now

        def __getattr__(self, k):
            return getattr(time, k)

    async def fake_sleep(sec):
        slept.append(sec)
        Clock.now += sec
        await real_sleep(0)
    live.asyncio.sleep = fake_sleep
    live.time = Clock()
    try:
        f = Flaky(T.ccxt.ExchangeNotAvailable("50013"), 10 ** 9)
        r = loop_runner(f)
        writes = []
        r.write_status = lambda: writes.append(time.time())
        r._exch_backoff = live.LiveRunner._exch_backoff            # 这一项要用真实的退避时长（到 60 秒）
        r.force_reconcile = True                                  # 假时钟只在 sleep 时前进：一开始就对账（触发不可用）
        # 交易所一直不可用、第 8 次重试时（退避已到 60 秒）你点了停止：在等待的小段里就处理，不等 60 秒
        r.stop_requested = lambda: {"close": False} if r.exch_down_n >= 8 else None
        why = await r.main_loop()
        assert why == "stop" and r.exch_down_n == 8
        assert slept and max(slept) <= 5, max(slept)                  # 每段不超过 5 秒
        assert len(writes) >= r.exch_down_n                           # 等待期间照常写状态（心跳）
        assert Clock.now - writes[0] > 60                             # 确实经历过 60 秒的退避
    finally:
        live.asyncio.sleep = real_sleep
        live.time = time
    now = time.time()
    code, why = C.Jobs.health({"updated": now - 2, "exchange_down_since": now - 600, "price_time": now - 300,
                               "last_reconcile": now - 900, "state": "running"}, now)
    assert code == "exch" and "10 分钟" in why and "300 秒" in why and "止损不保证" in why, (code, why)
    assert C.Jobs.health({"updated": now - 30, "exchange_down_since": now - 600}, now)[0] == "stale"   # 真卡住仍报卡住
    print("交易所不可用期间：等待拆成 ≤5 秒小段、照常写心跳、停止指令立即处理；界面显示「交易所不可用 · 自动重试」 ✓")


def supervisor_exchange_down():
    import console as C
    with tempfile.TemporaryDirectory() as d:
        C.CTRL = d
        spawned = []
        j = C.Jobs.__new__(C.Jobs)
        import threading
        j.lock = threading.RLock()
        j.bot_status = lambda m, s: {"running": False}
        j.running_bots = lambda mode=None: []
        j._spawn_bot = lambda m, s: spawned.append((m, s))
        sym = "BTC-USDT-SWAP"
        C.Jobs.set_desired("demo", sym, True, "user")
        st_path = j._ctrl_path("status", "demo", sym)

        def status(age, state="cleanup_failed", reason="exchange_down"):
            C.write_json(st_path, {"exit_reason": reason, "state": state, "updated": time.time() - age})
        status(60)
        j._resume("demo", sym)
        assert not spawned and C.Jobs.desired("demo", sym)["run"]           # 冷却中：等
        for k in range(C.Jobs.EXCH_RESTARTS_12H):
            status(C.Jobs.EXCH_COOLDOWN_S + 1)
            j._resume("demo", sym)
        assert len(spawned) == C.Jobs.EXCH_RESTARTS_12H                       # 收尾失败也照样冷却后重试
        assert "hold" not in C.Jobs.desired("demo", sym)
        status(C.Jobs.EXCH_COOLDOWN_S + 1)
        j._resume("demo", sym)
        d_ = C.Jobs.desired("demo", sym)
        assert len(spawned) == C.Jobs.EXCH_RESTARTS_12H and not d_["run"] and d_["hold"] == "exchange_down"
        C.Jobs.set_desired("demo", sym, True, "user")                          # 你手动启动：清零
        assert C.Jobs.desired("demo", sym)["exch_restarts"] == [] and "hold" not in C.Jobs.desired("demo", sym)
        # 其他收尾失败（不是交易所不可用）照旧暂停等你处理
        status(C.Jobs.EXCH_COOLDOWN_S + 1, reason="error")
        j._resume("demo", sym)
        assert C.Jobs.desired("demo", sym).get("hold") == "cleanup_failed"
    print("守护：交易所不可用停下的，冷却 10 分钟后重试（12 小时最多 6 次，之后暂停）；其他收尾失败仍暂停 ✓")


async def settle_from_fills():
    """订单详情查不到（欧易只保留撤销未成交的约 2 小时）：挂出超过 3 小时的旧单按成交历史定案"""
    class Forget(T.Fake):
        fills = {}

        async def order_info(self, oid=None, client_id=None):
            raise T.ccxt.OrderNotFound("not found")

        async def order_fills(self, oid):
            f = self.fills.get(oid, 0.0)
            return {"filled": f, "average": 99.0 if f else None, "fee": .01 if f else 0.0, "n": 1 if f else 0}
    r, f = T.runner(Forget())
    r.contracts = .2
    old_t = time.time() - 4 * 3600
    for oid, side in (("a", "buy"), ("b", "buy"), ("c", "sell")):
        r.orders[oid] = {"i": -1, "side": side, "ver": -1, "canceling": True, "t": old_t, "cancel_t": old_t,
                         "filled": 0.0, "fee": 0.0, "cost": 0.0, "amount": .2}
    f.fills = {"a": .2, "b": .05}                               # a 全部成交、b 部分成交、c 没成交（撤销）
    pos0, cash0, fee0 = r.ledger.pos, r.ledger.cash, r.ledger.fees
    for oid in ("a", "b", "c"):
        assert await r._settle(oid), oid
    assert not r.orders and not r.unsettled and not r.review
    assert abs(r.ledger.pos - (pos0 + .25)) < 1e-9 and abs(r.ledger.cash - (cash0 - .25 * 99)) < 1e-9
    assert abs(r.ledger.fees - (fee0 + .02)) < 1e-9
    # 刚挂出不久的单查不到：照旧按「多次查不到」处理，不用成交历史推断
    r.orders["d"] = {"i": -1, "side": "buy", "ver": -1, "canceling": True, "t": time.time(), "filled": 0.0, "fee": 0.0,
                     "cost": 0.0, "amount": .2}
    assert not await r._settle("d") and "d" in r.unsettled
    print("旧单详情查不到：按成交历史定案（全部成交 / 部分成交 / 撤销）；新单照旧多次查询 ✓")


async def main():
    await settle_from_fills()
    await regrid_restart()
    unique_versions()
    await exchange_busy()
    await exchange_busy_stop_and_health()
    supervisor_exchange_down()


asyncio.run(main())
