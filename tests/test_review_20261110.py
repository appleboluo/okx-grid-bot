"""2026-11-10 全面检查发现的问题：假交易所，不联网、不用真实配置。
1. 调仓市价单在交易所挂着不成交：主动撤掉、查到终态再继续（原来提示说会撤，实际一直干等，8 次后停机）
2. 超短周期启动：先接管旧账本、核实撤单，再设杠杆（旧挂单多于 5 个时交易所拒绝设杠杆）
3. 状态行写进日志文件时每分钟一行，不再每秒一行
4. 影子账户一笔都没成交时，不说「按真实行情估算是亏的」
5. CPI 官方明确说明这一期不公布同比（2025-10 停摆）：同比算「官方未公布」，不是缺失；只认原文写的正好是这一期
"""
import asyncio
import io
import re
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))
import test_orders as T  # noqa: E402  （导入时会先跑一遍 test_orders 自己的测试）
import test_scalp as SC  # noqa: E402  （同上，test_scalp）

live = T.live


class Stuck(T.Fake):
    """前 stuck_n 笔市价单挂着不成交（模拟盘盘口薄 / 价格保护）；可选：撤单前已部分成交"""
    stuck_n = 2
    partial = 0.0

    async def place_market(self, side, qty, reduce_only=False, client_id=None):
        if self.stuck_n <= 0:
            return await super().place_market(side, qty, reduce_only, client_id)
        self.stuck_n -= 1
        self.market_calls.append({"side": side, "qty": qty, "reduce_only": reduce_only, "cid": client_id})
        self.n += 1
        oid = str(self.n)
        self.book[oid] = {"side": side, "qty": qty, "price": self.mark, "filled": 0.0, "cid": client_id,
                          "status": "open", "market": True}
        return oid

    async def cancel(self, oid):
        o = self.book.get(oid)
        if o and o.get("market") and o["status"] == "open" and self.partial and not self.cancel_fails:
            o["filled"] = self.partial                         # 撤单生效前已经成交了一部分
            self.pos += self.partial if o["side"] == "buy" else -self.partial
        return await super().cancel(oid)


def open_markets(f):
    return [k for k, o in f.book.items() if o.get("market") and o["status"] == "open"]


def age(r, s=61):
    """让调仓单「已经挂了 s 秒」：只有挂超过 60 秒还不成交的才会被撤"""
    for it in r.intents.values():
        it["t"] = time.time() - s


async def retry(r, f, n):
    for _ in range(n):
        age(r)
        assert len(open_markets(f)) <= 1, f.book                # 任何时候最多挂着一笔调仓单
        r.rebuild_next = 0
        await r.sync()
        if not r.rebuild:
            return


async def stuck_then_fills():
    r, f = T.runner(Stuck())
    ok = await r._clear_and_move(1, "启动时调整持仓")
    assert not ok and r.rebuild and len(r.intents) == 1
    await retry(r, f, 10)
    assert not r.rebuild and not r.review, (r.rebuild, r.review)
    assert len(f.market_calls) == 3 and not open_markets(f)       # 前两笔被撤掉，第三笔成交
    assert all(o["status"] == "canceled" for k, o in f.book.items() if o.get("market") and not o["filled"])
    assert abs(f.pos - 1) < 1e-9 and abs(r.ledger.pos - 1) < 1e-9 and not r.intents
    print("挂着不成交的调仓单：撤掉后重新下单，成交后恢复挂单，不再干等到停机 ✓")


async def always_stuck():
    f = Stuck()
    f.stuck_n = 999
    r, f = T.runner(f)
    await r._clear_and_move(1, "启动时调整持仓")
    for _ in range(12):
        assert len(open_markets(f)) <= 1, f.book
        age(r)
        r.rebuild_next = 0
        await r.sync()
    assert r.review and "连续" in r.review                         # 一直做不完仍然停下等核对
    assert len(f.market_calls) >= 4                                # 每次都是撤掉旧的再下新的，不是干等
    print("一直不成交：每次撤掉旧单再重试，任何时候最多一笔；8 次做不完照样停下等核对 ✓")


async def young_order_not_cancelled():
    f = Stuck()
    f.stuck_n = 999
    r, f = T.runner(f)
    await r._clear_and_move(1, "启动时调整持仓")
    for _ in range(3):
        r.rebuild_next = 0
        await r.sync()
    assert len(f.market_calls) == 1 and len(open_markets(f)) == 1 and len(r.intents) == 1
    print("刚提交、可能还在慢慢成交的调仓单：不撤、不重下 ✓")


async def partial_before_cancel():
    f = Stuck()
    f.stuck_n, f.partial = 1, 0.4
    r, f = T.runner(f)
    await r._clear_and_move(1, "启动时调整持仓")
    await retry(r, f, 10)
    assert not r.rebuild and abs(f.pos - 1) < 1e-9 and abs(r.ledger.pos - 1) < 1e-9
    assert len(f.market_calls) == 2 and abs(f.market_calls[1]["qty"] - 0.6) < 1e-9   # 只补剩下的 0.6
    print("撤单前已部分成交：照常记账，只补剩下的数量 ✓")


async def cancel_fails_keeps_waiting():
    f = Stuck()
    f.stuck_n = 999
    r, f = T.runner(f)
    await r._clear_and_move(1, "启动时调整持仓")
    f.cancel_fails = True
    for _ in range(3):
        age(r)
        r.rebuild_next = 0
        await r.sync()
    assert len(f.market_calls) == 1 and len(r.intents) == 1       # 撤不掉：保留意图，绝不再下第二笔
    print("撤单失败：保留意图、不重复下单 ✓")


async def scalp_startup_order():
    class Many(SC.Fake):
        setup_calls = 0

        async def setup(self, lev):
            self.setup_calls += 1
            if len(await self.open_order_ids()) > 5:
                raise T.ccxt.ExchangeError("59670: more than 5 open orders")
            return []

    f = Many()
    for k in range(7):                                            # 上次运行留下 7 个挂单
        await f.place_limit("buy", 0.02, SC.PX - 1 - k)
    r, f = SC.runner(f)
    assert await r.prepare() and f.setup_calls == 1 and not await f.open_order_ids()
    print("超短周期启动：先核实撤单再设杠杆，旧挂单多也能启动 ✓")


def status_line_throttled():
    r, f = T.runner()
    r.price = 100
    real, buf = sys.stdout, io.StringIO()
    sys.stdout = buf
    try:
        r.status()
        r.status()
        r._status_t = time.time() - 61
        r.status()
    finally:
        sys.stdout = real
    out = buf.getvalue()
    assert out.count("\n") == 2 and out.count("持仓") == 2, out    # 写进文件：每分钟一行、带换行
    assert not r._status_on
    print("状态行写进日志文件：每分钟一行 ✓")


def shadow_no_fills_wording():
    import shadow
    s = shadow.Shadow.__new__(shadow.Shadow)

    class Acc:
        fills, maker, taker = 0, 0.0002, 0.0005

        def pnl(self, price):
            return 0.0

    class Core:
        acc, stop_reason = Acc(), None
    s.core, s.t0, s.through, s.dev_n, s.price = Core(), time.time() - 3600, 0.02, 0, 100
    out = "\n".join(s.summary(0.61, 15, "模拟盘"))
    assert "一笔都没成交" in out and "估算是亏的" not in out, out
    Acc.fills = 3
    out = "\n".join(s.summary(0.61, 15, "模拟盘"))
    assert "估算是亏的" in out                                      # 真有成交、而且亏，才这么说
    print("影子账户一笔都没成交：说「还没法估算」，不说「估算是亏的」 ✓")


def cpi_official_no_yoy():
    import events_rules as R
    fx = os.path.join(os.path.dirname(__file__), "fixtures", "events")
    h = open(os.path.join(fx, "cpi_nr0_2026-10_no_yoy.htm"), encoding="utf-8", errors="ignore").read()  # 11-10 真实页面
    r = R.parse_cpi(h, "2026-10")
    assert r["valid"] and not r["missing"] and r["fields"]["cpi_mom"] == 0.4 and r["fields"]["core_mom"] == 0.3, r
    assert r["fields"]["not_published"] == ["cpi_yoy", "core_yoy"] and r["fields"]["not_published_rule"] == R.NOT_PUBLISHED_RULE
    # 常见说法变体也认；不提 12-month 的说法不认（偏安全）
    v = re.sub(r"cannot\s+publish\s+12-month\s+percent\s+changes", "is unable to calculate 12-month changes", h)
    assert R.parse_cpi(v, "2026-10")["valid"]
    v2 = re.sub(r"cannot\s+publish\s+12-month\s+percent\s+changes\s+for", "has no data for", h)
    assert not R.parse_cpi(v2, "2026-10")["valid"]
    assert not R.parse_cpi(h, "2026-11")["valid"]                         # 日历是别的期：照样不通过
    # 原文说的是别的月份不公布：这一期的同比仍然算缺失
    other = re.sub(r"percent changes for\s+October 2026", "percent changes for September 2026", h)
    r2 = R.parse_cpi(other, "2026-10")
    assert not r2["valid"] and "cpi_yoy" in r2["missing"] and "not_published" not in r2["fields"]
    # 环比也没取到：照样不通过（「官方未公布」只豁免同比）
    r3 = R.parse_cpi(h.replace("on a seasonally adjusted basis", "on a seasonally-adjusted basis"), "2026-10")
    assert not r3["valid"] and "cpi_mom" in r3["missing"]
    # 正常月份不受影响
    r4 = R.parse_cpi(open(os.path.join(fx, "cpi_nr0.htm"), encoding="utf-8").read(), "2026-09")
    assert r4["valid"] and r4["fields"]["cpi_yoy"] == 3.7 and "not_published" not in r4["fields"] and "not_published_rule" not in r4["fields"]
    print("CPI 官方说明不公布同比：只认这一期，同比记「官方未公布」，环比必须取得；正常月份不变 ✓")


class Clock:
    """假时钟：live 里的 time.time() 改读它，其余 time 函数照旧"""
    def __init__(self):
        self.now = time.time()

    def time(self):
        return self.now

    def __getattr__(self, k):
        return getattr(time, k)


async def real_timing(stuck_n, steps=400):
    """按真实退避节奏推进：每次到 rebuild_next 再过 1 秒（轮询耗时）才重试，不手动把意图变老"""
    clk = Clock()
    live.time = clk
    try:
        f = Stuck()
        f.stuck_n = stuck_n
        r, f = T.runner(f)
        t0 = clk.now
        await r._clear_and_move(1, "启动时调整持仓")
        for _ in range(steps):
            if not r.rebuild or r.review:
                break
            assert len(open_markets(f)) <= 1, f.book
            clk.now = max(clk.now, r.rebuild_next) + 1
            await r.sync()
        return r, f, clk.now - t0
    finally:
        live.time = time


async def real_timing_recovers():
    # 旧逻辑：8 次上限只够下 3 笔（第 6、8 次才各撤一次），挂着 3 笔就停机；现在撤单成功算进展
    r, f, el = await real_timing(4)
    assert not r.rebuild and not r.review, (r.rebuild, r.review)
    assert len(f.market_calls) == 5 and abs(f.pos - 1) < 1e-9 and abs(r.ledger.pos - 1) < 1e-9
    assert all(o["status"] == "canceled" for o in f.book.values() if o.get("market") and not o["filled"])
    print(f"真实退避节奏：前 4 笔挂着不成交，逐笔撤掉重下，第 5 笔成交恢复（用时约 {el / 60:.0f} 分钟）✓")


async def real_timing_gives_up():
    r, f, el = await real_timing(999)
    assert r.review and "连续 5 笔" in r.review, r.review
    assert len(f.market_calls) == live.LiveRunner.STUCK_MAX_CANCELS and not open_markets(f)
    assert el < 15 * 60, el                                       # 有总时长上限，不会无限拖下去
    print(f"真实退避节奏：一直不成交 → 撤满 5 笔停下等核对（约 {el / 60:.0f} 分钟），停下时没有挂着的调仓单 ✓")


async def main():
    for t in (stuck_then_fills, always_stuck, young_order_not_cancelled, partial_before_cancel, cancel_fails_keeps_waiting, scalp_startup_order,
              real_timing_recovers, real_timing_gives_up):
        await t()
    status_line_throttled()
    shadow_no_fills_wording()
    cpi_official_no_yoy()


asyncio.run(main())
