"""
模拟撮合核心：回测和「影子账户」共用。

给它一段段价格走势（从 a 走到 b），它按网格引擎的挂单规则判断哪些单成交，
并处理风控、重建、趋势、情绪等事件。

成交规则（保守）：
  买单：价格必须跌破 挂单价 ×(1 - fill_through_pct%) 才算成交
  卖单：价格必须涨破 挂单价 ×(1 + fill_through_pct%) 才算成交
  这是在模拟真实交易所的「排队」：你的挂单前面可能排着很多人，
  价格只是碰到你的价位时，往往轮不到你成交。
"""
import bisect
import math

from engine import GridEngine

MMR = 0.005   # 维持保证金率（粗略），用于判断爆仓


class SimAccount:
    def __init__(self, capital, bt, leverage):
        self.capital = capital
        self.maker = float(bt.get("maker_fee", 0.0002))
        self.taker = float(bt.get("taker_fee", 0.0005))
        self.slip = float(bt.get("slippage_pct", 0.03)) / 100
        self.leverage = leverage
        self.pos = self.avg = self.realized = self.fees = self.funding = 0.0
        self.fills = self.closing = self.market_orders = 0
        self.margin_rejects = 0         # 保证金不够、按规则不能成交的挂单次数（不会当作正常成交）
        self.max_margin = 0.0
        self.peak = capital
        self.max_dd = 0.0

    def mark(self, price):
        equity = self.equity(price)
        self.peak = max(self.peak, equity)
        if self.peak > 0:
            self.max_dd = max(self.max_dd, (self.peak - equity) / self.peak)

    def fill(self, side, qty, price, taker=False, mark_price=None):
        if qty <= 1e-12:
            return
        mark_price = price if mark_price is None else mark_price
        self.mark(mark_price)
        if taker:
            price *= (1 + self.slip) if side == "buy" else (1 - self.slip)
            self.market_orders += 1
        else:
            self.fills += 1
        self.fees += qty * price * (self.taker if taker else self.maker)
        q = qty if side == "buy" else -qty
        if self.pos == 0 or (self.pos > 0) == (q > 0):
            self.avg = (self.avg * abs(self.pos) + price * qty) / (abs(self.pos) + qty)
            self.pos += q
        else:
            self.closing += 1
            close = min(qty, abs(self.pos))
            self.realized += close * (price - self.avg) * (1 if self.pos > 0 else -1)
            self.pos += q
            if abs(self.pos) < 1e-12:
                self.pos = self.avg = 0.0
            elif (self.pos > 0) == (q > 0):
                self.avg = price
        self.max_margin = max(self.max_margin, abs(self.pos) * price / self.leverage)
        self.mark(mark_price)

    def can_open(self, side, qty, price):
        """加仓后所需保证金不能超过当时权益；减仓永远允许。"""
        q = qty if side == "buy" else -qty
        new = self.pos + q
        if abs(new) <= abs(self.pos) + 1e-12:
            return True
        return abs(new) * price / self.leverage <= self.equity(price) + 1e-9

    def market_to(self, target, price):
        self.mark(price)
        d = target - self.pos
        if abs(d) > 1e-12:
            self.fill("buy" if d > 0 else "sell", abs(d), price, taker=True)

    def pnl(self, price):
        return self.realized - self.fees - self.funding + self.pos * (price - self.avg)

    def equity(self, price):
        return self.capital + self.pnl(price)


class SimCore:
    def __init__(self, cfg, qty, capital=None, record=False):
        bt = cfg.get("backtest", {})
        self.capital = float(bt.get("initial_capital", 1000)) if capital is None else capital
        self.strict = bool(bt.get("strict_fill", True))
        self.through = float(bt.get("fill_through_pct", 0) or 0) / 100
        self.qty = qty
        self.eng = GridEngine(cfg, qty)
        self.acc = SimAccount(self.capital, bt, float(cfg.get("leverage", 3)))
        self.record = record
        self.trades, self.events = [], []
        self.stop_reason = None
        self.last_rate = 0.0

    # ------------------------------------------------------------ 事件
    def log(self, ts, text):
        if self.record:
            self.events.append((ts, text))

    def start(self, price, ts, ind=None, score=None):
        if self.stop_reason:
            return
        eng = self.eng
        if ind is not None:
            eng.on_bar(ind)
        if score is not None or eng.sent_on:
            eng.on_sentiment(score, ts, price)
        self.acc.market_to(eng.build(price, self.last_rate, ts), price)
        self._advance(price, price, ts)

    def bar(self, ind, price, ts):
        if self.stop_reason:
            return None
        eng, acc = self.eng, self.acc
        acc.mark(price)
        ev = eng.on_bar(ind)
        if ev == "flatten":
            acc.market_to(0, price)
            self.log(ts, f"进入{eng.regime_cn()}，清仓观望 @ {price:,.6g}")
        elif ev == "follow":
            acc.market_to(eng.build(price, self.last_rate, ts), price)
            self.log(ts, f"进入{eng.regime_cn()}，切换顺势单边网格 @ {price:,.6g}")
        elif ev == "pause":
            self.log(ts, f"进入{eng.regime_cn()}，暂停逆势加仓")
        elif ev == "resume":
            target = eng.resume(price, self.last_rate, ts)
            if target is None:
                self.log(ts, f"回到震荡，恢复网格（保留持仓）@ {price:,.6g}")
            else:
                acc.market_to(target, price)
                self.log(ts, f"回到震荡，重建网格 @ {price:,.6g}")
        return ev

    def sentiment(self, score, price, ts):
        if self.stop_reason:
            return False
        eng = self.eng
        self.acc.mark(price)
        res = eng.on_sentiment(score, ts, price)
        while eng.gov_events:
            self.log(*eng.gov_events.pop(0))
        if res == "rebias":
            self.acc.market_to(eng.build(price, self.last_rate, ts), price)
            self.log(ts, f"情绪倾向分 {score:+.2f}，{eng.bias_cn()}，按新方向重建网格 @ {price:,.6g}")
            return True
        return False

    def funding(self, rate, price):
        if self.stop_reason:
            return
        self.last_rate = rate
        self.acc.mark(price)
        self.acc.funding += self.acc.pos * price * rate
        self.acc.mark(price)

    def _act(self, res, px, ts):
        kind, why = res
        eng, acc = self.eng, self.acc
        if kind == "rebuild":
            acc.market_to(eng.build(px, self.last_rate, ts, count=True), px)
            self.log(ts, f"重建网格 @ {px:,.6g}：{why}")
        elif kind == "wait":
            acc.market_to(0, px)
            self.log(ts, f"平仓观望 @ {px:,.6g}：{why}")
        else:
            acc.market_to(0, px)
            self.stop_reason = why
            self.log(ts, f"停止 @ {px:,.6g}：{why}")

    # ------------------------------------------------------------ 撮合
    def _fills(self, lv, i, down, b):
        """价格走到 b 时，第 i 格是否算成交（穿价规则）。"""
        if down:
            thr = lv[i] * (1 - self.through)
            return b < thr if (self.strict or self.through) else b <= thr
        thr = lv[i] * (1 + self.through)
        return b > thr if (self.strict or self.through) else b >= thr

    def segment(self, a, b, ts):
        """价格从 a 走到 b。返回 False 表示已停机。"""
        if self.stop_reason:
            return False
        eng, acc, qty = self.eng, self.acc, self.qty
        down = b < a
        while True:
            trig = eng.trigger_low() if down else eng.trigger_high()
            crossed = b <= trig if down else b >= trig
            # 起点已越界时按当前价处理，不能倒走回旧触发价成交。
            end = max(b, min(a, trig)) if down else min(b, max(a, trig))
            if eng.plan and not eng.flat_wait and a != end:
                lv, t = eng.plan.levels, self.through
                # 乘除浮点舍入不能把恰好触价的格子排除在二分范围外。
                lo, hi = (end, math.nextafter(a / (1 - t), math.inf)) if down else \
                         (math.nextafter(a / (1 + t), -math.inf), end)
                i0, i1 = bisect.bisect_left(lv, lo), bisect.bisect_right(lv, hi)
                want = "buy" if down else "sell"
                idx = [i for i in range(i0, i1) if eng.slots.get(i) == want
                       and (lv[i] * (1 - t) <= a if down else lv[i] * (1 + t) >= a)
                       and self._fills(lv, i, down, end)]
                idx.sort(reverse=down)
                for i in idx:
                    if eng.slots.get(i) != want or not eng.allow(want, acc.pos):
                        continue
                    if not acc.can_open(want, qty, lv[i]):
                        acc.margin_rejects += 1             # 保证金不够：不当作正常成交
                        continue
                    px = lv[i] * (1 - t if down else 1 + t)
                    if not self._advance(a, px, ts):
                        return False
                    acc.fill(want, qty, lv[i], mark_price=px)
                    eng.on_fill(i, want)
                    if self.record:
                        self.trades.append([ts, "买入" if down else "卖出", lv[i], qty, acc.pos, acc.pnl(px)])
                    a = px
                    if not self._advance(a, a, ts):     # 成交费用也可能触发止损
                        return False
            if not self._advance(a, end, ts):
                return False
            if crossed:
                res = eng.check(end, acc.pnl(end), ts)
                if res:
                    self._act(res, end, ts)
                if self.stop_reason:
                    return False
                if not self._advance(end, end, ts):
                    return False
                if res and res[0] == "rebuild" and end != b:
                    nxt = eng.trigger_low() if down else eng.trigger_high()
                    if (nxt >= end if down else nxt <= end):
                        self._act(("stop", "重建后的风控边界没有向价格方向推进，请检查区间和止损缓冲"), end, ts)
                        return False
                    a = end
                    continue
            acc.mark(b)
            return True

    def _advance(self, a, b, ts):
        """两次成交之间权益随价格线性变化，先处理途中最早到达的风险阈值。"""
        eng, acc = self.eng, self.acc
        acc.mark(a)
        stops = []
        pa, pb = acc.pnl(a), acc.pnl(b)
        for limit, hit, why in ((-eng.max_loss, eng.max_loss and pb <= -eng.max_loss, "亏损"),
                                (eng.take_profit, eng.take_profit and pb >= eng.take_profit, "盈利")):
            already = pa <= limit if why == "亏损" else pa >= limit
            enabled = eng.max_loss if why == "亏损" else eng.take_profit
            if enabled and (already or hit):
                px = a if already else a + (b - a) * (limit - pa) / (pb - pa)
                stops.append((px, f"总{why} {acc.pnl(px):.2f} USDT 达到{'上限' if why == '亏损' else '止盈目标'} {abs(limit):g}"))
        if acc.pos:
            ma = acc.equity(a) - abs(acc.pos) * a * MMR
            mb = acc.equity(b) - abs(acc.pos) * b * MMR
            if ma <= 0 or mb <= 0:
                px = a if ma <= 0 else a + (b - a) * ma / (ma - mb)
                stops.append((px, f"爆仓！价格到 {px:,.6g} 时保证金不足"))
        if stops:
            px, why = min(stops, key=lambda item: abs(item[0] - a))
            self._act(("stop", why), px, ts)
            return False
        acc.mark(b)
        return True
