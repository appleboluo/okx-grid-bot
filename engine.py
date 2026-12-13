"""
策略引擎 —— 回测、参数优化、实盘共用这一份逻辑，保证"回测怎么跑，实盘就怎么跑"。

包含的交易逻辑：
  1. 趋势过滤：ADX 判断趋势强度 + EMA 判断方向。强趋势时暂停逆势加仓（或直接清仓观望），回到震荡再重建网格
  2. ATR 自适应区间：按最近的真实波动幅度决定区间宽度和格子间距
  4. 区间跟随：价格冲出区间时，不直接停机，而是以新价格为中心重建网格（每天有次数上限）
  5. 资金费率偏向：资金费率明显偏高/偏低时，让网格偏向"收资金费"的一方
  + 风控：最大亏损、止盈、仓位上限、价格超出区间
"""
from dataclasses import dataclass

from common import ConfigError

DAY_MS = 86_400_000


@dataclass
class Plan:
    levels: list
    lower: float
    upper: float
    center: int         # 网格"中心"格：价格在这一格时，目标持仓为 0
    start: int          # 建网格时价格所在格
    version: int        # 第几次建网格（实盘用来区分新旧订单）

    @property
    def n(self):
        return len(self.levels) - 1


class GridEngine:
    def __init__(self, cfg, qty):
        self.cfg = cfg
        self.g = cfg.get("grid", {})
        self.t = cfg.get("trend", {})
        self.f = cfg.get("follow", {})
        self.fr = cfg.get("funding", {})
        self.se = cfg.get("sentiment", {}) or {}
        self.r = cfg.get("risk", {})
        self.qty = qty                      # 每格数量（币）
        self.direction = self.g.get("direction", "neutral")
        if self.direction not in ("neutral", "long", "short"):
            raise ConfigError("grid.direction 只能填 neutral / long / short")
        self.trend_on = bool(self.t.get("enabled", True))
        self.on_trend = self.t.get("on_trend", "pause")
        if self.on_trend not in ("pause", "flatten", "follow"):
            raise ConfigError("trend.on_trend 只能填 pause、flatten 或 follow")
        self.adx_thr = float(self.t.get("adx_threshold", 25))
        self.adx_exit = self.adx_thr - float(self.t.get("adx_exit_gap", 5))
        self.buf = float(self.r.get("stop_loss_buffer_pct", 2)) / 100
        self.max_loss = float(self.r.get("max_loss_usdt", 0) or 0)
        self.take_profit = float(self.r.get("take_profit_usdt", 0) or 0)

        self.plan = None
        self.slots = {}             # 格子编号 -> 'buy' / 'sell'
        self.regime = "range"       # range 震荡 / up 上涨趋势 / down 下跌趋势
        self.ind = None             # 最新指标
        self.flat_wait = False      # flatten 模式下：已清仓，等待趋势结束
        self.rebuilds = []          # 重建时间（毫秒）
        self.version = 0
        self.ver_base = 0
        self.session_block = None   # 回测里的美股休市规则：no_add / pause 时只允许减仓方向的成交（实盘走事件保护，不用它）           # 实盘把它设成不会重复的起点：plan.version = ver_base + version（回测不用，保持 0）
        self.fixed_ratio = None
        self.notes = []             # 最近一次建网格的说明
        self.stats = {"rebuild": 0, "pause": 0, "flatten": 0, "follow": 0, "rebias": 0}
        # 情绪倾向
        self.sent_on = bool(self.se.get("enabled", False))
        self.sent_mode = self.se.get("mode", "switch")
        if self.sent_mode not in ("switch", "tilt"):
            raise ConfigError("sentiment.mode 只能填 switch 或 tilt")
        self.sent_thr = float(self.se.get("threshold", 0.3))
        self.sent_exit = float(self.se.get("exit_threshold", 0.1))
        self.sent_hold = float(self.se.get("min_hold_hours", 12)) * 3_600_000
        self.tilt_max = int(self.se.get("tilt_grids", 4))
        self.bias = "neutral"       # 情绪给出的方向：long / short / neutral
        self.tilt = 0               # tilt 模式下中心偏移格数
        self.bias_since = -10 ** 15
        self.sent_score = None
        # 战绩护栏：记录每小时的方向判断，24 小时后核对对错；最近命中率太低就暂停方向判断
        lc = cfg.get("learning", {}) or {}
        self.gov_on = bool(lc.get("governor", True)) and self.sent_on
        self.gov_min = int(lc.get("governor_min_samples", 48))
        self.gov_low = float(lc.get("governor_pause_below", 0.45))
        self.gov_high = float(lc.get("governor_resume_above", 0.52))
        self.gov_window = float(lc.get("governor_window_days", 7)) * 86_400_000
        self.proposed = "neutral"   # 不受护栏影响时，方向判断本来会给出的方向
        self.samples = []           # [(时间, 方向, 价格)] 等待核对
        self.results = []           # [(时间, 是否判断正确)]
        self.cautious = False
        self.gov_events = []        # [(时间, 说明)] 供外部记录

    # ------------------------------------------------------------ 建网格
    def build(self, price, funding_rate=0.0, ts=0, count=False):
        """以当前价格建（或重建）网格。返回目标持仓（币，正=多，负=空）。
        count=True 表示这是"价格冲出区间"导致的重建，计入每日次数上限。"""
        g = self.g
        mode = g.get("range_mode", "atr")
        self.notes = []
        if mode == "atr" and self.ind:
            hw = float(g.get("range_atr_mult", 8)) * self.ind["atr"]
            self.notes.append(f"ATR={self.ind['atr']:.6g}，区间 = 当前价 ± {g.get('range_atr_mult', 8)}×ATR")
        elif mode == "fixed":
            if self.fixed_ratio is None:
                lo, up = float(g.get("lower_price") or 0), float(g.get("upper_price") or 0)
                if not (0 < lo < price < up):
                    raise ConfigError(f"固定区间 [{lo:g}, {up:g}] 必须包含当前价格 {price:g}")
                self.fixed_ratio = (up - lo) / 2 / price
                lower, upper = lo, up
            hw = self.fixed_ratio * price
        else:
            if mode == "atr":
                self.notes.append("指标数据不足，暂用百分比区间")
            hw = price * float(g.get("range_pct", 8)) / 100
        if not (mode == "fixed" and self.version == 0):
            lower, upper = price - hw, price + hw
        lower = max(lower, price * 0.05)
        if not upper > lower > 0:
            raise ConfigError(f"网格区间无效（下限 {lower:,.6g}，上限 {upper:,.6g}）："
                              f"请检查 range_atr_mult / range_pct 是否为正数")

        n = int(g.get("grid_count", 20))
        if not 2 <= n <= 200:
            raise ConfigError("grid_count 要在 2 到 200 之间")
        min_step = float(g.get("min_step_pct", 0.15)) / 100
        geometric = g.get("spacing", "arithmetic") == "geometric"
        while n > 2:
            step = (upper / lower) ** (1 / n) - 1 if geometric else (upper - lower) / n / price
            if step >= min_step:
                break
            n -= 1
        if n != int(g.get("grid_count", 20)):
            self.notes.append(f"波动较小，格子数自动减到 {n}（保证每格间距 ≥ {min_step * 100:.2f}%）")
        if geometric:
            r = (upper / lower) ** (1 / n)
            levels = [lower * r ** i for i in range(n + 1)]
        else:
            levels = [lower + (upper - lower) / n * i for i in range(n + 1)]

        k = min(range(n + 1), key=lambda i: abs(levels[i] - price))
        center = {"neutral": k, "long": n, "short": 0}[self.effective_direction()]
        if self.sent_on and self.sent_mode == "tilt" and self.tilt:
            center += self.tilt
            self.notes.append(f"情绪倾向分 {self.sent_score:+.2f}，网格偏{'多' if self.tilt > 0 else '空'} {abs(self.tilt)} 格")
        elif self.sent_on and self.sent_mode == "switch" and self.bias != "neutral":
            self.notes.append(f"情绪倾向分 {self.sent_score:+.2f}，切换为{'做多' if self.bias == 'long' else '做空'}网格")
        if self.fr.get("enabled", True) and funding_rate:
            if abs(funding_rate) >= float(self.fr.get("threshold", 0.0003)):
                b = int(self.fr.get("bias_grids", 2))
                center += -b if funding_rate > 0 else b     # 费率为正 → 空头收钱 → 偏空
                center = max(0, min(n, center))
                self.notes.append(f"资金费率 {funding_rate * 100:+.4f}%，网格偏{'空' if funding_rate > 0 else '多'} {b} 格")

        self.version += 1
        self.plan = Plan(levels, lower, upper, center, k, self.ver_base + self.version)
        self.slots = {i: "buy" for i in range(k)}
        self.slots.update({i: "sell" for i in range(k + 1, n + 1)})
        self.flat_wait = False
        if count:
            self.rebuilds.append(ts)
            self.stats["rebuild"] += 1
        return (center - k) * self.qty

    def resume(self, price, funding_rate=0.0, ts=0):
        """趋势结束、回到震荡时调用。
        价格还在原区间内（且非顺势单边模式）：保留持仓，只把挂单按当前价格理顺（不产生市价单），返回 None；
        价格已在区间外，或顺势单边模式切回中性：以当前价格重建网格，返回目标持仓。"""
        p = self.plan
        if p and not self.flat_wait and self.on_trend != "follow" and p.levels[0] < price < p.levels[-1]:
            k = min(range(p.n + 1), key=lambda i: abs(p.levels[i] - price))
            self.slots = {i: "buy" for i in range(k)}
            self.slots.update({i: "sell" for i in range(k + 1, p.n + 1)})
            return None
        return self.build(price, funding_rate, ts)

    # ------------------------------------------------------------ 情绪
    def effective_direction(self):
        if self.trend_on and self.on_trend == "follow" and self.direction == "neutral":
            if self.regime == "up":
                return "long"
            if self.regime == "down":
                return "short"
        if self.sent_on and self.sent_mode == "switch" and self.bias != "neutral" and self.direction == "neutral":
            return self.bias
        return self.direction

    def _hysteresis(self, cur, score):
        thr, ex = self.sent_thr, self.sent_exit
        if cur == "long":
            return "short" if score <= -thr else "long" if score > ex else "neutral"
        if cur == "short":
            return "long" if score >= thr else "short" if score < -ex else "neutral"
        return "long" if score >= thr else "short" if score <= -thr else "neutral"

    def _govern(self, ts, price):
        """核对 24 小时前的方向判断，更新命中率，决定是否暂停方向判断。"""
        if not self.gov_on or not price:
            return
        if self.proposed != "neutral" and (not self.samples or ts - self.samples[-1][0] >= 3_600_000):
            self.samples.append((ts, self.proposed, price))
        while self.samples and ts - self.samples[0][0] >= 86_400_000:
            t0, b, p0 = self.samples.pop(0)
            if price != p0:
                self.results.append((t0, (price > p0) == (b == "long")))
        while self.results and ts - self.results[0][0] > self.gov_window:
            self.results.pop(0)
        n = len(self.results)
        if n < self.gov_min:
            return
        rate = sum(1 for _, ok in self.results if ok) / n
        if not self.cautious and rate < self.gov_low:
            self.cautious = True
            self.gov_events.append((ts, f"🛡️ 方向判断最近 {n} 次命中率 {rate * 100:.0f}%，低于 {self.gov_low * 100:.0f}%："
                                        f"暂停方向判断，改回中性网格（继续在后台记录，好转后自动恢复）"))
        elif self.cautious and rate >= self.gov_high:
            self.cautious = False
            self.gov_events.append((ts, f"✅ 方向判断命中率回升到 {rate * 100:.0f}%：恢复方向判断"))

    def gov_rate(self):
        n = len(self.results)
        return (sum(1 for _, ok in self.results if ok) / n, n) if n else (None, 0)

    def on_sentiment(self, score, ts, price=None):
        """收到新的综合多空倾向分。需要按新方向重建网格时返回 'rebias'。"""
        if not self.sent_on or score is None:
            return None
        self.sent_score = score
        self.proposed = self._hysteresis(self.proposed, score)
        self._govern(ts, price)
        if ts - self.bias_since < self.sent_hold:
            return None
        changed = False
        if self.sent_mode == "switch":
            new = "neutral" if self.cautious else self._hysteresis(self.bias, score)
            if new != self.bias:
                self.bias, changed = new, True
        else:
            t = int(round(max(-1.0, min(1.0, score / max(self.sent_thr * 2, 1e-9))) * self.tilt_max))
            if self.cautious:
                t = 0
            if abs(t - self.tilt) >= 2 or (t == 0 and self.tilt != 0 and abs(score) < self.sent_exit):
                self.tilt, changed = t, True
        if not changed:
            return None
        self.bias_since = ts
        self.stats["rebias"] += 1
        return "rebias" if self.plan and not self.flat_wait else None

    def signal_explain(self, ts):
        """方向信号 → 实际执行方向的解释（只读，不改变任何状态）：(建议方向, 执行方向, 没有采用的原因)。"""
        cn = {"long": "做多", "short": "做空", "neutral": "中性"}
        if not self.sent_on:
            return None, cn[self.direction], "多因子方向判断关闭"
        if self.sent_score is None:
            return None, cn[self.effective_direction()], "还没有方向分（数据不足或还没算出来）"
        if self.sent_mode == "tilt":
            sug = f"偏{'多' if self.sent_score > 0 else '空'}" if abs(self.sent_score) >= self.sent_exit else "中性"
            exe = f"偏{'多' if self.tilt > 0 else '空'}{abs(self.tilt)}格" if self.tilt else "中性"
        else:
            sug, exe = cn[self.proposed], cn[self.effective_direction()]
        why = ""
        if self.cautious:
            why = "战绩护栏暂停了方向判断（最近 7 天命中率太低），按中性执行"
        elif self.direction != "neutral":
            why = f"配置里网格方向固定为{cn[self.direction]}，方向分不改变方向"
        elif ts - self.bias_since < self.sent_hold and sug != exe:
            left = (self.sent_hold - (ts - self.bias_since)) / 3_600_000
            why = f"上次换方向后的最短持有期还没到（还剩约 {left:.1f} 小时）"
        elif sug != exe:
            why = f"分数 {self.sent_score:+.2f} 还没越过换向阈值 ±{self.sent_thr:g}（带滞回）"
        if self.flat_wait:
            why = (why + "；" if why else "") + "趋势行情观望中，暂不挂单"
        return sug, exe, why

    def bias_cn(self):
        if not self.sent_on:
            return ""
        g = "（护栏暂停）" if self.cautious else ""
        if self.sent_mode == "tilt":
            return (f"情绪偏{'多' if self.tilt > 0 else '空'}{abs(self.tilt)}格" if self.tilt else "情绪中性") + g
        return {"long": "情绪偏多", "short": "情绪偏空", "neutral": "情绪中性"}[self.bias] + g

    # ------------------------------------------------------------ 趋势
    def on_bar(self, ind):
        """每根大周期 K 线收盘时调用。返回事件：None / 'pause' / 'flatten' / 'resume'"""
        if ind is None:
            return None
        self.ind = ind
        if not self.trend_on:
            return None
        old = self.regime
        adx, up = ind["adx"], ind["ema_fast"] > ind["ema_slow"]
        if old == "range":
            if adx >= self.adx_thr:
                self.regime = "up" if up else "down"
        else:
            if adx < self.adx_exit:
                self.regime = "range"
            elif (old == "up") != up:
                self.regime = "up" if up else "down"
        if old == "range" and self.regime != "range":
            if self.on_trend == "flatten":
                self.flat_wait = True
                self.stats["flatten"] += 1
                return "flatten"
            if self.on_trend == "follow":
                self.stats["follow"] += 1
                return "follow"
            self.stats["pause"] += 1
            return "pause"
        if old != "range" and self.regime != "range" and self.regime != old:
            if self.on_trend == "follow":
                self.stats["follow"] += 1
                return "follow"
        if old != "range" and self.regime == "range":
            return "resume"
        return None

    # ------------------------------------------------------------ 挂单
    def allow(self, side, pos):
        """趋势中禁止逆势加仓：下跌趋势只允许"平空"的买单，上涨趋势只允许"平多"的卖单。
        美股休市规则（session_block，只在回测设置）：只允许减仓方向。"""
        if self.session_block:
            return (-pos >= self.qty * 0.999) if side == "buy" else (pos >= self.qty * 0.999)
        if self.regime == "down" and side == "buy":
            return -pos >= self.qty * 0.999
        if self.regime == "up" and side == "sell":
            return pos >= self.qty * 0.999
        return True

    def desired(self, pos, price):
        """当前应该挂在交易所的订单 {格子编号: 方向}。"""
        if self.flat_wait or not self.plan:
            return {}
        lv = self.plan.levels
        buys = sorted((i for i, s in self.slots.items() if s == "buy" and lv[i] < price), reverse=True)
        sells = sorted(i for i, s in self.slots.items() if s == "sell" and lv[i] > price)
        if self.regime == "down":
            buys = buys[:int(max(0, -pos) / self.qty + 1e-6)]
        elif self.regime == "up":
            sells = sells[:int(max(0, pos) / self.qty + 1e-6)]
        out = {i: "buy" for i in buys}
        out.update({i: "sell" for i in sells})
        return out

    def on_fill(self, i, side):
        """某格成交：买单成交 → 上一格挂卖单；卖单成交 → 下一格挂买单。"""
        self.slots.pop(i, None)
        if side == "buy":
            self.slots[i + 1] = "sell"
        else:
            self.slots[i - 1] = "buy"

    # ------------------------------------------------------------ 风控
    def trigger_low(self):
        return self.plan.lower * (1 - self.buf) if self.plan and not self.flat_wait else 0

    def trigger_high(self):
        return self.plan.upper * (1 + self.buf) if self.plan and not self.flat_wait else float("inf")

    def can_rebuild(self, ts):
        if not self.f.get("enabled", True):
            return False
        recent = [t for t in self.rebuilds if ts - t < DAY_MS]
        return len(recent) < int(self.f.get("max_rebuilds_per_day", 4))

    def check(self, price, pnl, ts):
        """返回 None / ('stop', 原因) / ('rebuild', 原因) / ('wait', 原因)：wait = 平仓后等趋势结束"""
        if self.max_loss and pnl <= -self.max_loss:
            return "stop", f"总亏损 {pnl:.2f} USDT 达到上限 {self.max_loss:g}"
        if self.take_profit and pnl >= self.take_profit:
            return "stop", f"总盈利 {pnl:.2f} USDT 达到止盈目标 {self.take_profit:g}"
        if self.plan and not self.flat_wait and (price <= self.trigger_low() or price >= self.trigger_high()):
            where = "跌破下限" if price <= self.trigger_low() else "涨破上限"
            if self.can_rebuild(ts):
                if self.trend_on and self.regime != "range":
                    msg = f"价格 {price:,.6g} {where}，且处于{self.regime_cn()}：先平仓观望，趋势结束再重建"
                    self.flat_wait = True
                    self.rebuilds.append(ts)
                    return "wait", msg
                return "rebuild", f"价格 {price:,.6g} {where}，以新价格重建网格"
            why = "（区间跟随未开启）" if not self.f.get("enabled", True) else "（今天重建次数已用完）"
            return "stop", f"价格 {price:,.6g} {where}{why}"
        return None

    # ------------------------------------------------------------ 信息
    def max_notional(self, price):
        """最坏情况最大持仓价值（粗略）。"""
        n = int(self.g.get("grid_count", 20))
        if (self.direction != "neutral" or (self.sent_on and self.sent_mode == "switch")
                or (self.trend_on and self.on_trend == "follow")):
            grids = n
        else:
            grids = n // 2 + int(self.fr.get("bias_grids", 2)) + (self.tilt_max if self.sent_on else 0)
        return grids * self.qty * price * 1.1

    def regime_cn(self):
        return {"range": "震荡", "up": "上涨趋势", "down": "下跌趋势"}[self.regime] + \
               ("（已清仓观望）" if self.flat_wait else "")

    def describe(self, price, coin="币", contracts=None, maker=0.0002):
        p = self.plan
        gap = min(p.levels[i + 1] / p.levels[i] - 1 for i in range(p.n)) * 100
        dir_cn = {"neutral": "中性", "long": "做多", "short": "做空"}[self.effective_direction()]
        target = (p.center - p.start) * self.qty
        lines = [
            "=" * 58,
            f"  当前价格：{price:,.6g}    市场状态：{self.regime_cn()}",
            f"  网格区间：{p.lower:,.6g} ~ {p.upper:,.6g}   共 {p.n} 格   方向：{dir_cn}",
            f"  每格间距：约 {gap:.3f}%，扣手续费后每格约赚 {gap - maker * 200:.3f}%",
            f"  每格数量：{self.qty:.6g} {coin}" + (f"（{contracts} 张）" if contracts else ""),
            f"  初始持仓：{target:+.6g} {coin}" if target else "  初始持仓：0",
        ]
        lines += [f"  · {n}" for n in self.notes]
        rs = [f"跌破 {self.trigger_low():,.6g} / 涨破 {self.trigger_high():,.6g} 时"
              + ("重建网格" if self.f.get("enabled", True) else "止损")]
        if self.max_loss:
            rs.append(f"亏损 {self.max_loss:g} USDT 全部止损")
        if self.take_profit:
            rs.append(f"盈利 {self.take_profit:g} USDT 止盈")
        lines.append("  风控：" + "；".join(rs))
        trend_cn = {"pause": "暂停逆势加仓", "flatten": "清仓观望", "follow": "顺势单边网格"}.get(self.on_trend, self.on_trend)
        lines.append(f"  趋势过滤：" + (f"开启（ADX ≥ {self.adx_thr:g} 视为趋势，{trend_cn}）"
                                     if self.trend_on else "关闭"))
        if self.sent_on:
            sc = f"{self.sent_score:+.2f}" if self.sent_score is not None else "暂无"
            lines.append(f"  情绪判断：开启（当前倾向分 {sc}，{self.bias_cn()}；超过 ±{self.sent_thr:g} 时"
                         f"{'切换网格方向' if self.sent_mode == 'switch' else '偏移网格'}）")
        lines.append("=" * 58)
        return "\n".join(lines)
