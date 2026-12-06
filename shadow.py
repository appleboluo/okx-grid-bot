"""
影子账户：在模拟盘（或实盘）运行的同时，用欧易「正式盘」的真实逐笔成交另记一本账。

为什么需要：欧易模拟盘的撮合比真实市场宽松（价格一碰到挂单价就成交、不用排队、
深度和滑点也不同），所以模拟盘收益往往高于实盘。影子账户用和回测完全相同的保守规则：
  · 价格必须穿过挂单价 fill_through_pct% 才算成交（模拟排队）
  · 按你设置的实盘手续费、滑点记账
  · 策略逻辑（趋势、情绪、风控、重建）与主程序完全一样
最后对比「欧易模拟盘盈亏」和「按真实行情估算的盈亏」，告诉你实盘大概能拿到多少。
"""
import asyncio
import copy
import csv
import os
import time
from datetime import datetime

from common import BASE_DIR, safe_sym
from sim_core import SimCore

H8 = 8 * 3_600_000


class Shadow:
    def __init__(self, cfg, qty, capital, feed, info, mode):
        c = copy.deepcopy(cfg)
        run = cfg.get("run", {}) or {}
        if run.get("shadow_fill_through_pct") is not None:
            c.setdefault("backtest", {})["fill_through_pct"] = run["shadow_fill_through_pct"]
        self.through = float(c.get("backtest", {}).get("fill_through_pct", 0) or 0)
        self.core = SimCore(c, qty, capital=capital, record=True)
        self.feed, self.info = feed, info
        self.price = None
        self.started = False
        self.t0 = time.time()
        self.dev_sum = self.dev_n = 0.0
        self.next_funding = None
        self.last_log = time.time()
        self.stopped_noted = False
        os.makedirs(os.path.join(BASE_DIR, "logs"), exist_ok=True)
        self.ident = ["", ""]            # [验证会话, 策略指纹]：由交易程序设置，综合判断只统计和当前参数一致的记录
        self.csv_path = os.path.join(BASE_DIR, "logs", f"shadow_{mode}_{safe_sym(cfg)}_{datetime.now():%Y%m%d_%H%M%S}.csv")
        with open(self.csv_path, "w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerow(["时间", "主账户盈亏", "影子盈亏", "主账户成交", "影子成交", "主账户价格", "正式盘价格",
                                    "验证会话", "策略指纹"])

    async def start(self, ind, score, funding_rate):
        if self.core.stop_reason:
            return
        await self.feed.load()
        t = await self.feed.ex.fetch_ticker(self.feed.symbol)
        self.price = float(t["last"])
        now = int(time.time() * 1000)
        self.core.last_rate = funding_rate
        self.core.start(self.price, now, ind, score)
        self.next_funding = (now // H8 + 1) * H8
        self.started = True

    async def run(self):
        """后台任务：接收正式盘逐笔成交，逐笔撮合。"""
        err_t = 0
        while True:
            try:
                for ts, p in await self.feed.watch():
                    if self.started and self.price is not None and p != self.price:
                        self.core.segment(self.price, p, ts)
                    self.price = p
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if time.time() - err_t > 60:
                    err_t = time.time()
                    self.info(f"影子账户行情断开，自动重连中：{str(e)[:100]}")
                await asyncio.sleep(2)

    # ---------- 同步主程序的事件 ----------
    def bar(self, ind):
        if self.started and self.price:
            self.core.bar(ind, self.price, int(time.time() * 1000))

    def sentiment(self, score):
        if self.started and self.price:
            self.core.sentiment(score, self.price, int(time.time() * 1000))
            self.core.eng.gov_events.clear()

    def reconfigure(self, cfg):
        """主程序换参数时，影子账户也换（账户和盈亏保留）。"""
        if self.core.stop_reason:
            return
        import copy
        from engine import GridEngine
        c = copy.deepcopy(cfg)
        run = cfg.get("run", {}) or {}
        if run.get("shadow_fill_through_pct") is not None:
            c.setdefault("backtest", {})["fill_through_pct"] = run["shadow_fill_through_pct"]
        old = self.core.eng
        eng = GridEngine(c, old.qty)
        if old.ind:
            eng.on_bar(old.ind)
        for k in ("samples", "results", "cautious", "proposed"):
            setattr(eng, k, getattr(old, k))
        now = int(time.time() * 1000)
        if old.sent_score is not None:
            eng.on_sentiment(old.sent_score, now, self.price)
        self.core.eng = eng
        if self.price:
            self.core.acc.market_to(eng.build(self.price, self.core.last_rate, now), self.price)

    def funding_due(self):
        return self.started and not self.core.stop_reason and self.next_funding and time.time() * 1000 >= self.next_funding

    def apply_funding(self, rate, next_ms=None):
        """按交易所给的真实结算时间记资金费；拿不到下一次结算时间时才退回按 8 小时估算（并标记为估算）。"""
        if self.core.stop_reason:
            return
        if self.price:
            self.core.funding(rate, self.price)
        if next_ms and next_ms > self.next_funding:
            self.next_funding, self.funding_estimated = next_ms, False
        else:
            self.next_funding += H8
            self.funding_estimated = True

    def track(self, main_price):
        if self.price and main_price:
            self.dev_sum += abs(main_price / self.price - 1)
            self.dev_n += 1

    # ---------- 输出 ----------
    def pnl(self):
        return self.core.acc.pnl(self.price) if self.price else 0.0

    def status_text(self):
        if not self.started:
            return ""
        return f" 影子 {self.pnl():+.2f} |" + (" 影子已停 |" if self.core.stop_reason else "")

    def log_row(self, main_pnl, main_fills, main_price):
        with open(self.csv_path, "a", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerow([f"{datetime.now():%Y-%m-%d %H:%M:%S}", round(main_pnl, 4), round(self.pnl(), 4),
                                    main_fills, self.core.acc.fills, main_price, self.price, *self.ident])

    def summary(self, main_pnl, main_fills, mode_cn):
        hrs = (time.time() - self.t0) / 3600
        acc = self.core.acc
        lines = [
            f"📊 {mode_cn} vs 真实行情估算（已运行 {hrs:.1f} 小时）",
            f"   欧易{mode_cn}：盈亏 {main_pnl:+.2f} USDT，网格成交 {main_fills} 次",
            f"   真实行情估算：盈亏 {self.pnl():+.2f} USDT，网格成交 {acc.fills} 次"
            f"（正式盘逐笔成交，穿价 {self.through:g}%，手续费 {acc.maker * 100:g}%/{acc.taker * 100:g}%）",
        ]
        if self.dev_n:
            lines.append(f"   行情偏差：{mode_cn}价格与正式盘平均相差 {self.dev_sum / self.dev_n * 100:.4f}%")
        if self.core.stop_reason:
            lines.append(f"   影子账户已触发风控停止：{self.core.stop_reason}")
        if main_fills >= 10:
            if main_pnl > 0 and not acc.fills:
                lines.append(f"   → {mode_cn}赚钱，但按真实行情（保守成交）一笔都没成交，还没法估算实盘收益："
                             f"成交可能太依赖{mode_cn}偏宽松的撮合，先别考虑实盘")
            elif main_pnl > 0:
                ratio = self.pnl() / main_pnl * 100
                lines.append(f"   → 估算实盘收益约为{mode_cn}的 {ratio:.0f}%" if self.pnl() > 0
                             else f"   → ⚠️ {mode_cn}赚钱，但按真实行情估算是亏的，不建议上实盘")
            else:
                lines.append(f"   → {mode_cn}本身没赚钱，先别考虑实盘")
        else:
            lines.append("   → 成交次数还太少，多跑几天再看对比")
        return lines

    async def close(self):
        await self.feed.close()
