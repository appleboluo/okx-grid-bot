"""
超短周期模式的模拟盘 / 实盘运行。复用 LiveRunner 的全部订单与账本保护（P0：订单意图、先补记后移除、
重建保护、风险周期、终止信号收尾），只替换「挂什么单」：贴近盘口的少量报价，而不是宽网格。

· 行情：WebSocket 盘口买一卖一（保留交易所时间和本地接收时间），过期就停止新增风险
· 报价：scalp.ScalpPlanner（目标格距、成本下限、库存上限、持仓超时退出），只在需要时改价
· 成交后立即重新计算报价；旧单没确认撤掉前，同一位置不补新单
· 持仓超时：先停同向加仓、在盘口挂减仓单；宽限期后撤掉全部挂单并用只减仓市价单退出
· 记录延迟 P50/P95、完整往返、持仓时长、post-only 拒单率、撤单率、成交后 1/5/30 秒价格变化
· 可选录制正式盘逐笔成交和盘口（logs/ticks/），供 scalp_replay.py 回放验证
"""
import asyncio
import gzip
import os
import time
from collections import deque
from datetime import datetime

import scalp as S
from common import BASE_DIR, safe_sym
from live import CleanupError, LiveRunner, ask


class TickRecorder:
    """录制欧易正式盘的逐笔成交和买一卖一（公开数据），每天一个 gzip 文件，保留 7 天。"""

    def __init__(self, inst_id, info):
        self.inst_id, self.info = inst_id, info
        self.dir = os.path.join(BASE_DIR, "logs", "ticks")
        self.buf, self.last_book, self.feed = [], None, None
        self.rows = 0

    def path(self, day=None):
        return os.path.join(self.dir, f"{safe_sym(self.inst_id)}_{day or datetime.utcnow():%Y%m%d}.csv.gz")

    async def _trades(self):
        while True:
            try:
                for ts, px, sz, side in await self.feed.watch_full():
                    self.buf.append(f"T,{ts},{int(time.time() * 1000)},{px},{sz},{side}")
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(3)

    async def _book(self):
        while True:
            try:
                ts, b, bs, a, as_ = await self.feed.watch_book()
                key = (b, bs, a, as_)
                if key != self.last_book:
                    self.last_book = key
                    self.buf.append(f"B,{ts},{int(time.time() * 1000)},{b},{bs},{a},{as_}")
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(3)

    def flush(self):
        if not self.buf:
            return
        os.makedirs(self.dir, exist_ok=True)
        lines, self.buf = self.buf, []
        with gzip.open(self.path(), "at", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        self.rows += len(lines)

    def prune(self, keep_days=7):
        cut = time.time() - keep_days * 86400
        for n in os.listdir(self.dir) if os.path.isdir(self.dir) else []:
            p = os.path.join(self.dir, n)
            if n.endswith(".csv.gz") and os.path.getmtime(p) < cut:
                os.remove(p)

    async def run(self):
        from exchange import LiveTradeFeed
        self.feed = LiveTradeFeed(self.inst_id)
        try:
            await self.feed.load()
            tasks = [asyncio.create_task(self._trades()), asyncio.create_task(self._book())]
            n = 0
            try:
                while True:
                    await asyncio.sleep(2)
                    self.flush()
                    n += 1
                    if n % 1800 == 0:
                        self.prune()
            finally:
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                self.flush()
        finally:
            await self.feed.close()


class ScalpRunner(LiveRunner):
    def __init__(self, cfg, okx, log):
        super().__init__(cfg, okx, log)
        self.sp = S.params(cfg)
        self.strategy = self.guard.strategy = "scalp"
        self.shadow_on = False                        # 影子账户是按网格规则撮合的，不适用于超短模式
        self.sync_every, self.loop_wait = 0.5, 0.2
        self.reconcile_s = min(self.reconcile_s, 10.0)
        self.eng = None
        self.book = None
        self.planner = None
        self.pv = None
        self.fees = None
        self.lots = S.Lots()
        self.lat = S.Latency()
        self.counts = {"placed": 0, "canceled": 0, "cancel_req": 0, "postonly_reject": 0, "rate_limited": 0,
                       "budget_skip": 0, "taker_exits": 0}
        self.actions = deque()
        self.markouts = []                            # [时间, 方向, 成交价, 已完成的周期集合]
        self.mk = {"1s": [0.0, 0], "5s": [0.0, 0], "30s": [0.0, 0]}
        self.inv_peak = 0.0
        self.pnl_peak, self.max_dd = 0.0, 0.0
        self.last_plan = {}
        self.pause = None
        self.last_refresh = 0.0
        self._fill_t = None
        self._fill_trigger = False
        self._book_t = None
        self.recorder = None
        self.rec_task = None
        self.lots_note = ""

    # ------------------------------------------------------------ 状态保存
    def extra_state(self):
        return {"lots": self.lots.to_dict(), "counts": self.counts, "mk": self.mk, "inv_peak": self.inv_peak,
                "pnl_peak": self.pnl_peak, "max_dd": self.max_dd}

    def load_extra(self, d):
        if d.get("lots"):
            self.lots = S.Lots.from_dict(d["lots"])
        self.counts.update(d.get("counts") or {})
        self.mk.update(d.get("mk") or {})
        self.inv_peak = float(d.get("inv_peak") or 0)
        self.pnl_peak, self.max_dd = float(d.get("pnl_peak") or 0), float(d.get("max_dd") or 0)

    # ------------------------------------------------------------ 准备
    async def prepare(self):
        okx, cfg = self.okx, self.cfg
        try:
            os.remove(self._ctrl("stop"))
        except OSError:
            pass
        self.write_status()
        await okx.load()
        self.price = await okx.price()
        self.price_time = time.time()
        fee = await okx.trade_fee() if hasattr(okx, "trade_fee") else None
        if fee:
            self.fees = dict(fee, verified=True)
        else:
            self.fees = {"maker": float(self.sp["fallback_maker"]), "taker": float(self.sp["fallback_taker"]),
                         "verified": False}
        spec = {"tick": getattr(okx, "tick", 0), "lot": getattr(okx, "lot", 0) or okx.min_contracts,
                "min_qty": okx.min_contracts, "cs": okx.contract_size}
        self.planner = S.ScalpPlanner(cfg, spec, self.fees)
        self.pv = pv = self.planner.preview(self.price)
        for line in self.describe(pv):
            print(line)
        if not pv["ok"]:
            self.info(f"❌ 超短周期参数没有通过检查：{pv['reason']}。没有启动，请调整「超短周期」设置")
            self.exit_reason = "rejected"
            return False
        self.contracts = pv["qty"]
        if os.environ.get("OKX_CONSOLE_CONFIRMED") == "1":
            print(f"\n已在客户端确认，在【{self.mode_cn}】启动超短周期模式。")
        elif ask(f"\n确认在【{self.mode_cn}】启动超短周期模式吗？输入 y 回车确认：") != "y":
            print("已取消。")
            return False
        if not await self.start_cycle():
            return False
        self.update_events()                          # 先按恢复的保护状态和当前时间判定，再报价
        if self.hard_risk_hit():
            self.startup_risk = True                  # 恢复的旧账本已到硬风控：直接统一收尾，不挂单
            self.state = "stopping"
            self.write_status()
            return True
        # 先接管旧账本并核实撤单；旧挂单较多时，交易所会拒绝设置杠杆（59670）
        for n in await okx.setup(float(cfg.get("leverage", 3))):
            self.info(n)
        cs = okx.contract_size
        if abs(self.lots.net() - self.ledger.pos) > max(self._tol() * cs, 1e-12):
            # 没有可用的持仓批次记录（第一次运行 / 新周期带着持仓）：从现在开始计时，并如实说明
            self.lots = S.Lots()
            if abs(self.ledger.pos) > 1e-12:
                self.lots.fill(self.ledger.pos, self.price, time.time())
                self.lots_note = "启动时已有持仓，持仓时长从这次启动开始计算"
        self.pos = (await okx.position()) * cs
        self.save_state(force=True)
        self.last_reconcile = time.time()
        self.state = "running"
        self.write_status()
        self.info(f"超短周期模式已启动：目标格距 {pv['target_step_pct']:g}%（实际 {pv['actual_step_pct']:.4f}%），"
                  f"每档 {pv['qty']:g} 张，每侧最多 {pv['levels']} 档，库存上限 {pv['max_inventory_usdt']:g} USDT")
        if self.sp.get("record_ticks"):
            self.recorder = TickRecorder(okx.inst_id, self.info)
            self.rec_task = asyncio.create_task(self.recorder.run())
        return True

    def describe(self, pv):
        f = pv["fees"]
        lines = ["", "=" * 58, "  超短周期模式（实验）"]
        lines.append(f"  费率：挂单 {f['maker'] * 100:.4f}% / 吃单 {f['taker'] * 100:.4f}%"
                     + ("（已从交易所查到本账户真实费率）" if f.get("verified") else "（⚠️ 没查到真实费率，用保守设置，未核实）"))
        if pv["ok"]:
            lines += [f"  目标格距 {pv['target_step_pct']:g}% → 按最小价位取整后 {pv['actual_step_pct']:.4f}%（{pv['step']:g}）",
                      f"  每档 {pv['qty']:g} 张 ≈ {pv['notional']:.2f} USDT，每侧最多 {pv['levels']} 档，"
                      f"单边库存上限 {pv['max_inventory_usdt']:g} USDT",
                      f"  每完成一轮：毛价差约 {pv['gross_round']:.4f} USDT，手续费约 {pv['fee_round']:.4f}，"
                      f"预计净 {pv['net_round']:+.4f}（成本下限 {pv['cost_floor_pct']:.4f}%）",
                      f"  最长持仓 {self.sp['max_hold_s']:g} 秒，再过 {self.sp['exit_grace_s']:g} 秒仍未退出就市价减仓"]
            lines += [f"  · {n}" for n in pv["notes"]]
        else:
            lines.append(f"  ❌ {pv['reason']}")
        lines.append("  ⚠️ 成交频率和持仓时长要靠运行记录验证，以上只是按当前价格的估算，不代表能赚钱")
        lines.append("=" * 58)
        return lines

    # ------------------------------------------------------------ 行情
    async def ws_price(self):
        while True:
            try:
                b = await self.okx.watch_book()
                now = time.time()
                self.book = b
                if b.get("bid") and b.get("ask"):
                    self.price = (b["bid"] + b["ask"]) / 2
                    self.price_time = now
                    if b.get("ts"):
                        self.lat.add("exchange_to_recv", max(0.0, now * 1000 - b["ts"]))
                    self._markouts(now)
                    self._book_t = now
                    self.need_sync = True
                    if self.q.empty():
                        self.q.put_nowait(("book",))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.warn_throttled("wsb", f"盘口推送断开，自动重连中（期间不新增风险）：{str(e)[:100]}")
                await asyncio.sleep(1)

    def _markouts(self, now):
        mid = self.price
        keep = []
        for m in self.markouts:
            t, d, px, done = m
            for h in (1, 5, 30):
                k = f"{h}s"
                if k not in done and now - t >= h:
                    self.mk[k][0] += d * (mid - px) / px * 10000          # 单位：万分之一（bp），正 = 对我们有利
                    self.mk[k][1] += 1
                    done.add(k)
            if len(done) < 3:
                keep.append(m)
        self.markouts = keep[-500:]

    # ------------------------------------------------------------ 成交
    def _level_price(self, r):
        return None

    def on_fill_delta(self, q_coin, px, taker):
        now = time.time()
        self.lots.fill(q_coin, px, now)
        if not taker:
            self.markouts.append([now, 1 if q_coin > 0 else -1, px, set()])
        self._fill_t = now
        self._fill_trigger = True
        self.need_sync = True
        net = abs(self.lots.net()) * (self.price or px)
        self.inv_peak = max(self.inv_peak, net)

    def on_order(self, oid, status, info=None, book_pos=True):
        """和网格模式同样的订单生命周期：调仓意图单独记账；终态记录保留以接收晚到的手续费，但不会再触发补单。"""
        cid = self._intent_id(oid, (info or {}).get("client_id"))
        if cid:
            self._book_intent(cid, dict(info or {}, id=oid, status=status), book_pos)
            return
        completed = oid in self.completed
        r = self.orders.get(oid) or self.completed.get(oid)
        if not r:
            return
        filled = (info or {}).get("filled")
        if status == "closed" and filled is None:
            filled = r.get("amount") or r.get("qty") or self.contracts
        if filled is not None:
            self._apply_fill(oid, r, filled, info, book_pos)
        if completed:
            return
        if status == "closed":
            self.orders.pop(oid, None)
            self._remember_completed(oid, r)
            if oid not in self.done and r["i"] >= 0:
                self.done.add(oid)
                self.fills += 1
                self.info(f"✅ 成交：{'买入' if r['side'] == 'buy' else '卖出'} {r.get('qty')} 张 @ {r.get('price')}"
                          f"{'（减仓）' if r['i'] == S.SLOT_REDUCE else ''}")
            self.need_sync = True
        elif status in ("canceled", "rejected", "expired"):
            self.orders.pop(oid, None)
            self._remember_completed(oid, r)
            self.done.add(oid)
            if r["canceling"]:
                self.counts["canceled"] += 1
            elif r["i"] >= 0:
                self.counts["postonly_reject"] += 1          # 没让它撤却被撤：多半是 post-only 会吃单被拒
                self.fail_until[(r["ver"], r["i"])] = time.time() + 0.5
            self.need_sync = True

    def hard_risk_hit(self):
        """超短模式没有网格引擎：直接按本风险周期盈亏和 risk 设置判断。"""
        self.pnl = self.ledger.pnl(self.price)
        rk = self.cfg.get("risk") or {}
        lim, tp = float(rk.get("max_loss_usdt") or 0), float(rk.get("take_profit_usdt") or 0)
        return bool((lim and self.pnl <= -lim) or (tp and self.pnl >= tp))

    # ------------------------------------------------------------ 不用网格的定期任务
    async def check_bar(self):
        return

    async def check_sentiment(self):
        return

    async def check_auto_optimize(self):
        return

    async def handle_risk(self):
        lim = float((self.cfg.get("risk") or {}).get("max_loss_usdt") or 0)
        pnl = self.pnl
        self.pnl_peak = max(self.pnl_peak, pnl)
        self.max_dd = max(self.max_dd, self.pnl_peak - pnl)
        if lim and pnl <= -lim:
            self.info(f"🛑 触发风控：本风险周期亏损 {pnl:.2f} USDT，达到上限 {lim:g}")
            return True
        return False

    def status(self):
        p = self.last_plan or {}
        print(f"\r[{datetime.now():%H:%M:%S}] {self.price:,.6g} | 库存 {self.pos / self.okx.contract_size:+.4g} 张 | "
              f"盈亏 {self.pnl:+.3f} | 成交 {self.fills} | 往返 {len(self.lots.trips)} | 挂单 {len(self.orders)}"
              f"{' | 暂停：' + self.pause if self.pause else ''}{' | 退出模式' if p.get('exit') else ''}    ",
              end="", flush=True)
        self._status_on = True

    # ------------------------------------------------------------ 报价
    def link_block(self, now):
        if self.ws_order_err_t and self.ws_order_err_t > self.last_reconcile:
            return "订单推送断开过，等下一次对账完成再新增风险"
        if self.last_reconcile and now - self.last_reconcile > max(60, 3 * self.reconcile_s):
            return f"已经 {now - self.last_reconcile:.0f} 秒没对上账"
        if self.q.qsize() > 200:
            return f"本地事件积压 {self.q.qsize()} 条"
        return None

    def _budget(self, now):
        while self.actions and now - self.actions[0] > 1:
            self.actions.popleft()
        return max(0, int(self.sp["max_actions_per_s"]) - len(self.actions))

    async def sync(self):
        self.need_sync = False
        now = time.time()
        if self.rebuild and not await self._retry_rebuild():
            return
        if (self.unsettled or self.intents) and now - self.settle_t >= 3:
            self.settle_t = now
            await self.settle_unsettled()
            for cid in list(self.intents):
                await self._resolve_intent(cid)
        if not self.book or not self.planner:
            return
        if self._book_t:
            self.lat.add("book_to_decision", (now - self._book_t) * 1000)
            self._book_t = None
        cs = self.okx.contract_size
        inv = self.pos / cs
        plan = self.planner.quotes(self.book, inv, self.lots.avg() or self.price, self.lots.oldest_age(now), now)
        self.last_plan = plan
        block = self.risk_block() or self.link_block(now) or self.event_block   # 事件保护：只留减仓单
        self.pause = plan["pause"] or block
        if plan["taker_exit"] > 0 and not self.intents:
            self.counts["taker_exits"] += 1
            self.info(f"⏱ {plan['why']}（先撤掉全部挂单，再用只减仓市价单退出，按实际成交如实记盈亏）")
            await self._clear_and_move(0, "持仓超时退出")
            return
        desired = plan["quotes"]
        if self.pause:
            desired = [d for d in desired if d["role"] == "reduce"]       # 暂停时只保留减仓单
        fill_trig, self._fill_trigger = self._fill_trigger, False
        refresh_ok = fill_trig or now - self.last_refresh >= self.sp["refresh_cooldown_s"]
        cur, stray = [], []
        for oid, r in self.orders.items():
            if r["i"] < 0:
                if not r["canceling"]:
                    stray.append(oid)
                continue
            cur.append({"oid": oid, "slot": r["i"], "side": r["side"], "price": r.get("price") or 0,
                        "qty": r.get("qty") or 0, "t": r["t"], "canceling": r["canceling"]})
        cancel, place = self.planner.diff(cur, desired, now, refresh_ok)
        cancel = stray + cancel
        place = [d for d in place if self.fail_until.get((1, d["slot"]), 0) <= now]
        budget = self._budget(now)
        if len(cancel) + len(place) > budget:
            self.counts["budget_skip"] += 1
        cancel = cancel[:budget]
        place = place[:max(0, budget - len(cancel))]
        if cancel:
            for oid in cancel:
                self.orders[oid]["canceling"] = True
                self.orders[oid]["cancel_t"] = now
                self.actions.append(now)
            self.counts["cancel_req"] += len(cancel)
            await asyncio.gather(*(self.okx.cancel(o) for o in cancel))
        if place:
            if self._fill_t:
                self.lat.add("fill_to_request", (time.time() - self._fill_t) * 1000)
                self._fill_t = None
            self.save_state(force=True)
            for d in place:
                t0 = time.time()
                self.actions.append(t0)
                oid = await self._submit_limit(d["slot"], d["side"], 1, d["price"], d["qty"])
                if oid:
                    self.lat.add("request_to_ack", (time.time() - t0) * 1000)
                    self.counts["placed"] += 1
            self.save_state(force=True)
        if cancel or place:
            self.last_refresh = now

    # ------------------------------------------------------------ 状态
    def status_extra(self, st):
        now = time.time()
        p, pv, b = self.last_plan or {}, self.pv or {}, self.book or {}
        cs = self.okx.contract_size
        mine = [r for r in self.orders.values() if r["i"] >= 0 and not r["canceling"]]
        bids = [r["price"] for r in mine if r["side"] == "buy" and r.get("price")]
        asks = [r["price"] for r in mine if r["side"] == "sell" and r.get("price")]
        mid = self.price or 0
        hours = (now - ((self.cycle or {}).get("session") or {}).get("started", self.started_at)) / 3600
        st["strategy"] = "scalp"
        st["max_notional"] = float(self.sp["max_inventory_usdt"])
        st["plan"] = None
        st["scalp"] = {
            "target_step_pct": self.sp["target_step_pct"], "actual_step_pct": pv.get("actual_step_pct"),
            "step": pv.get("step"), "qty": pv.get("qty"), "notional": pv.get("notional"), "levels": pv.get("levels"),
            "cost_floor_pct": pv.get("cost_floor_pct"), "fee_round": pv.get("fee_round"), "net_round": pv.get("net_round"),
            "fees": self.fees, "widened": pv.get("widened"), "notes": pv.get("notes"),
            "bid": b.get("bid"), "ask": b.get("ask"), "book_age": now - b["recv"] if b.get("recv") else None,
            "my_bid_bp": (b["bid"] - max(bids)) / mid * 10000 if bids and b.get("bid") and mid else None,
            "my_ask_bp": (min(asks) - b["ask"]) / mid * 10000 if asks and b.get("ask") and mid else None,
            "inv": self.pos / cs, "inv_usdt": self.pos * mid, "max_inventory_usdt": self.sp["max_inventory_usdt"],
            "oldest_s": self.lots.oldest_age(now), "max_hold_s": self.sp["max_hold_s"], "exit": p.get("exit"),
            "pause": self.pause, "why": p.get("why"), "lots_note": self.lots_note,
            "latency": self.lat.summary(), "queue": self.q.qsize(),
            "link": {"book_ok": bool(b.get("recv")) and now - b["recv"] <= self.sp["stale_book_s"],
                     "reconcile_age": now - self.last_reconcile if self.last_reconcile else None,
                     "ws_order_err_age": now - self.ws_order_err_t if self.ws_order_err_t else None},
            "metrics": S.summarize(list(self.lots.trips), hours, self.fills, self.pnl, self.ledger.fees, self.max_dd,
                                   self.inv_peak, self.counts, self.mk, self.lots.lots, now),
            "recorder_rows": self.recorder.rows if self.recorder else None,
        }

    async def shutdown(self, close_position):
        if self.rec_task:
            self.rec_task.cancel()
            await asyncio.gather(self.rec_task, return_exceptions=True)
            self.rec_task = None
        await super().shutdown(close_position)


__all__ = ["ScalpRunner", "TickRecorder", "CleanupError"]
