"""
超短周期模式（几秒到几分钟一轮）的核心逻辑：纯计算、不联网，实盘 / 模拟盘和逐笔回放共用同一套规则。

· ScalpPlanner：目标格距 → 按 tick / 数量步长取整 → 核对成本下限 → 生成贴近盘口的买卖报价；
  按库存上限限制同向加仓；持仓超时进入退出模式（停止同向加仓、在盘口挂减仓单，宽限期后市价减仓）
· diff()：报价只在需要时更新（最小存活时间、偏移阈值），不是每个行情都撤单重挂
· Lots：按先进先出记录每笔开仓的时间、成本和数量，统计完整往返和持仓时长（撤单重挂不会重置计时）
· Latency / summarize：延迟 P50/P95 和结果指标

这里的所有参数都是「待验证的实验参数」，不是已经验证能赚钱的设置。
"""
import math
import time
from collections import deque

DEFAULTS = {
    "target_step_pct": 0.10,      # 目标格距（%）：一买一卖之间想赚的价差
    "levels": 2,                  # 每侧最多几档（受库存上限约束）
    "usdt_per_level": 20,         # 每档目标名义金额（按合约步长取整后的实际数量可能更小）
    "max_inventory_usdt": 60,     # 单边库存上限（含所有挂单可能带来的同向敞口）
    "slippage_pct": 0.01,         # 预计执行偏差（%）
    "cost_margin_pct": 0.01,      # 成本之外至少要留的余量（%）
    "exit_taker_share": 0.2,      # 预计有多大比例的仓位要靠市价（吃单）退出，用来估算成本
    "allow_widen": False,         # 目标格距低于成本下限时：False = 拒绝；True = 扩大到成本下限并显示原因
    "max_hold_s": 300,            # 最大持仓时长（秒）：到期停止同向加仓，在盘口挂减仓单
    "exit_grace_s": 30,           # 到期后再等多少秒还没退出 → 只减仓市价单退出（计入吃单费和滑点）
    "min_quote_life_s": 2.0,      # 报价最短存活时间：太短会频繁撤单、失去排队位置
    "reprice_ticks": 2,           # 报价和理想价格相差几个 tick 以上才改价
    "refresh_cooldown_s": 1.0,    # 两次改价之间至少间隔（成交后不受限制）
    "stale_book_s": 2.0,          # 盘口超过几秒没更新视为过期，停止新增风险
    "max_actions_per_s": 8,       # 每秒最多下单 + 撤单次数（低于交易所限频）
    "fallback_maker": 0.0002,     # 查不到真实费率时用的保守费率（会标明「未核实」）
    "fallback_taker": 0.0005,
    "record_ticks": True,         # 录制正式盘逐笔成交和盘口，供以后回放验证
}

SLOT_BID, SLOT_ASK, SLOT_REDUCE = 0, 10, 20        # 报价位置编号：买 0~9、卖 10~19、减仓单 20


def params(cfg):
    return {**DEFAULTS, **((cfg or {}).get("scalp") or {})}


def _floor(x, tick):
    return math.floor(x / tick + 1e-9) * tick


def _ceil(x, tick):
    return math.ceil(x / tick - 1e-9) * tick


def _r(x, tick):
    """消除浮点误差，按 tick 的小数位数保留。"""
    d = max(0, -int(math.floor(math.log10(tick)))) + 2 if tick > 0 else 8
    return round(x, d)


class ScalpPlanner:
    def __init__(self, cfg, spec, fees):
        """spec: {tick, lot, min_qty（张）, cs（每张多少币）}；fees: {maker, taker, verified}"""
        self.p = params(cfg)
        self.spec = spec
        self.fees = fees
        self.pv = None

    # ------------------------------------------------------------ 成本与精度预览
    def preview(self, price):
        p, sp, fe = self.p, self.spec, self.fees
        tick, lot, minq, cs = float(sp["tick"]), float(sp.get("lot") or 0), float(sp.get("min_qty") or 0), float(sp["cs"])
        out = {"price": price, "target_step_pct": p["target_step_pct"], "fees": fe, "ok": False, "widened": False,
               "notes": []}
        if tick <= 0 or price <= 0:
            out["reason"] = "没有价格精度信息"
            return out
        step_target = p["target_step_pct"] / 100 * price
        ticks = round(step_target / tick)
        if ticks < 1:
            out["reason"] = (f"价格精度不足：目标格距 {step_target:.6g} 小于 1 个最小价位 {tick:g}")
            return out
        raw_qty = p["usdt_per_level"] / price / cs
        qty = math.floor(raw_qty / lot + 1e-9) * lot if lot > 0 else raw_qty
        qty = round(qty, 10)
        if qty <= 0 or (minq and qty < minq - 1e-12):
            need = (minq or lot) * cs * price
            out["reason"] = f"每档金额太小：最少 {minq or lot:g} 张，约需 {need:,.2f} USDT（现在设的是 {p['usdt_per_level']:g}）"
            return out
        notional = qty * cs * price
        s = float(p["exit_taker_share"])
        fee_pct = (fe["maker"] + (1 - s) * fe["maker"] + s * fe["taker"]) * 100     # 开仓挂单 + 平仓（挂单或吃单）
        floor_pct = fee_pct + p["slippage_pct"] + p["cost_margin_pct"]
        actual = ticks * tick
        actual_pct = actual / price * 100
        if abs(actual_pct - p["target_step_pct"]) > 0.25 * p["target_step_pct"]:
            out["notes"].append(f"按最小价位取整后格距 {actual_pct:.4f}% 和目标 {p['target_step_pct']:g}% 相差较大")
        if actual_pct < floor_pct - 1e-12:
            if not p["allow_widen"]:
                out.update(reason=(f"目标格距 {actual_pct:.4f}% 低于成本下限 {floor_pct:.4f}%（手续费 {fee_pct:.4f}% + "
                                   f"执行偏差 {p['slippage_pct']:g}% + 余量 {p['cost_margin_pct']:g}%），已拒绝"),
                           cost_floor_pct=floor_pct, actual_step_pct=actual_pct)
                return out
            ticks = math.ceil(floor_pct / 100 * price / tick - 1e-9)
            actual = ticks * tick
            out["widened"] = True
            out["notes"].append(f"成本下限 {floor_pct:.4f}% 高于目标格距，已把格距扩大到 {actual / price * 100:.4f}%")
        per_side = int(p["max_inventory_usdt"] // notional) if notional > 0 else 0
        levels = min(int(p["levels"]), per_side)
        if levels < 1:
            out["reason"] = f"库存上限 {p['max_inventory_usdt']:g} USDT 不够挂 1 档（每档约 {notional:.2f} USDT）"
            return out
        fee_round = notional * fee_pct / 100
        gross = qty * cs * actual
        out.update(ok=True, reason="", step=_r(actual, tick), step_ticks=ticks, actual_step_pct=actual / price * 100,
                   qty=qty, notional=notional, levels=levels, cost_floor_pct=floor_pct, fee_pct=fee_pct,
                   fee_round=fee_round, gross_round=gross, net_round=gross - fee_round - notional * p["slippage_pct"] / 100,
                   max_exposure=levels * notional, max_inventory_usdt=p["max_inventory_usdt"])
        return out

    def _pv(self, price):
        if not self.pv or abs(price / self.pv["price"] - 1) > 0.01:
            self.pv = self.preview(price)
        return self.pv

    # ------------------------------------------------------------ 报价
    def quotes(self, book, inv, avg_entry, oldest_age, now):
        """book: {bid, ask, recv}；inv：净持仓（张，带方向）；avg_entry：持仓均价；oldest_age：最老持仓已持有秒数。
        返回 {quotes: [{slot, side, price, qty, role}], pause, exit, taker_exit（需要市价减仓的张数）, why}"""
        p, sp = self.p, self.spec
        tick, cs = float(sp["tick"]), float(sp["cs"])
        res = {"quotes": [], "pause": None, "exit": False, "taker_exit": 0.0, "why": ""}
        bid, ask = (book or {}).get("bid"), (book or {}).get("ask")
        if not bid or not ask or bid >= ask:
            res["pause"] = "盘口数据无效（缺边或买价 ≥ 卖价）"
            return res
        age = now - float(book.get("recv") or 0)
        if age > p["stale_book_s"]:
            res["pause"] = f"盘口数据已 {age:.1f} 秒没更新（超过 {p['stale_book_s']:g} 秒），暂停新增风险"
        mid = (bid + ask) / 2
        pv = self._pv(mid)
        if not pv["ok"]:
            res["pause"] = res["pause"] or pv["reason"]
        step = pv.get("step") or tick
        q = pv.get("qty") or 0
        lot = float(sp.get("lot") or 0) or 1e-9
        inv = round(inv / lot) * lot if lot > 1e-9 else inv
        exit_mode = oldest_age is not None and oldest_age >= p["max_hold_s"] and abs(inv) > 1e-12
        res["exit"] = exit_mode
        if exit_mode and oldest_age >= p["max_hold_s"] + p["exit_grace_s"]:
            res["taker_exit"] = abs(inv)
            res["why"] = f"最老持仓已 {oldest_age:.0f} 秒，超过 {p['max_hold_s']:g} + {p['exit_grace_s']:g} 秒：市价减仓"
            return res
        # 减仓单：正常时按「持仓均价 + 格距」挂（有利润才卖）；超时后挂在盘口（尽快退出，允许如实亏损）
        if abs(inv) > 1e-12:
            if inv > 0:
                px = ask if exit_mode else max(_ceil(avg_entry + step, tick), _ceil(mid + step / 2, tick))
                px = max(px, bid + tick)
                res["quotes"].append({"slot": SLOT_REDUCE, "side": "sell", "price": _r(px, tick), "qty": abs(inv),
                                      "role": "reduce"})
            else:
                px = bid if exit_mode else min(_floor(avg_entry - step, tick), _floor(mid - step / 2, tick))
                px = min(px, ask - tick)
                res["quotes"].append({"slot": SLOT_REDUCE, "side": "buy", "price": _r(px, tick), "qty": abs(inv),
                                      "role": "reduce"})
        if res["pause"] or not pv["ok"] or exit_mode:
            if exit_mode:
                res["why"] = f"最老持仓已 {oldest_age:.0f} 秒，超过 {p['max_hold_s']:g} 秒：停止加仓，在盘口挂减仓单"
            return res
        # 加仓单：只在库存上限以内（现有库存 + 这一侧挂单全部成交也不超过上限）
        inv_usdt = abs(inv) * cs * mid
        room = int((p["max_inventory_usdt"] - inv_usdt) // pv["notional"] + 1e-9) if pv["notional"] else 0
        n = max(0, min(pv["levels"], room))
        if inv >= -1e-12:
            last = None
            for k in range(n):
                px = min(_floor(mid - step / 2 - k * step, tick), ask - tick)
                if last is not None and px >= last:
                    px = last - tick
                last = px
                res["quotes"].append({"slot": SLOT_BID + k, "side": "buy", "price": _r(px, tick), "qty": q, "role": "add"})
        if inv <= 1e-12:
            last = None
            for k in range(n):
                px = max(_ceil(mid + step / 2 + k * step, tick), bid + tick)
                if last is not None and px <= last:
                    px = last + tick
                last = px
                res["quotes"].append({"slot": SLOT_ASK + k, "side": "sell", "price": _r(px, tick), "qty": q, "role": "add"})
        if room < pv["levels"]:
            res["why"] = f"库存已用 {inv_usdt:.0f} / {p['max_inventory_usdt']:g} USDT：同向只挂 {n} 档"
        return res

    # ------------------------------------------------------------ 报价更新规则
    def diff(self, current, desired, now, refresh_ok=True):
        """current: [{oid, slot, side, price, qty, t, canceling}]；返回 (cancel_oids, place_list)。
        · 理想报价不变或偏移小于 reprice_ticks：保留（保住排队位置）
        · 需要改价：报价存活满 min_quote_life_s 且不在冷却期才撤（撤掉确认后下一轮再挂新价）
        · 不再需要的加仓单：马上撤（降低风险不受存活时间限制）
        · 同一位置还有没确认撤掉的旧单：不补新单（避免重复敞口）"""
        p, tick = self.p, float(self.spec["tick"])
        live = {c["slot"]: c for c in current if not c.get("canceling")}
        busy = {c["slot"] for c in current if c.get("canceling")}
        cancel, place = [], []
        for d in desired:
            c = live.pop(d["slot"], None)
            if c is None:
                if d["slot"] not in busy:
                    place.append(d)
                continue
            same = c["side"] == d["side"] and abs(c["qty"] - d["qty"]) < 1e-12
            close = abs(c["price"] - d["price"]) < p["reprice_ticks"] * tick - 1e-12
            if same and (close or d["price"] == c["price"]):
                continue
            if not same or (refresh_ok and now - c["t"] >= p["min_quote_life_s"]):
                cancel.append(c["oid"])
        for c in live.values():                    # 不再需要的报价
            cancel.append(c["oid"])
        return cancel, place


# ====================================================================== 持仓批次与完整往返
class Lots:
    """先进先出的持仓批次：[开仓时间, 数量（币，带方向）, 价格]。完整往返 = 一笔开仓被对应减仓全部配对。"""

    def __init__(self):
        self.lots = []
        self.trips = deque(maxlen=5000)

    def fill(self, q, px, t):
        closed = []
        while abs(q) > 1e-12 and self.lots and (self.lots[0][1] > 0) != (q > 0):
            lot = self.lots[0]
            n = min(abs(q), abs(lot[1]))
            sgn = 1 if lot[1] > 0 else -1
            closed.append({"open_t": lot[0], "close_t": t, "qty": n * sgn, "open_px": lot[2], "close_px": px,
                           "pnl": n * sgn * (px - lot[2]), "hold": t - lot[0]})
            lot[1] -= n * sgn
            q += n * sgn
            if abs(lot[1]) <= 1e-12:
                self.lots.pop(0)
        if abs(q) > 1e-12:
            self.lots.append([t, q, px])
        self.trips.extend(closed)
        return closed

    def net(self):
        return sum(x[1] for x in self.lots)

    def avg(self):
        n = self.net()
        return sum(x[1] * x[2] for x in self.lots) / n if abs(n) > 1e-12 else None

    def oldest_age(self, now):
        return now - self.lots[0][0] if self.lots else None

    def to_dict(self):
        return {"lots": self.lots, "trips": list(self.trips)[-500:]}

    @classmethod
    def from_dict(cls, d):
        x = cls()
        x.lots = [list(v) for v in (d or {}).get("lots") or []]
        x.trips.extend((d or {}).get("trips") or [])
        return x


# ====================================================================== 延迟与指标
class Latency:
    def __init__(self, n=2000):
        self.v = {}
        self.n = n

    def add(self, name, ms):
        self.v.setdefault(name, deque(maxlen=self.n)).append(ms)

    @staticmethod
    def pct(xs, q):
        if not xs:
            return None
        s = sorted(xs)
        return s[min(len(s) - 1, int(q * (len(s) - 1) + 0.5))]

    def summary(self):
        return {k: {"p50": self.pct(v, 0.5), "p95": self.pct(v, 0.95), "n": len(v)} for k, v in self.v.items()}


def summarize(trips, hours, fills, pnl, fees, max_dd, inv_peak, counts, markouts, open_lots, now=None):
    """S-6 结果指标。trips：完整往返列表；counts：{placed, canceled, postonly_reject, rate_limited, taker_exits}"""
    now = now or time.time()
    holds = [t["hold"] for t in trips]
    placed = max(1, counts.get("placed", 0))
    unpaired_age = [now - x[0] for x in open_lots]
    return {
        "hours": hours, "fills": fills, "fills_per_hour": fills / hours if hours > 0 else None,
        "round_trips": len(trips), "round_trips_per_hour": len(trips) / hours if hours > 0 else None,
        "unpaired_qty": sum(x[1] for x in open_lots), "oldest_unpaired_s": max(unpaired_age) if unpaired_age else None,
        "hold_p50": Latency.pct(holds, 0.5), "hold_p90": Latency.pct(holds, 0.9), "hold_max": max(holds) if holds else None,
        "net_pnl": pnl, "fees": fees, "fee_share": (fees / (abs(pnl) + fees)) if (abs(pnl) + fees) > 0 else None,
        "max_dd": max_dd, "inv_peak": inv_peak,
        "postonly_reject_rate": counts.get("postonly_reject", 0) / placed,
        "cancel_rate": counts.get("canceled", 0) / placed, "counts": dict(counts),
        "markout": {k: (v[0] / v[1] if v[1] else None) for k, v in (markouts or {}).items()},
    }
