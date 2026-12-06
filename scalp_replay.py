"""
超短周期模式的逐笔回放（S-5）：用录制的正式盘逐笔成交 + 买一卖一（logs/ticks/），
按和实盘相同的 ScalpPlanner 规则报价，保守估算自己的挂单能不能成交。

撮合模型（保守，且只是估计）：
· 下单 / 撤单都有延迟（latency_ms）：生效前不能成交，撤单生效前仍可能成交
· post-only：生效那一刻会吃单（买价 ≥ 卖一 / 卖价 ≤ 买一）就被拒绝，不降级成吃单
· 排队：挂在买一 / 卖一时，前面排着当时显示的全部数量；只有在这个价位成交掉前面的量后才轮到自己；
  挂在盘口之外的价位，等它成为买一 / 卖一时再按当时显示的数量排队
· 成交价穿过自己的价位（through）才一定成交；through_only=True 时只认穿价成交
· 只有买一卖一（没有更深盘口），不能还原真实的排队竞争和撤单行为 —— 结果是待验证的估计，不是证据
· 撤单：撤单生效前在交易所发生、之后才收到的成交照样算（撤掉的单保留 30 秒等迟到成交）；
  撤单时还没生效过的单，追补生效前同样做 post-only 检查，被拒绝的单不会进迟到撮合
· 保护窗口边界是独立的时间事件：窗口开始时撤加仓单，不依赖恰好有新盘口。计时器只重新判定，不让行情变新鲜
  （报价规则拿到的仍是那份盘口真正收到的时刻，旧盘口照样按 stale_book_s 暂停新增风险）；
  只回放录制区间内的边界：录制结束之后的日历不能在旧盘口上补造成交 / 平仓（区间外的边界数记在结果里）
· 收到时间比交易所时间晚超过 30 秒的逐笔成交数记在 late_over_grace：大于 0 说明输入超出迟到模型，结果不完整
· 时间口径：录制文件每行有交易所时间和本地收到时间。策略决策按「本地收到」的顺序和时刻推进（没收到的盘口不能用）；
  一笔逐笔成交能不能碰到自己的挂单，按它的交易所时间和挂单生效时间比较（挂单生效 = 本地提交 + 延迟）
"""
import gzip
import math

import scalp as S
from common import METHOD_VERSION


def load_ticks(paths):
    """读取录制文件，返回按本地收到时间排序的事件（第二项 = 本地收到毫秒，最后一项 = 交易所毫秒）：
    ("B", 收到, bid, bid_sz, ask, ask_sz, 交易所) / ("T", 收到, px, sz, side, 交易所)。
    没有收到时间的旧格式行按交易所时间。"""
    ev = []
    for p in paths:
        op = gzip.open if str(p).endswith(".gz") else open
        with op(p, "rt", encoding="utf-8") as f:
            for n, line in enumerate(f):
                x = line.strip().split(",")
                try:
                    exch = int(x[1])
                    recv = int(x[2]) if x[2].strip() else exch
                    if x[0] == "B":
                        ev.append(("B", recv, float(x[3]), float(x[4]), float(x[5]), float(x[6]), exch, n))
                    elif x[0] == "T":
                        ev.append(("T", recv, float(x[3]), float(x[4]), x[5], exch, n))
                except (IndexError, ValueError):
                    continue
    ev.sort(key=lambda e: (e[1], e[-2], e[-1]))
    return [e[:-1] for e in ev]


def replay(events, cfg, spec, fees, latency_ms=150, through_only=False, protect=None):
    """protect：[(开始毫秒, 结束毫秒)] 事件保护窗口；窗口内只保留减仓报价（和实盘的事件保护规则一致）。"""
    protect = protect or []
    events = list(events)
    p = S.params(cfg)
    planner = S.ScalpPlanner(cfg, spec, fees)
    cs = float(spec["cs"])
    lots = S.Lots()
    orders, seq = {}, 0
    book = None
    inv = cash = fee_paid = 0.0
    fills, log = 0, []
    counts = {"placed": 0, "canceled": 0, "postonly_reject": 0, "taker_exits": 0}
    mk = {"1s": [0.0, 0], "5s": [0.0, 0], "30s": [0.0, 0]}
    pend_mk = []
    peak = dd = inv_peak = 0.0
    last_refresh, fill_trig, t0, t_last = 0.0, False, None, None
    lat = latency_ms / 1000

    def fill(o, q, px, t):
        nonlocal inv, cash, fee_paid, fills, fill_trig, inv_peak
        sgn = 1 if o["side"] == "buy" else -1
        inv += sgn * q
        cash -= sgn * q * cs * px
        fee_paid += q * cs * px * fees["maker"]
        o["filled"] += q
        inv_peak = max(inv_peak, abs(inv) * cs * px)
        lots.fill(sgn * q * cs, px, t)
        fills += 1
        fill_trig = True
        pend_mk.append([t, sgn, px, set()])
        log.append((round(t, 3), o["side"], px, round(q, 10), o["slot"]))

    GRACE = 30.0                                     # 撤单生效后，迟到的「撤单前成交」最多等这么久（秒）
    gone = {}                                        # 已经撤掉、但还可能收到撤单前成交的单
    # 已知的保护窗口边界作为独立的时间事件：没有新盘口也会在窗口开始时撤加仓单
    # 只取录制区间（第一条到最后一条行情的本地收到时间）内的边界；区间外的保护由每次报价时的 guarded 判定处理
    lo, hi = (min(e[1] for e in events), max(e[1] for e in events)) if events else (0, -1)
    timers = [("P", int(ms)) for a_ms, b_ms in protect for ms in (a_ms, b_ms)]
    outside = sum(1 for x in timers if not lo <= x[1] <= hi)
    timers = [x for x in timers if lo <= x[1] <= hi]
    stream = sorted(list(events) + timers, key=lambda e: (e[1], 0 if e[0] == "P" else 1))
    late_over = 0

    def activate(o):
        best, sz = (book[1], book[2]) if o["side"] == "buy" else (book[3], book[4])
        better = o["price"] > best if o["side"] == "buy" else o["price"] < best
        o["active"] = True
        o["queue"] = 0.0 if better else (sz if o["price"] == best else math.inf)

    def try_activate(o):
        """挂单在交易所生效：post-only 会吃单（买价 ≥ 卖一 / 卖价 ≤ 买一）→ 被拒绝，返回 False。
        普通生效和撤单追补生效共用这一条规则。这里的盘口就是生效时刻最近收到的那份：
        生效到处理之间没有别的行情消息，否则在那条消息时就已经按普通路径生效了。"""
        if (o["side"] == "buy" and o["price"] >= book[3]) or (o["side"] == "sell" and o["price"] <= book[1]):
            o["rejected"] = True
            counts["postonly_reject"] += 1
            return False
        activate(o)
        return True

    def requote(t, ms):
        """和实盘相同的报价规则（盘口更新或保护窗口边界时都会调用）。返回 False = 本次用吃单退出了。"""
        nonlocal seq, last_refresh, fill_trig, inv, cash, fee_paid
        mid = (book[1] + book[3]) / 2
        # recv 用这份盘口真正收到的时刻（计时器触发时盘口可能已经很旧，不能当成刚收到）
        plan = planner.quotes({"bid": book[1], "ask": book[3], "recv": book[0]}, inv, lots.avg() or mid,
                              lots.oldest_age(t), t)
        if plan["taker_exit"] > 0 and abs(inv) > 0:
            for oid in list(orders):
                orders[oid]["cancel_at"] = orders[oid].get("cancel_at") or t + lat
            px = (book[1] if inv > 0 else book[3]) * (1 - p["slippage_pct"] / 100 * (1 if inv > 0 else -1))
            q, side = abs(inv), ("sell" if inv > 0 else "buy")
            sgn = 1 if side == "buy" else -1
            inv += sgn * q
            cash -= sgn * q * cs * px
            fee_paid += q * cs * px * fees["taker"]
            lots.fill(sgn * q * cs, px, t)
            counts["taker_exits"] += 1
            log.append((round(t, 3), side + "_taker", px, round(q, 10), -1))
            return False
        refresh_ok = fill_trig or t - last_refresh >= p["refresh_cooldown_s"]
        fill_trig = False
        cur = [{"oid": k, "slot": o["slot"], "side": o["side"], "price": o["price"], "qty": o["qty"] - o["filled"],
                "t": o["t_submit"], "canceling": o.get("cancel_at") is not None} for k, o in orders.items()]
        guarded = any(a_ms <= ms < b_ms for a_ms, b_ms in protect)
        desired = plan["quotes"] if not (plan["pause"] or guarded) else [d for d in plan["quotes"] if d["role"] == "reduce"]
        cancel, place = planner.diff(cur, desired, t, refresh_ok)
        if guarded:                                  # 保护期间：所有加仓方向的单都要撤（不受报价刷新冷却限制）
            cancel = sorted(set(cancel) | {k for k, o in orders.items() if o["slot"] != S.SLOT_REDUCE
                                            and o.get("cancel_at") is None})
        for oid in cancel:
            orders[oid]["cancel_at"] = orders[oid].get("cancel_at") or t + lat
        for d in place:
            seq += 1
            orders[seq] = {"slot": d["slot"], "side": d["side"], "price": d["price"], "qty": d["qty"],
                           "filled": 0.0, "t_submit": t, "t_active": t + lat, "active": False}
            counts["placed"] += 1
        if cancel or place:
            last_refresh = t
        return True

    for e in stream:
        t = e[1] / 1000
        if e[0] != "P":
            t0 = t0 if t0 is not None else t
            t_last = t
        # 1. 到时间生效的下单 / 撤单。撤掉的单先放进 gone：撤单生效前发生、之后才收到的成交仍然算
        for oid, o in list(orders.items()):
            if o.get("cancel_at") is not None and o["cancel_at"] <= t:
                orders.pop(oid)
                counts["canceled"] += 1
                if not o["active"] and o["t_active"] < o["cancel_at"] and book:
                    try_activate(o)                      # 在交易所挂过一段时间：可能有撤单前成交（同样先过 post-only 检查）
                if o["active"]:
                    gone[oid] = o
                continue
            if not o["active"] and o["t_active"] <= t and book:
                if not try_activate(o):
                    orders.pop(oid)
                    continue
        for oid in [k for k, o in gone.items() if t - o["cancel_at"] > GRACE]:
            gone.pop(oid)
        if e[0] == "P":                                          # 保护窗口边界（没有新盘口也执行）
            if book:
                requote(t, e[1])
            continue
        if e[0] == "B":
            book = (t, e[2], e[3], e[4], e[5])
            for o in orders.values():                            # 挂在盘口外的单，成为最优价时开始排队
                if o["active"] and o["queue"] == math.inf:
                    best, sz = (book[1], book[2]) if o["side"] == "buy" else (book[3], book[4])
                    if o["price"] == best:
                        o["queue"] = sz
            mid = (book[1] + book[3]) / 2
            for m in pend_mk:
                for h in (1, 5, 30):
                    k = f"{h}s"
                    if k not in m[3] and t - m[0] >= h:
                        mk[k][0] += m[1] * (mid - m[2]) / m[2] * 10000
                        mk[k][1] += 1
                        m[3].add(k)
            pend_mk = [m for m in pend_mk if len(m[3]) < 3]
            pnl = cash + inv * cs * mid - fee_paid
            peak = max(peak, pnl)
            dd = max(dd, peak - pnl)
            inv_peak = max(inv_peak, abs(inv) * cs * mid)
            requote(t, e[1])
        else:                                                    # 逐笔成交
            _, _, px, sz, side = e[:5]
            xt = e[5] / 1000 if len(e) > 5 else t                 # 成交在交易所发生的时刻
            if t - xt > GRACE:
                late_over += 1                                   # 超出 30 秒迟到模型：结果标为不完整
            left = sz
            pool = sorted(list(orders.items()) + list(gone.items()))
            for oid, o in pool:
                if not o["active"] or left <= 0 or o["t_active"] > xt:
                    continue
                if o.get("cancel_at") is not None and xt >= o["cancel_at"]:
                    continue                                     # 成交发生在撤单生效之后：碰不到这张单
                hit_side = "buy" if side == "sell" else "sell"   # 主动卖 → 可能碰到我们的买单
                if o["side"] != hit_side:
                    continue
                through = px < o["price"] if o["side"] == "buy" else px > o["price"]
                at = px == o["price"]
                rem = o["qty"] - o["filled"]
                if through:
                    q = min(rem, left)
                elif at and not through_only:
                    eat = min(o["queue"], left)
                    o["queue"] -= eat
                    q = min(rem, left - eat) if o["queue"] <= 0 else 0
                else:
                    continue
                if q > 1e-12:
                    left -= q
                    fill(o, q, o["price"], t)
                    if o["qty"] - o["filled"] <= 1e-12:
                        orders.pop(oid, None)
                        gone.pop(oid, None)
    mid = (book[1] + book[3]) / 2 if book else 0
    hours = (t_last - t0) / 3600 if t0 is not None else 0
    pnl = cash + inv * cs * mid - fee_paid
    res = S.summarize(list(lots.trips), hours, fills, pnl, fee_paid, dd, inv_peak, counts, mk, lots.lots,
                      now=t_last or 0)
    res.update(log=log, end_inv=inv, model="逐笔回放（保守排队估计，只有买一卖一）", latency_ms=latency_ms,
               through_only=through_only, protect_timers_outside_data=outside, late_over_grace=late_over,
               complete=late_over == 0, method_version=METHOD_VERSION["scalp_replay"])
    return res
