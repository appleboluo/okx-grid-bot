"""欧易美股永续合约（TradFi，第一期只做永续）：品种分类、美股交易日历、休市规则、股票事件、启动前检查、周末跳空统计。

纯逻辑，不联网（启动前检查用调用方取好的合约信息 / 行情）。2026-11-17 加，事实见 CLAUDE.md「美股永续」一节：
· 股票永续是普通 SWAP（AAPL-USDT-SWAP），instCategory="3"（加密币 "1"；"4" = 原油、黄金、H100 等大宗商品，暂不支持）
· 24 小时交易、周末也开；资金费每 8 小时；限价带约 ±2%
· 模拟盘规格可能和实盘不一样（AAPL 模拟盘 1 张 = 100 股、最小 1 张）：合约面值一律从交易所读，启动说明里写出来
· pre_market 类（未上市公司，如 ANTHROPIC）不支持

美股交易日历来源：NYSE 官方「Holidays and Trading Hours」（https://www.nyse.com/markets/hours-calendars，2026-11-17 抄录，
覆盖 2026 ~ 2028）。常规时段美东 09:30 ~ 16:00；提前收盘日 13:00。夏令时由 zoneinfo（America/New_York）处理。
表里没有的年份：按「周一到周五都开盘、没有假期」处理，并在结果里标明 calendar_missing（提醒更新这张表）。
"""
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

try:
    from zoneinfo import ZoneInfo
    ET = ZoneInfo("America/New_York")
except Exception:                                     # pragma: no cover  没有时区数据库的系统
    ET = None

KINDS = {"1": "crypto", "3": "stock", "4": "commodity"}
KIND_CN = {"crypto": "加密币", "stock": "美股", "commodity": "大宗商品", "other": "其他"}

# ---------------------------------------------------------------- NYSE 官方假期 / 提前收盘（13:00）
HOLIDAYS = {
    2026: ["2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03",
           "2026-09-07", "2026-11-26", "2026-12-25"],
    2027: ["2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18", "2027-07-05",
           "2027-09-06", "2027-11-25", "2027-12-24"],
    2028: ["2028-01-17", "2028-02-21", "2028-04-14", "2028-05-29", "2028-06-19", "2028-07-04", "2028-09-04",
           "2028-11-23", "2028-12-25"],                # 2028-01-01 是周六，官方不补休
}
EARLY_CLOSE = {"2026-11-27", "2026-12-24", "2027-11-26", "2028-07-03", "2028-11-24"}
_HOL = {d for v in HOLIDAYS.values() for d in v}
OPEN_HM, CLOSE_HM, EARLY_HM = (9, 30), (16, 0), (13, 0)


def kind_of(inst_info):
    """合约信息（欧易 public/instruments 的一行，或 ccxt market['info']）→ crypto / stock / commodity / other"""
    cat = str((inst_info or {}).get("instCategory") or "")
    return KINDS.get(cat, "other" if cat else "crypto")


def is_trading_day(d):
    return d.weekday() < 5 and d.isoformat() not in _HOL


def calendar_covered(d):
    return d.year in HOLIDAYS


def _et(ts_ms):
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).astimezone(ET)


def _ms(d, hm):
    return int(datetime(d.year, d.month, d.day, hm[0], hm[1], tzinfo=ET).timestamp() * 1000)


def day_hours(d):
    """美股这一天的常规时段 (开盘毫秒, 收盘毫秒)；不是交易日返回 None"""
    if not is_trading_day(d):
        return None
    return _ms(d, OPEN_HM), _ms(d, EARLY_HM if d.isoformat() in EARLY_CLOSE else CLOSE_HM)


def _prev_close(ts_ms, d):
    """ts_ms 之前最近一次常规时段收盘：(收盘毫秒, 那个交易日)"""
    for k in range(15):
        dd = d - timedelta(days=k)
        h = day_hours(dd)
        if h and h[1] <= ts_ms:
            return h[1], dd
    return None, None


def _next_open(ts_ms, d):
    for k in range(15):
        dd = d + timedelta(days=k)
        h = day_hours(dd)
        if h and h[0] > ts_ms:
            return h[0], dd
    return None, None


def session(ts_ms):
    """此刻美股所处时段：
    regular = 交易日常规时段；
    extended = 两个相邻交易日之间的夜间（前一个交易日收盘 ~ 下一个交易日开盘，中间没有休市日）：盘后 / 盘前；
    closed = 中间隔着周末或假期的那一段：从最后一个交易日收盘起，到下一个交易日开盘止（周五 16:00 ~ 周一 09:30，
             假期前一天收盘 ~ 假期后开盘）。这段时间没有真实的美股成交可以锚定价格（2026-11-17 复核：原来按美东日历日判断，
             周五收盘后 8 小时和周一开盘前 9.5 小时被当成盘后 / 盘前，照常加仓）。
    返回 {state, label, next_open, next_close, early_close, calendar_missing}"""
    t = _et(ts_ms)
    d = t.date()
    out = {"calendar_missing": not calendar_covered(d), "early_close": d.isoformat() in EARLY_CLOSE}
    h = day_hours(d)
    nxt, nd = _next_open(ts_ms, d)
    out["next_open"] = nxt
    if h and h[0] <= ts_ms < h[1]:
        out.update(state="regular", label="美股常规交易时段", next_close=h[1])
        return out
    pc, pd = _prev_close(ts_ms, d)
    out["next_close"] = day_hours(nd)[1] if nd else None
    if pd and nd and is_consecutive(pd, nd):
        out.update(state="extended", label="美股盘后" if pd == d else "美股盘前")
    else:
        between = [pd + timedelta(days=k) for k in range(1, (nd - pd).days)] if pd and nd else []
        weekend = any(x.weekday() >= 5 for x in between) and not any(x.weekday() < 5 for x in between)
        out.update(state="closed", label="美股周末休市" if weekend else "美股假期休市")
    return out


def is_consecutive(d1, d2):
    """两个交易日之间没有休市日（相差 1 天）"""
    return (d2 - d1).days == 1


# ---------------------------------------------------------------- 休市规则 + 股票事件 → 交易动作
ACTIONS = ("normal", "no_add", "pause")            # 照常 / 不加仓（只减仓）/ 暂停挂新单（已有挂单保留）
DEFAULT_RULES = {"regular": "normal", "extended": "normal", "closed": "no_add"}
RULE_CN = {"normal": "照常", "no_add": "不加仓（只减仓）", "pause": "暂停挂新单"}
# 默认「周末和假期不加仓」的理由：美股休市时合约仍在交易，但没有现货价格锚定，成交薄（AAPL 周末每小时成交额约是
# 常规时段的 1/3）、周一开盘可能跳空；网格在周末被动加仓，等于在最没有价格发现的时候累积敞口。
# 盘前盘后（工作日夜间）仍有美股盘外交易和新闻定价，成交约是常规时段的 2/3，默认照常。


def rules(cfg):
    r = dict(DEFAULT_RULES)
    r.update({k: v for k, v in ((cfg.get("stock") or {}).get("session_rules") or {}).items() if v in ACTIONS})
    return r


def _strict(a, b):
    return a if ACTIONS.index(a) >= ACTIONS.index(b) else b


EVENT_RULES = {   # 股票事件：类型 → (窗口开始相对当天美东 00:00 的小时, 窗口结束, 动作, 说明)
    "earnings": (-12, 36, "no_add", "财报"),        # 前一天 12:00 ~ 第二天 12:00（盘前 / 盘后发布都覆盖）
    "dividend": (0, 24, "no_add", "除息日"),        # 除息当天开盘价格会按分红下调
    "split": (-24, 48, "pause", "拆股 / 合股"),     # 价格整体跳变、合约可能调整：暂停，之后需要按新价格重建网格（重启）
}


def load_events(path):
    """人工录入的股票事件：[{symbol, type: earnings|dividend|split, date: YYYY-MM-DD（美东）, note}]。读不了返回 []"""
    try:
        with open(path, encoding="utf-8") as f:
            v = json.load(f)
        return [e for e in v if isinstance(e, dict) and e.get("type") in EVENT_RULES and e.get("date")]
    except (OSError, ValueError):
        return []


def event_windows(events, sym):
    out = []
    for e in events:
        if e.get("symbol") != sym:
            continue
        try:
            d = date.fromisoformat(str(e["date"]))
        except ValueError:
            continue
        a, b, act, cn = EVENT_RULES[e["type"]]
        base = _ms(d, (0, 0))
        out.append((base + a * 3_600_000, base + b * 3_600_000, act, f"{cn}（{e['date']}）", e))
    return out


def action(ts_ms, cfg, events=(), sym=None, upc=None):
    """此刻对这个股票品种应该怎么做：(动作, 原因)。动作取最严格的：休市规则、股票事件、交易所公布的合约参数变更。
    upc：欧易 instruments 的 upcChg（即将生效的参数变更）；面值 / 乘数变更（拆股常见）→ 生效前后各 24 小时暂停"""
    s = session(ts_ms)
    act = rules(cfg)[s["state"]]
    why = [f"{s['label']}：{RULE_CN[act]}"] if act != "normal" else []
    for a, b, ea, cn, _ in event_windows(events, sym):
        if a <= ts_ms < b:
            act = _strict(act, ea)
            why.append(f"{cn}：{RULE_CN[ea]}")
    for u in upc or []:
        if u.get("param") in ("ctVal", "ctMult"):
            try:
                eff = int(u.get("effTime") or 0)
            except ValueError:
                continue
            if abs(ts_ms - eff) < 24 * 3_600_000:
                act = _strict(act, "pause")
                why.append(f"欧易公告合约{u['param']}将改为 {u.get('newValue')}（多半是拆股 / 合股）：暂停，之后按新规格重建网格")
    if s["calendar_missing"]:
        why.append("美股假期表没有覆盖这一年（按周一到周五开盘处理），请更新 tradfi.HOLIDAYS")
    return act, "；".join(why)


# ---------------------------------------------------------------- 启动前检查
MIN_VOLUME_USDT = 20_000_000


def precheck(kind, inst, px, vol, cfg, mode, inst_live=None):
    """股票 / 大宗商品品种启动前检查。inst：要交易的环境（模拟盘 / 实盘）的合约信息（欧易 instruments 原始行）；
    px：现价；vol：实盘 24 小时成交额（USDT）；inst_live：实盘合约信息（模拟盘时对照规格）。
    返回 (问题列表, 说明列表)。问题列表非空 = 拒绝启动。"""
    problems, notes = [], []
    if kind == "commodity":
        return ["大宗商品合约（原油、黄金等）暂不支持"], notes
    if kind != "stock":
        return problems, notes
    if (inst or {}).get("ruleType") == "pre_market":
        problems.append("这是未上市公司的盘前合约（pre_market），规则和普通股票永续不同，暂不支持")
    st = cfg.get("stock") or {}
    lim = float(st.get("min_volume_usdt", MIN_VOLUME_USDT))
    px, vol = float(px or 0), float(vol or 0)
    if vol < lim:
        problems.append(f"24 小时成交额约 {vol / 1e6:.1f} 百万 USDT，低于门槛 {lim / 1e6:.0f} 百万（stock.min_volume_usdt）："
                        f"成交太薄，网格单难成交、调仓市价单容易卡住")
    ct, mn = float((inst or {}).get("ctVal") or 0), float((inst or {}).get("minSz") or 0)
    per = float((cfg.get("grid") or {}).get("usdt_per_grid", 20))
    if ct and mn and px:
        least = ct * mn * px
        env = "模拟盘" if mode == "demo" else "实盘"
        notes.append(f"{env}规格：1 张 = {ct:g} 股，最小 {mn:g} 张（约 {least:,.2f} USDT）")
        if inst_live and (str(inst_live.get("ctVal")) != str(inst.get("ctVal")) or str(inst_live.get("minSz")) != str(inst.get("minSz"))):
            notes.append(f"注意：模拟盘和实盘规格不同（实盘 1 张 = {float(inst_live.get('ctVal') or 0):g} 股，"
                         f"最小 {float(inst_live.get('minSz') or 0):g} 张），模拟盘结果不能直接代表实盘")
        if least > per * 1.5:
            problems.append(f"{env}最小一笔约 {least:,.2f} USDT，远大于每格资金 {per:g} USDT，无法按设定的格子交易")
    notes.append("美股永续 24 小时交易；休市时段（默认周末和美股假期）只减仓不加仓；财报 / 除息 / 拆股日需要人工录入")
    return problems, notes


# ---------------------------------------------------------------- 周末跳空（回测）
def weekend_gaps(candles):
    """5 分钟 K 线 [[开盘毫秒, o, h, l, c, v]]：每个周末「最后一个交易日收盘时的价格 → 下一个交易日开盘时的价格」的涨跌。
    返回 [(收盘时刻, 开盘时刻, 涨跌比例)]。永续合约周末照常交易，这里量的是周末期间累积的变动（相当于股票的周一跳空）"""
    if not candles:
        return []
    ts = [int(c[0]) for c in candles]
    import bisect

    def price_at(ms):
        i = bisect.bisect_right(ts, ms) - 1           # 那一刻之前最后一根已开盘 K 线的收盘价
        return candles[i][4] if 0 <= i < len(candles) else None
    out = []
    d = _et(ts[0]).date()
    end = _et(ts[-1]).date()
    while d <= end:
        h = day_hours(d)
        nd = d + timedelta(days=1)
        if h:
            n2 = nd
            while not day_hours(n2) and (n2 - d).days < 10:
                n2 += timedelta(days=1)
            if (n2 - d).days > 1 and day_hours(n2):     # 中间隔了休市日（周末 / 假期）
                o = day_hours(n2)[0]
                p0, p1 = price_at(h[1] - 1), price_at(o)
                if p0 and p1 and h[1] >= ts[0] and o <= ts[-1]:
                    out.append((h[1], o, p1 / p0 - 1))
        d = nd
    return out


def gap_summary(gaps):
    if not gaps:
        return None
    a = sorted(abs(g) for _, _, g in gaps)
    pct = lambda q: a[min(len(a) - 1, int(q * (len(a) - 1) + 0.5))]
    worst = max(gaps, key=lambda x: abs(x[2]))
    return {"n": len(gaps), "median_abs": pct(.5), "p90_abs": pct(.9), "max_abs": a[-1],
            "worst": {"from": worst[0], "to": worst[1], "change": worst[2]}}


def open_moves(candles, before_min=5, after_min=15):
    """每个交易日真实开盘前后永续价格的变动：开盘前 before_min 分钟 → 开盘后 after_min 分钟（默认 09:25 → 09:45 美东）。
    网格真正怕的是：周末 / 假期里永续自己走出来的价格，在真实开盘后几分钟内向现货快速回归。
    返回 [(开盘毫秒, 是否休市后第一天, 涨跌比例)]"""
    import bisect
    if not candles:
        return []
    ts = [int(c[0]) for c in candles]

    def price_at(ms):
        i = bisect.bisect_right(ts, ms) - 1
        return candles[i][4] if 0 <= i < len(candles) else None
    out = []
    d, end = _et(ts[0]).date(), _et(ts[-1]).date()
    while d <= end:
        h = day_hours(d)
        if h:
            o = h[0]
            a, b = o - before_min * 60_000, o + after_min * 60_000
            if a >= ts[0] and b <= ts[-1] + 300_000:
                p0, p1 = price_at(a), price_at(b)
                pc, pd = _prev_close(o, d)
                after_closed = not (pd and is_consecutive(pd, d))
                if p0 and p1:
                    out.append((o, after_closed, p1 / p0 - 1))
        d += timedelta(days=1)
    return out


def open_summary(moves):
    def one(xs):
        if not xs:
            return None
        a = sorted(abs(x) for x in xs)
        q = lambda f: a[min(len(a) - 1, int(f * (len(a) - 1) + 0.5))]
        return {"n": len(a), "median_abs": q(.5), "p90_abs": q(.9), "max_abs": a[-1]}
    if not moves:
        return None
    return {"after_closed": one([m for _, c, m in moves if c]), "normal": one([m for _, c, m in moves if not c])}


STOCK_EVENTS = "stock_events.json"


def events_path(ctrl_dir):
    return os.path.join(ctrl_dir, STOCK_EVENTS)


def now_ms():
    return int(time.time() * 1000)
