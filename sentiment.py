"""
多因子方向判断模块（全部免费数据源）

9 个因子，每个打分 -1（偏空）~ +1（偏多）：
  情绪类
    恐惧贪婪指数        反向：极度贪婪偏空，极度恐惧偏多
  持仓结构类（欧易合约统计）
    散户多空人数比      反向：散户越拥挤地做多越危险
    大户多空持仓比      顺向：跟随前 5% 大户
    主动买卖力量        顺向：主动买入多 = 买盘强
    持仓量 + 价格       确认：价格涨且持仓增 = 新资金推动
  杠杆拥挤类
    资金费率            反向：多头付费越高越拥挤
    期现价差（基差）    反向：合约比现货贵得越多，杠杆多头越拥挤
    爆仓数据            反向：多头大量爆仓后常见反弹，空头大量爆仓后常见回落
  期权类（仅 BTC / ETH）
    期权看涨/看跌持仓比 反向：看涨期权越多越贪婪

因子体检（adaptive）：
  每小时用「过去 30 天」检查每个因子的信息系数 IC（因子值与之后 24 小时涨跌的相关性）。
  IC 越高权重越大；IC ≤ 0（失效或反了）权重降为 0。只用当时已知的数据，不偷看未来。

欧易统计数据只保留约 60 天，程序每次运行都会把数据合并保存到 data/sentiment。
爆仓数据欧易只保留约 1 天：程序记录每次采集实际覆盖了哪些小时（liq_cov），
没采集到的小时算「缺数据」，不当作「没有爆仓」。
"""
import bisect
import csv
import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

from common import BASE_DIR, pad

H = 3_600_000
STORE = os.path.join(BASE_DIR, "data", "sentiment")

FACTORS = {
    # 键: (中文名, 类型)
    "fear_greed": ("恐惧贪婪指数", "反向"),
    "retail_ratio": ("散户多空人数比", "反向"),
    "top_trader": ("大户多空持仓比", "顺向"),
    "taker_flow": ("主动买卖力量", "顺向"),
    "oi_price": ("持仓量+价格", "确认"),
    "funding": ("资金费率", "反向"),
    "basis": ("期现价差", "反向"),
    "liquidation": ("爆仓数据", "反向"),
    "options_pc": ("期权看涨/看跌比", "反向"),
}

SERIES = {   # 文件名后缀: 表头
    "retail": ["ts", "long_short_account_ratio"],
    "top": ["ts", "top_trader_long_short_position_ratio"],
    "taker": ["ts", "sell_volume", "buy_volume"],
    "oi": ["ts", "open_interest_usd"],
    "funding": ["ts", "funding_rate"],
    "spot": ["ts", "spot_close_1h"],
    "liq": ["ts", "long_liquidated_usd", "short_liquidated_usd"],
    "liq_cov": ["ts", "covered"],          # 爆仓数据完整采集到的小时（不在表里 = 缺数据）
    "opt": ["ts", "call_put_oi_ratio", "call_put_volume_ratio"],
}


# ====================================================================== 存储
def _path(name):
    os.makedirs(STORE, exist_ok=True)
    return os.path.join(STORE, name)


def load_series(name):
    p = _path(name)
    out = {}
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            r = csv.reader(f)
            next(r, None)
            for row in r:
                if row:
                    out[int(float(row[0]))] = [float(x) for x in row[1:]]
    return out


# 这些序列的值必须 > 0（主动买卖量、持仓量不可能是 0 或负数）：接口给 0 = 这一次没拿到有效值，不写入，
# 本地已有的合法值保留不动。
# 2026-11-12 查到：服务器上持仓量有 1~3 小时存成了 0（10-29 ~ 10-31）。本机 10-31 21:43（UTC）采到的同一小时是正常值，
# 欧易现在也给正常值 —— 先有过正常值，之后某一次重新拉取时接口对这些小时给了 0、覆盖了好值（旧代码写入不校验）。
# 具体是欧易接口的问题还是别的原因没有定位（没有保存当时的原始返回）
POSITIVE = ("taker", "oi")
# 增量采集至少回看最近 REPAIR_H 小时：欧易事后补上 / 改正的数值能覆盖本地旧值（不只停在已有的最新一条）
REPAIR_H = 168


def _log_revisions(inst_id, key, changed):
    """已收盘的小时被接口事后改了值：追加到 data/sentiment/_revisions_<SYM>.jsonl（序列、小时、旧值、新值）。
    用来判断欧易的统计数据多久之后才算定稿。写不了不影响采集。"""
    try:
        now = int(time.time() * 1000)
        with open(os.path.join(STORE, f"_revisions_{inst_id}.jsonl"), "a", encoding="utf-8") as f:
            for ts, old, new in changed:
                f.write(json.dumps({"t": now, "series": key, "ts": ts, "old": old, "new": new}) + "\n")
    except OSError:
        pass


def valid_value(key, v):
    return not (key in POSITIVE and (not v or any(x is None or not x > 0 for x in v)))


def save_series(name, header, data):
    # 先写临时文件再替换：模拟盘和网页控制台可能同时采集，避免写坏文件
    p = _path(name)
    tmp = f"{p}.{os.getpid()}.tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        for ts in sorted(data):
            w.writerow([ts] + data[ts])
    os.replace(tmp, p)


def load_store(inst_id):
    st = {k: load_series(f"{inst_id}_{k}.csv") for k in SERIES}
    st["fng"] = load_series("fear_greed.csv")
    return st


# ====================================================================== 下载
def _paginate(call, req0, log, label, max_pages=16, known=None):
    """欧易统计接口：最新的在前，每页最多 100 条，用 end 往前翻页。
    known：本地已有的最新时间戳；翻到它就停（增量更新，通常 1 页就够）。"""
    rows, end = {}, None
    for _ in range(max_pages):
        req = dict(req0, limit="100")
        if end:
            req["end"] = str(end)
        data = (call(req) or {}).get("data") or []
        if not data:
            break
        for r in data:
            rows[int(r[0])] = r[1:]
        oldest = min(int(r[0]) for r in data)
        if (end is not None and oldest >= end) or (known is not None and oldest <= known):
            break
        end = oldest
        time.sleep(0.45)          # 该类接口限速 5 次 / 2 秒
    log(f"  {label}：{len(rows)} 条")
    return rows


def _http_json(url, timeout=20, retries=3):
    """GET 并解析 JSON。网络超时、限速（429）、服务器错误（5xx）时自动重试。"""
    req = urllib.request.Request(url, headers={"User-Agent": "okx-grid-bot"})
    for k in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if k >= retries or (e.code != 429 and e.code < 500):
                raise
        except (urllib.error.URLError, OSError, ValueError):
            if k >= retries:
                raise
        time.sleep(2 * (k + 1))


def fetch_fear_greed(timeout=20, limit=0):
    data = _http_json(f"https://api.alternative.me/fng/?limit={int(limit)}&format=json", timeout).get("data") or []
    return {int(d["timestamp"]) * 1000: [float(d["value"])] for d in data}


def fetch_liquidations(inst_family, ct_val, max_pages=10, http=None):
    """欧易公开爆仓单，按小时汇总成 {小时: [多头爆仓USD, 空头爆仓USD]}。
    返回 (hourly, oldest)：oldest = 取到的最早一笔的时间戳（没取到为 None）。
    oldest 所在的小时可能不完整（更早的记录欧易已删除或没翻到）。"""
    http = http or _http_json
    hourly, after = {}, None
    for _ in range(max_pages):
        q = {"instType": "SWAP", "instFamily": inst_family, "state": "filled", "limit": "100"}
        if after:
            q["after"] = str(after)
        res = http("https://www.okx.com/api/v5/public/liquidation-orders?" + urllib.parse.urlencode(q))
        if str(res.get("code", "0")) != "0":
            raise RuntimeError(res.get("msg") or res.get("code"))
        details = [d for item in (res.get("data") or []) for d in (item.get("details") or [])]
        if not details:
            break
        for d in details:
            ts = int(d["ts"])
            usd = float(d["sz"]) * ct_val * float(d.get("bkPx") or 0)
            ps, side = d.get("posSide", ""), d.get("side", "")
            is_long = ps == "long" or (ps not in ("long", "short") and side == "sell")
            h = ts // H * H
            v = hourly.setdefault(h, [0.0, 0.0])
            v[0 if is_long else 1] += usd
        oldest = min(int(d["ts"]) for d in details)
        if after is not None and oldest >= after:
            break
        after = oldest
        time.sleep(0.25)
    return hourly, after


def _hourly_ohlcv(ex, symbol, since, now):
    rows, cur = {}, since
    while cur < now:
        b = ex.fetch_ohlcv(symbol, "1h", since=cur, limit=100)
        if not b:
            break
        for r in b:
            rows[r[0]] = r
        nxt = b[-1][0] + H
        if nxt <= cur:
            break
        cur = nxt
    return {k: [rows[k][4]] for k in rows if k + H <= now}


class _Skip(Exception):
    """这个序列对当前品种不适用：跳过（不当作下载失败）"""


def arrivals_new(before, st, keep=48):
    """这次采集新出现的数据点：{序列: {n, first, last, ts（不超过 keep 个时列全）}}。
    用来统计每个序列的数据通常在所属小时结束后多久才拿到（received_at − (ts + 周期)）。
    2026-11-12 之前的 _arrivals 只有 received_at。"""
    out = {}
    for k, v in st.items():
        new = sorted(set(v) - before.get(k, set()))
        if new:
            out[k] = {"n": len(new), "first": new[0], "last": new[-1]}
            if len(new) <= keep:
                out[k]["ts"] = new
    return out


def update_store(cfg, ex=None, log=print, max_pages=16, fng_days=0):
    """下载最新数据并合并到本地。ex：同步 ccxt.okx 实例（不需要密钥）。返回 store。"""
    import ccxt
    inst_id = str(cfg.get("symbol", "")).upper().strip()
    if ex is None:
        ex = ccxt.okx({"enableRateLimit": True, "options": {"defaultType": "swap"}})
        ex.load_markets()
    m = next((m for m in ex.markets.values() if m["id"] == inst_id), None)
    symbol = m["symbol"] if m else None
    base = (m or {}).get("base") or inst_id.split("-")[0]
    quote = (m or {}).get("quote") or "USDT"
    ct_val = float((m or {}).get("contractSize") or 1)
    st = load_store(inst_id)
    before = {k: set(v) for k, v in st.items()}           # 记下这次新拿到了哪些序列的哪些小时（_arrivals）
    log("更新因子数据……")

    def save(key):
        save_series(f"{inst_id}_{key}.csv", SERIES[key], st[key])

    jobs = [
        ("retail", "散户多空人数比", ex.publicGetRubikStatContractsLongShortAccountRatioContract,
         {"instId": inst_id, "period": "1H"}, lambda r: [float(r[0])]),
        ("top", "大户多空持仓比", ex.publicGetRubikStatContractsLongShortPositionRatioContractTopTrader,
         {"instId": inst_id, "period": "1H"}, lambda r: [float(r[0])]),
        ("taker", "主动买卖量", ex.publicGetRubikStatTakerVolumeContract,
         {"instId": inst_id, "period": "1H"}, lambda r: [float(r[0]), float(r[1])]),
        ("oi", "持仓量", ex.publicGetRubikStatContractsOpenInterestHistory,
         {"instId": inst_id, "period": "1H"}, lambda r: [float(r[-1])]),
    ]
    if base in ("BTC", "ETH"):
        jobs.append(("opt", "期权看涨/看跌比", ex.publicGetRubikStatOptionOpenInterestVolumeRatio,
                     {"ccy": base, "period": "8H"}, lambda r: [float(r[0]), float(r[1])]))
    now_h = int(time.time() * 1000) // H * H
    for key, label, call, req, parse in jobs:
        try:
            rows = _paginate(call, req, log, label, max_pages if key != "opt" else 2,
                             known=(max(st[key]) - REPAIR_H * H) if st[key] else None)
            dropped, changed = 0, []
            for ts, r in rows.items():
                try:
                    v = parse(r)
                except (ValueError, IndexError, ZeroDivisionError):
                    continue
                old = st[key].get(ts)
                if not valid_value(key, v):
                    dropped += 1
                    if old is not None and not valid_value(key, old):
                        st[key].pop(ts, None)            # 本地也是非法值（旧代码写进去的 0）：去掉 = 缺数据
                    continue                             # 本地有合法值：保留不动；本地没有：不写入
                if old is not None and valid_value(key, old) and old != v and ts <= now_h - 2 * H:
                    changed.append((ts, old, v))         # 已收盘的小时被接口改了值：记下来（统计事后修订的频率）
                st[key][ts] = v
            if dropped:
                log(f"  {label}：{dropped} 小时接口给的是 0，没有写入（本地已有的正常值保留）")
            if changed:
                _log_revisions(inst_id, key, changed)
            save(key)
        except Exception as e:
            log(f"  {label}下载失败（跳过）：{str(e)[:120]}")

    now = int(time.time() * 1000)
    stock = cfg.get("asset") == "stock"
    if stock:
        # 美股永续：现货基差（现货代码是 XAAPL-USDT，不是 AAPL-USDT）、爆仓、恐贪指数不适用，跳过；
        # 多空比 / 主动买卖量 / 持仓量（欧易对股票合约也有数据）和资金费照常采集，只采不用
        log("  美股永续：跳过现货基差、爆仓、恐贪指数（不适用）")
    try:
        if stock:
            raise _Skip
        spot_sym = f"{base}/{quote}"
        if spot_sym in ex.markets:
            since = now - (62 if max_pages > 4 else 2) * 86_400_000
            if st["spot"]:
                since = max(since, max(st["spot"]) - 2 * H)    # 增量：只补最新的
            st["spot"].update(_hourly_ohlcv(ex, spot_sym, since, now))
            save("spot")
            log(f"  现货价格（算期现价差）：{len(st['spot'])} 条")
    except _Skip:
        pass
    except Exception as e:
        log(f"  现货价格下载失败（跳过）：{str(e)[:120]}")

    try:
        if stock:
            raise _Skip
        liq, oldest = fetch_liquidations(f"{base}-{quote}", ct_val, max_pages=10 if max_pages > 4 else 3)
        if oldest is not None:
            # 完整覆盖的小时：最早一笔所在小时的下一小时 ~ 当前小时。
            # 当前小时还没结束，下次采集会用完整数据覆盖。
            first, cur = oldest // H * H + H, now // H * H
            for h, v in liq.items():
                if h >= first or h not in st["liq"]:   # 不完整的那一小时不覆盖之前的完整数据
                    st["liq"][h] = v
            for h in range(first, cur + H, H):
                st["liq_cov"][h] = [1.0]
            save("liq")
            save("liq_cov")
        log(f"  爆仓数据：已覆盖 {len(st['liq_cov'])} 小时（欧易只保留约 1 天，需要经常运行才能连续积累）")
    except _Skip:
        pass
    except Exception as e:
        log(f"  爆仓数据下载失败（跳过）：{str(e)[:120]}")

    try:
        since = now - 95 * 86_400_000
        if st["funding"]:
            since = max(since, max(st["funding"]) - 9 * H)     # 增量：只补最近一次结算以来
        try:
            fr = ex.fetch_funding_rate_history(symbol, since, None, {"paginate": True})
        except Exception:
            fr = ex.fetch_funding_rate_history(symbol, None, 100)
        for r in fr:
            if r.get("fundingRate") is not None:
                st["funding"][int(r["timestamp"])] = [float(r["fundingRate"])]
        save("funding")
        log(f"  资金费率：{len(st['funding'])} 条")
    except Exception as e:
        log(f"  资金费率下载失败（跳过）：{str(e)[:120]}")

    try:
        if stock:
            raise _Skip
        st["fng"].update(fetch_fear_greed(limit=fng_days if fng_days or not st["fng"] else 10))
        save_series("fear_greed.csv", ["ts", "value"], st["fng"])
        log(f"  恐惧贪婪指数：{len(st['fng'])} 天")
    except _Skip:
        pass
    except Exception as e:
        log(f"  恐惧贪婪指数下载失败（跳过，检查能否打开 alternative.me）：{str(e)[:120]}")
    log(f"数据保存在 {STORE}")
    try:        # 记下本机实际拿到数据的时间：研究流程据此区分「实测可用时间」和「假设可用时间」
        import json as _json
        rec = {"received_at": int(time.time() * 1000), "new": arrivals_new(before, st)}
        with open(os.path.join(STORE, f"_arrivals_{inst_id}.jsonl"), "a", encoding="utf-8") as f:
            f.write(_json.dumps(rec) + "\n")
    except Exception:
        pass
    return st


# ====================================================================== 打分
def _ffill(series, grid, max_age):
    """把序列对齐到小时网格（只用当时已经出现的数据）。"""
    keys = sorted(series)
    out, j = [], -1
    for h in grid:
        while j + 1 < len(keys) and keys[j + 1] <= h:
            j += 1
        out.append(series[keys[j]] if j >= 0 and h - keys[j] <= max_age else None)
    return out


def _rolling_z(vals, w):
    out = [None] * len(vals)
    buf = []
    for i, v in enumerate(vals):
        if v is None:
            continue
        buf.append(v)
        if len(buf) > w:
            buf.pop(0)
        if len(buf) >= max(24, w // 2):
            m = sum(buf) / len(buf)
            sd = math.sqrt(sum((x - m) ** 2 for x in buf) / len(buf))
            out[i] = (v - m) / sd if sd > 1e-12 else 0.0
    return out


def _pct_rank(vals, i, w):
    win = [v for v in vals[max(0, i - w + 1):i + 1] if v is not None]
    if not win or vals[i] is None:
        return None
    return sum(1 for v in win if v <= vals[i]) / len(win) * 100


def _sum_last(vals, i, k):
    seg = vals[max(0, i - k + 1):i + 1]
    if len(seg) < k or any(x is None for x in seg):
        return None
    return sum(seg)


class _RollingIC:
    """滚动皮尔逊相关系数（增量计算）。"""

    def __init__(self, w):
        self.w, self.q = w, []
        self.sx = self.sy = self.sxx = self.syy = self.sxy = 0.0

    def add(self, x, y):
        self.q.append((x, y))
        self.sx += x; self.sy += y; self.sxx += x * x; self.syy += y * y; self.sxy += x * y
        if len(self.q) > self.w:
            a, b = self.q.pop(0)
            self.sx -= a; self.sy -= b; self.sxx -= a * a; self.syy -= b * b; self.sxy -= a * b

    def value(self, min_n):
        n = len(self.q)
        if n < min_n:
            return None
        vx = self.sxx - self.sx ** 2 / n
        vy = self.syy - self.sy ** 2 / n
        if vx <= 1e-12 or vy <= 1e-18:
            return None
        return (self.sxy - self.sx * self.sy / n) / math.sqrt(vx * vy)


def compute(store, hourly, cfg):
    """
    hourly: [(小时开始时间戳, 收盘价)]（已收盘的 1 小时 K 线）
    返回 dict：
      ts       决策时间（= 小时结束）
      score    综合分（None = 数据不足）
      factors  每小时各因子分
      weights  每小时各因子实际权重（因子体检后）
      ic       每小时各因子最近 IC
      raw      原始值（面板显示用）
    """
    s = cfg.get("sentiment", {}) or {}
    W = int(s.get("window_hours", 168))
    base_w = {k: float(v) for k, v in (s.get("weights") or {}).items()}
    for k in FACTORS:
        base_w.setdefault(k, 1.0)
    smooth = max(1, int(s.get("smooth_hours", 3)))
    adaptive = bool(s.get("adaptive", True))
    ic_win = int(s.get("adaptive_window_hours", 720))
    ic_min = int(s.get("adaptive_min_samples", 240))
    ic_ref = float(s.get("adaptive_ic_ref", 0.05))
    horizon = 24

    grid = [h for h, _ in hourly]
    closes = [c for _, c in hourly]
    n = len(grid)
    if n == 0:
        return {"ts": [], "score": [], "factors": [], "weights": [], "ic": [], "raw": []}
    g = lambda key, age: _ffill(store.get(key, {}), grid, age)
    retail, top, taker, oi = g("retail", 3 * H), g("top", 3 * H), g("taker", 3 * H), g("oi", 3 * H)
    fund, fng, spot, opt = g("funding", 26 * H), g("fng", 50 * H), g("spot", 2 * H), g("opt", 10 * H)
    # 爆仓：完整采集过的小时里，没记录 = 0；没采集到的小时 = 缺数据（None）
    liq_s, liq_cov = store.get("liq", {}), store.get("liq_cov", {})
    if liq_cov:
        liq = [(liq_s.get(h, [0.0, 0.0]) if h in liq_cov else None) for h in grid]
    else:   # 旧数据没有覆盖记录：沿用旧规则（有记录的时间段内没记录 = 0）
        liq_lo, liq_hi = (min(liq_s), max(liq_s)) if liq_s else (None, None)
        liq = [(liq_s.get(h, [0.0, 0.0]) if liq_lo is not None and liq_lo <= h <= liq_hi else None) for h in grid]

    lr = [math.log(v[0]) if v and v[0] > 0 else None for v in retail]
    lt = [math.log(v[0]) if v and v[0] > 0 else None for v in top]
    f1 = [math.log(v[1] / v[0]) if v and v[0] > 0 and v[1] > 0 else None for v in taker]
    flow = [_sum_last(f1, i, 4) for i in range(n)]
    fr = [v[0] if v else None for v in fund]
    oi_chg = [math.log(oi[i][0] / oi[i - 24][0]) if i >= 24 and oi[i] and oi[i - 24] and oi[i][0] > 0
              and oi[i - 24][0] > 0 else None for i in range(n)]
    basis = [(closes[i] - spot[i][0]) / spot[i][0] if spot[i] and spot[i][0] > 0 else None for i in range(n)]
    l1 = [math.log1p(v[0]) - math.log1p(v[1]) if v else None for v in liq]
    liq4 = [_sum_last(l1, i, 4) for i in range(n)]
    lopt = [math.log(v[0]) if v and v[0] > 0 else None for v in opt]

    Z = {k: _rolling_z(v, W) for k, v in
         {"r": lr, "t": lt, "f": flow, "fr": fr, "oi": oi_chg, "b": basis, "l": liq4, "o": lopt}.items()}
    th = lambda z, sign: None if z is None else sign * math.tanh(z / 1.5)

    factors = []
    for i in range(n):
        f = {
            "fear_greed": None if not fng[i] else -math.tanh((fng[i][0] - 50) / 20),
            "retail_ratio": th(Z["r"][i], -1),
            "top_trader": th(Z["t"][i], 1),
            "taker_flow": th(Z["f"][i], 1),
            "oi_price": None,
            "funding": th(Z["fr"][i], -1),
            "basis": th(Z["b"][i], -1),
            "liquidation": th(Z["l"][i], 1),     # 多头爆仓多（l1 为正）→ 反向看多
            "options_pc": th(Z["o"][i], -1),
        }
        if Z["oi"][i] is not None and i >= 24:
            f["oi_price"] = (1 if closes[i] > closes[i - 24] else -1) * math.tanh(max(Z["oi"][i], 0) / 1.5)
        factors.append(f)

    # 因子体检 + 加权
    ics = {k: _RollingIC(ic_win) for k in FACTORS}
    ts_out, raw_score, weights_out, ic_out = [], [], [], []
    for i in range(n):
        j = i - horizon     # 第 j 小时的因子值，此刻已经知道它之后 24 小时的涨跌
        if j >= 0:
            ret = closes[i] / closes[j] - 1
            for k in FACTORS:
                v = factors[j][k]
                if v is not None:
                    ics[k].add(v, ret)
        w_now, ic_now = {}, {}
        for k in FACTORS:
            ic = ics[k].value(ic_min)
            ic_now[k] = ic
            w = base_w[k]
            if adaptive and ic is not None:
                m = ic / ic_ref
                # 预测 24 小时涨跌时，相邻小时的样本高度重叠，独立样本 ≈ 小时数 / 24。
                # IC 没有明显超过随机噪音水平（1/√独立样本数）时，最多给 1 倍权重，不放大
                noise = 1 / math.sqrt(max(1.0, len(ics[k].q) / horizon))
                if ic < noise:
                    m = min(m, 1.0)
                w *= max(0.0, min(2.0, m))
            w_now[k] = w
        avail = [(w_now[k], v) for k, v in factors[i].items() if v is not None and w_now[k] > 0]
        tw = sum(w for w, _ in avail)
        sc = sum(w * v for w, v in avail) / tw if len(avail) >= 2 and tw > 0 else None
        ts_out.append(grid[i] + H)
        raw_score.append(sc)
        weights_out.append(w_now)
        ic_out.append(ic_now)

    k = 2 / (smooth + 1)
    score, e = [], None
    for v in raw_score:
        if v is None:
            score.append(None)
            e = None
            continue
        e = v if e is None else v * k + e * (1 - k)
        score.append(e)

    last = n - 1
    raw = {"retail": retail[last][0] if retail[last] else None, "top": top[last][0] if top[last] else None,
           "flow": flow[last], "funding": fr[last], "oi_chg": oi_chg[last],
           "fng": fng[last][0] if fng[last] else None, "basis": basis[last],
           "liq": liq[last] and sum(liq_s.get(grid[x], [0, 0])[0] for x in range(max(0, last - 23), last + 1)),
           "liq_s": liq[last] and sum(liq_s.get(grid[x], [0, 0])[1] for x in range(max(0, last - 23), last + 1)),
           "opt": opt[last][0] if opt[last] else None,
           "retail_pct": _pct_rank(lr, last, W), "top_pct": _pct_rank(lt, last, W)}
    out = {"ts": ts_out, "score": score, "factors": factors, "weights": weights_out, "ic": ic_out, "raw": raw}
    if (cfg.get("learning") or {}).get("model", False):
        from learner import apply
        apply(out, hourly, cfg)
    return out


def score_at(sent, t):
    """决策时间 t（毫秒）时可用的最新综合分。"""
    if not sent or not sent["ts"]:
        return None
    i = bisect.bisect_right(sent["ts"], t) - 1
    if i < 0 or t - sent["ts"][i] > 3 * H:
        return None
    return sent["score"][i]


# ====================================================================== 检验
def _corr(a, b):
    n = len(a)
    if n < 30:
        return None
    ma, mb = sum(a) / n, sum(b) / n
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    if va <= 0 or vb <= 0:
        return None
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / math.sqrt(va * vb)


def evaluate(sent, hourly, horizon=24, min_abs=0.2):
    """每个因子和综合分：与未来 horizon 小时涨跌的相关性（IC）、方向命中率。"""
    closes = [c for _, c in hourly]
    n = len(closes)
    fwd = [closes[i + horizon] / closes[i] - 1 if i + horizon < n else None for i in range(n)]
    rows = []
    keys = list(FACTORS) + (["weighted"] if sent.get("score_weighted") else []) + ["combined"]
    for key in keys:
        xs, ys, hit, cnt = [], [], 0, 0
        for i in range(n):
            v = (sent["score"][i] if key == "combined" else sent["score_weighted"][i] if key == "weighted"
                 else sent["factors"][i][key])
            if v is None or fwd[i] is None:
                continue
            xs.append(v)
            ys.append(fwd[i])
            if abs(v) >= min_abs and fwd[i] != 0:
                cnt += 1
                hit += (v > 0) == (fwd[i] > 0)
        rows.append({"key": key, "n": len(xs), "corr": _corr(xs, ys),
                     "hit": hit / cnt * 100 if cnt >= 20 else None, "signals": cnt})
    return rows


def health_cn(ic):
    if ic is None:
        return "数据不足"
    return "有效" if ic >= 0.05 else "偏弱" if ic > 0 else "失效"


def print_evaluation(rows, sent=None, horizon=24, log=print):
    last_ic = sent["ic"][-1] if sent and sent.get("ic") else {}
    last_w = sent["weights"][-1] if sent and sent.get("weights") else {}
    log(f"\n  因子检验（与「未来 {horizon} 小时涨跌」的关系）")
    log("  " + pad("因子", 16) + pad("全期IC", 9, True) + pad("命中率", 9, True) + pad("样本", 7, True)
        + pad("近30天IC", 10, True) + pad("状态", 10, True) + pad("当前权重", 10, True))
    for r in rows:
        k = r["key"]
        name = ("★ 机器学习模型" if sent and sent.get("model_log") is not None else "★ 综合倾向分") \
            if k == "combined" else "★ 加权综合分" if k == "weighted" else FACTORS[k][0]
        c = f"{r['corr']:+.3f}" if r["corr"] is not None else "-"
        h = f"{r['hit']:.1f}%" if r["hit"] is not None else "-"
        if k in ("combined", "weighted"):
            extra = ""
        else:
            ic = last_ic.get(k)
            extra = (pad(f"{ic:+.3f}" if ic is not None else "-", 10, True) + pad(health_cn(ic), 10, True)
                     + pad(f"{last_w.get(k, 0):.2f}", 10, True))
        log("  " + pad(name, 16) + pad(c, 9, True) + pad(h, 9, True) + pad(r["n"], 7, True) + extra)
    log("  IC = 信号和之后涨跌的相关系数。量化里 IC 长期稳定在 0.03~0.05 以上就算有用的因子。")
    log("  命中率 50% 上下 = 抛硬币。状态为「失效」的因子权重会被自动降为 0。")


def bias_of(score, thr):
    if score is None:
        return "无数据"
    return "偏多 → 做多网格" if score >= thr else "偏空 → 做空网格" if score <= -thr else "中性 → 中性网格"


# ====================================================================== 面板（菜单）
def run_panel(cfg):
    import ccxt
    from common import ConfigError
    s = cfg.get("sentiment", {}) or {}
    thr = float(s.get("threshold", 0.3))
    ex = ccxt.okx({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    try:
        ex.load_markets()
    except ccxt.NetworkError as e:
        raise ConfigError(f"连不上欧易服务器，请检查网络。\n详情：{e}")
    inst_id = str(cfg.get("symbol", "")).upper().strip()
    symbol = next((m["symbol"] for m in ex.markets.values() if m["id"] == inst_id), None)
    if not symbol:
        raise ConfigError(f"找不到交易品种 {inst_id}")
    store = update_store(cfg, ex)

    now = ex.milliseconds()
    hourly_d = _hourly_ohlcv(ex, symbol, now - 62 * 86_400_000, now)
    old = [t for t in store.get("retail", {}) if t < now - 62 * 86_400_000]
    if old:   # 本地积累的更早数据也一起检验
        hourly_d.update(_hourly_ohlcv(ex, symbol, min(old), now - 62 * 86_400_000))
    hourly = [(k, hourly_d[k][0]) for k in sorted(hourly_d)]
    sent = compute(store, hourly, cfg)
    if not sent["ts"]:
        raise ConfigError("没有可用的数据")
    i = len(sent["ts"]) - 1
    f, raw, sc = sent["factors"][i], sent["raw"], sent["score"][i]
    t = datetime.fromtimestamp(sent["ts"][i] / 1000)

    fmt = lambda v: "-" if v is None else f"{v:+.2f}"
    fng_cls = lambda v: ("极度恐惧" if v < 25 else "恐惧" if v < 45 else "中性" if v <= 55 else "贪婪" if v <= 75
                         else "极度贪婪")
    na = "无数据"
    desc = {
        "fear_greed": f"{raw['fng']:.0f}（{fng_cls(raw['fng'])}）" if raw["fng"] is not None else na,
        "retail_ratio": f"{raw['retail']:.2f}（近7天{raw['retail_pct']:.0f}%分位）" if raw["retail"] else na,
        "top_trader": f"{raw['top']:.2f}（近7天{raw['top_pct']:.0f}%分位）" if raw["top"] else na,
        "taker_flow": ("近4小时买方更强" if raw["flow"] > 0 else "近4小时卖方更强") if raw["flow"] is not None else na,
        "oi_price": f"持仓量24h {raw['oi_chg'] * 100:+.1f}%" if raw["oi_chg"] is not None else na,
        "funding": f"{raw['funding'] * 100:+.4f}%" if raw["funding"] is not None else na,
        "basis": f"合约比现货 {raw['basis'] * 100:+.3f}%" if raw["basis"] is not None else na,
        "liquidation": (f"24h 多爆{raw['liq'] / 1e6:.1f}M 空爆{raw['liq_s'] / 1e6:.1f}M"
                        if isinstance(raw["liq"], (int, float)) else na),
        "options_pc": f"{raw['opt']:.2f}" if raw["opt"] else na,
    }
    w = sent["weights"][i]
    print("\n" + "=" * 74)
    print(f"  多因子面板  {inst_id}   {t:%Y-%m-%d %H:%M}   价格 {hourly[-1][1]:,.6g}")
    print("=" * 74)
    print("  " + pad("因子", 16) + pad("当前值", 30) + pad("得分", 7, True) + pad("权重", 7, True) + "   类型")
    for k, (name, kind) in FACTORS.items():
        print("  " + pad(name, 16) + pad(desc[k], 30) + pad(fmt(f[k]), 7, True) + pad(f"{w[k]:.2f}", 7, True)
              + f"   {kind}")
    print("-" * 74)
    print(f"  综合多空倾向分：{fmt(sc)}   （-1 极度偏空 ~ +1 极度偏多，阈值 ±{thr:g}）")
    print(f"  结论：{bias_of(sc, thr)}")
    ev_rows = evaluate(sent, hourly)
    print_evaluation(ev_rows, sent)
    import learner
    if sent.get("model_log") is not None:
        learner.describe(sent)
    print("=" * 74)
    path = chart(sent, hourly, thr)
    try:
        from common import safe_sym, strategy_fingerprint, method_fingerprint, write_latest
        last_ic = sent["ic"][-1] if sent.get("ic") else {}
        n = len(sent["ts"])
        k0 = max(0, n - 24 * 30)
        write_latest(f"factors_{safe_sym(cfg)}", {
            "created": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "symbol": inst_id,
            "fingerprint": strategy_fingerprint(cfg), "method": method_fingerprint("factors", cfg),
            "time": f"{t:%Y-%m-%d %H:%M}", "price": hourly[-1][1], "score": sc, "threshold": thr,
            "bias": bias_of(sc, thr), "enabled": bool(s.get("enabled", True)),
            "factors": [{"key": k, "name": name, "kind": kind, "desc": desc[k], "score": f[k], "weight": w[k],
                         "ic30": last_ic.get(k), "health": health_cn(last_ic.get(k))}
                        for k, (name, kind) in FACTORS.items()],
            "evaluation": [dict(r, name=FACTORS[r["key"]][0] if r["key"] in FACTORS else
                                ("机器学习模型" if r["key"] == "combined" and sent.get("model_log") is not None
                                 else "综合倾向分" if r["key"] == "combined" else "加权综合分")) for r in ev_rows],
            "model": learner.info(sent),
            "history": [[sent["ts"][j], sent["score"][j]] for j in range(k0, n, 2)],
        })
    except Exception as e:
        print(f"  （保存网页数据失败：{e}）")
    if path:
        print(f"  走势图：{path}")
    print("  提示：每次打开这个面板都会把新数据存下来。欧易只保留约 60 天，请至少每个月运行一次。")
    return sent


def chart(sent, hourly, thr):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.dates import DateFormatter
    except ImportError:
        return None
    t = [datetime.fromtimestamp(x / 1000) for x in sent["ts"]]
    fig, (a1, a2) = plt.subplots(2, 1, figsize=(13, 6.5), sharex=True, gridspec_kw={"height_ratios": [3, 2]})
    a1.plot(t, [c for _, c in hourly], color="#2563eb", lw=1)
    a1.set_title("Price (1h)")
    sc = [v if v is not None else float("nan") for v in sent["score"]]
    a2.plot(t, sc, color="#7c3aed", lw=1.2)
    a2.axhline(thr, color="#16a34a", ls="--", lw=0.8)
    a2.axhline(-thr, color="#dc2626", ls="--", lw=0.8)
    a2.axhline(0, color="#6b7280", lw=0.6)
    a2.fill_between(t, sc, 0, where=[v >= thr for v in sc], color="#16a34a", alpha=0.2)
    a2.fill_between(t, sc, 0, where=[v <= -thr for v in sc], color="#dc2626", alpha=0.2)
    a2.set_ylim(-1, 1)
    a2.set_title("Combined score  (green = long bias, red = short bias)")
    a2.xaxis.set_major_formatter(DateFormatter("%m-%d"))
    for a in (a1, a2):
        a.grid(alpha=0.2)
    fig.tight_layout()
    out = os.path.join(BASE_DIR, "backtest_results")
    os.makedirs(out, exist_ok=True)
    p = os.path.join(out, f"factors_{datetime.now():%Y%m%d_%H%M%S}.png")
    fig.savefig(p, dpi=110)
    plt.close(fig)
    return p


_HCACHE = {}   # 实盘时缓存 1 小时 K 线，避免每次都重新下载


def collect_only(cfg):
    """只下载并保存最新因子数据（多因子关闭时，实盘后台用）。"""
    update_store(cfg, log=lambda *_: None, max_pages=2, fng_days=10)


def latest_score(cfg, full=False):
    """实盘用：更新数据并算出最新综合分。返回 (分数, 因子字典)。full=True 时下载完整历史。"""
    import ccxt
    ex = ccxt.okx({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    ex.load_markets()
    inst_id = str(cfg.get("symbol", "")).upper().strip()
    symbol = next((m["symbol"] for m in ex.markets.values() if m["id"] == inst_id), None)
    quiet = (lambda *_: None) if not full else print
    store = update_store(cfg, ex, log=quiet, max_pages=16 if full else 2, fng_days=0 if full else 10)
    now = ex.milliseconds()
    # IC 体检需要较长的价格历史：取本地积累数据覆盖的时间段（最多 120 天）
    start = max(now - 120 * 86_400_000, min(store["retail"]) if store.get("retail") else now - 30 * 86_400_000)
    d = _HCACHE.setdefault(symbol, {})
    fetch_from = max(start, max(d) - 2 * H) if d else start
    d.update(_hourly_ohlcv(ex, symbol, fetch_from, now))
    hourly = [(k, d[k][0]) for k in sorted(d) if k >= start]
    sent = compute(store, hourly, cfg)
    if not sent["ts"]:
        return None, {}
    import learner
    src = (sent.get("score_source") or [None])[-1] or "weighted"
    meta = {"cutoff": sent["ts"][-1], "start": sent["ts"][0], "source": src,
            "model": learner.model_version(sent) if src == "model" else None,
            "weighted": (sent.get("score_weighted") or sent["score"])[-1],
            "confidence": ((sent.get("model_log") or [{}])[-1] or {}).get("confidence")}
    return sent["score"][-1], dict(sent["factors"][-1] or {}, _meta=meta)
