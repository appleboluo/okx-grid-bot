"""技术指标：EMA 均线、ATR 平均波动幅度、ADX 趋势强度。纯 Python 实现，不依赖其他库。

K 线格式：[时间戳毫秒, 开, 高, 低, 收, 量]
"""


def ema(values, n):
    out = [None] * len(values)
    if len(values) < n:
        return out
    k = 2 / (n + 1)
    e = sum(values[:n]) / n
    out[n - 1] = e
    for i in range(n, len(values)):
        e = values[i] * k + e * (1 - k)
        out[i] = e
    return out


def _wilder(values, n, start):
    """Wilder 平滑（ATR/ADX 用）。values[start:] 有效。"""
    out = [None] * len(values)
    if len(values) - start < n:
        return out
    s = sum(values[start:start + n]) / n
    out[start + n - 1] = s
    for i in range(start + n, len(values)):
        s = (s * (n - 1) + values[i]) / n
        out[i] = s
    return out


def atr_adx(candles, n=14):
    """返回 (atr 列表, adx 列表)。"""
    L = len(candles)
    tr, pdm, mdm = [0.0] * L, [0.0] * L, [0.0] * L
    for i in range(1, L):
        h, l, pc = candles[i][2], candles[i][3], candles[i - 1][4]
        ph, pl = candles[i - 1][2], candles[i - 1][3]
        tr[i] = max(h - l, abs(h - pc), abs(l - pc))
        up, dn = h - ph, pl - l
        pdm[i] = up if up > dn and up > 0 else 0.0
        mdm[i] = dn if dn > up and dn > 0 else 0.0
    atr = _wilder(tr, n, 1)
    sp, sm = _wilder(pdm, n, 1), _wilder(mdm, n, 1)
    dx = [None] * L
    for i in range(L):
        if atr[i]:
            pdi, mdi = 100 * sp[i] / atr[i], 100 * sm[i] / atr[i]
            dx[i] = 100 * abs(pdi - mdi) / (pdi + mdi) if pdi + mdi else 0.0
    first = next((i for i, v in enumerate(dx) if v is not None), None)
    adx = [None] * L
    if first is not None:
        vals = [v if v is not None else 0.0 for v in dx]
        adx = _wilder(vals, n, first)
    return atr, adx


def compute(candles, cfg):
    """对一组（已收盘的）K 线算出所有指标，返回每根 K 线一个字典（无效时为 None）。"""
    t = cfg.get("trend", {})
    closes = [c[4] for c in candles]
    ef = ema(closes, int(t.get("ema_fast", 20)))
    es = ema(closes, int(t.get("ema_slow", 50)))
    atr, adx = atr_adx(candles, int(t.get("adx_period", 14)))
    atr_p = int(cfg.get("grid", {}).get("atr_period", 14))
    if atr_p != int(t.get("adx_period", 14)):
        atr, _ = atr_adx(candles, atr_p)
    out = []
    for i in range(len(candles)):
        if None in (ef[i], es[i], atr[i], adx[i]):
            out.append(None)
        else:
            out.append({"ts": candles[i][0], "close": closes[i], "ema_fast": ef[i], "ema_slow": es[i],
                        "atr": atr[i], "adx": adx[i]})
    return out


def aggregate(candles, tf_ms):
    """把小周期 K 线合成大周期 K 线（回测用）。"""
    out = []
    for ts, o, h, l, c, v in candles:
        b = ts // tf_ms * tf_ms
        if out and out[-1][0] == b:
            k = out[-1]
            k[2], k[3], k[4], k[5] = max(k[2], h), min(k[3], l), c, k[5] + v
        else:
            out.append([b, o, h, l, c, v])
    return out


def tf_to_ms(tf):
    unit = tf[-1].lower()
    n = int(tf[:-1])
    return n * {"m": 60_000, "h": 3_600_000, "d": 86_400_000}[unit]
