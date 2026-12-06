"""金融事件发布后的币价反应：只记录，不参与交易。

每个日历事件（CPI、非农、FOMC、PCE、GDP……）计划时间过去 4 个多小时后，用欧易公开 5 分钟 K 线记下 BTC / ETH：
  · 发布前 1 小时涨跌、发布后 5 / 15 / 60 / 240 分钟涨跌（都从发布时刻的价格算起）
  · 「前 15 分钟方向」在之后 1 / 4 小时是延续还是反转（follow_60 / follow_240：顺着前 15 分钟方向的收益）
  · 前 15 分钟、前 1 小时的振幅
  · 当时采集到的公布值和校验状态（官方页面没有市场预期，所以不算「超预期」）
写到 data/research/event_reactions.jsonl（每行一条，只追加）。数据攒多了用来复核「事件方向」是不是真有规律。
"""
import bisect
import json
import os
import time
import urllib.request

INSTS = ("BTC-USDT-SWAP", "ETH-USDT-SWAP")
OFFSETS = (5, 15, 60, 240)       # 发布后几分钟
FIRST = 15                       # 「前 15 分钟方向」
FOLLOW = (60, 240)               # 从第 15 分钟起再看多久
READY_MIN = FIRST + max(FOLLOW) + 10     # 计划时间过去这么多分钟后才记录（K 线要收盘、接口要有数据）
BACKFILL_DAYS = 30               # 只补记最近 30 天内的事件
GIVE_UP_DAYS = 2                 # 过了 2 天还取不全 K 线：记成缺数据，不再重试
MS = 60_000


def okx_candles(inst, t0, timeout=10):
    """t0 前约 4 小时 ~ 后 260 分钟的 5 分钟 K 线（欧易公开接口，一次 100 根）：[[ts, open, high, low, close], ...]"""
    url = (f"https://www.okx.com/api/v5/market/history-candles?instId={inst}&bar=5m&limit=100"
           f"&after={t0 + 265 * MS}")
    req = urllib.request.Request(url, headers={"User-Agent": "okx-grid-bot"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        d = json.loads(r.read().decode())
    if d.get("code") != "0":
        raise RuntimeError(f"欧易接口返回 {d.get('code')}: {d.get('msg')}")
    return sorted([int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4])] for x in d["data"])


def measure(rows, t0):
    """K 线不全返回 None。收益都是小数（0.01 = 1%）。"""
    ts = [r[0] for r in rows or []]

    def bar(t):
        i = bisect.bisect_left(ts, t)
        return rows[i] if i < len(ts) and ts[i] == t else None

    b0, pre = bar(t0), bar(t0 - 60 * MS)
    if not b0 or not pre:
        return None
    p0 = b0[1]                                      # 发布时刻的价格 = 发布那根 5 分钟线的开盘价
    out = {"p0": p0, "pre_60": p0 / pre[1] - 1}
    for k in OFFSETS:
        b = bar(t0 + (k - 5) * MS)
        if not b:
            return None
        out[f"ret_{k}"] = b[4] / p0 - 1
    p15 = bar(t0 + (FIRST - 5) * MS)[4]
    d = (out[f"ret_{FIRST}"] > 0) - (out[f"ret_{FIRST}"] < 0)
    out["dir_15"] = d                               # 1 = 前 15 分钟涨，-1 = 跌，0 = 没动
    for h in FOLLOW:
        b = bar(t0 + (FIRST + h - 5) * MS)
        if not b:
            return None
        out[f"follow_{h}"] = d * (b[4] / p15 - 1)   # 顺着前 15 分钟方向的收益（>0 = 延续，<0 = 反转）
    for span in (15, 60):
        bs = [bar(t0 + k * MS) for k in range(0, span, 5)]
        if not all(bs):
            return None
        out[f"range_{span}"] = max(b[2] for b in bs) / min(b[3] for b in bs) - 1
    return out


def done_keys(path):
    keys = set()
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue                        # 写了一半的行
                keys.add((r.get("cal_id"), r.get("scheduled_at"), r.get("inst")))
    except FileNotFoundError:
        pass
    return keys


def pending(calendar, done, now_ms):
    """计划时间已过去 READY_MIN 分钟、在补记范围内、没取消、还没记录的事件"""
    out = []
    for e in calendar:
        t0 = e.get("scheduled_at")
        if not t0 or e.get("status") == "canceled":
            continue
        if not (now_ms - BACKFILL_DAYS * 86_400_000 <= t0 <= now_ms - READY_MIN * MS):
            continue
        for inst in INSTS:
            if (e["cal_id"], t0, inst) not in done:
                out.append((e, inst))
    return out


def result_part(r, t0):
    """记录里的公布结果。receive_delay_ms = 计划时间 → 第一次收到原文（所有修订里最早的）；
    valid_delay_ms = 计划时间 → 第一次得到有效结果（解析规则后来才认可的会更晚）。
    旧版本用的是「最新修订的可用时间」，复查 / 改规则后会被拉长（11-10 CPI 被记成 4.4 小时，实际 6.3 秒）。"""
    first = r.get("first_received_at")
    if first is None:
        first = r.get("available_at")                 # 旧结果对象没有这个字段：退回可用时间
    fv = r.get("first_valid_at")
    return {"valid": r.get("valid"), "fields": r.get("fields") or {},
            "receive_delay_ms": (first - t0) if first is not None else None,
            "valid_delay_ms": (fv - t0) if fv is not None else None}


def fix_delays(store, path, now_ms=None):
    """更正已写入记录的收到延迟（按 result_part 的新口径）。原值保留在 receive_delay_ms_orig，并写明更正时间和原因；
    先备份原文件（path.bak_<时间>），再整文件原子替换。返回 (更正条数, 备份路径)。"""
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    res = store.results()
    with open(path, encoding="utf-8") as f:
        raw = f.read()
    out, n = [], 0
    for line in raw.splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            out.append(line)                          # 写了一半的行原样保留
            continue
        r, old = res.get(rec.get("cal_id")), (rec.get("result") or {})
        if r and rec.get("result") is not None and rec.get("scheduled_at"):
            new = result_part(r, rec["scheduled_at"])
            if new["receive_delay_ms"] is not None and new["receive_delay_ms"] != old.get("receive_delay_ms"):
                old = dict(old, receive_delay_ms_orig=old.get("receive_delay_ms"), receive_delay_ms=new["receive_delay_ms"],
                           valid_delay_ms=new["valid_delay_ms"],
                           corrected={"at": now_ms, "why": "收到延迟改按第一次收到原文的时间计算（原值是最新修订的可用时间）"})
                rec = dict(rec, result=old)
                n += 1
        out.append(json.dumps(rec, ensure_ascii=False))
    bak = None
    if n:
        bak = f"{path}.bak_{time.strftime('%Y%m%d_%H%M%S')}"
        with open(bak, "w", encoding="utf-8") as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        tmp = f"{path}.tmp_{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write("\n".join(out) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        _READ_CACHE.pop(path, None)
    return n, bak


def collect(store, path, now_ms=None, fetch=okx_candles, insts=None):
    """补记所有到期的事件反应；返回新记录条数。单个事件取数失败不影响别的，下次再试。"""
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    cal, res = store.calendar(), store.results()
    try:
        acks = (store.meta("acks", {}) if hasattr(store, "meta") else {}) or {}
    except Exception:
        acks = {}
    todo = [(e, i) for e, i in pending(cal, done_keys(path), now_ms) if insts is None or i in insts]
    lines = []
    for e, inst in todo:
        t0 = e["scheduled_at"]
        try:
            m = measure(fetch(inst, t0), t0)
            err = None if m else "K 线不全"
        except Exception as x:
            m, err = None, str(x)[:200]
        if not m and now_ms - t0 < GIVE_UP_DAYS * 86_400_000:
            continue                                # 下次再试
        r = res.get(e["cal_id"]) or {}
        rec = {"cal_id": e["cal_id"], "type": e.get("type"), "ref_period": e.get("ref_period"), "scheduled_at": t0,
               "inst": inst, "recorded_at": now_ms,
               "result": result_part(r, t0) if r else None}
        if e["cal_id"] in acks:                     # 结果无效但人工核对过（如 2026-10 CPI 官方不公布同比）：记下核对原因
            a = acks[e["cal_id"]] or {}
            rec["ack"] = {"t": a.get("t"), "reason": str(a.get("reason") or "")[:300]}
        rec.update(m or {"missing": err})
        lines.append(json.dumps(rec, ensure_ascii=False))
    if lines:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
            f.flush()
            os.fsync(f.fileno())
    return len(lines)


_READ_CACHE = {}


def recent(path, n=40):
    """最近 n 条记录（按发布时间倒序）。文件没变（修改时间 + 大小）就用上次读到的，不每次请求整读一遍"""
    try:
        st = os.stat(path)
        key = (st.st_mtime_ns, st.st_size)
    except OSError:
        key = None
    c = _READ_CACHE.get(path)
    if key and c and c[0] == key:
        return [dict(r) for r in c[1][:n]]
    rows = _read_all(path)
    if key:
        _READ_CACHE[path] = (key, rows)
    return [dict(r) for r in rows[:n]]


def _read_all(path):
    rows = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    continue
    except FileNotFoundError:
        return []
    rows.sort(key=lambda r: (r.get("scheduled_at") or 0, r.get("inst") or ""), reverse=True)
    return rows


def summary(rows):
    """有完整数据的记录里：前 15 分钟方向在之后 1 / 4 小时延续的比例和平均收益（按币种）"""
    out = {}
    for inst in INSTS:
        rs = [r for r in rows if r.get("inst") == inst and "follow_240" in r and r.get("dir_15")]
        if not rs:
            continue
        o = {"n": len(rs)}
        for h in FOLLOW:
            xs = [r[f"follow_{h}"] for r in rs]
            o[f"cont_rate_{h}"] = sum(1 for x in xs if x > 0) / len(xs)
            o[f"mean_{h}"] = sum(xs) / len(xs)
        out[inst] = o
    return out


if __name__ == "__main__":                      # 运维：python event_reactions.py fix-delays（先备份再更正，见 fix_delays）
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from common import BASE_DIR
    import events_store as ES
    if sys.argv[1:] != ["fix-delays"]:
        sys.exit("用法：python event_reactions.py fix-delays")
    st = ES.Store(os.path.join(BASE_DIR, "data", "events", "events.sqlite"))
    try:
        n, bak = fix_delays(st, os.path.join(BASE_DIR, "data", "research", "event_reactions.jsonl"))
    finally:
        st.close()
    print(f"更正 {n} 条" + (f"，原文件备份在 {bak}" if bak else "（没有需要更正的）"))
