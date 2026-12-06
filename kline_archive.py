"""K 线归档：只追加、不截断（2026-11-12 量化专家复核后加）。

回测缓存 data/cache_<SYM>_<tf>.csv 只保留最近约 60 天、按时间滚动（旧数据会被删掉），同一个研究 / 看板隔几天重算
用的不是同一段数据，历史也攒不起来。归档 data/archive/kline_<SYM>_<tf>.csv 只追加：
  · 只写已经收盘的 K 线（调用方传进来的就只有已收盘的；这里再按「开盘时间 + 周期 ≤ 现在」过滤一次）
  · 只追加时间戳比归档里最后一根更新的（防重复、不改写已归档的值）
  · 中间缺的不补（缓存本身是连续的；缺口如实保留，读取方自己判断）
研究快照和方向看板的命中率统计读归档（没有归档时退回读缓存）。
"""
import csv
import os
import time

from common import BASE_DIR, safe_sym

DIR = os.path.join(BASE_DIR, "data", "archive")
HEADER = ["timestamp", "open", "high", "low", "close", "volume"]


def path(sym, tf="5m", base=None):
    return os.path.join(base or DIR, f"kline_{safe_sym(sym)}_{tf}.csv")


def last_ts(p):
    """归档里最后一根的开盘时间（只读文件末尾，不整读）；没有归档 / 读不出返回 None"""
    try:
        with open(p, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - 4096))
            tail = f.read().decode("utf-8", "ignore").splitlines()
    except OSError:
        return None
    for line in reversed(tail):
        parts = line.strip().split(",")
        try:
            if len(parts) >= 6:
                [float(x) for x in parts[1:6]]
                return int(float(parts[0]))
        except ValueError:
            pass                                       # 表头 / 写了一半的行
    return None


def append(sym, tf_ms, candles, tf="5m", base=None, now_ms=None):
    """candles: [[开盘毫秒, o, h, l, c, v], ...]（任意顺序）。返回新追加的根数"""
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    p = path(sym, tf, base)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    last = last_ts(p)
    new = sorted((r for r in candles if int(r[0]) + tf_ms <= now_ms and (last is None or int(r[0]) > last)),
                 key=lambda r: r[0])
    if not new:
        return 0
    fresh = not os.path.exists(p) or os.path.getsize(p) == 0
    broken = False
    if not fresh:
        with open(p, "rb") as f:
            f.seek(-1, 2)
            broken = f.read(1) != b"\n"                # 上次写到一半断了：先换行，半行留着（读取时跳过）
    with open(p, "a", newline="", encoding="utf-8") as f:
        if fresh:
            f.write(",".join(HEADER) + "\n")
        elif broken:
            f.write("\n")
        w = csv.writer(f, lineterminator="\n")
        for r in new:
            w.writerow([int(r[0])] + list(r[1:6]))
        f.flush()
        os.fsync(f.fileno())
    return len(new)


def load(sym, tf="5m", base=None):
    """归档全部 K 线（按时间排序、同一时间戳只留第一条）；没有归档返回 []"""
    p = path(sym, tf, base)
    out = {}
    try:
        with open(p, encoding="utf-8") as f:
            for r in csv.reader(f):
                try:
                    if len(r) < 6:
                        continue                       # 写了一半的行
                    t = int(float(r[0]))
                    if t not in out:
                        out[t] = [t] + [float(x) for x in r[1:6]]
                except (ValueError, IndexError):
                    continue
    except FileNotFoundError:
        return []
    return [out[t] for t in sorted(out)]
