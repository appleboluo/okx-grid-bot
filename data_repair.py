"""因子数据回补（运维工具，手动运行；2026-11-12 数据质量检查后加）。

修什么：主动买卖量 / 持仓量里存成 0 的小时（这两项不可能是 0，0 = 当时接口没给数据）。
怎么修：向欧易重新查这些小时 —— 查得到正常值就换成正常值；已经超出欧易保留期、查不到的，删掉这一行
（读取时没有这一行 = 缺数据，和打分时把 0 当缺数据的处理一致；不留 0 是为了不让以后的读取方误用）。
可追溯：改之前先把原文件复制成 <文件>.bak_<时间>；每一处改动（原值、新值、原因）追加到 data/sentiment/_repairs.jsonl。

用法（在项目目录）：python data_repair.py zeros [--symbol BTC-USDT-SWAP ...]   不带 --symbol = 币种列表里全部
加 --dry-run 只显示会改什么，不写文件。
"""
import json
import os
import shutil
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sentiment as S  # noqa: E402

JOBS = {   # 序列: (接口名, 解析)
    "taker": ("publicGetRubikStatTakerVolumeContract", lambda r: [float(r[0]), float(r[1])]),
    "oi": ("publicGetRubikStatContractsOpenInterestHistory", lambda r: [float(r[-1])]),
}


def plan(series, key, fetched, parse, exhausted=True):
    """series: {ts: 值}；fetched: 欧易重新给的 {ts: 原始行}；exhausted: 是否翻到了接口最早的数据（没到 = 页数上限）。
    返回改动列表 [(ts, 原值, 新值或 None, 原因)]。翻页上限内没查到的不删（说不清是不是超出保留期），留给下次"""
    out = []
    for ts in sorted(series):
        old = series[ts]
        if S.valid_value(key, old):
            continue
        new = None
        if ts in fetched:
            try:
                v = parse(fetched[ts])
                new = v if S.valid_value(key, v) else None
            except (ValueError, IndexError):
                new = None
        if new:
            why = "欧易现在给出正常值"
        elif ts in fetched:
            why = "欧易现在也是 0 / 没有数据"
        elif exhausted and (not fetched or ts < min(fetched)):
            why = "超出欧易保留期（接口已经没有更早的数据）"
        elif not fetched or ts < min(fetched):
            continue                                   # 页数上限内没翻到：不确定是否超出保留期，这次不动
        else:
            why = "欧易对这一小时没有返回数据"
        out.append((ts, old, new, why))
    return out


def apply(inst, key, changes, store_dir=None, now_ms=None):
    """按 plan 的结果改文件：先备份，再改，再记日志。返回备份路径（没改动返回 None）"""
    if not changes:
        return None
    store_dir = store_dir or S.STORE
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    name = f"{inst}_{key}.csv"
    path = os.path.join(store_dir, name)
    bak = f"{path}.bak_{time.strftime('%Y%m%d_%H%M%S', time.localtime(now_ms / 1000))}"
    shutil.copy2(path, bak)
    data = _load(path)
    for ts, _old, new, _why in changes:
        if new:
            data[ts] = new
        else:
            data.pop(ts, None)
    _save(path, S.SERIES[key], data)
    with open(os.path.join(store_dir, "_repairs.jsonl"), "a", encoding="utf-8") as f:
        for ts, old, new, why in changes:
            f.write(json.dumps({"t": now_ms, "file": name, "ts": ts, "old": old, "new": new, "why": why,
                                "backup": os.path.basename(bak)}, ensure_ascii=False) + "\n")
    return bak


def _load(path):
    import csv
    out = {}
    with open(path, encoding="utf-8") as f:
        for r in csv.reader(f):
            if r and r[0][:1].isdigit():
                out[int(float(r[0]))] = [float(x) for x in r[1:]]
    return out


def _save(path, header, data):
    import csv
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        for ts in sorted(data):
            w.writerow([ts] + data[ts])
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def fetch_back(ex, method, inst, oldest_ms, max_pages=40):
    """从最新往前翻，直到覆盖 oldest_ms 或欧易没有更早的数据。返回 (行, 是否翻到了接口最早的数据)"""
    rows, end, exhausted = {}, None, False
    for _ in range(max_pages):
        q = {"instId": inst, "period": "1H", "limit": "100"}
        if end:
            q["end"] = str(end)
        d = (getattr(ex, method)(q) or {}).get("data") or []
        if not d:
            exhausted = True
            break
        for r in d:
            rows[int(r[0])] = r[1:]
        o = min(int(r[0]) for r in d)
        if end is not None and o >= end:
            exhausted = True
            break
        if o <= oldest_ms:
            break
        end = o
        time.sleep(0.45)
    return rows, exhausted


def main(argv):
    import ccxt
    import symbols
    dry = "--dry-run" in argv
    syms = [argv[i + 1] for i, a in enumerate(argv) if a == "--symbol"] or symbols.names()
    ex = ccxt.okx({"enableRateLimit": True})
    for inst in syms:
        for key, (method, parse) in JOBS.items():
            series = S.load_series(f"{inst}_{key}.csv")
            bad = [ts for ts, v in series.items() if not S.valid_value(key, v)]
            if not bad:
                print(f"{inst} {key}：没有 0 值")
                continue
            rows, exhausted = fetch_back(ex, method, inst, min(bad))
            ch = plan(series, key, rows, parse, exhausted)
            fixed = sum(1 for c in ch if c[2])
            print(f"{inst} {key}：{len(ch)} 小时是 0 → 换成正常值 {fixed}，删除 {len(ch) - fixed}"
                  + ("（只显示，没写文件）" if dry else ""))
            for ts, old, new, why in ch[:5]:
                print(f"   {time.strftime('%m-%d %H:%M', time.localtime(ts / 1000))} {old} → {new}（{why}）")
            if not dry:
                print("   原文件备份：", apply(inst, key, ch))


if __name__ == "__main__":
    if sys.argv[1:2] != ["zeros"]:
        sys.exit(__doc__)
    main(sys.argv[2:])
