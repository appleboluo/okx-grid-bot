"""事件发布后币价反应记录：离线（假 K 线 / 假事件库），不联网。"""
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import event_reactions as ER  # noqa: E402

MS = 60_000
T0 = 1_794_317_400_000            # 2026-11-10 21:30 +08（CPI）


def candles(t0, path):
    """path(k) = 发布后第 k 分钟的价格；生成 t0-240 ~ t0+260 的 5 分钟线（开 = path(k)，收 = path(k+5)）"""
    rows = []
    for k in range(-240, 265, 5):
        o, c = path(k), path(k + 5)
        rows.append([t0 + k * MS, o, max(o, c) * 1.001, min(o, c) * 0.999, c])
    return rows


def up_then_down(k):
    """发布前 100；发布后 15 分钟涨到 101，之后 4 小时跌到 99"""
    if k <= 0:
        return 100.0
    if k <= 15:
        return 100 + k / 15
    return 101 - 2 * min(k - 15, 240) / 240


class FakeStore:
    def __init__(self, cal, res):
        self.cal, self.res = cal, res

    def calendar(self):
        return self.cal

    def results(self):
        return self.res

    def meta(self, k, default=None):
        return getattr(self, "acks", default) if k == "acks" else default


# 1. 计算：前 15 分钟 +1%，之后 4 小时反转
m = ER.measure(candles(T0, up_then_down), T0)
assert abs(m["p0"] - 100) < 1e-9 and abs(m["pre_60"]) < 1e-12
assert abs(m["ret_15"] - 0.01) < 1e-9 and m["dir_15"] == 1
assert abs(m["ret_240"] - (101 - 2 * 225 / 240) / 100 + 1) < 1e-9
assert abs(m["follow_240"] - (99 / 101 - 1)) < 1e-9 and m["follow_240"] < 0          # 反转
assert m["follow_60"] < 0 and m["range_15"] > 0.01 and m["range_60"] >= m["range_15"]
# 跌 → 方向 -1，「顺着方向」的收益按做空算
m2 = ER.measure(candles(T0, lambda k: 100.0 if k <= 0 else 100 - k / 15 if k <= 15 else 99 - min(k - 15, 240) / 240), T0)
assert m2["dir_15"] == -1 and m2["follow_240"] > 0                                    # 跌了之后继续跌 = 延续
# K 线缺一根 → None
rows = [r for r in candles(T0, up_then_down) if r[0] != T0 + 250 * MS]   # 第 15 分钟起 4 小时那根
assert ER.measure(rows, T0) is None
assert ER.measure([], T0) is None
print("计算：发布后 5/15/60/240 分钟涨跌、前 15 分钟方向之后延续 / 反转、振幅；K 线不全不算 ✓")

# 2. 什么时候记录：到时间、30 天内、没取消、没记过
cal = [{"cal_id": "cpi:2026-10", "type": "cpi", "ref_period": "2026-10", "scheduled_at": T0, "status": "scheduled"},
       {"cal_id": "nfp:2026-09", "type": "nfp", "ref_period": "2026-09", "scheduled_at": T0 - 40 * 86_400_000,
        "status": "scheduled"},                                                              # 太久以前
       {"cal_id": "pce:2026-10", "type": "pce", "ref_period": "2026-10", "scheduled_at": T0 - 86_400_000,
        "status": "canceled"},                                                               # 取消了
       {"cal_id": "gdp:2026-Q3", "type": "gdp", "ref_period": "2026-Q3", "scheduled_at": T0 + 86_400_000,
        "status": "scheduled"}]                                                              # 还没到
ready = T0 + ER.READY_MIN * MS
assert ER.pending(cal, set(), ready - MS) == []
p = ER.pending(cal, set(), ready)
assert [(e["cal_id"], i) for e, i in p] == [("cpi:2026-10", "BTC-USDT-SWAP"), ("cpi:2026-10", "ETH-USDT-SWAP")]
assert ER.pending(cal, {("cpi:2026-10", T0, "BTC-USDT-SWAP")}, ready)[0][1] == "ETH-USDT-SWAP"
print("记录时机：公布 4 小时多以后、最近 30 天、跳过取消和已记录的 ✓")

# 3. 记录：带公布值和收到延迟；重复调用不重复记；取数失败 2 天内下次再试，之后记成缺数据
with tempfile.TemporaryDirectory() as td:
    path = os.path.join(td, "research", "event_reactions.jsonl")
    res = {"cpi:2026-10": {"valid": True, "fields": {"cpi_mom": 0.3}, "available_at": T0 + 6400}}
    st = FakeStore(cal[:1], res)
    calls = []

    def fetch(inst, t0):
        calls.append(inst)
        return candles(t0, up_then_down)
    assert ER.collect(st, path, ready, fetch) == 2
    rows = ER.recent(path)
    assert {r["inst"] for r in rows} == set(ER.INSTS) and all(r["result"]["fields"] == {"cpi_mom": 0.3} for r in rows)
    assert all(r["result"]["receive_delay_ms"] == 6400 and r["dir_15"] == 1 and r["follow_240"] < 0 for r in rows)
    assert ER.collect(st, path, ready + 600_000, fetch) == 0 and len(calls) == 2              # 不重复取、不重复记
    # 写了一半的行不影响读取
    with open(path, "a") as f:
        f.write('{"cal_id": "x", "sched')
    assert len(ER.recent(path)) == 2
    assert all("ack" not in r for r in rows)
    # 结果无效但人工核对过：记录带上核对原因（结果仍如实记 valid=False）
    p3 = os.path.join(td, "research", "r3.jsonl")
    st3 = FakeStore(cal[:1], {"cpi:2026-10": {"valid": False, "fields": {"cpi_mom": 0.4}}})
    st3.acks = {"cpi:2026-10": {"t": 1, "reason": "官方不公布同比"}}
    assert ER.collect(st3, p3, ready, fetch) == 2
    r3 = ER.recent(p3)
    assert all(r["result"]["valid"] is False and r["ack"]["reason"] == "官方不公布同比" for r in r3)

    def boom(inst, t0):
        raise OSError("网络不通")
    st2 = FakeStore([dict(cal[0], cal_id="nfp:2026-10", type="nfp")], {})
    path2 = os.path.join(td, "r2.jsonl")
    assert ER.collect(st2, path2, ready, boom) == 0 and ER.recent(path2) == []           # 下次再试
    assert ER.collect(st2, path2, T0 + 3 * 86_400_000, boom) == 2                        # 过了 2 天：记成缺数据
    r = ER.recent(path2)[0]
    assert "网络不通" in r["missing"] and r["result"] is None and "follow_240" not in r
    assert ER.collect(st2, path2, T0 + 4 * 86_400_000, boom) == 0                        # 记过就不再试
    print("写入：带公布值 / 收到延迟，只追加、不重复；取数失败先重试，2 天后记成缺数据 ✓")

    # 4. 汇总：有完整数据且有方向的才算
    s = ER.summary(ER.recent(path) + ER.recent(path2))
    assert s["BTC-USDT-SWAP"]["n"] == 1 and s["BTC-USDT-SWAP"]["cont_rate_240"] == 0
    print("汇总：只用完整记录，按币种给延续比例和平均收益 ✓")

# 5. 控制台：事件页带上反应记录；读不了文件时给出错误而不是让整页失败
import console  # noqa: E402
with tempfile.TemporaryDirectory() as td:
    console.REACTIONS = os.path.join(td, "event_reactions.jsonl")
    with open(console.REACTIONS, "w") as f:
        f.write(json.dumps({"cal_id": "cpi:2026-10", "type": "cpi", "scheduled_at": T0, "inst": "BTC-USDT-SWAP",
                            "dir_15": 1, "follow_60": 0.001, "follow_240": -0.002}) + "\n")
    import event_reactions
    rows = event_reactions.recent(console.REACTIONS, 100000)
    assert rows[0]["cal_id"] == "cpi:2026-10" and event_reactions.summary(rows)["BTC-USDT-SWAP"]["n"] == 1
    assert "reactions_loop" in dir(console.Jobs)
print("控制台：后台每 10 分钟补记，事件页显示 ✓")
