"""爆仓数据断档 + 网络重试测试（离线）。
场景：第 1 天采集一次，程序关掉 3 天，第 5 天再采集。中间 3 天必须是「缺数据」，不能当成 0。
"""
import os, sys, shutil, tempfile, urllib.error
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import sentiment as sm

H = sm.H
sm.time.sleep = lambda x: None
TMP = sm.STORE = tempfile.mkdtemp()
T0 = 1_790_000_000_000 // H * H

# ---------- 1. 断档
class Fake:
    markets = {"x": {"id": "BTC-USDT-SWAP", "symbol": "BTC/USDT:USDT", "base": "BTC", "quote": "USDT", "contractSize": 0.01}}
    def __getattr__(self, name):
        return lambda *a, **k: {"data": []}
    def fetch_funding_rate_history(self, *a, **k):
        return []

def liq_api(now):
    """欧易只保留最近 24 小时：每小时 2 笔（多爆 + 空爆）。"""
    rows = []
    for h in range(now - 24 * H, now, H):
        rows += [{"ts": str(h + 600_000), "sz": "100", "bkPx": "80000", "posSide": "long", "side": "sell"},
                 {"ts": str(h + 1_200_000), "sz": "50", "bkPx": "80000", "posSide": "short", "side": "buy"}]
    def http(url, timeout=20):
        import urllib.parse as up
        q = dict(up.parse_qsl(url.split("?")[1]))
        after = int(q.get("after", now * 2))
        d = sorted([x for x in rows if int(x["ts"]) < after], key=lambda x: -int(x["ts"]))[:100]
        return {"code": "0", "data": [{"details": d}] if d else []}
    return http

cfg = {"symbol": "BTC-USDT-SWAP"}
quiet = lambda *a: None
for day in (1, 5):
    now = T0 + day * 24 * H + 1_800_000           # 每次在整点后半小时采集
    sm.time.time = lambda now=now: now / 1000
    sm._http_json = liq_api(now)
    sm.fetch_fear_greed = lambda timeout=20, limit=0: {}
    st = sm.update_store(cfg, ex=Fake(), log=quiet)

liq, cov = st["liq"], st["liq_cov"]
gap = [h for h in range(T0 + 2 * 24 * H, T0 + 4 * 24 * H, H)]
assert all(h not in cov for h in gap), "断档期间不应标记为已覆盖"
day1 = T0 + 24 * H - 5 * H
day5 = T0 + 5 * 24 * H - 5 * H
assert day1 in cov and day5 in cov, "两次采集期间应标记为已覆盖"
assert abs(liq[day1][0] - 100 * 0.01 * 80000) < 1e-6 and abs(liq[day1][1] - 50 * 0.01 * 80000) < 1e-6

# compute 里：断档 = None，覆盖期内没记录 = 0
grid = list(range(T0, T0 + 6 * 24 * H, H))
vals = [(liq.get(h, [0.0, 0.0]) if h in cov else None) for h in grid]
n_none = sum(v is None for v in vals)
print(f"覆盖 {len(cov)} 小时，缺数据 {n_none} 小时（断档期 {len(gap)} 小时全部为缺数据）")
print("断档测试 通过")
shutil.rmtree(TMP, ignore_errors=True)

# ---------- 2. 网络重试（重新加载模块，恢复被替换的函数）
import importlib
importlib.reload(sm)
sm.time.sleep = lambda x: None
calls = {"n": 0}
class Resp:
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def read(self): return b'{"ok": 1}'
def flaky(req, timeout=20):
    calls["n"] += 1
    if calls["n"] < 3:
        raise urllib.error.URLError("timed out")
    return Resp()
sm.urllib.request.urlopen = flaky
assert sm._http_json("https://x") == {"ok": 1} and calls["n"] == 3

calls["n"] = 0
def bad_request(req, timeout=20):
    calls["n"] += 1
    raise urllib.error.HTTPError("https://x", 400, "bad", {}, None)
sm.urllib.request.urlopen = bad_request
try:
    sm._http_json("https://x"); raise SystemExit("应该报错")
except urllib.error.HTTPError:
    assert calls["n"] == 1, "400 错误不应重试"

calls["n"] = 0
def always_down(req, timeout=20):
    calls["n"] += 1
    raise urllib.error.URLError("down")
sm.urllib.request.urlopen = always_down
try:
    sm._http_json("https://x"); raise SystemExit("应该报错")
except urllib.error.URLError:
    assert calls["n"] == 4, "应尝试 1 次 + 重试 3 次"
print("重试测试 通过")
