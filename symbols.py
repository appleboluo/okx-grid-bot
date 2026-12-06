"""
多币种：币种列表、每个币种自己的参数、组合风控设置。保存在 data/control/symbols.json。

· 每个币种的「有效配置」= config.yaml（共同设置：每格仓位、杠杆、风控……）+ 该币种的优化参数（格子数、区间宽度……）
· 每个币种各自研究（多因子 / 回测 / 参数优化）、各自交易，互不影响
· 组合设置：所有币种合计最大亏损、最多同时交易几个币种、是否自动选币交易
"""
import copy
import json
import os
import re
import threading
import time

from common import BASE_DIR

FILE = os.path.join(BASE_DIR, "data", "control", "symbols.json")
SYMBOL_RE = re.compile(r"^[A-Z0-9]+-[A-Z0-9]+-SWAP$")
DEFAULT_PORTFOLIO = {"auto_trade": True, "max_trading": 6, "max_total_loss_usdt": 150, "auto_stocks": False}
# 美股永续品种的默认设置（config.yaml 可以用 stock: 段覆盖；只并进股票品种的有效配置，加密币的策略指纹不受影响）
STOCK_DEFAULTS = {"min_volume_usdt": 20_000_000, "session_rules": {"regular": "normal", "extended": "normal", "closed": "no_add"}}
# 参数优化找到、可以按币种单独保存的参数（其余都用 config.yaml 的共同设置）
PER_SYMBOL_KEYS = ("grid.grid_count", "grid.range_atr_mult", "grid.range_pct", "trend.enabled", "trend.adx_threshold",
                   "sentiment.enabled", "sentiment.threshold")
_lock = threading.Lock()


def _set(d, key, v):
    parts = key.split(".")
    for p in parts[:-1]:
        d = d.setdefault(p, {})
    d[parts[-1]] = v


def load(cfg=None):
    try:
        with open(FILE, encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, ValueError):
        sym = str((cfg or {}).get("symbol") or "BTC-USDT-SWAP").upper()
        d = {"symbols": {sym: {"added": time.time(), "params": {}}}}
    d.setdefault("symbols", {})
    d["portfolio"] = {**DEFAULT_PORTFOLIO, **(d.get("portfolio") or {})}
    return d


def save(d):
    os.makedirs(os.path.dirname(FILE), exist_ok=True)
    tmp = FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    os.replace(tmp, FILE)


def update(fn, cfg=None):
    """读 → 改 → 写（加锁，几个线程同时改不会互相覆盖）。fn(d) 修改 d。"""
    with _lock:
        d = load(cfg)
        fn(d)
        save(d)
        return d


def names(cfg=None):
    return list(load(cfg)["symbols"])


def add(sym, cfg=None, kind=None):
    """kind：交易所给的品种类别（crypto / stock / commodity，tradfi.kind_of 从 instCategory 取），不靠名字猜"""
    sym = str(sym).upper().strip()
    if not SYMBOL_RE.match(sym):
        raise ValueError("币种要写成 BTC-USDT-SWAP 这种格式（永续合约）")
    if kind == "commodity":
        raise ValueError("大宗商品合约（原油、黄金等）暂不支持")

    def fn(d):
        s = d["symbols"].setdefault(sym, {"added": time.time(), "params": {}})
        if kind:
            s["kind"] = kind
    return update(fn, cfg)


def kind_of(sym, cfg=None):
    """crypto / stock（没记过类别的旧币种按加密币）"""
    return (load(cfg)["symbols"].get(sym) or {}).get("kind") or "crypto"


def set_kind(sym, kind, cfg=None):
    def fn(d):
        if sym in d["symbols"]:
            d["symbols"][sym]["kind"] = kind
    return update(fn, cfg)


def remove(sym, cfg=None):
    def fn(d):
        if len(d["symbols"]) <= 1 and sym in d["symbols"]:
            raise ValueError("至少要保留一个币种")
        d["symbols"].pop(sym, None)
    return update(fn, cfg)


def set_params(sym, params, cfg=None):
    keep = {k: v for k, v in (params or {}).items() if k in PER_SYMBOL_KEYS}
    return update(lambda d: d["symbols"].setdefault(sym, {"added": time.time()}).update(params=keep), cfg)


def set_suggestion(sym, params, info, cfg=None):
    """参数优化通过、但这个币种正在验证（模拟盘运行中）：只记成建议，不改正在验证的参数。"""
    keep = {k: v for k, v in (params or {}).items() if k in PER_SYMBOL_KEYS}
    return update(lambda d: d["symbols"].setdefault(sym, {"added": time.time()}).update(
        suggestion={"params": keep, "t": time.time(), **(info or {})}), cfg)


def pop_suggestion(sym, cfg=None):
    out = {}

    def fn(d):
        out.update((d["symbols"].get(sym) or {}).pop("suggestion", None) or {})
    update(fn, cfg)
    return out


def params_of(sym, cfg=None, mode="demo"):
    """模拟盘 / 研究用 params（参数优化通过后自动更新）；实盘用 live_params（必须你确认才更新）。"""
    s = load(cfg)["symbols"].get(sym) or {}
    return dict(s.get("live_params" if mode == "live" else "params") or {})


def adopt_live(sym, cfg=None):
    """你确认后，把这个币种模拟盘正在用的参数也用到实盘。"""
    return update(lambda d: d["symbols"][sym].update(live_params=dict(d["symbols"][sym].get("params") or {})), cfg)


SCALP_KEYS = ("target_step_pct", "levels", "usdt_per_level", "max_inventory_usdt", "max_hold_s", "exit_grace_s",
              "allow_widen", "slippage_pct", "cost_margin_pct", "min_quote_life_s", "reprice_ticks", "record_ticks")


def strategy_of(sym, cfg=None):
    s = load(cfg)["symbols"].get(sym) or {}
    return s.get("strategy") or "grid"


def set_strategy(sym, strategy, scalp_params=None, cfg=None):
    """切换这个币种的交易方式：grid = 网格（默认）；scalp = 超短周期（实验）。超短参数只保存白名单字段。"""
    if strategy not in ("grid", "scalp"):
        raise ValueError("交易方式只能是 grid（网格）或 scalp（超短周期）")
    keep = {k: v for k, v in (scalp_params or {}).items() if k in SCALP_KEYS}

    def fn(d):
        if sym not in d["symbols"]:
            raise ValueError(f"{sym} 不在币种列表里")
        d["symbols"][sym]["strategy"] = strategy
        if scalp_params is not None:
            d["symbols"][sym]["scalp"] = keep
    return update(fn, cfg)


def symbol_config(cfg, sym, mode="demo"):
    """某个币种的有效配置：config.yaml + 该币种的参数（实盘用你确认过的那组）。
    超短周期币种额外带上 scalp 段（只有这种币种才有，网格币种的策略指纹不受影响）。"""
    c = copy.deepcopy(cfg)
    c["symbol"] = sym
    for k, v in params_of(sym, cfg, mode).items():
        _set(c, k, v)
    s = load(cfg)["symbols"].get(sym) or {}
    if s.get("strategy") == "scalp":
        c["scalp"] = dict(s.get("scalp") or {}, enabled=True)
    stock = c.pop("stock", None)                       # 美股设置只给股票品种（加密币配置和指纹保持原样）
    if s.get("kind") == "stock":
        st = copy.deepcopy(STOCK_DEFAULTS)
        for k, v in (stock or {}).items():
            st[k] = dict(st.get(k) or {}, **v) if isinstance(v, dict) and isinstance(st.get(k), dict) else v
        c["stock"], c["asset"] = st, "stock"
        # 多因子的恐贪指数、爆仓、期权比、现货基差对股票不适用：股票品种强制关闭（采集也跳过这些序列）
        c.setdefault("sentiment", {})["enabled"] = False
    # 控制台统一给每个币种做参数优化并更新参数，交易程序里不再各自自动优化
    c.setdefault("learning", {})["auto_optimize"] = False
    return c


def portfolio(cfg=None):
    return load(cfg)["portfolio"]


def set_portfolio(values, cfg=None):
    def fn(d):
        p = d["portfolio"]
        if "auto_trade" in values:
            p["auto_trade"] = bool(values["auto_trade"])
        if "max_trading" in values:
            n = int(values["max_trading"])
            if not 1 <= n <= 15:
                raise ValueError("最多同时交易的币种数要在 1 ~ 15 之间")
            p["max_trading"] = n
        if "auto_stocks" in values:
            p["auto_stocks"] = bool(values["auto_stocks"])
        if "max_total_loss_usdt" in values:
            x = float(values["max_total_loss_usdt"])
            if not 0 < x <= 10_000_000:
                raise ValueError("合计最大亏损要大于 0")
            p["max_total_loss_usdt"] = x
    return update(fn, cfg)


def safe(sym):
    """用在文件名里的币种写法。"""
    return re.sub(r"[^A-Za-z0-9-]", "", str(sym))
