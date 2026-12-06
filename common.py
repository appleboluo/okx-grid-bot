"""公共工具：读取配置、日志、错误类型。"""
import logging
import unicodedata
import os
import sys
from datetime import datetime

import yaml

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.yaml")

# 不复制进测试副本的东西（和 tests/run_all.sh 一致）：用户数据、凭据、连接配置
TEST_COPY_EXCLUDE = (".venv", "data", "logs", "backtest_results", "config_override_*", "__pycache__", "config.yaml",
                     "client.json", "research.yaml", ".env*", "docs", ".git")


def _test_sandbox():
    """直接在项目里运行 tests/ 下的某个测试（没走 run_all.sh）时：先把代码复制到临时文件夹，再在副本里重新运行它。
    测试会写 data/ logs/ 等文件，不能混进你真实积累的数据（2026-11-12：曾把 57 条测试记录写进了 logs/event_guard_*）。
    run_all.sh 已经在临时副本里跑，会设置 OKX_TEST_SANDBOX，这里就不再复制。"""
    if os.environ.get("OKX_TEST_SANDBOX") or not sys.argv or not sys.argv[0]:
        return
    main = os.path.abspath(sys.argv[0])
    if os.path.dirname(main) != os.path.join(BASE_DIR, "tests") or not main.endswith(".py"):
        return
    import shutil
    import tempfile
    tmp = tempfile.mkdtemp(prefix="okx_test_")
    shutil.copytree(BASE_DIR, tmp, dirs_exist_ok=True, ignore=shutil.ignore_patterns(*TEST_COPY_EXCLUDE))
    sys.stderr.write(f"（测试改在临时副本里运行：{tmp}，不会写项目里的 data/ logs/）\n")
    sys.stderr.flush()
    os.execve(sys.executable, [sys.executable, os.path.join(tmp, "tests", os.path.basename(main))] + sys.argv[1:],
              dict(os.environ, OKX_TEST_SANDBOX=tmp))


_test_sandbox()


def _release_id():
    """部署时写入的发布标识（代码树哈希）。交易进程启动时读一次并写进状态，升级后据此核对每个进程跑的是哪个版本。"""
    try:
        with open(os.path.join(BASE_DIR, "RELEASE"), encoding="utf-8") as f:
            return f.read().strip()[:80] or None
    except OSError:
        return None


RELEASE_ID = _release_id()


class ConfigError(Exception):
    """配置或使用上的问题，main.py 会把中文提示打印给用户。"""


def load_config(path=CONFIG_PATH):
    if not os.path.exists(path):
        raise ConfigError(f"找不到配置文件：{path}")
    try:
        with open(path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)
    except yaml.YAMLError as e:
        raise ConfigError(f"config.yaml 格式写错了（常见原因：冒号后没加空格、缩进不对）：\n{e}")


def setup_logging(name):
    os.makedirs(os.path.join(BASE_DIR, "logs"), exist_ok=True)
    log_file = os.path.join(BASE_DIR, "logs", f"{name}_{datetime.now():%Y%m%d_%H%M%S}.log")
    logger = logging.getLogger("grid")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s  %(message)s", "%m-%d %H:%M:%S")
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    logger.info(f"日志文件：{log_file}")
    return logger


def check_position_limit(engine, price, cfg):
    max_notional = engine.max_notional(price)
    limit = float(cfg.get("risk", {}).get("max_position_usdt", 0) or 0)
    if limit and max_notional > limit:
        raise ConfigError(f"最坏情况最大持仓价值约 {max_notional:.0f} USDT，超过上限 max_position_usdt={limit:.0f}。\n"
                          f"请减小 usdt_per_grid 或 grid_count，或调高上限。")
    return max_notional


def coin_of(cfg):
    return str(cfg.get("symbol", "")).split("-")[0] or "币"


def dwidth(s):
    """字符串在终端里的显示宽度（中文算 2 格）。"""
    return sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in str(s))


def pad(s, w, right=False):
    s = str(s)
    fill = " " * max(0, w - dwidth(s))
    return fill + s if right else s + fill


def write_latest(name, obj):
    """把最近一次结果存成 backtest_results/latest_{name}.json，给网页控制台读取。"""
    import json
    out_dir = os.path.join(BASE_DIR, "backtest_results")
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"latest_{name}.json")
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, default=str)
    os.replace(tmp, path)
    return path


def strategy_fingerprint(cfg):
    """策略参数与执行版本的指纹；旧成交模型的研究及影子记录不能当作当前证据。"""
    import hashlib
    import json
    c = {k: v for k, v in (cfg or {}).items() if k not in ("api", "run", "optimize")}
    bt = dict(c.get("backtest") or {})
    bt.pop("data_file", None)
    c["backtest"] = bt
    c["execution_version"] = EXEC_VERSION
    return hashlib.sha256(json.dumps(c, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()[:16]


# 研究 / 执行方法的版本：评估算法、搜索空间含义、成交 / 费用模型等改了就加 1，旧结果自动不再当证据
METHOD_VERSION = {"backtest": 3, "optimize": 3, "factors": 2, "events": 2, "scalp_replay": 2}
# scalp_replay 2：撤单追补生效同样做 post-only 拒绝（RR3-01）；超短回放结果带这个方法版本，之前的回放估计不再当作同一方法的证据
# events 2：回放按开盘时刻已知的日历（known_at）、保护挡住的调仓解除后补做、迟到成交、独立保护计时器（只在录制区间内、
#           不刷新盘口新鲜度）、重叠事件计数 —— 之前各候选版本（同为 1）生成的事件回放结果一律失效
EXEC_VERSION = 6          # 6 = 5 + 事件保护审计修复（启动 / 提交边界复核、在途撤单占额度、恢复前核对）；风险周期保留


def method_fingerprint(kind, cfg):
    """某类研究结果的「方法指纹」：
    回测 = 策略参数 + 回测方法版本；优化 = 策略参数 + 搜索范围（optimize 段）+ 优化方法版本；
    多因子 = 品种 + 多因子 / 学习设置 + 分析方法版本（和网格参数无关）。"""
    import hashlib
    import json
    cfg = cfg or {}
    if kind == "factors":
        c = {"symbol": cfg.get("symbol"), "sentiment": cfg.get("sentiment"), "learning": cfg.get("learning")}
    elif kind == "events":                       # 事件规则 / 解析器 / 保护窗口改了：事件回放证据失效；网格回测证据不受影响
        import events_rules as ER
        c = {"strategy": strategy_fingerprint(cfg), "rules": ER.RULE_VERSION, "parser": ER.PARSER_VERSION,
             "policy": ER.POLICY_VERSION, "window": list(ER.DEFAULT_WINDOW), "events_cfg": cfg.get("events")}
    else:
        c = {"strategy": strategy_fingerprint(cfg)}
        if kind == "optimize":
            c["optimize"] = cfg.get("optimize")
    c["method"] = METHOD_VERSION.get(kind, 0)
    return hashlib.sha256(json.dumps(c, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()[:16]


def safe_sym(cfg_or_sym):
    """文件名里用的币种写法（BTC-USDT-SWAP）。"""
    import re
    sym = cfg_or_sym.get("symbol", "") if isinstance(cfg_or_sym, dict) else cfg_or_sym
    return re.sub(r"[^A-Za-z0-9-]", "", str(sym).upper())
