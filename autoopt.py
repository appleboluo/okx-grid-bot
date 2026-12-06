"""
定期自动重新优化 + 参数覆盖文件

· 程序运行时，每隔 learning → optimize_every_days 天，在后台自动跑一次「三关参数优化」
· 通过三关 → 生成「建议参数」
    模拟盘：自动写入 config_override_demo.yaml 并立即生效
    实盘  ：只保存建议，下次启动实盘（或菜单 6）时问你是否采用，确认后写入 config_override_live.yaml
· config.yaml 本身不会被改动。删掉 config_override_*.yaml 就恢复成你自己的设置
"""
import json
import os
import time
from datetime import datetime

import yaml

from common import BASE_DIR

LEARN_DIR = os.path.join(BASE_DIR, "data", "learning")
STATE = os.path.join(LEARN_DIR, "state.json")
SUGGESTION = os.path.join(LEARN_DIR, "suggestion.json")


def override_path(mode):
    return os.path.join(BASE_DIR, f"config_override_{mode}.yaml")


def load_override(mode):
    p = override_path(mode)
    if not os.path.exists(p):
        return {}
    with open(p, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def write_override(mode, params, note=""):
    cur = load_override(mode)
    cur.update(params)
    with open(override_path(mode), "w", encoding="utf-8") as f:
        f.write(f"# 自动优化写入的参数（{datetime.now():%Y-%m-%d %H:%M}）{note}\n")
        f.write("# 这里的设置会覆盖 config.yaml 里的同名设置。删除这个文件即可恢复你自己的设置。\n")
        yaml.safe_dump(cur, f, allow_unicode=True, sort_keys=True)


def apply_override(cfg, mode):
    """把覆盖文件合并进配置（键是 'grid.grid_count' 这种写法）。返回 (新配置, 覆盖了哪些)。"""
    import copy
    ov = load_override(mode)
    if not ov:
        return cfg, {}
    c = copy.deepcopy(cfg)
    for k, v in ov.items():
        d = c
        parts = str(k).split(".")
        for p in parts[:-1]:
            d = d.setdefault(p, {})
        d[parts[-1]] = v
    return c, ov


def _state():
    try:
        with open(STATE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def _save_state(st):
    os.makedirs(LEARN_DIR, exist_ok=True)
    with open(STATE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


def due(cfg):
    lc = cfg.get("learning", {}) or {}
    if not lc.get("auto_optimize", True):
        return False
    st = _state()
    if "last_run" not in st:          # 第一次：从现在开始计时
        st["last_run"] = time.time()
        _save_state(st)
        return False
    return time.time() - st["last_run"] >= float(lc.get("optimize_every_days", 7)) * 86400


def run_auto(cfg, log=lambda *a, **k: None):
    """下载最新数据，跑三关优化。通过时保存建议。返回 (是否通过, 建议参数, 说明)。"""
    from optimize import run_optimize
    st = _state()
    st["last_run"] = time.time()
    _save_state(st)
    res = run_optimize(cfg, say=log)
    if not res["passed"]:
        return False, None, "本次自动优化没有通过三关检验，继续使用当前参数"
    params = {k: v for k, v in res["params"].items()}
    summary = (f"滚动验证合计 {res['wf_total']:+.2f}%（{res['wf_win']}/{res['folds']} 轮赚钱）"
               if res["wf_total"] is not None else "")
    sug = {"created": time.time(), "params": params, "summary": summary, "report": res["report"]}
    os.makedirs(LEARN_DIR, exist_ok=True)
    with open(SUGGESTION, "w", encoding="utf-8") as f:
        json.dump(sug, f, ensure_ascii=False, indent=1)
    return True, params, summary


def pending_for(mode):
    """有没有还没被这个模式采用 / 拒绝过的建议。"""
    try:
        with open(SUGGESTION, encoding="utf-8") as f:
            sug = json.load(f)
    except Exception:
        return None
    st = _state()
    if sug["created"] <= st.get(f"handled_{mode}", 0):
        return None
    return sug


def mark_handled(mode):
    st = _state()
    st[f"handled_{mode}"] = time.time()
    _save_state(st)


def describe_params(params):
    from optimize import short_params
    return short_params(params)


def ask_live_suggestion(input_fn=input):
    """实盘启动前：如果有新建议，询问是否采用。"""
    sug = pending_for("live")
    if not sug:
        return False
    print("\n" + "=" * 60)
    print(f"  🧠 自动优化在 {datetime.fromtimestamp(sug['created']):%Y-%m-%d %H:%M} 找到了一组通过三关检验的新参数：")
    print(f"     {describe_params(sug['params'])}")
    if sug.get("summary"):
        print(f"     {sug['summary']}")
    print(f"     详细报告：{sug.get('report', '')}")
    print("=" * 60)
    ans = input_fn("实盘是否采用这组参数？y = 采用 / n = 不采用（以后不再询问这组）/ 直接回车 = 下次再说：").strip().lower()
    if ans == "y":
        write_override("live", sug["params"], "（实盘，经你确认）")
        mark_handled("live")
        print(f"  已写入 {override_path('live')}")
        return True
    if ans == "n":
        mark_handled("live")
    return False
