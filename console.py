"""
控制台服务端 —— Mac 客户端（app.py）和浏览器控制台共用

    双击「OKX网格量化.app」     Mac 客户端（推荐）
    ./start.sh console          在浏览器里打开
    双击 console.bat            Windows，浏览器里打开

只在本机 127.0.0.1 上监听，局域网和外网都连不上。
· 回测 / 参数优化 / 多因子分析：独立进程运行，后台按设定间隔自动更新，跑完自动给出综合判断
· 模拟盘 / 实盘：独立进程运行（关掉客户端不会停），通过 data/control/ 里的状态文件和停止指令文件控制
"""
import csv
import glob
import json
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import assess as assess_mod
import symbols
from cfgedit import get_value, key_status, set_config_values
from common import BASE_DIR, CONFIG_PATH, load_config, method_fingerprint, safe_sym, strategy_fingerprint

WEB = os.path.join(BASE_DIR, "web", "console.html")
LOGS = os.path.join(BASE_DIR, "logs")
CTRL = os.path.join(BASE_DIR, "data", "control")
RESULTS = os.path.join(BASE_DIR, "backtest_results")
HISTORY = os.path.join(BASE_DIR, "data", "research", "history.jsonl")
PREFS = os.path.join(CTRL, "console_prefs.json")
TOKEN = secrets.token_urlsafe(24)
PORT = 8765
STARTED = time.time()
SERVER_MODE = False          # server.py 启动时设为 True（云服务器上无界面运行）
RESEARCH = {"sentiment": "多因子分析", "backtest": "回测", "optimize": "参数优化", "research": "自学习研究"}
RESULT_OF = {"sentiment": "factors", "backtest": "backtest", "optimize": "optimize", "research": "research"}
MODES = {"demo": "模拟盘", "live": "实盘"}
# 默认「实时模式」：每个任务跟上它的数据源（因子是小时数据、K 线 5 分钟一根），只下载新增部分
DEFAULT_PREFS = {"auto": True, "every_h": {"sentiment": 5 / 60, "backtest": 10 / 60, "optimize": 2, "research": 24},
                 "resume_live": False}
RESEARCH_ROOT = os.path.join(BASE_DIR, "data", "research")


def research_rc():
    """服务端的研究配置（research.yaml，不在浏览器里改路径）。读不了时返回 None。"""
    try:
        import research
        return research.load_rc(None)
    except Exception:
        return None
MIN_EVERY_H = 5 / 60          # 最快 5 分钟一次
KEEP_FILES = 30               # 每个币种每类历史结果文件（图表、成交明细、优化表）大约保留几个
MAX_BOTS = 15                 # 同时运行的交易进程上限（每个约 100MB 内存）
DEFAULT_SYM = "BTC-USDT-SWAP"

# 各参数允许的范围（含两端）
RANGES = {"leverage": (1, 20), "grid.grid_count": (2, 200), "grid.range_atr_mult": (1, 50),
          "grid.usdt_per_grid": (1, 1_000_000), "risk.max_loss_usdt": (0, 10_000_000),
          "risk.max_position_usdt": (1, 100_000_000), "backtest.days": (7, 180),
          "learning.optimize_every_days": (1, 60)}

# 「设置」页可以改的参数：键 -> (中文名, 类型, 说明)
EDITABLE = {
    "leverage": ("杠杆倍数", "int", "新手 1~3"),
    "grid.grid_count": ("格子数", "int", "2~200"),
    "grid.range_atr_mult": ("区间宽度（ATR 倍数）", "float", "越大区间越宽、越不容易冲出去，但每格利润越薄"),
    "grid.usdt_per_grid": ("每格仓位（USDT）", "float", "每一格下单的价值"),
    "trend.enabled": ("趋势过滤", "bool", "识别到单边趋势时暂停逆势加仓"),
    "sentiment.enabled": ("多因子方向判断", "bool", "关闭时仍会采集数据，只是不参与交易"),
    "risk.max_loss_usdt": ("最大亏损（USDT）", "float", "亏到这个数就全部平仓停机，0 = 不启用（不建议）"),
    "risk.max_position_usdt": ("最大持仓（USDT）", "float", "最坏情况持仓超过这个数时拒绝启动"),
    "backtest.days": ("回测天数", "int", "回测和参数优化用多少天历史数据"),
    "learning.auto_optimize": ("运行中定期自动优化", "bool", "模拟盘每隔几天在后台重新优化，通过三关自动采用"),
    "learning.optimize_every_days": ("自动优化间隔（天）", "int", ""),
}


# ====================================================================== 小工具
def read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)


def prefs():
    p = read_json(PREFS) or {}
    out = json.loads(json.dumps(DEFAULT_PREFS))
    out["auto"] = bool(p.get("auto", out["auto"]))
    out["resume_live"] = bool(p.get("resume_live", False))
    for k, v in (p.get("every_h") or {}).items():
        if k in out["every_h"]:
            out["every_h"][k] = max(MIN_EVERY_H, float(v))
    return out


def tail(path, since=0, max_bytes=200_000):
    """读取日志：返回 (新内容, 新位置)。\\r 进度行只保留最后一次。"""
    try:
        size = os.path.getsize(path)
    except OSError:
        return "", 0
    if since > size:
        since = 0
    start = max(since, size - max_bytes)
    with open(path, "rb") as f:
        f.seek(start)
        data = f.read().decode("utf-8", errors="replace")
    return "\n".join(ln.split("\r")[-1] for ln in data.split("\n")), size


def latest_log(pattern):
    files = glob.glob(os.path.join(LOGS, pattern))
    return max(files, key=os.path.getmtime) if files else None


def read_csv(path, limit=5000):
    if not path:
        return []
    with open(path, encoding="utf-8-sig") as f:
        rows = list(csv.reader(f))
    return rows[:1] + rows[1:][-limit:]


# ====================================================================== 多币种：结果文件、研究历史
def result_path(name, sym):
    return os.path.join(RESULTS, f"latest_{name}_{safe_sym(sym)}.json")


def latest(name, sym):
    return read_json(result_path(name, sym))


def sym_cfg(sym, cfg=None, mode="demo"):
    return symbols.symbol_config(cfg or load_config(), sym, mode)


DECISIONS = os.path.join(BASE_DIR, "data", "research", "decisions.jsonl")


def log_decision(sym, kind, before, after, why):
    """参数采用 / 建议的决定记录（前后差异和理由），可追溯。"""
    try:
        os.makedirs(os.path.dirname(DECISIONS), exist_ok=True)
        diff = {k: [before.get(k), after.get(k)] for k in set(before) | set(after) if before.get(k) != after.get(k)}
        with open(DECISIONS, "a", encoding="utf-8") as f:
            f.write(json.dumps({"t": time.time(), "symbol": sym, "kind": kind, "diff": diff, "why": why},
                               ensure_ascii=False) + "\n")
    except Exception:
        pass


def record_history(cmd, sym):
    d = latest(RESULT_OF[cmd], sym)
    if not d:
        return
    row = {"t": time.time(), "kind": cmd, "symbol": sym, "created": d.get("created")}
    if cmd == "backtest":
        c = d["columns"][0]
        sens = {round(r["level"], 4): r["ret"] for r in (d.get("sensitivity") or {}).get("rows", [])}
        row.update(ret=c["ret"], max_dd=c["max_dd"], fills=c["fills"], ret_cons=sens.get(0.05))
    elif cmd == "optimize":
        row.update(verdict=d["verdict"], wf_total=d.get("wf_total"), params=d.get("params_text"))
    elif cmd == "research":
        m = d.get("manifest") or {}
        row.update(job_status=m.get("job_status"), validation_status=m.get("validation_status"),
                   reasons=m.get("reason_codes"), pipeline_id=d.get("pipeline_id"))
    elif cmd == "sentiment":
        comb = next((r for r in d.get("evaluation") or [] if r["key"] == "combined"), {})
        row.update(score=d.get("score"), ic=comb.get("corr"), hit=comb.get("hit"),
                   good=sum(1 for f in d["factors"] if f["health"] == "有效"))
    os.makedirs(os.path.dirname(HISTORY), exist_ok=True)
    with open(HISTORY, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")


def prune_results():
    """实时模式下每几分钟就生成一份图表 / 成交明细：每类只留最近若干个，避免占满硬盘。"""
    keep = KEEP_FILES * max(1, len(symbols.names()))
    for pat in ("chart_*.png", "trades_*.csv", "optimize_*.csv", "factors_*.png"):
        files = sorted(glob.glob(os.path.join(RESULTS, pat)), key=os.path.getmtime)
        for f in files[:-keep]:
            try:
                os.remove(f)
            except OSError:
                pass


def history(sym=None, limit=3000):
    try:
        with open(HISTORY, encoding="utf-8") as f:
            rows = [json.loads(x) for x in f if x.strip()]
    except OSError:
        return []
    if sym:
        rows = [r for r in rows if r.get("symbol", DEFAULT_SYM) == sym]
    return rows[-limit:]


def migrate_single_symbol():
    """从单币种版本升级：把旧的结果 / 状态文件改名成带币种的。"""
    sym = DEFAULT_SYM
    for name in ("backtest", "optimize", "factors"):
        old = os.path.join(RESULTS, f"latest_{name}.json")
        if os.path.exists(old) and not os.path.exists(result_path(name, sym)):
            os.replace(old, result_path(name, sym))
    for kind in ("status", "desired"):
        for mode in MODES:
            old = os.path.join(CTRL, f"{kind}_{mode}.json")
            new = os.path.join(CTRL, f"{kind}_{mode}_{safe_sym(sym)}.json")
            if os.path.exists(old) and not os.path.exists(new):
                os.replace(old, new)


# ====================================================================== 进程管理
class Jobs:
    def __init__(self):
        self.lock = threading.RLock()
        self.research = None          # 正在 / 最近运行的研究任务 {"cmd","sym","proc","started","auto"}
        self.done = {}                # "cmd:币种" -> 最近一次结束 {"ended","code","auto"}
        self.queue = []               # 手动排队的研究任务 [(cmd, 币种)]
        self.bot_proc = {}            # (模式, 币种) -> Popen
        self.collect = {"last": None, "ok": None, "msg": ""}
        self.portfolio_msg = ""

    @staticmethod
    def _env(extra=None):
        env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8", PYTHONWARNINGS="ignore")
        env.update(extra or {})
        return env

    # ---------------- 研究任务（每个币种各一份）
    def research_running(self):
        r = self.research
        return bool(r and r["proc"].poll() is None)

    def _spawn_research(self, cmd, sym, auto):
        os.makedirs(LOGS, exist_ok=True)
        log = os.path.join(LOGS, f"console_{cmd}_{safe_sym(sym)}.log")
        fh = open(log, "w", encoding="utf-8")
        args = [cmd, "--symbol", sym]
        if cmd == "research":                # 独立研究：只读本地快照和 research.yaml，输出到固定的研究目录
            args = ["research", "run", "--symbol", sym, "--output-dir", RESEARCH_ROOT]
        proc = subprocess.Popen([sys.executable, "-u", os.path.join(BASE_DIR, "main.py"), *args],
                                cwd=BASE_DIR, stdin=subprocess.DEVNULL, stdout=fh, stderr=subprocess.STDOUT, env=self._env())
        fh.close()
        self.research = {"cmd": cmd, "sym": sym, "proc": proc, "started": time.time(), "auto": auto}

    def run_research(self, cmd, sym):
        with self.lock:
            if self.research_running():
                if (self.research["cmd"], self.research["sym"]) == (cmd, sym):
                    raise RuntimeError(f"{sym}「{RESEARCH[cmd]}」正在运行")
                if (cmd, sym) not in self.queue:
                    self.queue.append((cmd, sym))
                return "queued"
            self._spawn_research(cmd, sym, auto=False)
            return "started"

    def research_state(self):
        r = self.research
        if not r:
            return None
        code = r["proc"].poll()
        key = f"{r['cmd']}:{r['sym']}"
        if code is not None and self.done.get(key, {}).get("ended", 0) >= r["started"]:
            code = self.done[key]["code"]
        return {"cmd": r["cmd"], "sym": r["sym"], "name": RESEARCH[r["cmd"]], "running": code is None, "code": code,
                "started": r["started"], "auto": r["auto"], "queue": [list(q) for q in self.queue]}

    def next_due(self, sym, cfg=None, p=None):
        """某个币种各研究任务下次自动运行的时间：按结果文件更新时间推算；
        结果和该币种当前配置对不上（参数改过、旧版本生成）时尽快重算。"""
        p = p or prefs()
        try:
            c = sym_cfg(sym, cfg)
        except Exception:
            c = None
        out = {}
        for cmd in RESEARCH:
            name = RESULT_OF[cmd]
            if cmd == "research":            # 默认不自动运行；只有 research.yaml 里 auto_enabled 才排程
                rc = research_rc()
                path = result_path(name, sym)
                last = os.path.getmtime(path) if os.path.exists(path) else None
                auto = bool(rc and rc.get("auto_enabled"))
                nxt = ((last or 0) + p["every_h"].get(cmd, 24) * 3600) if auto else None
                out[cmd] = {"last": last, "every_h": p["every_h"].get(cmd, 24) if auto else None,
                            "next": nxt, "mismatch": False, "auto": auto}
                continue
            path = result_path(name, sym)
            last = os.path.getmtime(path) if os.path.exists(path) else None
            if cmd == "sentiment" and c and c.get("asset") == "stock":
                # 美股永续不用多因子（恐贪、爆仓、期权、现货基差不适用）：不排程；多空比 / 持仓量等由交易进程顺带采集
                out[cmd] = {"last": last, "every_h": None, "next": None, "mismatch": False, "auto": False,
                            "na": "美股永续不用多因子"}
                continue
            nxt = (last + p["every_h"][cmd] * 3600) if last else time.time()
            mismatch = False
            if last and c:
                mismatch = assess_mod.evidence_problem(name, latest(name, sym), c) is not None
                if mismatch:
                    nxt = min(nxt, last + 60)
            out[cmd] = {"last": last, "every_h": p["every_h"][cmd], "next": nxt, "mismatch": mismatch}
        return out

    def schedule_all(self):
        cfg, p = load_config(), prefs()
        return {sym: self.next_due(sym, cfg, p) for sym in symbols.names(cfg)}

    def _finish(self, r):
        """研究任务结束：判断成败、记历史；参数优化通过时，把推荐参数用到这个币种的模拟盘。"""
        code = r["proc"].returncode
        path = result_path(RESULT_OF[r["cmd"]], r["sym"])
        updated = os.path.exists(path) and os.path.getmtime(path) >= r["started"]
        if code == 0 and not updated:
            code = 2                       # 进程正常结束却没有产出新结果：也算失败
        self.done[f"{r['cmd']}:{r['sym']}"] = {"ended": time.time(), "code": code, "auto": r["auto"]}
        if code == 0:
            record_history(r["cmd"], r["sym"])
            if r["cmd"] == "research":
                pass                         # 研究结果只进研究注册库：不采纳参数、不启停交易
            elif r["cmd"] == "optimize":
                self._adopt_demo_params(r["sym"])
        prune_results()

    def _adopt_demo_params(self, sym):
        """模拟盘自动生效：三关通过且参数有变化 → 更新该币种参数；正在交易就重启它换用新参数。实盘不受影响。"""
        with self.lock:
            d = latest("optimize", sym) or {}
            new = {k: v for k, v in (d.get("params") or {}).items() if k in symbols.PER_SYMBOL_KEYS}
            if d.get("verdict") != "pass" or not new or new == symbols.params_of(sym):
                return
            old = symbols.params_of(sym)
            if self.bot_status("demo", sym)["running"]:
                # 正在前向验证：锁定当前参数，新结果只记成建议，等你明确采用（采用 = 开始新的验证会话）
                symbols.set_suggestion(sym, new, {"created": d.get("created"), "summary": d.get("params_text")})
                log_decision(sym, "suggested", old, new, "参数优化三关通过，但模拟盘正在验证，只记为建议，没有改参数")
                return
            symbols.set_params(sym, new)
            log_decision(sym, "auto_adopted", old, new,
                         "参数优化三关通过，模拟盘没有在运行，自动用于下次模拟盘。下次启动会按新参数重建网格："
                         "上次留下的旧挂单撤掉、只补记成交（不再按旧格子挂反向单）；风险周期、盈亏和止损额度接着算，"
                         "验证会话换成新参数的（之前的运行记录不算这组参数的证据）")

    def scheduler(self):
        """后台调度：轮流给每个币种跑到期的研究任务（多因子 → 回测 → 优化）。"""
        last_seen = None
        while True:
            time.sleep(5)
            try:
                with self.lock:
                    r = self.research
                    if r and r["proc"].poll() is not None and last_seen != r["started"]:
                        last_seen = r["started"]
                        self._finish(r)
                    if self.research_running():
                        continue
                    if self.queue:
                        cmd, sym = self.queue.pop(0)
                        self._spawn_research(cmd, sym, auto=False)
                        continue
                    if not prefs()["auto"]:
                        continue
                    now, best = time.time(), None
                    for sym, due in self.schedule_all().items():
                        for cmd, d in due.items():
                            failed = self.done.get(f"{cmd}:{sym}", {})
                            if failed.get("code") not in (0, None) and now - failed["ended"] < 1800:
                                continue                           # 刚失败过：30 分钟后再试
                            if d["next"] is not None and now >= d["next"] and (best is None or d["next"] < best[2]):
                                best = (cmd, sym, d["next"])       # 最早到期的先跑
                    if best:
                        self._spawn_research(best[0], best[1], auto=True)
            except Exception as e:
                print("调度出错：", e, flush=True)

    def shutdown(self):
        """客户端关闭时：结束正在跑的研究任务（交易程序不受影响，继续运行）。"""
        r = self.research
        if r and r["proc"].poll() is None:
            r["proc"].terminate()
            try:
                r["proc"].wait(timeout=5)
            except Exception:
                r["proc"].kill()

    def collector(self):
        """关闭自动研究且没有交易运行时，每小时给每个币种采集一次因子数据（保证数据连续）。"""
        while True:
            time.sleep(60)
            try:
                if prefs()["auto"] or self.running_bots():
                    continue
                if self.collect["last"] and time.time() - self.collect["last"] < 3600:
                    continue
                import sentiment
                cfg = load_config()
                for sym in symbols.names(cfg):
                    sentiment.collect_only(sym_cfg(sym, cfg))
                self.collect.update(last=time.time(), ok=True, msg="采集完成")
            except Exception as e:
                self.collect.update(last=time.time(), ok=False, msg=f"采集失败：{str(e)[:150]}")

    # ---------------- 交易（每个币种一个独立进程）
    @staticmethod
    def _pid_alive(pid):
        """进程是否还在（只在 Mac/Linux 上检查；Windows 上 os.kill 会结束进程，不能这样用）。"""
        if not pid or sys.platform == "win32":
            return None
        try:
            os.kill(int(pid), 0)
            return True
        except ProcessLookupError:
            return False
        except Exception:
            return None

    @staticmethod
    def _pid_is_bot(pid, mode, sym):
        """这个进程号确实是该币种的交易程序吗（防止进程号被别的程序复用）。查不了时返回 None。"""
        if not pid or sys.platform == "win32":
            return None
        try:
            with open(f"/proc/{int(pid)}/cmdline", "rb") as f:
                cmd = f.read().replace(b"\0", b" ").decode("utf-8", "replace")
        except FileNotFoundError:
            if os.path.isdir("/proc"):
                return False                            # Linux：没有这个进程
            try:
                cmd = subprocess.run(["ps", "-p", str(int(pid)), "-o", "command="], capture_output=True,
                                     text=True, timeout=3).stdout
            except Exception:
                return None
            if not cmd.strip():
                return False
        except Exception:
            return None
        return "main.py" in cmd and mode in cmd.split() and sym in cmd

    @staticmethod
    def health(st, now=None):
        """运行中交易的健康状况：(代码, 说明)。ok / stale（心跳停了）/ exch（交易所暂不可用，自动重试中）/
        recon（对账停滞）/ ws（订单推送断开）/ blocked。"""
        now = now or time.time()
        hb = now - (st.get("updated") or 0)
        if hb > 15:
            return "stale", f"心跳已停 {hb:.0f} 秒（进程还在，可能卡住了），待核对"
        if st.get("exchange_down_since"):
            down = now - st["exchange_down_since"]
            pa = now - (st.get("price_time") or now)
            return "exch", (f"欧易暂时不可用（系统繁忙 / 维护 / 网络），已 {down / 60:.0f} 分钟：暂停挂新单、自动重试，恢复后先对账。"
                            f"价格已 {pa:.0f} 秒没更新，这段时间止损不保证按时触发；已有挂单仍在交易所")
        rs = float(st.get("reconcile_s") or 20)
        lr = st.get("last_reconcile")
        if lr is not None and st.get("state") == "running" and now - lr > max(90, 4 * rs):
            return "recon", f"已经 {now - (lr or 0):.0f} 秒没有和交易所对上账（订单链路可能有问题），期间不应信任挂单 / 持仓显示"
        if st.get("ws_order_err_t") and now - st["ws_order_err_t"] < 60:
            return "ws", "订单推送刚断开，正在重连（期间靠定期对账）"
        if st.get("block"):
            return "blocked", f"暂停加仓：{st['block']}"
        return "ok", ""

    @staticmethod
    def _ctrl_path(kind, mode, sym):
        return os.path.join(CTRL, f"{kind}_{mode}_{safe_sym(sym)}.json")

    def bot_status(self, mode, sym):
        st = read_json(self._ctrl_path("status", mode, sym))
        proc = self.bot_proc.get((mode, sym))
        alive = proc is not None and proc.poll() is None
        fresh = st is not None and time.time() - st.get("updated", 0) < 15
        ended = st is not None and st.get("state") in ("stopped", "cleanup_failed", "needs_review")
        mine = self._pid_is_bot(st.get("pid"), mode, sym) if st else None
        if mine is None and st:
            mine = self._pid_alive(st.get("pid"))
        if st and not ended and not fresh and mine:
            fresh = True                       # 心跳停了但进程还在：仍算运行中（不能另起第二个实例），健康状况标为异常
        if st and fresh and not ended:
            running = True
        elif alive:
            running = True
            if not st or ended or not fresh:
                st = {"state": "starting", "mode": mode}
        else:
            running = False
        if st and not running and st.get("state") not in ("cleanup_failed", "needs_review"):
            st = dict(st, state="stopped")
        h, why = self.health(st) if running and st and st.get("state") not in ("starting",) else ("ok", "")
        return {"running": running, "status": st, "health": h, "health_why": why, "pid_ok": mine,
                "exit_code": proc.poll() if proc is not None and not alive else None}

    def running_bots(self, mode=None):
        out = []
        for sym in symbols.names():
            for m in MODES:
                if (mode is None or m == mode) and self.bot_status(m, sym)["running"]:
                    out.append((m, sym))
        return out

    # 「希望一直运行」：你点了启动 / 自动选币启动的交易，意外退出后自动恢复
    @staticmethod
    def _desired_path(mode, sym):
        return os.path.join(CTRL, f"desired_{mode}_{safe_sym(sym)}.json")

    @staticmethod
    def desired(mode, sym):
        return read_json(Jobs._desired_path(mode, sym)) or {}

    @staticmethod
    def set_desired(mode, sym, run, why="", **extra):
        d = Jobs.desired(mode, sym)
        d.update(run=bool(run), t=time.time(), why=why, **extra)
        if not run:
            d.pop("restart", None)
        if run and why in ("user", "auto"):
            d.pop("restart", None)
        if run and why == "user":
            # 只有你手动启动才清零自动恢复次数、解除安全暂停。自动选币启动不清零：
            # 否则「反复崩溃 / 需要核对 → 暂停 → 自动选币又拉起 → 计数清零」会无限循环
            d["restarts"] = []
            d["exch_restarts"] = []
            d.pop("hold", None)
        write_json(Jobs._desired_path(mode, sym), d)

    EXCH_COOLDOWN_S = 600          # 因交易所不可用停下后，等 10 分钟再试
    EXCH_RESTARTS_12H = 6          # 12 小时内最多因此自动重试 6 次（配合交易进程内 6 小时的等待上限，约覆盖一天）

    def _resume(self, mode, sym):
        with self.lock:
            d = self.desired(mode, sym)
            if not d.get("run") or d.get("user_stopped") or self.bot_status(mode, sym)["running"]:
                return
            other = "live" if mode == "demo" else "demo"
            if self.bot_status(other, sym)["running"] or len(self.running_bots()) >= MAX_BOTS:
                return
            if mode == "live" and not prefs()["resume_live"] and not d.get("restart"):
                return
            st = read_json(self._ctrl_path("status", mode, sym)) or {}
            reason = st.get("exit_reason")
            if reason == "exchange_down" and st.get("state") != "needs_review":
                # 交易所长时间不可用而停下：不是安全问题。收尾多半也因为接口不可用没做完（cleanup_failed），
                # 但重新启动的恢复流程会先查清旧单、撤单、核对持仓，对不上就停下等核对。冷却后再试，次数单独计
                if time.time() - st.get("updated", 0) < self.EXCH_COOLDOWN_S:
                    return
                recent = [t for t in d.get("exch_restarts", []) if time.time() - t < 12 * 3600]
                if len(recent) >= self.EXCH_RESTARTS_12H:
                    self.set_desired(mode, sym, False, f"交易所持续不可用，12 小时内已自动重试 {len(recent)} 次，"
                                                       f"已暂停自动恢复；交易所恢复后需要你手动启动", hold="exchange_down")
                    return
                self._spawn_bot(mode, sym)
                d = self.desired(mode, sym)
                d["exch_restarts"] = recent + [time.time()]
                d["why_resume"] = f"{time.strftime('%m-%d %H:%M')} 交易所不可用停下，冷却后自动重试"
                write_json(self._desired_path(mode, sym), d)
                return
            bad = st.get("state") in ("cleanup_failed", "needs_review")
            if d.get("restart") and not bad and reason not in ("risk", "review"):
                self._spawn_bot(mode, sym)
                d.pop("restart")
                write_json(self._desired_path(mode, sym), d)
                return
            if bad or reason in ("stop", "risk", "review"):
                why = {"risk": "触发风控停机", "stop": "已停止"}.get(reason) or \
                    ("需要你核对账本 / 持仓" if st.get("state") == "needs_review" else "上次收尾失败")
                self.set_desired(mode, sym, False, f"不自动恢复：{why}。处理好后需要你手动启动",
                                 hold=st.get("state") if bad else reason)
                return
            if time.time() - st.get("updated", 0) < 30:
                return                                  # 刚退出：稍等一下再判断
            recent = [t for t in d.get("restarts", []) if time.time() - t < 7200]
            if len(recent) >= 3:
                self.set_desired(mode, sym, False, "2 小时内已自动恢复 3 次仍然退出，已暂停自动恢复，请查看日志；"
                                                   "处理好后需要你手动启动", hold="crash_limit")
                return
            self._spawn_bot(mode, sym)
            d = self.desired(mode, sym)
            d["restarts"] = recent + [time.time()]
            d["why_resume"] = f"{time.strftime('%m-%d %H:%M')} 意外退出后已自动恢复"
            write_json(self._desired_path(mode, sym), d)

    def _portfolio_guard(self, cfg):
        """组合风控：同一模式下所有币种的策略盈亏合计亏到上限 → 全部撤单平仓停止，并关闭自动选币。"""
        with self.lock:
            pf = symbols.portfolio(cfg)
            for mode in MODES:
                bots = self.running_bots(mode)
                total = sum((self.bot_status(m, s)["status"] or {}).get("pnl") or 0 for m, s in bots)
                if bots and total <= -float(pf["max_total_loss_usdt"]):
                    for m, s in bots:
                        self.set_desired(m, s, False, "组合风控：所有币种合计亏损达到上限")
                        write_json(self._ctrl_path("stop", m, s), {"close": True, "t": time.time()})
                    symbols.set_portfolio({"auto_trade": False}, cfg)
                    self.portfolio_msg = (f"{time.strftime('%m-%d %H:%M')} {MODES[mode]}所有币种合计亏损 {total:.2f} USDT，"
                                          f"达到上限 {pf['max_total_loss_usdt']:g}：已全部撤单平仓停止，并关闭自动选币")

    # 自动选币按「天」判断，不按单次回测：60 天窗口每 10 分钟滑动一次，单次结果会在 0 附近来回跳
    AUTO_START_GOOD_DAYS = 2      # 自动开始：最近连续 2 天（含今天），每天的有效回测都赚钱
    AUTO_STOP_BAD_DAYS = 3        # 自动停止：最近连续 3 天（含今天），每天的有效回测都不赚钱
    BT_DAYS_KEEP = 10

    @staticmethod
    def _record_bt_day(d, bt, conservative, fingerprint):
        """把一次有效回测记进它所在那天（按回测生成时间的日期）。同一次回测只记一次；参数 / 回测方法变了从头记。
        返回是否有变化。"""
        changed = False
        if d.get("bt_fingerprint") != fingerprint:
            d.update(bt_fingerprint=fingerprint, bt_days={}, bt_last=None)
            changed = True
        for k in ("bad_seen", "bad_fingerprint"):        # 旧的「按次数」记录，已不用
            changed = d.pop(k, None) is not None or changed
        created = str(bt.get("created") or "")
        if conservative is None or len(created) < 10 or created == d.get("bt_last"):
            return changed
        days = d.setdefault("bt_days", {})
        day = days.setdefault(created[:10], {"good": 0, "bad": 0})
        day["good" if conservative > 0 else "bad"] += 1
        d["bt_last"] = created
        for k in sorted(days)[:-Jobs.BT_DAYS_KEEP]:
            days.pop(k)
        return True

    @staticmethod
    def _bt_streak(d, kind, n, now=None):
        """最近连续 n 个自然日（含今天）是否每天都有有效回测、并且全部是 kind（good = 当天每次都赚钱；
        bad = 当天每次都不赚钱）。缺一天、或某天有好有坏，都不算。"""
        days = d.get("bt_days") or {}
        now = time.time() if now is None else now
        other = "bad" if kind == "good" else "good"
        for i in range(n):
            day = days.get(time.strftime("%Y-%m-%d", time.localtime(now - i * 86400)))
            if not day or not day.get(kind) or day.get(other):
                return False
        return True

    def _auto_trade(self, cfg):
        """自动选币（只管模拟盘），按天判断：
        · 最近连续 2 天每天的有效回测（保守成交）都赚钱，且综合判断合格 → 自动开始模拟盘；
        · 它自己开的，最近连续 3 天每天的有效回测都不赚钱 → 自动停止并平仓。
        你手动停止过的、或因为安全原因停下（需要核对 / 收尾失败 / 风控 / 反复崩溃）的币种，不会被自动启动，
        直到你手动启动一次。"""
        with self.lock:
            pf = symbols.portfolio(cfg)
            if not pf["auto_trade"] or not key_status(cfg)["demo"]["set"]:
                return
            p = prefs()
            for sym in symbols.names(cfg):
                if symbols.strategy_of(sym, cfg) != "grid":
                    continue                           # 超短周期是实验模式，只能你手动启动
                if symbols.kind_of(sym, cfg) == "stock" and not pf.get("auto_stocks"):
                    continue                           # 美股永续默认不自动选，除非你在组合设置里打开
                d = self.desired("demo", sym)
                running = self.bot_status("demo", sym)["running"]
                c = sym_cfg(sym, cfg)
                bt = latest("backtest", sym) or {}
                conservative = None
                if not assess_mod._valid("backtest", bt, c, max(12, 2 * p["every_h"]["backtest"])):
                    conservative = next((r.get("ret") for r in (bt.get("sensitivity") or {}).get("rows", [])
                                         if round(r["level"], 4) == 0.05), None)
                # 缺失 / 过期的回测不记：没有证据不代表策略亏损
                if self._record_bt_day(d, bt, conservative, method_fingerprint("backtest", c)):
                    write_json(self._desired_path("demo", sym), d)
                if running:
                    if d.get("why") == "auto" and self._bt_streak(d, "bad", self.AUTO_STOP_BAD_DAYS):
                        self.set_desired("demo", sym, False,
                                         f"自动停止：连续 {self.AUTO_STOP_BAD_DAYS} 天每天的有效回测（保守成交）都不盈利")
                        write_json(self._ctrl_path("stop", "demo", sym), {"close": True, "t": time.time()})
                    continue
                if d.get("hold") or d.get("run") or d.get("user_stopped") or self.bot_status("live", sym)["running"]:
                    continue
                if not self._bt_streak(d, "good", self.AUTO_START_GOOD_DAYS):
                    continue
                if not symbol_assess(sym, cfg, p)["demo_ok"]:
                    continue
                if len(self.running_bots()) >= int(pf["max_trading"]):
                    continue
                self._spawn_bot("demo", sym)
                self.set_desired("demo", sym, True, "auto")

    def supervisor(self):
        """每 30 秒：组合风控 → 意外退出的交易自动恢复 → 自动选币。
        维护升级期间（data/control/maintenance.json 存在）只做组合风控，不自动拉起交易，避免新旧代码混跑。"""
        while True:
            time.sleep(30)
            try:
                cfg = load_config()
                self._portfolio_guard(cfg)
                if maintenance():
                    continue
                for sym in symbols.names(cfg):
                    for mode in MODES:
                        try:
                            self._resume(mode, sym)
                        except Exception as e:
                            print("自动恢复出错：", sym, mode, e, flush=True)
                self._auto_trade(cfg)
            except Exception as e:
                print("守护出错：", e, flush=True)

    def start_bot(self, mode, sym, confirm_text="", new_cycle=False):
        if mode not in MODES:
            raise RuntimeError("未知模式")
        with self.lock:
            if mode == "live" and confirm_text.strip() != "我确认":
                raise RuntimeError("实盘需要输入「我确认」三个字")
            self._spawn_bot(mode, sym, new_cycle=new_cycle)
            self.set_desired(mode, sym, True, "user", user_stopped=False)

    def _spawn_bot(self, mode, sym, new_cycle=False):
        """启动交易子进程（独立会话：控制台/服务重启时不受影响）。"""
        with self.lock:
            if mode not in MODES:
                raise RuntimeError("未知模式")
            if sym not in symbols.names():
                raise RuntimeError(f"{sym} 不在币种列表里，请先在「币种管理」添加")
            if self.bot_status(mode, sym)["running"]:
                raise RuntimeError(f"{sym} 的{MODES[mode]}已经在运行")
            other = "live" if mode == "demo" else "demo"
            if self.bot_status(other, sym)["running"]:
                raise RuntimeError(f"{sym} 的{MODES[other]}正在运行，同一个币种不能同时跑模拟盘和实盘")
            if len(self.running_bots()) >= MAX_BOTS:
                raise RuntimeError(f"同时运行的交易已经有 {MAX_BOTS} 个，服务器内存有限，请先停掉一些")
            cfg = load_config()
            if not key_status(cfg)[mode]["set"]:
                raise RuntimeError(f"还没有填写{MODES[mode]} API 密钥，请先到「设置」页填写")
            demo_ok = demo_instruments() if mode == "demo" else None
            if demo_ok is not None and sym not in demo_ok:
                raise RuntimeError(f"欧易模拟盘没有 {sym} 这个合约（模拟盘的品种比正式盘少），不能跑模拟盘；"
                                   f"请换一个模拟盘支持的币种")
            problems, _notes = stock_precheck(sym, mode, cfg, demo_ok)
            if problems:
                raise RuntimeError(f"{sym} 不能启动：" + "；".join(problems))
            os.makedirs(LOGS, exist_ok=True)
            for kind in ("stop", "status"):
                try:
                    os.remove(self._ctrl_path(kind, mode, sym))
                except OSError:
                    pass
            log = os.path.join(LOGS, f"console_bot_{mode}_{safe_sym(sym)}.log")
            if os.path.exists(log):                 # 保留上一次的日志，方便查自动恢复前发生了什么
                os.replace(log, log + ".prev")
            kw = {"creationflags": 0x00000008 | 0x00000200} if sys.platform == "win32" else {"start_new_session": True}
            with open(log, "w", encoding="utf-8") as fh:
                proc = subprocess.Popen([sys.executable, "-u", os.path.join(BASE_DIR, "main.py"), mode, "--symbol", sym],
                                        cwd=BASE_DIR, stdin=subprocess.DEVNULL, stdout=fh, stderr=subprocess.STDOUT,
                                        env=self._env({"OKX_CONSOLE_CONFIRMED": "1", "OKX_NEW_CYCLE": "1" if new_cycle else "0"}),
                                        **kw)
            self.bot_proc[(mode, sym)] = proc

    def events_supervisor(self):
        """金融事件采集进程：单实例（文件锁），心跳超过 60 秒没更新且没有在跑就拉起；有界退避，不会疯狂重启。"""
        backoff, proc = 30, None
        while True:
            time.sleep(15)
            try:
                ctrl = read_json(os.path.join(CTRL, "events_control.json")) or {}
                age = time.time() - (ctrl.get("written_at") or 0) / 1000
                alive = proc is not None and proc.poll() is None
                if age < 60 or alive:
                    if age < 60:
                        backoff = 30
                    continue
                os.makedirs(LOGS, exist_ok=True)
                with open(os.path.join(LOGS, "events_worker.log"), "a", encoding="utf-8") as fh:
                    kw = {} if sys.platform == "win32" else {"start_new_session": True}
                    proc = subprocess.Popen([sys.executable, "-u", os.path.join(BASE_DIR, "main.py"), "events-worker"],
                                            cwd=BASE_DIR, stdin=subprocess.DEVNULL, stdout=fh, stderr=subprocess.STDOUT,
                                            env=self._env(), **kw)
                time.sleep(backoff)
                backoff = min(backoff * 2, 900)
            except Exception as e:
                print("事件采集守护出错：", e, flush=True)

    def reactions_loop(self):
        """金融事件发布后的币价反应：每 10 分钟补记一次（只记录，不参与交易；欧易公开 K 线，不用密钥）。"""
        import event_reactions as ER
        time.sleep(60)
        while True:
            try:
                if not maintenance():
                    st = events_store()
                    try:
                        n = ER.collect(st, REACTIONS)
                    finally:
                        st.close()
                    if n:
                        print(f"已记录 {n} 条事件发布后的币价反应", flush=True)
            except Exception as e:
                print("记录事件币价反应出错：", str(e)[:200], flush=True)
            time.sleep(600)

    def stop_bot(self, mode, sym, close=False, keep_cycle=False):
        """keep_cycle = 维护停止：撤单、保留持仓，风险周期不结束（盈亏和止损额度接着算），之后手动或升级流程再启动。"""
        with self.lock:
            if mode not in MODES:
                raise RuntimeError("未知模式")
            if close and keep_cycle:
                raise RuntimeError("维护停止只撤单、保留持仓；要平仓请用普通停止")
            self.set_desired(mode, sym, False, "维护停止（保留风险周期）" if keep_cycle else "你点了停止",
                             user_stopped=True)
            if not self.bot_status(mode, sym)["running"]:
                raise RuntimeError(f"{sym} 的{MODES[mode]}没有在运行")
            write_json(self._ctrl_path("stop", mode, sym), {"close": bool(close), "keep_cycle": bool(keep_cycle),
                                                           "maintenance": bool(keep_cycle), "t": time.time()})


# ====================================================================== 金融事件
EVENTS_DB = os.path.join(BASE_DIR, "data", "events", "events.sqlite")
REACTIONS = os.path.join(BASE_DIR, "data", "research", "event_reactions.jsonl")


def maintenance():
    """升级 / 回滚维护中（deploy/release_tool.py 写入），返回维护说明；否则 None。"""
    return read_json(os.path.join(CTRL, "maintenance.json"))


def events_store():
    from events_store import Store
    return Store(EVENTS_DB)


def events_info():
    """金融事件页：即将公布、最新事件、来源健康、各交易的保护状态、采集进程心跳、延迟统计。"""
    import event_guard as G
    import events_rules as R
    now = int(time.time() * 1000)
    ctrl = read_json(os.path.join(CTRL, "events_control.json")) or {}
    out = {"now": now, "policy": G.load_policy(CTRL), "maintenance": maintenance(),
           "worker": {"heartbeat": ctrl.get("written_at"),
           "age_ms": now - ctrl["written_at"] if ctrl.get("written_at") else None,
           "calendar_verified_at": ctrl.get("calendar_verified_at")},
           "types": R.EVENT_TYPES, "window": list(G.load_policy(CTRL)["window"])}
    try:
        st = events_store()
        res = st.results()
    except Exception as e:
        out["error"] = f"事件库读取失败：{str(e)[:150]}"
        return out
    try:
        cal = [dict(e, result=res.get(e["cal_id"])) for e in st.calendar() if now - 2 * 86400_000 <= e["scheduled_at"]]
        out["upcoming"] = [e for e in cal if now - 6 * 3600_000 <= e["scheduled_at"] <= now + 45 * 86400_000][:60]
        out["latest"] = st.events(80)
        import events_worker as EW
        out["sources"] = [dict(x, stale_s=EW.stale_after_s(x["source"])) for x in st.sources()]   # 健康阈值集中定义
        out["acks"] = st.meta("acks", {}) or {}
        lat = {"schedule_to_receive_ms": [], "pubdate_to_receive_ms": [], "parse_ms": []}
        for e in st.events(500, first=True):            # 每个事件的第一版：后来的修订是复查时刻，不是收到时刻
            for k in lat:
                le = e.get("latency") or {}
                v = le.get(k)
                if v is None and k == "schedule_to_receive_ms" and str(le.get("source_time", "")).startswith("official_schedule"):
                    v = le.get("publish_to_receive_ms")          # 旧版本记录：字段名不同，口径同样是「计划时间 → 收到」
                if v is not None and not e.get("is_backfill"):
                    lat[k].append(v)

        def pct(xs, q):
            if not xs:
                return None
            xs = sorted(xs)
            return xs[min(len(xs) - 1, int(q * (len(xs) - 1) + 0.5))]
        out["latency"] = {k: {"n": len(v), "p50": pct(v, .5), "p95": pct(v, .95), "p99": pct(v, .99)} for k, v in lat.items()}
    finally:
        st.close()
    guards = []
    for sym in symbols.names():
        for m in MODES:
            b = JOBS.bot_status(m, sym)
            ev = (b.get("status") or {}).get("events")
            if b["running"] and ev:
                guards.append(dict(ev, symbol=sym, environment=m, strategy=(b.get("status") or {}).get("strategy", "grid")))
    out["guards"] = guards
    try:
        import event_reactions as ER
        allr = ER.recent(REACTIONS, 100000)
        out["reactions"], out["reactions_summary"] = allr[:40], ER.summary(allr)
    except Exception as e:
        out["reactions_error"] = str(e)[:150]
    return out


def events_detail(event_id):
    st = events_store()
    try:
        revs = st.event_revisions(event_id)
        if not revs:
            raise ValueError("没有这个事件")
        import events_rules as R
        last = revs[-1]
        out = {"revisions": revs, "raw_text": None, "body": None}
        if last.get("kind") == "news":
            b = st.body(last["source"], last["source_event_id"], revision=last["revision"])   # 正文按修订关联
            if b and b["status"] in ("ok", "empty") and b.get("raw_ref"):
                raw = st.read_raw(b["raw_ref"])
                text, found = R.article_text(raw) if raw else ("", False)
                out["body"] = {"status": "ok", "text": text[:20000], "chars": b.get("chars"), "url": b.get("url"),
                               "extracted": bool(found), "fetched_at": b.get("fetched_at")}
            else:
                out["body"] = {"status": (b or {}).get("status") or "pending", "error": (b or {}).get("error"),
                               "tries": (b or {}).get("tries") or 0}
        raw = st.read_raw(last.get("raw_ref") or "") if last.get("raw_ref") else None
        if raw:
            out["raw_text"] = R.text_of(raw.decode("utf-8", "replace"))[:20000]
        return out
    finally:
        st.close()


JOBS = Jobs()


def symbol_assess(sym, cfg=None, p=None):
    cfg = cfg or load_config()
    c = sym_cfg(sym, cfg)
    a = assess_mod.assess(c, latest("backtest", sym), latest("optimize", sym), latest("factors", sym),
                          {m: JOBS.bot_status(m, sym) for m in MODES}, (p or prefs())["every_h"])
    if c.get("scalp", {}).get("enabled"):
        a["items"].insert(0, {"area": "超短周期", "level": "info", "action": None,
                              "text": "这个币种用超短周期模式（实验）。回测 / 参数优化是按网格和小时 K 线做的粗筛，"
                                      "不能证明秒级模式有效；要看逐笔回放和模拟盘的完整往返、持仓时长、扣费后盈亏。"})
        a["demo_ok"], a["demo_why"] = False, "超短周期模式只能手动启动"
    _check_live_params(sym, cfg, c, a)
    return a


def _param_diff(sym, cfg):
    demo, live = symbols.params_of(sym, cfg), symbols.params_of(sym, cfg, "live")
    return {k: [demo.get(k), live.get(k)] for k in sorted(set(demo) | set(live)) if demo.get(k) != live.get(k)}


def _check_live_params(sym, cfg, c, a):
    """上实盘前：实盘会用的参数必须就是模拟盘正在验证的参数，否则模拟盘的成绩证明不了实盘那组参数。"""
    same = strategy_fingerprint(sym_cfg(sym, cfg, "live")) == strategy_fingerprint(c)
    diff = _param_diff(sym, cfg)
    detail = "一致" if same else "不一致：" + "；".join(
        f"{k} 模拟盘 {'—' if v[0] is None else v[0]} / 实盘 {'—' if v[1] is None else v[1]}" for k, v in diff.items())
    a.setdefault("checklist", []).append({"name": "实盘参数 = 模拟盘正在验证的参数", "ok": same, "kind": "evidence",
                                          "detail": detail})
    a["total"] = len(a["checklist"])
    a["evidence_total"] = sum(1 for x in a["checklist"] if x.get("kind") == "evidence")
    a["passed"] = sum(1 for x in a["checklist"] if x.get("ok"))
    a["evidence_passed"] = sum(1 for x in a["checklist"] if x.get("ok") and x.get("kind") == "evidence")
    if same:
        return
    a.setdefault("items", []).insert(0, {
        "area": "实盘参数", "level": "warn", "action": None,
        "text": f"实盘会用的参数和模拟盘正在验证的参数不一样（{detail[4:]}），模拟盘的成绩不能当作实盘那组参数的证据。"
                f"可以在学习中心点「模拟盘改用实盘这组参数」让模拟盘去验证实盘参数，或确认后点「实盘也采用模拟盘这组参数」。"})
    if a.get("level") == "good":
        a["level"], a["headline"] = "warn", "继续模拟盘观察，暂不建议实盘"


def scalp_preview(sym, params=None):
    """不连账户、不下单：按欧易公开的合约规格和保守费率，预览这组超短参数的格距、数量和成本。"""
    import scalp as S
    info = next((i for i in instruments() if i["id"] == sym), None)
    if not info or not info.get("tick"):
        raise RuntimeError(f"查不到 {sym} 的合约规格")
    px = (all_tickers().get(sym) or {}).get("last")
    if not px:
        raise RuntimeError("查不到最新价格")
    cfg = {"scalp": {k: v for k, v in (params or {}).items() if k in symbols.SCALP_KEYS}}
    sp = S.params(cfg)
    fees = {"maker": sp["fallback_maker"], "taker": sp["fallback_taker"], "verified": False}
    pv = S.ScalpPlanner(cfg, {"tick": info["tick"], "lot": info["lot"], "min_qty": info["min"], "cs": info["ctval"]},
                        fees).preview(px)
    return {k: v for k, v in pv.items() if not isinstance(v, float) or v == v}


def symbols_overview(cfg=None):
    """币种管理页 / 组合总览：每个币种的研究结论、是否合格、交易状态。"""
    cfg = cfg or load_config()
    p, out = prefs(), []
    for sym, meta in symbols.load(cfg)["symbols"].items():
        a = symbol_assess(sym, cfg, p)
        bt, op = latest("backtest", sym) or {}, latest("optimize", sym) or {}
        sens = {round(r["level"], 4): r["ret"] for r in (bt.get("sensitivity") or {}).get("rows", [])}
        bots = {m: JOBS.bot_status(m, sym) for m in MODES}
        out.append({"symbol": sym, "added": meta.get("added"), "params": meta.get("params") or {},
                    "strategy": meta.get("strategy") or "grid", "scalp": meta.get("scalp") or {},
                    "suggestion": meta.get("suggestion"),
                    "demo_supported": (lambda v: None if v is None else sym in v)(demo_instruments()),
                    "live_params": meta.get("live_params") or {},
                    "level": a["level"], "headline": a["headline"], "demo_ok": a["demo_ok"], "demo_why": a["demo_why"],
                    "passed": a["passed"], "total": a["total"],
                    "bt_ret": (bt.get("columns") or [{}])[0].get("ret"), "bt_cons": sens.get(0.05),
                    "op_verdict": op.get("verdict"), "op_params": op.get("params_text"),
                    "bots": {m: {"running": b["running"], "state": (b["status"] or {}).get("state"),
                                 "pnl": (b["status"] or {}).get("pnl"), "fills": (b["status"] or {}).get("fills")}
                             for m, b in bots.items()},
                    "desired": {m: JOBS.desired(m, sym) for m in MODES},
                    "kind": meta.get("kind") or "crypto",
                    "stock": stock_info(sym) if meta.get("kind") == "stock" else None})
    return out


def stock_info(sym, now_ms=None):
    """美股永续品种在页面上显示的：现在是美股什么时段、下次开盘、最近的人工录入事件（财报 / 除息 / 拆股）"""
    import tradfi
    now_ms = now_ms or int(time.time() * 1000)
    s = tradfi.session(now_ms)
    today = time.strftime("%Y-%m-%d", time.localtime(now_ms / 1000 - 86400))
    evs = sorted((e for e in tradfi.load_events(tradfi.events_path(CTRL)) if e.get("symbol") == sym and e["date"] >= today),
                 key=lambda e: e["date"])
    return {"state": s["state"], "label": s["label"], "next_open": s.get("next_open"), "next_close": s.get("next_close"),
            "calendar_missing": s["calendar_missing"], "events": evs[:3]}


def stock_events_edit(b, names):
    """人工录入股票事件：add {symbol, type, date, note} / remove {symbol, type, date}"""
    import tradfi
    path = tradfi.events_path(CTRL)
    evs = tradfi.load_events(path)
    sym, typ, day = str(b.get("symbol") or "").upper(), str(b.get("type") or ""), str(b.get("date") or "")
    if b.get("op") == "remove":
        evs = [e for e in evs if not (e["symbol"] == sym and e["type"] == typ and e["date"] == day)]
    else:
        if sym not in names:
            raise ValueError(f"{sym} 不在币种列表里")
        if symbols.kind_of(sym) != "stock":
            raise ValueError(f"{sym} 不是美股永续")
        if typ not in tradfi.EVENT_RULES:
            raise ValueError("类型只能是 earnings（财报）/ dividend（除息）/ split（拆股 / 合股）")
        try:
            time.strptime(day, "%Y-%m-%d")
        except ValueError:
            raise ValueError("日期要写成 2026-11-19（美东日期）")
        evs = [e for e in evs if not (e["symbol"] == sym and e["type"] == typ and e["date"] == day)]
        evs.append({"symbol": sym, "type": typ, "date": day, "note": str(b.get("note") or "")[:200], "t": time.time()})
    write_json(path, sorted(evs, key=lambda e: (e["date"], e["symbol"])))
    return evs


_INSTR = {"t": 0, "v": []}


def instruments():
    """欧易全部 USDT 永续合约（按 24 小时成交额排序），缓存 1 小时。"""
    if time.time() - _INSTR["t"] < 3600 and _INSTR["v"]:
        return _INSTR["v"]

    def get(url):
        req = urllib.request.Request(url, headers={"User-Agent": "okx-grid-bot"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read().decode())["data"]
    inst = get("https://www.okx.com/api/v5/public/instruments?instType=SWAP")
    vol = {t["instId"]: float(t.get("volCcy24h") or 0) * float(t.get("last") or 0)
           for t in get("https://www.okx.com/api/v5/market/tickers?instType=SWAP")}
    import tradfi
    v = [{"id": i["instId"], "base": i["instId"].split("-")[0], "vol_usd": vol.get(i["instId"], 0),
          "ctval": float(i.get("ctVal") or 0), "tick": float(i.get("tickSz") or 0), "lot": float(i.get("lotSz") or 0),
          "min": float(i.get("minSz") or 0), "kind": tradfi.kind_of(i), "rule": i.get("ruleType") or "normal",
          "upc": i.get("upcChg") or [], "raw": i}
         for i in inst if i.get("settleCcy") == "USDT" and i.get("state") == "live"]
    v.sort(key=lambda x: -x["vol_usd"])
    _INSTR.update(t=time.time(), v=v)
    return v


_TICKS = {"t": 0, "v": {}}


def all_tickers():
    """全部永续合约的最新价和 24 小时涨跌（一次请求，缓存 10 秒）。失败返回上次的结果。"""
    if time.time() - _TICKS["t"] < 10:
        return _TICKS["v"]
    try:
        req = urllib.request.Request("https://www.okx.com/api/v5/market/tickers?instType=SWAP",
                                     headers={"User-Agent": "okx-grid-bot"})
        with urllib.request.urlopen(req, timeout=8) as r:
            rows = json.loads(r.read().decode())["data"]
        v = {}
        for t in rows:
            last, op = float(t.get("last") or 0), float(t.get("open24h") or 0)
            v[t["instId"]] = {"last": last, "chg": (last / op - 1) * 100 if op else None}
        _TICKS.update(t=time.time(), v=v)
    except Exception:
        _TICKS["t"] = time.time() - 5                  # 失败后 5 秒再试
    return _TICKS["v"]


def overview(cfg=None):
    """交易总览：每个币种（× 模拟盘 / 实盘）的运行情况、盈亏、持仓、占比所需的数据。"""
    cfg = cfg or load_config()
    p = prefs()
    ticks = all_tickers()
    try:
        ctval = {i["id"]: i.get("ctval") or 0 for i in instruments()}
    except Exception:
        ctval = {}
    rows = []
    for sym in symbols.names(cfg):
        a = symbol_assess(sym, cfg, p)
        tk = ticks.get(sym) or {}
        base = {"symbol": sym, "base": sym.split("-")[0], "last": tk.get("last"), "chg": tk.get("chg"),
                "strategy": symbols.strategy_of(sym, cfg),
                "level": a["level"], "headline": a["headline"], "demo_ok": a["demo_ok"], "demo_why": a["demo_why"]}
        shown = False
        for m in MODES:
            b = JOBS.bot_status(m, sym)
            st = b["status"] or {}
            if not b["running"] and st.get("state") not in ("cleanup_failed", "needs_review"):
                continue
            shown = True
            price = st.get("price") or tk.get("last")
            pn = st.get("pos_notional")
            if pn is None and st.get("pos_contracts") is not None and price and ctval.get(sym):
                pn = st["pos_contracts"] * ctval[sym] * price
            rows.append(dict(base, mode=m, running=b["running"], state=st.get("state"), started=st.get("started"),
                             exit_reason=st.get("exit_reason"),
                             pnl=st.get("pnl"), fees=st.get("fees"), funding=st.get("funding"), fills=st.get("fills"),
                             orders=st.get("orders"), pos=st.get("pos_contracts"), pos_notional=pn,
                             max_notional=st.get("max_notional"), price=price, plan=st.get("plan"),
                             shadow_pnl=st.get("shadow_pnl"), shadow_fills=st.get("shadow_fills"),
                             regime=st.get("regime"), bias=st.get("bias"), review=st.get("review"),
                             block=st.get("block"), cleanup_error=st.get("cleanup_error"),
                             cycle_started=st.get("cycle_started"), why=JOBS.desired(m, sym).get("why"),
                             health=b.get("health"), health_why=b.get("health_why"), session=st.get("session"),
                             signal=st.get("signal"), scalp=st.get("scalp")))
        if not shown:
            rows.append(dict(base, mode=None, running=False, state="idle"))
    return {"rows": rows, "portfolio": symbols.portfolio(cfg), "portfolio_msg": JOBS.portfolio_msg, "now": time.time()}


_DEMO_INSTR = {"t": 0, "v": None}


def stock_precheck(sym, mode, cfg=None, demo=None):
    """美股 / 大宗商品品种启动前检查（加密币直接通过）。返回 (问题, 说明)。取不到合约信息时不拦（交易进程自己还会检查）"""
    import tradfi
    if symbols.kind_of(sym, cfg) == "crypto":          # 加密币（添加时交易所给的类别）：不做这项检查、不联网
        return [], []
    try:
        row = next((i for i in instruments() if i["id"] == sym), None)
    except Exception:
        return [], []
    kind = (row or {}).get("kind") or symbols.kind_of(sym, cfg)
    if kind == "crypto" or not row:
        return [], []
    c = sym_cfg(sym, cfg or load_config())
    if mode == "demo":
        demo = demo if demo is not None else demo_instruments()
        inst = (demo or {}).get(sym) or row["raw"]
    else:
        inst = row["raw"]
    tk = (all_tickers() or {}).get(sym) or {}
    px = tk.get("last") or tk.get("price") or 0
    return tradfi.precheck(kind, inst, px, row.get("vol_usd"), c, mode, inst_live=row["raw"] if mode == "demo" else None)


def demo_instruments():
    """欧易模拟盘支持的永续合约 {合约: 规格}（模拟盘的品种比正式盘少，股票合约的规格也可能和实盘不同），
    缓存 6 小时。查不到返回 None（不阻止启动）。"""
    if _DEMO_INSTR["v"] is not None and time.time() - _DEMO_INSTR["t"] < 6 * 3600:
        return _DEMO_INSTR["v"]
    try:
        req = urllib.request.Request("https://www.okx.com/api/v5/public/instruments?instType=SWAP",
                                     headers={"User-Agent": "okx-grid-bot", "x-simulated-trading": "1"})
        with urllib.request.urlopen(req, timeout=10) as r:
            v = {i["instId"]: i for i in json.loads(r.read().decode())["data"] if i.get("state") == "live"}   # 合约 → 规格
        if v:
            _DEMO_INSTR.update(t=time.time(), v=v)
    except Exception:
        pass
    return _DEMO_INSTR["v"]


# ====================================================================== 行情 / 系统状态
_TICK = {"t": 0, "v": None, "inst": None}


def ticker(inst):
    if time.time() - _TICK["t"] < 2 and _TICK["inst"] == inst:
        return _TICK["v"]
    t0 = time.time()
    try:
        req = urllib.request.Request(f"https://www.okx.com/api/v5/market/ticker?instId={inst}",
                                     headers={"User-Agent": "okx-grid-bot"})
        with urllib.request.urlopen(req, timeout=5) as r:
            d = json.loads(r.read().decode())["data"][0]
        v = {"ok": True, "last": float(d["last"]), "open24h": float(d["open24h"]), "high24h": float(d["high24h"]),
             "low24h": float(d["low24h"]), "vol24h": float(d["volCcy24h"]), "bid": float(d["bidPx"] or 0),
             "ask": float(d["askPx"] or 0), "latency_ms": round((time.time() - t0) * 1000), "ts": int(d["ts"])}
    except Exception as e:
        v = {"ok": False, "error": type(e).__name__, "latency_ms": None}
    _TICK.update(t=time.time(), v=v, inst=inst)
    return v


_CANDLES = {"t": 0, "v": None, "inst": None}


def candles(inst):
    """最近 2 小时 1 分钟 K 线（监控台价格图的起点），缓存 30 秒。"""
    if time.time() - _CANDLES["t"] < 30 and _CANDLES["inst"] == inst:
        return _CANDLES["v"]
    try:
        req = urllib.request.Request(f"https://www.okx.com/api/v5/market/candles?instId={inst}&bar=1m&limit=120",
                                     headers={"User-Agent": "okx-grid-bot"})
        with urllib.request.urlopen(req, timeout=8) as r:
            rows = json.loads(r.read().decode())["data"]
        v = [[int(x[0]), float(x[4])] for x in reversed(rows)]
    except Exception:
        v = []
    _CANDLES.update(t=time.time(), v=v, inst=inst)
    return v


def telemetry():
    try:
        import resource
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_mb = rss / (1024 * 1024) if sys.platform == "darwin" else rss / 1024
    except Exception:
        rss_mb = None
    try:
        load = os.getloadavg()[0]
    except (OSError, AttributeError):
        load = None
    data_files = glob.glob(os.path.join(BASE_DIR, "data", "sentiment", "*.csv"))
    return {"uptime": time.time() - STARTED, "rss_mb": rss_mb, "load": load, "cpus": os.cpu_count(),
            "data_mb": sum(os.path.getsize(p) for p in data_files) / 1e6 if data_files else 0,
            "python": sys.version.split()[0], "port": PORT}


def store_stats(inst):
    import sentiment
    names = {"retail": "散户多空比", "top": "大户多空比", "taker": "主动买卖量", "oi": "持仓量", "funding": "资金费率",
             "spot": "现货价格", "liq": "爆仓数据", "opt": "期权看涨/看跌比", "fng": "恐惧贪婪指数"}
    st = sentiment.load_store(inst)
    out = []
    for k, cn in names.items():
        d = st.get(k) or {}
        ts = sorted(d)
        row = {"key": k, "name": cn, "rows": len(d), "first": ts[0] if ts else None, "last": ts[-1] if ts else None}
        if k == "liq":
            cov = st.get("liq_cov") or {}
            row["covered_hours"] = len(cov)
            row["last"] = max(cov) if cov else row["last"]
        out.append(row)
    return out


def learning_info(cfg, sym):
    import autoopt
    st = read_json(autoopt.STATE) or {}
    sug = autoopt.pending_for("live")
    lc = cfg.get("learning", {}) or {}
    every = float(lc.get("optimize_every_days", 7))
    return {
        "overrides": {m: autoopt.load_override(m) for m in MODES},
        "suggestion": {"created": sug["created"], "params": sug["params"], "text": autoopt.describe_params(sug["params"]),
                       "summary": sug.get("summary", "")} if sug else None,
        "auto_optimize": bool(lc.get("auto_optimize", True)), "every_days": every,
        "last_optimize": st.get("last_run"),
        "next_optimize": st["last_run"] + every * 86400 if st.get("last_run") else None,
        "model_enabled": bool(lc.get("model", False)), "governor": bool(lc.get("governor", False)),
        "sent_enabled": bool((sym_cfg(sym, cfg).get("sentiment") or {}).get("enabled", False)),
        "collect": JOBS.collect, "stores": store_stats(sym), "symbol": sym,
        "params": symbols.params_of(sym, cfg), "live_params": symbols.params_of(sym, cfg, "live"),
        "live_set": (symbols.load(cfg)["symbols"].get(sym) or {}).get("live_params") is not None,
        "schedule": JOBS.next_due(sym, cfg), "prefs": prefs(), "portfolio": symbols.portfolio(cfg),
        "research": research_info(sym),
    }


def research_info(sym):
    """学习中心的研究区：最近一次运行、研究冠军 / 影子、前向比较、事件。读不到时给出原因。"""
    try:
        import research
        st = research.status(sym, RESEARCH_ROOT)
        rc = research_rc()
        st["latest"] = latest("research", sym)
        st["auto_enabled"] = bool(rc and rc.get("auto_enabled"))
        st["config_ok"] = rc is not None
        return st
    except Exception as e:
        return {"error": str(e)[:200]}


def test_keys(mode):
    import ccxt
    a = (load_config().get("api") or {}).get(mode) or {}
    ex = ccxt.okx({"apiKey": a.get("api_key"), "secret": a.get("secret"), "password": a.get("passphrase"),
                   "enableRateLimit": True, "timeout": 15000, "options": {"defaultType": "swap"}})
    if mode == "demo":
        ex.set_sandbox_mode(True)
    usdt = (ex.fetch_balance().get("total") or {}).get("USDT")
    cn = MODES[mode]
    return f"连接成功！{cn}账户 USDT 权益：{usdt:,.2f}" if usdt is not None else f"连接成功（{cn}账户里暂时没有 USDT）"


def friendly(e):
    hints = {"AuthenticationError": "密钥不对：检查三项是否填对、模拟盘/实盘是否用对了密钥、API 是否绑定了 IP",
             "PermissionDenied": "API 权限不够：创建时需要勾选「交易」权限",
             "NetworkError": "连不上欧易，检查网络", "RequestTimeout": "网络超时，稍后再试"}
    for cls in type(e).__mro__:
        if cls.__name__ in hints:
            return f"{hints[cls.__name__]}（{str(e)[:120]}）"
    return f"{type(e).__name__}: {str(e)[:200]}"


# ====================================================================== HTTP
class Handler(BaseHTTPRequestHandler):
    server_version = "okx-console"

    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def _host_ok(self):
        # 防止其他网站借浏览器访问本机控制台（DNS 重绑定）
        # 只认 127.0.0.1 / localhost（端口不限：客户端通过 SSH 隧道连接时，本地端口和服务器端口不同）
        host = self.headers.get("Host", "")
        name, _, port = host.rpartition(":") if ":" in host else (host, "", "")
        return name in ("127.0.0.1", "localhost") and (not port or port.isdigit())

    def _auth(self):
        return self._host_ok() and secrets.compare_digest(self.headers.get("X-Token", ""), TOKEN)

    def do_GET(self):
        if not self._host_ok():
            return self._send(403, {"error": "forbidden"})
        u = urlparse(self.path)
        if u.path in ("/", "/index.html"):
            with open(WEB, encoding="utf-8") as f:
                html = f.read().replace("__TOKEN__", TOKEN)
            return self._send(200, html.encode(), "text/html; charset=utf-8")
        if not self._auth():
            return self._send(403, {"error": "forbidden"})
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        try:
            return self._send(200, self.route_get(u.path, q))
        except Exception as e:
            return self._send(500, {"error": friendly(e)})

    def do_HEAD(self):
        self.do_GET()

    def do_POST(self):
        if not self._auth():
            return self._send(403, {"error": "forbidden"})
        n = int(self.headers.get("Content-Length") or 0)
        try:
            body = json.loads(self.rfile.read(n) or b"{}") if n else {}
            return self._send(200, self.route_post(urlparse(self.path).path, body))
        except Exception as e:
            msg = e.args[0] if isinstance(e, (RuntimeError, ValueError)) and e.args else friendly(e)
            return self._send(400, {"error": msg})

    # ---------------- GET
    def route_get(self, path, q):
        cfg = load_config()
        names = symbols.names(cfg)
        sym = str(q.get("symbol") or (names[0] if names else DEFAULT_SYM)).upper()
        if path == "/api/state":
            bots = {m: JOBS.bot_status(m, sym) for m in MODES}
            allbots = [{"mode": m, "symbol": s, "pnl": (JOBS.bot_status(m, s)["status"] or {}).get("pnl")}
                       for m, s in JOBS.running_bots()]
            return {"symbol": sym, "symbols": names, "ticker": ticker(sym), "keys": key_status(cfg), "bots": bots,
                    "desired": {m: JOBS.desired(m, sym) for m in MODES}, "server": SERVER_MODE,
                    "active": next((m for m, b in bots.items() if b["running"]), None), "running": allbots,
                    "portfolio": symbols.portfolio(cfg), "portfolio_msg": JOBS.portfolio_msg,
                    "research": JOBS.research_state(), "done": JOBS.done, "schedule": JOBS.next_due(sym, cfg),
                    "prefs": prefs(), "telemetry": telemetry(), "now": time.time(),
                    "sent_on": bool((sym_cfg(sym, cfg).get("sentiment") or {}).get("enabled", False))}
        if path == "/api/symbols":
            return {"symbols": symbols_overview(cfg), "portfolio": symbols.portfolio(cfg),
                    "portfolio_msg": JOBS.portfolio_msg, "max_bots": MAX_BOTS}
        if path == "/api/events":
            return events_info()
        if path == "/api/events/detail":
            return events_detail(str(q.get("id") or ""))
        if path == "/api/research":
            return research_info(sym)
        if path == "/api/overview":
            return overview(cfg)
        if path == "/api/direction":
            import direction
            return direction.board(symbols.names(cfg), cfg)
        if path == "/api/scalp/preview":
            import json as _j
            return scalp_preview(sym, _j.loads(q.get("params") or "{}"))
        if path == "/api/instruments":
            return instruments()
        if path == "/api/assess":
            return symbol_assess(sym, cfg)
        if path == "/api/log":
            name = q.get("name", "")
            if name in ("bot_demo", "bot_live") or name in RESEARCH:
                p = os.path.join(LOGS, f"console_{name}_{safe_sym(sym)}.log")
            else:
                raise ValueError("unknown log")
            text, pos = tail(p, int(q.get("since", 0) or 0))
            return {"text": text, "pos": pos}
        if path == "/api/result":
            if q.get("name") not in ("backtest", "optimize", "factors", "research"):
                raise ValueError("unknown result")
            return latest(q["name"], sym)
        if path == "/api/candles":
            return candles(sym)
        if path == "/api/history":
            return history(sym)
        if path == "/api/journal":
            mode = q.get("mode", "demo")
            if mode not in MODES:
                raise ValueError("unknown mode")
            tag = f"{mode}_{safe_sym(sym)}_"
            j, s = latest_log(f"journal_{tag}*.csv"), latest_log(f"shadow_{tag}*.csv")
            return {"journal": read_csv(j), "shadow": read_csv(s)}
        if path == "/api/learning":
            return learning_info(cfg, sym)
        if path == "/api/settings":
            return {"fields": [{"key": k, "name": n, "type": t, "help": h, "value": get_value(cfg, k)}
                               for k, (n, t, h) in EDITABLE.items()],
                    "keys": key_status(cfg), "prefs": prefs(), "portfolio": symbols.portfolio(cfg),
                    "symbol_params": symbols.params_of(sym, cfg), "symbol": sym}
        raise ValueError("not found")

    # ---------------- POST
    def route_post(self, path, b):
        cfg = load_config()
        names = symbols.names(cfg)
        sym = str(b.get("symbol") or (names[0] if names else DEFAULT_SYM)).upper()
        if path == "/api/run":
            if b.get("cmd") not in RESEARCH:
                raise ValueError("未知任务")
            r = JOBS.run_research(b["cmd"], sym)
            return {"ok": True, "msg": "已开始" if r == "started" else "已排队，前面的任务结束后自动开始"}
        if path == "/api/bot/start":
            JOBS.start_bot(b.get("mode", "demo"), sym, b.get("confirm", ""), bool(b.get("new_cycle")))
            return {"ok": True}
        if path == "/api/bot/stop":
            JOBS.stop_bot(b.get("mode", "demo"), sym, close=bool(b.get("close")), keep_cycle=bool(b.get("keep_cycle")))
            return {"ok": True}
        if path == "/api/bot/stop_all":
            n = 0
            for m, s in JOBS.running_bots():
                JOBS.stop_bot(m, s, close=bool(b.get("close")))
                n += 1
            return {"ok": True, "msg": f"已向 {n} 个交易发送停止指令"}
        if path == "/api/symbols/add":
            s = str(b.get("symbol") or "").upper().strip()
            if s and s not in {i["id"] for i in instruments()}:
                raise ValueError(f"欧易没有 {s} 这个 USDT 永续合约")
            if len(names) >= 30:
                raise ValueError("最多添加 30 个币种（服务器算力有限）")
            row = next((i for i in instruments() if i["id"] == s), None) or {}
            symbols.add(s, cfg, kind=row.get("kind"))
            if row.get("kind") == "stock":
                return {"ok": True, "msg": f"已添加美股永续 {s}，马上开始研究（回测 → 参数优化；股票品种不用多因子）"}
            return {"ok": True, "msg": f"已添加 {s}，马上开始研究（多因子 → 回测 → 参数优化）"}
        if path == "/api/symbols/remove":
            s = str(b.get("symbol") or "").upper()
            if any(JOBS.bot_status(m, s)["running"] for m in MODES):
                raise ValueError(f"{s} 还在交易，请先停止")
            symbols.remove(s, cfg)
            return {"ok": True, "msg": f"已移除 {s}（数据保留，重新添加可继续用）"}
        if path == "/api/symbols/strategy":
            if any(JOBS.bot_status(m, sym)["running"] for m in MODES):
                raise ValueError(f"{sym} 还在交易，请先停止再切换交易方式")
            st = str(b.get("strategy") or "grid")
            params = b.get("scalp") if isinstance(b.get("scalp"), dict) else None
            if st == "scalp":
                pv = scalp_preview(sym, params or {})
                if not pv.get("ok"):
                    raise ValueError(f"这组超短参数没有通过检查：{pv.get('reason')}")
            symbols.set_strategy(sym, st, params, cfg)
            return {"ok": True, "msg": f"{sym} 改为{'超短周期（实验）' if st == 'scalp' else '网格'}；"
                                       f"{'只能手动启动模拟盘，启动时会再按真实费率检查一次' if st == 'scalp' else ''}"}
        if path == "/api/events/policy":
            import event_guard as G
            env, sy, mode = b.get("environment"), str(b.get("symbol") or ""), b.get("mode")
            if env != "demo":
                raise ValueError("事件保护先只在模拟盘范围验证；实盘要等模拟盘验证通过、并按实盘确认流程单独开启")
            if mode not in ("observation", "protect") or (sy != "*" and sy not in symbols.names(cfg)):
                raise ValueError("参数不对")
            pol = G.load_policy(CTRL)
            if pol["state"] == "error":
                raise ValueError(f"事件保护配置文件读取失败（{pol['error']}），为避免把现有保护设置覆盖掉，先不修改；请先检查服务器上的 "
                                 f"data/control/{G.POLICY_FILE}")
            rules = [r for r in pol["protect"] if not (r.get("environment") == env and r.get("symbol") == sy)]
            if mode == "protect":
                rules.append({"environment": env, "symbol": sy, "t": time.time()})
            write_json(os.path.join(CTRL, G.POLICY_FILE), {"enabled": pol["enabled"], "protect": rules,
                                                          "window": list(pol["window"])})
            return {"ok": True, "msg": f"{sy} 模拟盘事件保护改为「{'保护' if mode == 'protect' else '仅观察'}」"
                                       f"{'（已经生效的保护要等条件满足才解除）' if mode == 'observation' else ''}"}
        if path == "/api/events/ack":
            cid, why = str(b.get("cal_id") or ""), str(b.get("reason") or "").strip()
            if not cid or len(why) < 4:
                raise ValueError("请写明核对结果和原因（至少 4 个字）")
            st = events_store()
            try:
                acks = st.meta("acks", {}) or {}
                acks[cid] = {"t": time.time(), "reason": why[:300]}
                st.set_meta("acks", acks)
            finally:
                st.close()
            return {"ok": True, "msg": f"已记录人工核对：{cid}（采集进程下一次心跳后生效）"}
        if path == "/api/symbols/adopt_suggestion":
            sug = symbols.pop_suggestion(sym, cfg)
            if not sug.get("params"):
                raise ValueError("没有待采用的建议")
            old = symbols.params_of(sym, cfg)
            symbols.set_params(sym, sug["params"], cfg)
            log_decision(sym, "user_adopted", old, sug["params"], "你在客户端点了「采用建议」")
            if JOBS.bot_status("demo", sym)["running"]:
                ds = JOBS.desired("demo", sym)
                ds.update(restart=True)
                write_json(JOBS._desired_path("demo", sym), ds)
                write_json(JOBS._ctrl_path("stop", "demo", sym), {"close": False, "keep_cycle": True, "t": time.time()})
                return {"ok": True, "msg": f"已采用；{sym} 模拟盘会用新参数重启（风险周期不变，开始新的验证会话）"}
            return {"ok": True, "msg": "已采用，下次启动模拟盘生效"}
        if path == "/api/symbols/demo_use_live":
            if (symbols.load(cfg)["symbols"].get(sym) or {}).get("live_params") is None:
                raise ValueError(f"{sym} 还没有确认过实盘参数，没有可以改用的")
            old, new = symbols.params_of(sym, cfg), symbols.params_of(sym, cfg, "live")
            if old == new:
                return {"ok": True, "msg": "模拟盘和实盘参数已经一致"}
            symbols.set_params(sym, new, cfg)
            log_decision(sym, "demo_use_live", old, new, "你在客户端点了「模拟盘改用实盘这组参数」")
            if JOBS.bot_status("demo", sym)["running"]:
                ds = JOBS.desired("demo", sym)
                ds.update(restart=True)
                write_json(JOBS._desired_path("demo", sym), ds)
                write_json(JOBS._ctrl_path("stop", "demo", sym), {"close": False, "keep_cycle": True, "t": time.time()})
                return {"ok": True, "msg": f"{sym} 模拟盘会改用实盘参数重启（风险周期不变，开始新的验证会话）"}
            return {"ok": True, "msg": f"{sym} 模拟盘下次启动时使用实盘参数"}
        if path == "/api/symbols/adopt_live":
            symbols.adopt_live(sym, cfg)
            return {"ok": True, "msg": f"{sym} 的实盘以后使用模拟盘这组参数（下次启动实盘生效）"}
        if path == "/api/stock_events":
            evs = stock_events_edit(b, names)
            return {"ok": True, "msg": "已保存（交易进程 1 分钟内生效）", "events": evs}
        if path == "/api/portfolio":
            symbols.set_portfolio(b, cfg)
            if b.get("auto_trade"):
                JOBS.portfolio_msg = ""
            return {"ok": True, "msg": "组合设置已保存"}
        if path == "/api/settings":
            vals = {}
            for k, v in (b.get("values") or {}).items():
                if k not in EDITABLE:
                    raise ValueError(f"不能修改 {k}")
                t = EDITABLE[k][1]
                try:
                    vals[k] = bool(v) if t == "bool" else int(v) if t == "int" else float(v) if t == "float" \
                        else str(v).strip().upper()
                except (TypeError, ValueError):
                    raise ValueError(f"「{EDITABLE[k][0]}」填的不是有效数字")
                if k in RANGES and not (RANGES[k][0] <= vals[k] <= RANGES[k][1]):
                    lo, hi = RANGES[k]
                    raise ValueError(f"「{EDITABLE[k][0]}」要在 {lo:g} ~ {hi:g} 之间")
            if vals:
                set_config_values(vals)
            return {"ok": True, "msg": "已保存到 config.yaml（所有币种共用）。正在运行的交易需要重启才会用新设置。"}
        if path == "/api/prefs":
            p = prefs()
            if "auto" in b:
                p["auto"] = bool(b["auto"])
            if "resume_live" in b:
                p["resume_live"] = bool(b["resume_live"])
            for k, v in (b.get("every_h") or {}).items():
                if k in p["every_h"]:
                    try:
                        p["every_h"][k] = max(MIN_EVERY_H, float(v))
                    except (TypeError, ValueError):
                        raise ValueError("间隔要填数字")
            write_json(PREFS, p)
            return {"ok": True, "msg": "自动研究设置已保存"}
        if path == "/api/keys":
            mode = b.get("mode")
            if mode not in MODES:
                raise ValueError("unknown mode")
            vals = {}
            for f in ("api_key", "secret", "passphrase"):
                v = str(b.get(f) or "").strip()
                if not v:
                    raise ValueError("三项都要填写")
                if any(c in v for c in "\"'\\\n\r#") or len(v) > 200:
                    raise ValueError("密钥里有不允许的字符，请检查是否复制完整")
                vals[f"api.{mode}.{f}"] = v
            set_config_values(vals)
            try:
                os.chmod(CONFIG_PATH, 0o600)    # 只有你自己的账户能读这个文件
            except OSError:
                pass
            return {"ok": True}
        if path == "/api/keys/test":
            mode = b.get("mode", "demo")
            if mode not in MODES or not key_status(cfg)[mode]["set"]:
                raise ValueError(f"还没有填写{MODES.get(mode, '')}密钥")
            return {"ok": True, "msg": test_keys(mode)}
        if path == "/api/apply_optimize":
            res = latest("optimize", sym)
            if not res or not res.get("params"):
                raise ValueError("最近一次参数优化没有推荐参数")
            symbols.set_params(sym, res["params"], cfg)
            return {"ok": True, "msg": f"{sym} 的模拟盘已改用推荐参数（正在交易的话需要重启才生效）"}
        raise ValueError("not found")


# ====================================================================== 启动
_LOCK = None


def single_instance():
    """同一时间只允许一个控制台（避免两个窗口都在自动跑研究任务）。返回 False 表示已有一个在运行。"""
    global _LOCK
    os.makedirs(CTRL, exist_ok=True)
    f = open(os.path.join(CTRL, "console.lock"), "a+")
    try:
        if sys.platform == "win32":
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        return False
    _LOCK = f
    return True


def serve(open_browser=True):
    """启动服务（后台线程），返回网址。Mac 客户端 app.py 也调用这个。"""
    global PORT
    if not single_instance():
        raise RuntimeError("控制台已经在运行了（可能是另一个窗口或终端里开着的），请先关掉那个")
    srv = None
    for port in range(8765, 8785):
        try:
            srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
            PORT = port
            break
        except OSError:
            continue
    if srv is None:
        raise RuntimeError("找不到可用端口（8765~8784 都被占用）")
    try:
        migrate_single_symbol()
    except Exception as e:
        print("升级旧文件出错：", e, flush=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    threading.Thread(target=JOBS.scheduler, daemon=True).start()
    threading.Thread(target=JOBS.collector, daemon=True).start()
    threading.Thread(target=JOBS.supervisor, daemon=True).start()
    threading.Thread(target=JOBS.events_supervisor, daemon=True).start()
    threading.Thread(target=JOBS.reactions_loop, daemon=True).start()
    url = f"http://127.0.0.1:{PORT}/"
    if open_browser:
        threading.Timer(0.8, lambda: webbrowser.open(url)).start()
    return url


def main():
    try:
        url = serve(open_browser="--no-browser" not in sys.argv)
    except RuntimeError as e:
        print(f"❌ {e}")
        return
    print("=" * 60)
    print("  控制台已启动")
    print(f"  浏览器打开：{url}")
    print("  只有这台电脑能访问。按 Ctrl+C 关闭控制台。")
    print("  （关闭控制台不会停止正在运行的模拟盘/实盘，请在页面上点「停止」）")
    print("=" * 60)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        JOBS.shutdown()
        print("\n控制台已关闭。")


if __name__ == "__main__":
    main()
