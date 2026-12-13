"""
模拟盘 / 实盘运行（WebSocket 实时版）

- 订单成交、价格变化由欧易通过 WebSocket 主动推送，通常 0.1 秒级就能反应并挂出反向单
- 每隔 reconcile_seconds 秒再用 REST 接口和交易所对一次账，防止推送丢失
- 策略逻辑全部来自 engine.py，和回测完全一致
"""
import asyncio
import inspect
import itertools
import json
import os
import sys
import time
from datetime import datetime

import ccxt

import indicators as ind_mod
import sentiment as sent_mod
from common import BASE_DIR, ConfigError, check_position_limit, safe_sym, setup_logging, strategy_fingerprint, EXEC_VERSION, \
    RELEASE_ID
import autoopt
from engine import GridEngine


def ask(prompt):
    try:
        return input(prompt).strip().lower()
    except EOFError:
        return ""


class CleanupError(Exception):
    """撤单 / 调整持仓没有完成（交易所上还有挂单，或持仓不是目标值）。"""


class EventBlocked(CleanupError):
    """事件保护期间不增加敞口（不算作「重建失败」，不计入放弃重试的次数）。"""


class StateError(Exception):
    """运行状态文件损坏 / 品种不符，不能接着上次的风险周期继续。"""


TERMINAL = ("closed", "canceled", "rejected", "expired")
STATE_VERSION = 1


def write_json_atomic(path, obj):
    """先写临时文件并落盘，再整体替换：写到一半断电 / 崩溃，也只会留下旧文件或新文件，不会是半个文件。"""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


SIGNAL_HEADER = ["信号时间", "数据截止（最后一根小时线）", "数据起点", "分数来源", "模型版本", "原始分", "加权分", "模型信心",
                 "建议方向", "实际执行方向", "没有采用的原因", "验证会话", "信号时间UTC毫秒", "数据截止UTC毫秒", "记录原因"]


def _last_signal_key(path):
    """信号记录最后一行的 (数据截止, 建议方向, 实际执行方向)：重启后接着去重"""
    import csv
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            f.seek(max(0, f.tell() - 8192))
            lines = f.read().decode("utf-8", "ignore").splitlines()
    except OSError:
        return None
    for line in reversed(lines):
        try:
            r = next(csv.reader([line]))
            if len(r) >= len(SIGNAL_HEADER) and r[13].isdigit():
                return (int(r[13]), r[8], r[9])
        except (StopIteration, IndexError):
            continue
    return None


class Ledger:
    """本策略自己的账本：只记本程序订单的成交、手续费和资金费，不受账户转账或其他交易影响。
    盈亏 = 现金流 + 持仓 × 现价 − 手续费 + 资金费。新风险周期开始时已有的持仓按当时价格计入。
    账本只按交易所确认的成交记账；和交易所持仓对不上时不会用现价「补平」，而是标记待核对。"""

    FIELDS = ("cash", "pos", "fees", "funding")

    def __init__(self):
        self.cash = self.pos = self.fees = self.funding = 0.0

    def start(self, pos_coin, price):
        self.pos, self.cash = pos_coin, -pos_coin * price

    def fill(self, q_coin, price, fee=0.0):
        self.cash -= q_coin * price
        self.pos += q_coin
        self.fees += fee

    def pnl(self, price):
        return self.cash + self.pos * price - self.fees + self.funding

    def to_dict(self):
        return {k: getattr(self, k) for k in self.FIELDS}

    @classmethod
    def from_dict(cls, d):
        led = cls()
        for k in cls.FIELDS:
            setattr(led, k, float(d[k]))
        return led


class LiveRunner:
    def __init__(self, cfg, okx, log):
        self.cfg, self.okx, self.log = cfg, okx, log
        self.reconcile_s = float(cfg.get("run", {}).get("reconcile_seconds", 20))
        self.tf = cfg.get("trend", {}).get("timeframe", "1h")
        self.mode_cn = "模拟盘" if okx.mode == "demo" else "实盘"
        self.orders = {}            # 订单号 -> {i, side, ver, canceling}
        self.done = set()
        self.fail_until = {}
        self.q = asyncio.Queue()
        self.price = 0.0
        self.price_time = 0.0
        self.pos = 0.0              # 持仓（币）
        self.pnl = 0.0
        self.fills = 0              # 网格单「整格成交」的次数（不含调仓市价单、部分成交）：不是交易所的成交笔数
        self._sig_last = None       # 上一条信号记录的 (数据截止, 建议方向, 执行方向)，用于同一小时去重
        self.exch_down_since, self.exch_down_n = None, 0     # 交易所暂时不可用的开始时间 / 重试次数
        self.asset = cfg.get("asset") or "crypto"           # stock = 欧易美股永续（休市规则、股票事件，见 tradfi.py）
        self.tradfi_pause, self.tradfi_why = None, ""
        self._tf_events, self._tf_events_t, self._upc, self._upc_t = [], 0.0, [], 0.0
        self.exch_down_max_s = float((cfg.get("run") or {}).get("exchange_down_max_s", 6 * 3600))
        self.need_sync = True
        self._status_on = False
        self._err_t = {}
        self.bar_check_s, self.equity_s = 30, 5
        self.sync_every, self.loop_wait = 3.0, 1.0      # 超短周期模式会调短
        self.shadow_log_s, self.shadow_report_s = 60, 1800
        self.shadow_next_report = 1800
        self.sent_on = bool((cfg.get("sentiment") or {}).get("enabled", False))
        self.sent_every = 15 * 60          # 每 15 分钟更新一次情绪分
        self.sent_task = None
        self.sent_next = 0.0
        self.sent_fn = sent_mod.latest_score
        # 多因子关闭时仍每小时在后台采集因子数据（不参与交易），供以后重新评估因子
        self.collect_every = 3600
        self.collect_fn = sent_mod.collect_only
        self.shadow_on = bool(cfg.get("run", {}).get("shadow", True))
        self.shadow = None
        self.feed_factory = None       # 测试时可替换
        self.opt_task = None
        self.opt_check_t = 0.0
        self.opt_fn = autoopt.run_auto
        self.journal = None
        # 网页控制台：状态文件（每秒更新）+ 停止指令文件
        self.ctrl_dir = os.path.join(BASE_DIR, "data", "control")
        self.started_at = time.time()
        self.state = "starting"
        self.start_equity = 0.0
        self.account_pnl = 0.0          # 整个账户权益变化（含转账等，只用于显示）
        self.ledger = Ledger()          # 本策略盈亏（风控用这个）
        self.pending = {}               # 客户端订单号 -> 正在提交 / 结果不确定（超时、断网）、尚未查清的挂单
        self.intents = {}               # 客户端订单号 -> 调仓市价单意图（提交前先存盘，结果查清后才删除）
        self.unsettled = {}             # 已不在挂单列表、但最终成交 / 手续费还没查到的订单
        self.completed = {}             # 终态账务记录：接收晚到的费用，并在 REST 上复核
        self.slot_filled = {}           # 本轮网格中已撤订单的成交量，补单只补该格剩余数量
        self.rebuild = None             # 未完成的网格重建 {target, why, t, tries}：完成前不挂任何新单
        self.rebuild_next = 0.0
        self.review = None              # 需要你核对的原因（持仓对不上 / 状态损坏等）：存在时停止并不再增加风险
        self.mismatch = None            # 持仓与账本不一致的首次发现时间 / 连续次数
        self.cycle = None               # 风险周期 {id, started, tag, start_ms, why}：意外重启后接着用，盈亏不清零
        self.new_cycle = False          # True = 你明确要求开始新的风险周期
        self.keep_cycle = False         # True = 这次停止只是换参数重启，风险周期不结束
        self.state_t = 0.0
        self.run_tag = "g" + format(int(time.time()) % 36 ** 6, "x")    # 订单号前缀：周期标识（6 位）+ 进程标识
        self.cycle_tag = self.run_tag
        self._cid_seq = itertools.count(1)
        self._cid_ok = "client_id" in inspect.signature(okx.place_limit).parameters
        self._mkt_cid_ok = "client_id" in inspect.signature(okx.place_market).parameters and hasattr(okx, "order_info")
        self.cleanup_error = None
        self.exit_reason = None          # stop = 你点了停止；risk = 风控停机；error = 连续出错；interrupted = 被中断；review = 待核对
        self.startup_risk = False        # 恢复时已达硬风控：直接走统一收尾，不进入调仓 / 挂单
        self.funding_t = 0.0
        self.settle_t = 0.0
        self.sig_stop = None            # 收到的终止信号（SIGTERM / SIGINT）：主循环看到后按预定策略收尾
        self.sig_count = 0
        from event_guard import EventGuard
        self.strategy = "grid"
        self.guard = EventGuard(lambda: self.ctrl_dir, okx.mode, getattr(okx, "inst_id", ""), self.strategy)
        self.event_block = None         # 事件保护（protect 模式）正在阻止新增敞口的原因
        self.resume_wait = None         # 事件原因已解除、但还在做恢复前核对（挂单 / 持仓 / 行情 / 硬风控）的开始时间
        self.force_reconcile = False
        self.signal = None              # 最近一次收到的方向信号（含数据截止、模型版本、来源）
        self.last_reconcile = 0.0       # 最近一次和交易所对账成功的时间（订单链路是否正常）
        self.ws_order_err_t = 0.0       # 订单推送最近一次断开的时间

    # ------------------------------------------------------------ 输出
    def info(self, msg):
        if self._status_on:
            print()
            self._status_on = False
        self.log.info(msg)

    def warn_throttled(self, key, msg, every=30):
        t = time.time()
        if t - self._err_t.get(key, 0) >= every:
            self._err_t[key] = t
            self.info(msg)

    # ------------------------------------------------------------ 准备
    def _ctrl(self, name):
        return os.path.join(self.ctrl_dir, f"{name}_{self.okx.mode}_{safe_sym(self.okx.inst_id)}.json")

    def write_status(self):
        """把运行状态写到 data/control/status_{模式}.json，给网页控制台显示。失败不影响交易。"""
        try:
            os.makedirs(self.ctrl_dir, exist_ok=True)
            eng = getattr(self, "eng", None)
            rate, n = eng.gov_rate() if eng else (None, 0)
            cs = getattr(self.okx, "contract_size", 1) or 1
            st = {
                "pid": os.getpid(), "mode": self.okx.mode, "state": self.state, "updated": time.time(),
                "last_reconcile": self.last_reconcile, "reconcile_s": self.reconcile_s,
                "price_time": self.price_time, "ws_order_err_t": self.ws_order_err_t,
                "started": self.started_at, "symbol": getattr(self.okx, "inst_id", ""),
                "price": getattr(self, "price", None), "regime": eng.regime_cn() if eng else "",
                "bias": eng.bias_cn() if eng and self.sent_on else "", "sent_on": self.sent_on,
                "cautious": bool(eng.cautious) if eng else False,
                "gov_rate": rate, "gov_n": n, "pos_contracts": self.pos / cs, "pnl": self.pnl,
                "account_pnl": self.account_pnl, "fees": self.ledger.fees, "funding": self.ledger.funding,
                "pending": len(self.pending), "cleanup_error": self.cleanup_error, "exit_reason": self.exit_reason,
                "intents": len(self.intents), "unsettled": len(self.unsettled), "review": self.review,
                "block": self.risk_block(), "rebuild": (self.rebuild or {}).get("why"),
                "exchange_down_since": getattr(self, "exch_down_since", None),
                "cycle": (self.cycle or {}).get("id"), "cycle_started": (self.cycle or {}).get("started"),
                "signal": self._signal_now(eng),
                "fingerprint": ((self.cycle or {}).get("session") or {}).get("fp"),
                "session": ((self.cycle or {}).get("session") or {}).get("id"),
                "session_started": ((self.cycle or {}).get("session") or {}).get("started"),
                "start_equity": self.start_equity, "fills": self.fills, "orders": len(getattr(self, "orders", {}) or {}),
                "shadow_pnl": self.shadow.pnl() if self.shadow and self.shadow.started else None,
                "shadow_fills": self.shadow.core.acc.fills if self.shadow and self.shadow.started else None,
                "plan": [eng.plan.lower, eng.plan.upper, eng.plan.n] if eng and eng.plan else None,
                "pos_notional": self.pos * (self.price or 0),
                "max_notional": eng.max_notional(self.price) if eng and self.price else None,
            }
            st["strategy"] = self.strategy
            st["events"] = self.guard.status()
            st["code"] = {"exec_version": EXEC_VERSION, "release": RELEASE_ID}      # 升级后逐进程核对版本
            self.status_extra(st)
            tmp = self._ctrl("status") + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(st, f, ensure_ascii=False)
            os.replace(tmp, self._ctrl("status"))
        except Exception:
            pass

    def request_signal_stop(self, name):
        """收到终止信号：只做标记，由主循环按预定策略统一收尾。重复信号不会重复收尾。"""
        self.sig_count += 1
        if self.sig_stop:
            self.log.info(f"再次收到 {name}：正在收尾，请稍候（不会重复撤单 / 平仓）")
            return
        self.sig_stop = name
        self.log.info(f"收到终止信号 {name}：按预定策略收尾（{'撤单并平仓' if self.signal_close() else '撤单，保留持仓'}）")

    def signal_close(self):
        """收到终止信号 / 被中断时是否平仓：config.yaml 的 run.on_signal（cancel = 只撤单保留持仓，默认；close = 平仓）。
        后台运行时不会再在终端里提问。"""
        return str((self.cfg.get("run") or {}).get("on_signal", "cancel")).lower() == "close"

    def _signal_now(self, eng):
        if not eng:
            return None
        sug, exe, why = eng.signal_explain(int(time.time() * 1000))
        return dict(self.signal or {}, suggest=sug, exec=exe, why=why)

    def stop_requested(self):
        """网页控制台点了「停止」：返回 {"close": 是否平仓}，否则 None。"""
        p = self._ctrl("stop")
        if not os.path.exists(p):
            return None
        try:
            with open(p, encoding="utf-8") as f:
                req = json.load(f)
        except Exception:
            req = {}
        try:
            os.remove(p)
        except OSError:
            pass
        return {"close": bool(req.get("close", False)), "keep_cycle": bool(req.get("keep_cycle", False))}

    # ------------------------------------------------------------ 风险周期 / 运行状态（断点续跑）
    def risk_block(self):
        """不能新增风险的原因（None = 可以正常挂单）。所有新挂单都经过这里。"""
        if self.review:
            return f"待核对：{self.review}"
        if getattr(self, "exch_down_since", None):
            return "交易所暂时不可用（系统繁忙 / 维护 / 网络），恢复并完成对账前不挂新单"
        if getattr(self, "tradfi_pause", None):
            return self.tradfi_pause
        if self.rebuild:
            return f"网格重建未完成（{self.rebuild['why']}）"
        if self.intents:
            return f"有 {len(self.intents)} 笔调仓单结果还没确认"
        if self.unsettled:
            return f"有 {len(self.unsettled)} 笔订单的最终成交 / 手续费还没查清"
        if self.mismatch:
            return "交易所持仓和策略账本暂时对不上，核对中"
        return None

    def fail_review(self, msg):
        self.review, self.exit_reason, self.state = msg, "review", "needs_review"
        self.info(f"⛔ 需要你核对：{msg}")
        self.write_status()
        return False

    def load_state(self):
        """读上次的运行状态。没有文件返回 None；损坏 / 品种不符抛 StateError（不静默从头开始）。"""
        p = self._ctrl("state")
        if not os.path.exists(p):
            return None
        try:
            with open(p, encoding="utf-8") as f:
                st = json.load(f)
            Ledger.from_dict(st["ledger"])
            cyc = st["cycle"]
            assert cyc["tag"] and cyc["start_ms"]
        except Exception:
            raise StateError("运行状态文件损坏，无法确认上次的盈亏、挂单和未完成的操作")
        if st.get("version") != STATE_VERSION:
            raise StateError(f"运行状态文件版本不符（{st.get('version')}），可能是新旧版本混用")
        if st.get("symbol") != self.okx.inst_id or st.get("mode") != self.okx.mode:
            raise StateError(f"运行状态文件属于 {st.get('symbol')} {st.get('mode')}，和本次 {self.okx.inst_id} "
                             f"{self.okx.mode} 不符")
        return st

    def save_state(self, force=False, closed=False):
        """保存账本、跟踪中的订单、未确认的操作和风险周期（原子写入）。返回是否保存成功。"""
        if not self.cycle:
            return False
        now = time.time()
        if not force and now - self.state_t < 1:
            return True
        st = {"version": STATE_VERSION, "symbol": self.okx.inst_id, "mode": self.okx.mode, "saved": now,
              "closed": closed, "cycle": self.cycle, "ledger": self.ledger.to_dict(), "fills": self.fills,
              "orders": self.orders, "pending": self.pending, "intents": self.intents, "unsettled": self.unsettled,
              "done": sorted(self.done)[-500:], "completed": self.completed,
              "rebuild": self.rebuild, "review": self.review,
              "rebuilds": list(getattr(getattr(self, "eng", None), "rebuilds", []) or []),
              "fingerprint": strategy_fingerprint(self.cfg), "exit_reason": self.exit_reason,
              "extra": self.extra_state(), "event_guard": self.guard.to_state()}
        try:
            os.makedirs(self.ctrl_dir, exist_ok=True)
            write_json_atomic(self._ctrl("state"), st)
        except Exception as e:
            self.warn_throttled("state", f"⚠️ 运行状态保存失败：{str(e)[:120]}")
            return False
        self.state_t = now
        return True

    def _set_tags(self, cycle_tag):
        self.cycle_tag = cycle_tag
        self.run_tag = cycle_tag + "%03x" % (os.getpid() % 4096)       # 同一周期的不同进程，订单号也不会重复

    def begin_cycle(self, pos_coin, why):
        """开始新的风险周期：账本从当前持仓和价格算起，止损额度重新计算。只在明确需要时调用。"""
        p = self._ctrl("state")
        if os.path.exists(p):           # 留一份上个周期的记录，方便以后核对
            try:
                os.replace(p, p.replace(".json", f"_prev_{datetime.now():%Y%m%d_%H%M%S}.json"))
            except OSError:
                pass
        self.ledger = Ledger()
        self.ledger.start(pos_coin, self.price)
        self.completed.clear()
        self.slot_filled.clear()
        tag = "g%07x" % (int(time.time() * 1000) % 0x10000000)
        self._set_tags(tag)
        self.cycle = {"id": f"{datetime.now():%Y%m%d-%H%M%S}-{tag}", "started": time.time(), "tag": tag,
                      "start_ms": int(time.time() * 1000), "why": why, "fingerprint": strategy_fingerprint(self.cfg)}
        self.info(f"开始新的风险周期（{why}）：本周期盈亏从 0 算起")
        self.update_session()

    def _evidence_ids(self):
        """本次验证会话依据的研究结果（生成时间 + 方法指纹），方便以后追溯。"""
        out = {}
        for kind in ("backtest", "optimize", "factors"):
            try:
                with open(os.path.join(BASE_DIR, "backtest_results", f"latest_{kind}_{safe_sym(self.okx.inst_id)}.json"),
                          encoding="utf-8") as f:
                    d = json.load(f)
                out[kind] = {"created": d.get("created"), "method": d.get("method"), "verdict": d.get("verdict")}
            except Exception:
                out[kind] = None
        return out

    def update_session(self):
        """验证会话：策略指纹或执行版本变了就开始新的会话（风险周期不受影响）。
        自动恢复、同参数重启沿用原会话；模拟盘时长只统计和当前参数一致的会话。"""
        if not self.cycle:
            return
        fp = strategy_fingerprint(self.cfg)
        s = self.cycle.get("session") or {}
        ev = self.guard.identity()
        if s.get("fp") != fp or s.get("code") != EXEC_VERSION or s.get("events") != ev:
            s = {"id": f"s{datetime.now():%m%d%H%M%S}", "fp": fp, "code": EXEC_VERSION, "events": ev, "started": time.time(),
                 "evidence": self._evidence_ids(), "prev": s.get("id")}
            self.cycle["session"] = s
            self.info(f"验证会话 {s['id']}（策略指纹 {fp}）：从现在起的运行记录算作这组参数的证据")
        if self.shadow:
            self.shadow.ident = [s["id"], fp]
        try:                                           # 实际生效的配置（不含密钥），和磁盘上待生效的配置区分开
            write_json_atomic(self._ctrl("running"), {"fingerprint": fp, "session": s["id"], "saved": time.time(),
                                                      "config": {k: v for k, v in self.cfg.items() if k != "api"}})
        except Exception:
            pass
        self.save_state(force=True)

    async def recover(self, st):
        """意外退出后重启：接着上次的风险周期。先查清未确认的操作和旧单的最终成交，再核对持仓，然后才允许挂新单。"""
        initial_slots = dict(self.eng.slots) if getattr(self, "eng", None) is not None else None
        self.ledger = Ledger.from_dict(st["ledger"])
        self.cycle = st["cycle"]
        self._set_tags(self.cycle["tag"])
        self.fills = int(st.get("fills") or 0)
        self.orders = dict(st.get("orders") or {})
        self.unsettled = dict(st.get("unsettled") or {})
        self.completed = dict(st.get("completed") or {})
        self.pending = {c: dict(p, state="unknown") for c, p in (st.get("pending") or {}).items()}
        self.intents = {c: dict(p, state="unknown" if p.get("state") == "submitting" else p.get("state"))
                        for c, p in (st.get("intents") or {}).items()}
        self.done = set(st.get("done") or [])
        if getattr(self, "eng", None) is not None:
            self.eng.rebuilds = list(st.get("rebuilds") or [])
        self.load_extra(st.get("extra") or {})
        self.guard.from_state(st.get("event_guard"), st.get("saved"))   # 重启不丢保护状态，也带回上次核验过的日历
        self.info(f"接着上次的风险周期继续（{self.cycle['id']}），先核对上次留下的订单和持仓……")
        t0 = time.time()
        for _ in range(30):                            # 最多约 90 秒：给交易所时间把结果查得到
            for cid in list(self.intents):
                await self._resolve_intent(cid)
            await self.resolve_pending()
            if (not self.intents and not self.pending) or time.time() - t0 > 90:
                break
            await asyncio.sleep(3)
        if self.intents:
            raise CleanupError(f"有 {len(self.intents)} 笔调仓单查不到结果")
        if self.pending:
            raise CleanupError(f"有 {len(self.pending)} 笔挂单查不清是否下成")
        await self.reset_orders()                      # 撤掉旧单，并补记它们的最终成交和手续费
        await self.refresh_completed(force=True)
        if initial_slots is not None:
            self.eng.slots = initial_slots             # 旧网格成交不改变本次启动刚建好的网格
        self.slot_filled.clear()
        await self._confirmed_position()               # 交易所持仓必须和账本一致
        if strategy_fingerprint(self.cfg) != self.cycle.get("fingerprint"):
            self.info("参数和上次不同：风险周期不变，盈亏和止损额度接着算")
        self.update_session()
        pnl = self.ledger.pnl(self.price)
        lim = float((self.cfg.get("risk") or {}).get("max_loss_usdt") or 0)
        self.info(f"核对完成：本周期盈亏 {pnl:+.2f} USDT" + (f"，止损额度还剩 {lim + pnl:.2f} USDT" if lim else ""))

    async def start_cycle(self):
        """启动时：接着上次没结束的风险周期（先核对），或开始新的风险周期。返回是否可以继续启动。"""
        okx = self.okx
        try:
            saved = self.load_state()
        except StateError as e:
            if not self.new_cycle:
                return self.fail_review(f"{e}。如果确认要从头开始，请在客户端选「开始新的风险周期」再启动")
            saved = None
        self.start_equity = await okx.equity()
        if saved and not saved.get("closed") and not self.new_cycle:
            try:
                await self.recover(saved)
            except (CleanupError, StateError) as e:
                return self.fail_review(f"接着上次的风险周期继续时没有对上账：{e}")
        else:
            try:
                await self.reset_orders()
            except CleanupError as e:
                print(f"❌ 启动前撤单没有完成：{e}。为安全起见不启动，请到欧易 App 检查 {okx.inst_id} 的挂单。")
                return False
            why = "你选择开始新的风险周期" if self.new_cycle else ("上次已正常停止" if saved else "第一次运行")
            if saved:                                  # 风险周期可以重新开始，但没解除的事件保护不能因此被忘掉
                self.guard.from_state(saved.get("event_guard"), saved.get("saved"))
            self.begin_cycle((await okx.position()) * okx.contract_size, why)
        self.start_ms = self.cycle["start_ms"]
        return True

    # 子类（超短周期模式）可覆盖的钩子
    def on_fill_delta(self, q_coin, px, fee_rate_taker):
        """账本每记一笔新增成交就调用一次（q_coin 带方向）。"""

    def extra_state(self):
        return {}

    def status_extra(self, st):
        pass

    def load_extra(self, d):
        pass

    async def prepare(self):
        okx, cfg = self.okx, self.cfg
        try:
            os.remove(self._ctrl("stop"))      # 清掉上次遗留的停止指令
        except OSError:
            pass
        self.write_status()
        await okx.load()
        self.price = await okx.price()
        self.price_time = time.time()
        candles = await okx.closed_candles(self.tf, 200)
        inds = ind_mod.compute(candles, cfg)
        self.last_bar = candles[-1][0] if candles else 0

        self.contracts = okx.coin_to_contracts(float(cfg["grid"].get("usdt_per_grid", 20)) / self.price)
        qty = self.contracts * okx.contract_size
        self.eng = eng = self._new_engine(cfg, qty)
        ev = eng.on_bar(inds[-1] if inds else None)
        self._ind0, self._score0 = (inds[-1] if inds else None), None
        if self.sent_on:
            print("正在下载情绪数据（第一次约需半分钟）……")
            try:
                score, fac = await asyncio.to_thread(self.sent_fn, cfg, True)
                self._score0 = score
                eng.on_sentiment(score, int(time.time() * 1000), self.price)
                self.record_signal(score, fac)
                if score is None:
                    print("  ⚠️ 情绪数据不足，暂时按中性处理")
            except Exception as e:
                print(f"  ⚠️ 情绪数据获取失败，暂时按中性处理：{str(e)[:120]}")
            self.sent_next = time.time() + self.sent_every
        self._fr0 = await okx.funding_rate()
        self.target = eng.build(self.price, self._fr0)
        if ev == "flatten":
            eng.flat_wait = True
        max_notional = check_position_limit(eng, self.price, cfg)

        maker = float(cfg.get("backtest", {}).get("maker_fee", 0.0002))
        print(eng.describe(self.price, okx.coin, self.contracts, maker))
        if eng.flat_wait:
            print("  ⚠️ 当前识别为趋势行情且设置为 flatten：启动后先不挂单，等趋势结束再建网格")
        equity = await okx.equity()
        margin = max_notional / float(cfg.get("leverage", 3))
        print(f"  账户权益：{equity:,.2f} USDT（{self.mode_cn}）")
        print(f"  最坏情况持仓约 {max_notional:,.0f} USDT，需保证金约 {margin:,.0f} USDT")
        if margin > equity:
            print("  ⚠️ 需要的保证金超过账户权益，可能下单失败或爆仓！")
        pos = await okx.position()
        if pos:
            print(f"\n  ⚠️ 账户里 {okx.inst_id} 已有持仓 {pos:+g} 张，程序会把它调整到网格需要的初始持仓。")
        print(f"  ⚠️ 启动时会撤销 {okx.inst_id} 上所有现有挂单。")
        if os.environ.get("OKX_CONSOLE_CONFIRMED") == "1":
            print(f"\n已在客户端确认，在【{self.mode_cn}】启动。")
        elif ask(f"\n确认在【{self.mode_cn}】启动吗？输入 y 回车确认：") != "y":
            print("已取消。")
            return False

        if not await self.start_cycle():
            return False
        self.update_events()                           # 先按恢复的保护状态和当前时间判定，再调仓 / 挂单
        if self.hard_risk_hit():
            # 恢复的旧账本已经达到硬风控：直接走统一收尾，不先调仓 / 挂单
            self.startup_risk = True
            await self.handle_risk()
            self.state = "stopping"
            self.write_status()
            return True
        # 先接管旧账本并核实撤单；旧网格挂单较多时，交易所会拒绝设置杠杆。
        for n in await okx.setup(float(cfg.get("leverage", 3))):
            self.info(n)
        try:
            await self.move_position_to(0 if eng.flat_wait else self.target)
        except CleanupError as e:
            # 持仓没调到位：不铺网格，进入「重建未完成」，主循环里会按退避时间继续尝试
            self.rebuild = {"target": 0 if eng.flat_wait else self.target, "why": "启动时调整持仓", "t": time.time(),
                            "tries": 1}
            self.rebuild_next = time.time() + 5
            self.info(f"⚠️ 启动时调整持仓没有完成：{e}。期间不挂新单，稍后自动重试")
        self.save_state(force=True)
        await self.sync()
        self.last_reconcile = time.time()              # 启动时已经和交易所核对过挂单和持仓
        self.info(f"网格已启动，挂单 {len(self.orders)} 个。按 Ctrl+C 停止")
        self.state = "running"
        self.write_status()
        if self.shadow_on:
            await self.start_shadow(qty)
        return True

    async def start_shadow(self, qty):
        from shadow import Shadow
        try:
            if self.feed_factory:
                feed = self.feed_factory()
            else:
                from exchange import LiveTradeFeed
                feed = LiveTradeFeed(self.okx.inst_id)
            self.shadow = Shadow(self.cfg, qty, self.start_equity, feed, self.info, self.okx.mode)
            await self.shadow.start(self._ind0, self._score0, self._fr0)
            if hasattr(self.okx, "funding_info"):
                _, nxt = await self.okx.funding_info()
                if nxt:
                    self.shadow.next_funding = nxt          # 按交易所真实的下次结算时间
            sess = (self.cycle or {}).get("session") or {}
            self.shadow.ident = [sess.get("id", ""), sess.get("fp", "")]
            self.info(f"影子账户已启动：同时用欧易正式盘的真实成交按保守规则记账，用来估算实盘收益"
                      f"（记录在 {self.shadow.csv_path}）")
        except Exception as e:
            self.shadow = None
            self.info(f"影子账户启动失败（不影响交易）：{str(e)[:120]}")

    # ------------------------------------------------------------ 订单管理
    async def reset_orders(self, attempts=3):
        """撤掉本品种所有挂单，并核实交易所上确实没有挂单了。
        已不在交易所上的订单，先查最终状态、补记成交和手续费，再从本地移除；
        撤不干净或最终成交查不清时抛 CleanupError（剩下的继续跟踪）。"""
        n, left = 0, set()
        for r in self.orders.values():                   # 主动撤的单，被撤掉时不要当成「挂单被拒」
            r["canceling"] = True
            r.setdefault("cancel_t", time.time())
        for k in range(attempts):
            n += await self.okx.cancel_all()
            await asyncio.sleep(0.3 * (k + 1))
            left = await self.okx.open_order_ids()
            if not left:
                break
        now = time.time()
        for oid in list(self.orders):
            if oid in left:
                self.orders[oid]["canceling"] = True
                self.orders[oid].setdefault("cancel_t", now)
            else:
                await self._settle(oid)
        for oid in left - set(self.orders):      # 交易所上撤不掉、本地又不认识的单：记下来继续撤
            self.orders[oid] = {"i": -1, "side": "", "ver": -1, "canceling": True, "t": now, "cancel_t": now,
                                "filled": 0.0, "fee": 0.0, "cost": 0.0}
        if left:
            raise CleanupError(f"交易所上还有 {len(left)} 个挂单没撤掉")
        if self.orders or self.unsettled:
            raise CleanupError(f"有 {len(self.orders) + len(self.unsettled)} 笔订单的最终成交还没查清")
        return n

    async def _settle(self, oid):
        """订单已不在挂单列表（成交或已撤）：查最终状态，补记成交和手续费后再移除。
        查不到时转入 unsettled，之后每次对账再查；返回是否已查清。"""
        r = self.orders.get(oid) or self.unsettled.get(oid)
        if r is None:
            return True
        try:
            info = await self._order_info(oid)
        except ccxt.OrderNotFound:
            info = None
            r["miss"] = r.get("miss", 0) + 1
            info = await self._settle_from_fills(oid, r)
        except Exception:
            info = None
        if info and info.get("status") == "open":          # 列表和详情短暂不一致：还在挂着，继续跟踪
            self.unsettled.pop(oid, None)
            self.orders[oid] = r
            return False
        if info and info.get("status") in TERMINAL:
            self.unsettled.pop(oid, None)
            self.orders[oid] = r
            self.on_order(oid, info.get("status"), info, book_pos=False)
            self.orders.pop(oid, None)
            return True
        self.orders.pop(oid, None)
        self.unsettled[oid] = r
        if r.get("miss", 0) >= 10 and not self.review:
            self.review = f"订单 {oid} 多次查不到最终成交，无法确认账本是否完整"
        return False

    ORDER_FORGET_S = 3 * 3600

    async def _settle_from_fills(self, oid, r):
        """订单详情查不到：欧易只保留「撤销且没成交」的订单约 2 小时。挂出超过 ORDER_FORGET_S 的旧单（停机前留下的）
        改按成交历史（保留 3 个月）定案：有成交按成交记，没有成交 = 撤销、零成交。挂单列表里已经没有它（调用前已核实）。
        11-14 BTC 的旧单在 18:58 被撤，之后恢复时这些单都查不到详情。"""
        if not hasattr(self.okx, "order_fills") or time.time() - r.get("t", time.time()) < self.ORDER_FORGET_S:
            return None
        try:
            f = await self.okx.order_fills(oid)
        except Exception:
            return None
        amt = float(r.get("amount") or self.contracts or 0)
        r["settled_by"] = "成交历史"
        self.info(f"订单 {oid} 的详情已查不到（欧易只保留撤销未成交的订单约 2 小时），按成交历史定案："
                  f"成交 {f['filled']:g} 张、手续费 {f['fee']:.6g}")
        return {"id": oid, "status": "closed" if amt and f["filled"] >= amt - 1e-9 else "canceled",
                "filled": f["filled"], "average": f["average"], "fee": f["fee"]}

    async def settle_unsettled(self):
        for oid in list(self.unsettled):
            await self._settle(oid)

    async def _clear_and_move(self, target, why=""):
        """运行中重建网格：撤单 → 查清旧单最终成交 → 核对并调整持仓，全部完成才恢复挂单。
        没完成时保持「重建未完成」状态，期间不挂任何新单，主循环按退避时间继续尝试。返回是否完成。"""
        self.rebuild = {"target": target, "why": why or "重建网格", "t": time.time(), "tries": 0}
        self.save_state(force=True)
        return await self._retry_rebuild(force=True)

    async def _retry_rebuild(self, force=False):
        rb = self.rebuild
        if not rb:
            return True
        if not force and time.time() < self.rebuild_next:
            return False
        rb["tries"] += 1
        try:
            for cid in list(self.intents):
                await self._resolve_intent(cid)
            n = await self._cancel_stuck_intents()
            if n:
                # 撤掉挂满 60 秒的调仓单并查到终态 = 有进展：重新计次，下一笔从短退避开始（否则 8 次上限里
                # 只够撤 2 次）。另设上限：连续 STUCK_MAX_CANCELS 笔都挂满不成交，就停下等核对
                rb["stuck_cancels"] = rb.get("stuck_cancels", 0) + n
                rb["tries"] = 1
                if rb["stuck_cancels"] >= self.STUCK_MAX_CANCELS and not self.review:
                    self.review = (f"{rb['why']}：调仓市价单连续 {rb['stuck_cancels']} 笔挂满 {self.STUCK_MARKET_S} 秒都没成交，"
                                   f"已撤掉，停下来等你核对（盘口可能太薄或触发价格保护）")
                    raise CleanupError(self.review)
            if self.intents:
                raise CleanupError("调仓单仍在成交或结果未确认，等待终态，不撤掉它也不重复下单")
            await self.reset_orders()
            await self.resolve_pending()
            if self.pending:
                raise CleanupError(f"还有 {len(self.pending)} 笔挂单查不清是否下成")
            await self.move_position_to(rb["target"])
        except Exception as e:
            if isinstance(e, EventBlocked):
                rb["tries"] -= 1                               # 事件保护造成的等待不算失败
            if rb["tries"] >= 8 and not self.review:
                # 不无限重试：连续多次做不完就停下来，交给你核对（停止时只撤单、保留持仓）
                self.review = f"{rb['why']}连续 {rb['tries']} 次没有完成（最后一次：{str(e)[:120]}）"
            wait = 15 if isinstance(e, EventBlocked) else min(5 * rb["tries"], 60)
            self.rebuild_next = time.time() + wait
            self.warn_throttled("rebuild", f"⚠️ {rb['why']}没有完成：{str(e)[:150]}。期间不挂新单，{wait} 秒后自动重试；"
                                           f"如果持续出现，请到欧易 App 检查", every=30)
            self.save_state(force=True)
            return False
        self.rebuild = None
        self.slot_filled.clear()
        self.need_sync = True
        if rb["tries"] > 1:
            self.info(f"✅ {rb['why']}已完成，恢复挂单")
        self.save_state(force=True)
        return True

    def _min_lot(self):
        return float(getattr(self.okx, "min_contracts", 0) or 0)

    def _tol(self):
        return max(self._min_lot() / 2, 1e-9)

    async def _confirmed_position(self, polls=4):
        """读交易所持仓（张），并要求和策略账本一致；推送 / 快照有延迟时多等几次。
        对不上就抛 CleanupError：不靠市价单去猜测修正。"""
        cs, cur = self.okx.contract_size, 0.0
        for k in range(polls):
            cur = await self.okx.position()
            if abs(cur * cs - self.ledger.pos) <= self._tol() * cs:
                return cur
            if k < polls - 1:
                await asyncio.sleep(0.5 * (k + 1))
        raise CleanupError(f"交易所持仓 {cur:+g} 张和策略账本 {self.ledger.pos / cs:+g} 张对不上"
                           f"（可能是成交还没同步，或账户里有手动交易），暂不调整持仓")

    async def move_position_to(self, target_coin, tries=4):
        """把持仓调整到目标值，并以交易所真实持仓核实。
        减仓一律用「只减仓」市价单；需要反向时先平到 0 再开。每笔调仓单先存盘再提交，
        结果不确定（超时 / 断网）时按客户端订单号查清，查清前绝不再下第二笔。没到位抛 CleanupError。"""
        okx = self.okx
        cs = okx.contract_size
        target = okx.round_contracts(abs(target_coin) / cs) * (1 if target_coin >= 0 else -1)
        tol = self._tol()
        self.update_events()                               # 按此刻的时间判定保护（不用主循环里的旧结果）
        for cid in list(self.intents):
            await self._resolve_intent(cid)
        if self.intents:
            raise CleanupError(f"有 {len(self.intents)} 笔调仓单结果还没确认（可能已经成交），为避免重复下单暂不调整")
        cur = await self._confirmed_position()
        want = target
        if self.event_block and (abs(target) > abs(cur) + tol or target * cur < 0):
            target = 0.0 if target * cur < 0 else cur          # 事件保护：只允许减仓，不加仓、不反向开仓
        for _ in range(tries):
            d = target - cur
            if abs(d) < tol:
                break
            if cur and (target == 0 or (target > 0) != (cur > 0) or abs(target) < abs(cur)):
                side, reduce = ("sell" if cur > 0 else "buy"), True
                amt = okx.round_contracts(min(abs(d), abs(cur)))
            else:
                side, reduce = ("buy" if d > 0 else "sell"), False
                amt = okx.round_contracts(abs(d))
            if amt <= 0:
                break
            try:
                filled = await self._market(side, amt, reduce)
            except CleanupError:
                raise
            except Exception as e:                         # 交易所明确拒绝：这笔没有执行
                self.warn_throttled("mkt", f"调整持仓的市价单被拒绝：{str(e)[:120]}，重新核对持仓", every=5)
                filled = 0.0
            if filled is None:
                live = any(x.get("live_seen") for x in self.intents.values())
                raise CleanupError("市价调仓单在交易所挂着没有成交（流动性不足或价格保护），会先撤掉再重试"
                                   if live else "调仓单结果还没确认（可能已经成交），查清之前不再下单")
            if filled > 0:
                self.info(f"市价{'买入' if side == 'buy' else '卖出'} {filled:g} 张{'（只减仓）' if reduce else ''}，调整持仓")
            await asyncio.sleep(0.5)
            cur = await self._confirmed_position()
        self.pos = cur * cs
        if abs(target - cur) >= tol:
            raise CleanupError(f"持仓调整没有完成：目标 {target:+g} 张，交易所实际 {cur:+g} 张")
        if abs(want - target) >= tol:
            raise EventBlocked(f"{self.event_block}：持仓先停在 {cur:+g} 张，保护解除后再调到 {want:+g} 张")

    async def _market(self, side, amt, reduce):
        """提交一笔调仓市价单：先把意图（客户端订单号、方向、数量）存盘再提交。
        返回实际成交张数；None = 结果还不确定（意图保留，之后继续查，查清前不会再提交）。"""
        okx = self.okx
        if not reduce and not self.within_position_limit(side, amt):
            raise CleanupError("调仓会超过最大持仓上限，暂不增加仓位")
        if not reduce:
            self.update_events()
            if self.event_block and self.adds_exposure(side, amt):
                raise EventBlocked(f"{self.event_block}：这笔调仓会增加敞口，暂不提交")
        if not self._mkt_cid_ok:                          # 旧接口（测试用假交易所）：没有订单号可查
            await okx.place_market(side, amt, reduce_only=reduce)
            r = {"i": -2, "side": side, "filled": 0.0, "fee": 0.0, "cost": 0.0, "market": True}
            self._apply_fill(None, r, amt, None, book_pos=False)
            return amt
        cid = f"{self.run_tag}m{next(self._cid_seq)}"[:32]
        self.intents[cid] = {"side": side, "amt": amt, "reduce": reduce, "t": time.time(), "state": "submitting",
                             "miss": 0, "oid": None, "pos_before": self.ledger.pos}
        if not self.save_state(force=True):
            self.intents.pop(cid, None)
            raise CleanupError("运行状态保存失败，为了出问题后能查清，暂不提交调仓单")
        if not reduce:                                    # 意图落盘（fsync）可能跨过保护边界：提交前按此刻时间再判定一次
            self.update_events()
            if self.event_block:
                mine = self.intents.pop(cid)              # 判定时不把这笔自己算进在途占用
                adds = self.adds_exposure(side, amt)
                self.intents[cid] = mine
                if adds:
                    self.intents.pop(cid, None)           # 还没提交：撤销意图，不会被当成结果不明的订单，也不占额度
                    self.save_state(force=True)
                    raise EventBlocked(f"{self.event_block}：这笔调仓会增加敞口，暂不提交")
        try:
            oid = await okx.place_market(side, amt, reduce_only=reduce, client_id=cid)
        except ccxt.RateLimitExceeded:
            self.intents.pop(cid, None)                     # 被限频明确拒绝：没有执行
            self.save_state(force=True)
            raise
        except ccxt.NetworkError as e:
            self.intents[cid]["state"] = "unknown"
            self.save_state(force=True)
            self.info(f"调仓单结果不确定（{type(e).__name__}），先按订单号 {cid} 查清，不会重复下单")
            return await self._resolve_intent(cid, polls=3)
        except Exception:
            self.intents.pop(cid, None)
            self.save_state(force=True)
            raise
        self.intents[cid].update(oid=oid, state="submitted")
        return await self._resolve_intent(cid, polls=5)

    STUCK_MARKET_S = 60
    STUCK_MAX_CANCELS = 5

    async def _cancel_stuck_intents(self):
        """调仓市价单提交超过 STUCK_MARKET_S 秒还在交易所挂着（模拟盘盘口薄 / 价格保护，见 11-07 OP）：主动撤掉，
        再按订单号查到终态才移除意图。刚提交、可能还在慢慢成交的不撤。撤单只是请求：查不到终态就继续保留意图
        （不重复下单）；撤之前已经部分成交的照常记账。返回撤掉并查到终态的笔数。"""
        n = 0
        for cid, it in list(self.intents.items()):
            if not it.get("live_seen") or not it.get("oid") or time.time() - it.get("t", 0) < self.STUCK_MARKET_S:
                continue
            it["cancel_req"] = time.time()
            self.save_state(force=True)
            if await self.okx.cancel(it["oid"]):
                await self._resolve_intent(cid, polls=3)
                n += cid not in self.intents
        return n

    async def _resolve_intent(self, cid, polls=1):
        """按订单号 / 客户端订单号查调仓单的最终结果并记账。查清返回成交张数，没查清返回 None。
        只有多次、跨越 60 秒以上都查不到，而且持仓也没变，才认定这笔没有执行。"""
        it = self.intents.get(cid)
        if it is None:
            return 0.0
        for k in range(polls):
            try:
                info = await self.okx.order_info(it["oid"]) if it.get("oid") else \
                    await self.okx.order_info(client_id=cid)
            except ccxt.OrderNotFound:
                info = None
                it["miss"] = it.get("miss", 0) + 1
            except Exception:
                info = None
            if info and info.get("status") == "open" and k == polls - 1:
                it["live_seen"] = it.get("live_seen", 0) + 1     # 市价单在交易所挂着没成交（流动性 / 价格保护）
            if info:
                filled = self._book_intent(cid, info, book_pos=False)
                if filled is not None:
                    return filled
            if k < polls - 1:
                await asyncio.sleep(0.5 * (k + 1))
        if it.get("state") == "unknown" and it.get("miss", 0) >= 3 and time.time() - it["t"] >= 60:
            pos = (await self.okx.position()) * self.okx.contract_size
            if abs(pos - it.get("pos_before", self.ledger.pos)) <= self._tol() * self.okx.contract_size:
                self.intents.pop(cid, None)
                self.save_state(force=True)
                self.info(f"调仓单 {cid} 多次查询都不存在、持仓也没变：确认没有执行")
                return 0.0
        self.save_state(force=True)
        return None

    def _intent_id(self, oid, client_id=None):
        return next((cid for cid, it in self.intents.items()
                     if (oid and it.get("oid") == oid) or (client_id and cid == client_id)), None)

    def _book_intent(self, cid, info, book_pos):
        """调仓单的部分成交和终态共用累计账务，结果未终结前保留意图。"""
        it = self.intents.get(cid)
        if it is None:
            return None
        it.update(state="submitted", miss=0)   # 已确认存在的订单，之后查不到也不能推断为“从未执行”
        oid = info.get("id") or it.get("oid")
        if oid:
            it["oid"] = oid
        # 兼容旧版本曾将调仓单误认成网格单的记录，接续已记成交，不能再记一次。
        legacy = self.orders.pop(oid, None) or self.unsettled.pop(oid, None)
        if "accounted" not in it:
            it["accounted"] = legacy or {"filled": 0.0, "fee": 0.0, "cost": 0.0}
        r = it["accounted"]
        r.update(i=-2, side=it["side"], market=True, amount=it["amt"])
        if info.get("filled") is not None:
            self._apply_fill(oid, r, info["filled"], info, book_pos)
        terminal = info.get("status") in TERMINAL
        if terminal:
            if oid:
                self._remember_completed(oid, r)
            self.intents.pop(cid, None)
        self.save_state(force=True)
        return float(r.get("filled", 0)) if terminal else None

    def _new_cid(self, ver, i):
        # 版本号现在是 13 位毫秒数：只放后 4 位（订单号靠序号保证不重复），否则加上运行标签会超过 32 位被截掉序号
        return f"{self.run_tag}v{max(ver, 0) % 10000}i{i}n{next(self._cid_seq)}"[:32]

    def _track(self, oid, i, side, ver, price=None, cid=None, amount=None, base_filled=0.0):
        self.orders[oid] = {"i": i, "side": side, "ver": ver, "canceling": False, "t": time.time(),
                            "filled": 0.0, "fee": 0.0, "cost": 0.0, "price": price, "cid": cid,
                            "amount": self.contracts if amount is None else amount, "base_filled": base_filled}

    def tradfi_action(self):
        """美股永续：此刻按休市规则、人工录入的股票事件、欧易公布的合约参数变更，应该怎么做（tradfi.action）"""
        import tradfi
        now = time.time()
        if now - self._tf_events_t > 60:                      # 股票事件文件每分钟重读一次（你在页面上改了马上生效）
            self._tf_events = tradfi.load_events(tradfi.events_path(self.ctrl_dir))
            self._tf_events_t = now
        try:
            return tradfi.action(int(now * 1000), self.cfg, self._tf_events, getattr(self.okx, "inst_id", None), self._upc)
        except Exception as e:                                # 判定出错：保守按「不加仓」
            self.warn_throttled("tradfi", f"美股时段判定出错：{str(e)[:120]}")
            return "no_add", "时段判定出错，保守处理：不加仓"

    def _ct_change_near(self):
        """有面值 / 乘数变更在 24 小时内生效（或刚生效不到 24 小时）"""
        now = time.time() * 1000
        for u in self._upc:
            try:
                if u.get("param") in ("ctVal", "ctMult") and abs(now - int(u.get("effTime") or 0)) < 24 * 3_600_000:
                    return True
            except ValueError:
                continue
        return False

    async def refresh_upc(self):
        """欧易即将生效的合约参数变更（upcChg；拆股 / 合股时面值会变）：平时每 6 小时、面值变更前后 24 小时内每 10 分钟
        重新读一次合约信息。读到的合约面值和启动时不同 → 停下（待核对），写明需要按新规格重启：持仓换算、调仓、对账都用
        启动时读到的面值，在旧面值下继续交易会算错持仓（2026-11-17 复核）"""
        if getattr(self, "asset", "crypto") != "stock":
            return
        every = 600 if self._ct_change_near() else 6 * 3600
        if time.time() - self._upc_t < every:
            return
        self._upc_t = time.time()
        try:
            ex = getattr(self.okx, "ex", None)
            if ex is None:
                return
            await ex.load_markets(True)
            m = ex.market(self.okx.symbol)
            self._upc = list((m.get("info") or {}).get("upcChg") or [])
            new_cs = float(m.get("contractSize") or 0)
            old_cs = float(getattr(self.okx, "contract_size", 0) or 0)
            if new_cs and old_cs and abs(new_cs - old_cs) > 1e-12 * max(1.0, old_cs) and not self.review:
                self.review = (f"合约面值已变更（1 张 = {old_cs:g} → {new_cs:g}，多半是拆股 / 合股）：需要按新规格重启。"
                               f"请先到欧易 App 核对持仓，再在客户端重新启动（网格会按新价格和新面值重建）")
        except Exception as e:
            self.warn_throttled("upc", f"合约参数变更读取失败（下次再试）：{str(e)[:100]}", every=3600)

    def update_events(self):
        """按此刻的时间判定事件保护（本地快照每 2 秒读一次，不联网；时间每次都重新算）。
        主循环、启动调仓前、每笔新挂单 / 加仓市价单提交前都会调用。protect 模式开始保护时马上同步一次挂单。
        事件原因解除后不立刻恢复：先等挂单结果都查清、完成一次完整对账、行情新鲜、没有触发硬风控。"""
        try:
            blk = self.guard.update()
        except Exception as e:                                # 判定本身出错：按当前策略（不是上一次的模式）属于 protect 就保守暂停
            blk = "事件保护判定出错，暂停新增敞口" if self.guard.protect_scope() else None
            self.warn_throttled("guard", f"事件保护判定出错：{str(e)[:120]}")
        if self.cycle and ((self.cycle.get("session") or {}).get("events") != self.guard.identity()):
            self.update_session()                     # 事件保护开 / 关会改变执行行为：开始新的验证会话（风险周期不变）
        sig = json.dumps([self.guard.mode, sorted(self.guard.active), sorted(self.guard.tracked),
                          self.guard.downtime is None])          # 停机段补判完也马上落盘
        if self.cycle and sig != getattr(self, "_guard_saved", None):
            # 保护状态变了（进入 / 解除窗口、转为等待、记住的事件变化）：马上落盘，不等主循环的周期保存，
            # 否则转换后、周期保存前崩溃，重启时就不知道保护已生效。保存失败：protect 范围暂停新增敞口，下次再试
            if self.save_state(force=True):
                self._guard_saved = sig
            elif self.guard.protect_scope():
                blk = blk or "事件保护状态没能保存到磁盘，暂停新增敞口（保存成功后继续判断）"
        if getattr(self, "asset", "crypto") == "stock":
            act, why = self.tradfi_action()
            self.tradfi_why = why
            pause = why if act == "pause" else None
            if pause != self.tradfi_pause:
                if pause:
                    self.info(f"⏸ {pause}：暂停挂新单（已有挂单保留，止损、对账照常）")
                elif self.tradfi_pause:
                    self.info("▶️ 美股暂停条件解除，恢复挂单")
                self.tradfi_pause = pause
                self.need_sync = True
            if act == "no_add" and not blk:
                blk = why                                 # 和事件保护同一条路径：只减仓、撤掉会加仓的挂单
                self._blk_src = "tradfi"
            elif blk:
                self._blk_src = "event"
        if blk:
            self.resume_wait = None
        else:
            if self.event_block and self.resume_wait is None:
                self.resume_wait = time.time()
                self.force_reconcile = True
            if self.resume_wait is not None:
                why = self.resume_unmet()
                if why:
                    blk = f"事件保护解除前核对中：{why}"
                else:
                    self.resume_wait = None
        if blk != self.event_block:
            if blk and not blk.startswith("事件保护解除前核对中"):
                self.info(f"🛡️ {blk}：停止新增敞口，撤掉会增加敞口的挂单（止损、对账、减仓照常）")
            elif blk:
                self.warn_throttled("resume_wait", f"⏳ {blk}（期间仍不新增敞口）", every=30)
            elif self.event_block:
                if getattr(self, "_blk_src", "event") == "tradfi":
                    self.info("✅ 美股休市 / 股票事件的只减仓结束：挂单 / 持仓已对账，恢复正常挂单")
                else:
                    self.info("✅ 事件保护解除：窗口已过、本次结果已通过校验，挂单 / 持仓已对账，恢复正常挂单")
            self.event_block = blk
            self.need_sync = True
        return self.event_block

    def resume_unmet(self):
        """事件保护解除后、恢复新增敞口前还没满足的条件（None = 都满足）。"""
        if self.pending:
            return f"有 {len(self.pending)} 笔挂单结果还没查清"
        canceling = [o for o, r in self.orders.items() if r.get("canceling")]
        if canceling:                                         # 保护期间撤的单还没确认终态：仍可能成交，先等撤单 / 成交查清
            return f"有 {len(canceling)} 张撤单还没确认（对账会继续撤并补记成交）"
        rb = self.risk_block()
        if rb:
            return rb
        if self.last_reconcile < self.resume_wait:
            return "等待一次完整的挂单 / 持仓对账"
        if time.time() - self.price_time > 30:
            return "行情超过 30 秒没更新"
        if self.hard_risk_hit():
            return "已经达到风控止损 / 止盈条件"
        return None

    def _left(self, r):
        return max(0.0, float(r.get("amount", r.get("qty", self.contracts)) or 0) - float(r.get("filled", 0) or 0))

    def exposure_cancels(self, oids):
        """保护期间要撤的挂单：所有加仓方向的单；减仓方向的单按离现价由近到远累计，超过已确认持仓的部分也撤（防止反向开仓）。
        撤单还没确认的同向单、结果不明的同向挂单仍可能成交，先占用减仓额度。"""
        pos, cs, out = self.ledger.pos, self.okx.contract_size, []
        reduce_side = "sell" if pos > 0 else "buy" if pos < 0 else None
        room = abs(pos)
        room -= sum(self._left(r) for r in self.orders.values() if r.get("side") == reduce_side and r.get("canceling")) * cs
        room -= sum(float(p.get("amount", self.contracts) or 0) for p in self.pending.values()
                    if p.get("side") == reduce_side) * cs
        rows = sorted((o for o in oids if o in self.orders), key=lambda o: abs((self.orders[o].get("price") or self.price)
                                                                              - self.price))
        for oid in rows:
            r = self.orders[oid]
            amt = (float(r.get("amount", r.get("qty", self.contracts)) or 0) - float(r.get("filled", 0) or 0)) * cs
            if r.get("side") == reduce_side and amt <= room + 1e-12:
                room -= amt
                continue
            out.append(oid)
        return out

    def adds_exposure(self, side, amount):
        """这笔单（连同同方向在途 / 未确认的单）全部成交后，持仓绝对值会变大或反向 → 算增加敞口。"""
        cs = self.okx.contract_size
        # 撤单请求发出 ≠ 已撤掉：确认终态之前，canceling 的单同样可能成交，必须算进在途
        inflight = sum(self._left(r) for r in self.orders.values() if r.get("side") == side)
        inflight += sum(float(p.get("amount", self.contracts) or 0) for p in self.pending.values() if p.get("side") == side)
        pos = self.ledger.pos
        worst = pos + (1 if side == "buy" else -1) * (inflight + amount) * cs
        return abs(worst) > abs(pos) + 1e-12 or worst * pos < -1e-18

    def within_position_limit(self, side, amount, price=None):
        """同方向所有挂单都成交后的敞口也要受限；已超限时仍允许减仓。"""
        limit = float((self.cfg.get("risk") or {}).get("max_position_usdt") or 0)
        if not limit:
            return True
        remaining = amount
        valuation = max(self.price, price or self.price)
        for r in self.orders.values():
            if r.get("side") == side:
                remaining += max(0.0, float(r.get("amount", self.contracts)) - float(r.get("filled", 0)))
                valuation = max(valuation, r.get("price") or self.price)
        remaining += sum(float(p.get("amount", self.contracts)) for p in self.pending.values()
                         if p.get("side") == side)
        valuation = max([valuation] + [p.get("price") or self.price for p in self.pending.values()
                                       if p.get("side") == side])
        pos = self.ledger.pos
        worst = pos + (1 if side == "buy" else -1) * remaining * self.okx.contract_size
        reducing = worst * pos >= 0 and abs(worst) <= abs(pos) + 1e-12
        return abs(worst) * valuation <= limit + 1e-9 or reducing

    async def _place(self, i, side, ver):
        """挂一笔网格单：这一格之前部分成交过的，只补剩余数量。"""
        lv = self.eng.plan.levels[i]
        base_filled = self.slot_filled.get((ver, i, side), 0.0)
        amount = self.okx.round_contracts(max(0.0, self.contracts - base_filled))
        await self._submit_limit(i, side, ver, lv, amount, base_filled)

    async def _submit_limit(self, i, side, ver, lv, qty, base_filled=0.0):
        """所有新挂单的唯一入口：重建未完成 / 有未确认操作 / 待核对时一律不挂。
        先登记客户端订单号（pending），结果不确定时按订单号查清，查清前这一格不重下。
        提交前按此刻的时间重新判定事件保护；保护期间允许的减仓单带「只减仓」，交易所也不会让它反向开仓。"""
        self.update_events()
        if self.risk_block():
            return None
        amount = qty
        if amount <= 0 or amount < self._min_lot():
            return None
        if not self.within_position_limit(side, amount, lv):
            self.warn_throttled("position_limit", "已达到最大持仓上限，暂停会增加敞口的挂单")
            return None
        reduce_only = False
        if self.event_block:
            if self.adds_exposure(side, amount):
                self.warn_throttled("event_block", f"{self.event_block}：这笔挂单会增加敞口，暂不提交", every=60)
                return None
            reduce_only = self._ro_ok()
        cid = self._new_cid(ver, i)
        if self._cid_ok:
            self.pending[cid] = {"i": i, "side": side, "ver": ver, "t": time.time(), "price": lv,
                                 "state": "submitting", "miss": 0, "amount": amount, "base_filled": base_filled,
                                 "guard_version": self.guard.version}
            if not self.save_state(force=True):
                self.pending.pop(cid, None)
                self.warn_throttled("place_state", "运行状态保存失败，暂不提交新的挂单")
                return None
            # 意图落盘（fsync）可能跨过保护边界：真正提交前按此刻时间再判定一次
            self.update_events()
            if self.event_block and not reduce_only:
                mine = self.pending.pop(cid)              # 判定时不把这笔自己算进在途占用（否则减仓单会被自己挡住）
                adds = self.adds_exposure(side, amount)
                self.pending[cid] = mine
                if adds:
                    self.pending.pop(cid, None)           # 还没提交：撤销意图，不当成结果不明的订单，也不占额度
                    self.save_state(force=True)
                    self.warn_throttled("event_block", f"{self.event_block}：这笔挂单会增加敞口，暂不提交", every=60)
                    return None
                reduce_only = self._ro_ok()
        try:
            kw = {"reduce_only": True} if reduce_only else {}
            if self._cid_ok:
                oid = await self.okx.place_limit(side, amount, lv, client_id=cid, **kw)
            else:
                oid = await self.okx.place_limit(side, amount, lv, **kw)
            self.pending.pop(cid, None)
            self._track(oid, i, side, ver, lv, cid, amount, base_filled)
            self.orders[oid]["qty"] = amount
            return oid
        except ccxt.InsufficientFunds:
            self.pending.pop(cid, None)
            self.fail_until[(ver, i)] = time.time() + 15
            self.warn_throttled("funds", "保证金不足，部分挂单暂时挂不上，稍后重试")
        except ccxt.RateLimitExceeded:
            self.pending.pop(cid, None)
            self.fail_until[(ver, i)] = time.time() + 5
            self.warn_throttled("rate", "下单太频繁被交易所限频，稍后重试")
        except ccxt.NetworkError as e:
            # 超时 / 断网：交易所可能已经受理了这笔单。查清楚之前，这一格不再重下
            if self._cid_ok:
                self.pending[cid]["state"] = "unknown"
            else:
                self.fail_until[(ver, i)] = time.time() + 10
            self.warn_throttled("place", f"下单结果不确定（{type(e).__name__}），核实后再决定是否重下")
        except Exception as e:
            self.pending.pop(cid, None)
            self.fail_until[(ver, i)] = time.time() + 10
            self.warn_throttled("place", f"下单失败，稍后重试：{str(e)[:150]}")
        self.save_state(force=True)

    def _ro_ok(self):
        """交易所接口支持限价单「只减仓」参数吗（测试用的假交易所可能不支持）。"""
        try:
            return "reduce_only" in inspect.signature(self.okx.place_limit).parameters
        except (TypeError, ValueError):
            return False

    async def resolve_pending(self):
        """按客户端订单号查清结果不确定的挂单：查到就接管（并补记成交）。
        短暂查不到不算没下成：至少 3 次、跨越 60 秒都查不到，才确认没有下成、允许这一格重下。"""
        if not self.pending or not hasattr(self.okx, "order_info"):
            return
        for cid, p in list(self.pending.items()):
            if p.get("state") == "submitting":           # 本进程正在提交，等它返回
                continue
            try:
                info = await self.okx.order_info(client_id=cid)
            except ccxt.OrderNotFound:
                p["miss"] = p.get("miss", 0) + 1
                if p["miss"] >= 3 and time.time() - p["t"] >= 60:
                    self.pending.pop(cid, None)
                    self.info(f"挂单 {cid} 多次查询都不存在：确认没有下成，这一格可以重新挂")
                continue
            except Exception:
                continue
            self.pending.pop(cid, None)
            self._track(info["id"], p["i"], p["side"], p["ver"], p.get("price"), cid,
                        p.get("amount"), p.get("base_filled", 0.0))
            if info.get("status") != "open":
                self.on_order(info["id"], info.get("status"), info)
            elif info.get("filled"):
                self._apply_fill(info["id"], self.orders[info["id"]], info["filled"], info, book_pos=True)
            self.need_sync = True

    async def sync(self):
        """让交易所上的挂单 = 策略引擎想要的挂单。重建未完成时先把重建做完，做不完就不挂新单。"""
        self.need_sync = False
        if self.rebuild and not await self._retry_rebuild():
            return
        if (self.unsettled or self.intents) and time.time() - self.settle_t >= 3:
            self.settle_t = time.time()
            await self.settle_unsettled()
            for cid in list(self.intents):
                await self._resolve_intent(cid)
        eng = self.eng
        want = eng.desired(self.pos, self.price)
        ver = eng.plan.version if eng.plan else -1
        self.slot_filled = {k: v for k, v in self.slot_filled.items() if k[0] == ver}
        live, cancel = {}, []
        busy = {p["i"] for p in self.pending.values() if p["ver"] == ver}
        for oid, r in self.orders.items():
            if r["canceling"]:
                if r["ver"] == ver:
                    busy.add(r["i"])                       # 旧单还没确认撤掉：这一格先不补，避免重复敞口
                continue
            if r["ver"] != ver or want.get(r["i"]) != r["side"] or r["i"] in live:
                cancel.append(oid)
            else:
                live[r["i"]] = oid
        now = time.time()
        place = [] if self.risk_block() else \
            [(i, s) for i, s in want.items() if i not in live and i not in busy and self.fail_until.get((ver, i), 0) <= now]
        if self.event_block:
            cancel += self.exposure_cancels([o for o in live.values()])
            place = []                                     # 保护期间不补网格单（减仓用已有挂单 / 市价只减仓完成）
        if cancel:
            for oid in cancel:
                self.orders[oid]["canceling"] = True
                self.orders[oid]["cancel_t"] = now
            # 撤单请求被受理 ≠ 已撤掉：等推送或对账确认终态（并补记可能的成交）后才移除
            await asyncio.gather(*(self.okx.cancel(o) for o in cancel))
        if place:
            sem = asyncio.Semaphore(10)

            async def one(i, s):
                async with sem:
                    await self._place(i, s, ver)
            await asyncio.gather(*(one(i, s) for i, s in place))
            self.save_state(force=True)

    def _apply_fill(self, oid, r, filled, info, book_pos):
        """按「累计成交量 / 累计成交金额 / 累计手续费」的新增部分记账：
        部分成交、重复推送、乱序推送、手续费晚到都不会重复或漏记。"""
        if r.get("side") not in ("buy", "sell"):
            return
        info = info or {}
        cs = self.okx.contract_size
        sgn = 1 if r["side"] == "buy" else -1
        filled = float(filled)
        prev = float(r.get("filled", 0.0))
        d = filled - prev
        px = None
        if d > 1e-12:
            avg = info.get("average")
            ref = float(avg or r.get("price") or self._level_price(r) or self.price)
            if avg:
                cost_cum = filled * float(avg)
                px = (cost_cum - float(r.get("cost", 0.0))) / d
                if not (0.5 * ref < px < 2 * ref):         # 累计均价精度不够时，退回用均价
                    px = ref
            else:
                px = ref
            r["cost"] = float(r.get("cost", 0.0)) + d * px
            r["filled"] = filled
            if book_pos:
                self.pos += sgn * d * cs
            self.ledger.fill(sgn * d * cs, px, 0.0)
            self.on_fill_delta(sgn * d * cs, px, bool(r.get("market")))
        fee_cum = info.get("fee")
        if fee_cum is not None and filled >= prev - 1e-12:
            fee_cum = float(fee_cum)
            # 交易所给的是累计手续费：只补差额。已用真实费用记过的，不接受变小的旧消息
            if r.get("fee_est", True) or fee_cum >= float(r.get("fee", 0.0)) - 1e-12:
                df = fee_cum - float(r.get("fee", 0.0))
                if abs(df) > 1e-12:
                    self.ledger.fees += df
                r["fee"], r["fee_est"] = fee_cum, False
        elif d > 1e-12 and r.get("fee_est", True):
            rate = "taker_fee" if r.get("market") else "maker_fee"
            est = d * cs * px * float(self.cfg.get("backtest", {}).get(rate, 0.0005 if r.get("market") else 0.0002))
            self.ledger.fees += est
            r["fee"], r["fee_est"] = float(r.get("fee", 0.0)) + est, True

    _ver_last = 0

    def _new_engine(self, cfg, qty):
        """新建策略引擎，网格版本号从一个不会重复的起点开始（毫秒时间戳）。
        引擎自己的版本号每次新建都从 1 数起：重启后换了格数（11-14 BTC 从 20 格改成 10 格），旧周期留下的
        ver=1、i=11~20 的订单会被当成新网格的格子，按 i 取价位越界崩溃（启动恢复连续失败）。"""
        eng = GridEngine(cfg, qty)
        base = max(int(time.time() * 1000), LiveRunner._ver_last + 1000)
        LiveRunner._ver_last = base
        eng.ver_base = base
        return eng

    def _cur_slot(self, r):
        """订单记录是不是当前网格的格子：版本号一致、格号在范围内"""
        eng = self.eng
        i = r.get("i", -1)
        return bool(eng is not None and eng.plan and r.get("ver") == eng.plan.version
                    and isinstance(i, int) and 0 <= i < len(eng.plan.levels))

    def _level_price(self, r):
        """当前网格这一格的价位；不是当前网格的订单（旧网格 / 旧周期留下的）返回 None：只记账、不触发反向单"""
        return self.eng.plan.levels[r["i"]] if self._cur_slot(r) else None

    def _remember_completed(self, oid, r):
        r.setdefault("terminal_t", time.time())
        self.completed[oid] = r
        # 已经 REST 核对过的记录保留最近 1000 笔接收费用补报；未核实的不能丢弃。
        verified = [o for o, x in self.completed.items() if x.get("fee_verified")]
        for old in verified[:-1000]:
            self.completed.pop(old, None)

    async def refresh_completed(self, force=False):
        """终态推送之后再核对最终成交和费用；限量查询，不拖住日常对账。"""
        if not hasattr(self.okx, "order_info"):
            return
        due = [(oid, r) for oid, r in self.completed.items() if not r.get("fee_verified")
               and (force or (time.time() - r.get("terminal_t", 0) >= 3
                              and time.time() - r.get("fee_check_t", 0) >= 30))]
        due.sort(key=lambda item: item[1].get("fee_check_t", 0))
        for oid, r in due[:20]:
            r["fee_check_t"] = time.time()
            try:
                info = await self._order_info(oid)
            except Exception:
                continue
            if info.get("status") in TERMINAL:
                self.on_order(oid, info["status"], info, book_pos=False)
                if info.get("fee") is not None:
                    r["fee_verified"] = True

    def on_order(self, oid, status, info=None, book_pos=True):
        """订单状态变化。info 里的 filled 是累计成交张数；没有时，closed 视为全部成交。
        book_pos=False：对账时用，持仓随后以交易所快照为准，这里只记账本。"""
        cid = self._intent_id(oid, (info or {}).get("client_id"))
        if cid:
            self._book_intent(cid, dict(info or {}, id=oid, status=status), book_pos)
            return
        completed = oid in self.completed
        r = self.orders.get(oid) or self.completed.get(oid)
        if not r:
            return
        filled = (info or {}).get("filled")
        if status == "closed" and filled is None:
            filled = r.get("amount", self.contracts)
        if filled is not None:
            self._apply_fill(oid, r, filled, info, book_pos)
        if completed:
            return                             # 晚到的账务更新不能再触发一次网格反向单
        if status in TERMINAL:
            self.orders.pop(oid, None)
            self._remember_completed(oid, r)
            total = float(r.get("base_filled", 0)) + float(r.get("filled", 0))
            lv = self._level_price(r)
            if lv is not None and oid not in self.done:
                key = (r["ver"], r["i"], r["side"])
                if total >= self.contracts - 1e-9:
                    self.slot_filled.pop(key, None)
                    self.eng.on_fill(r["i"], r["side"])
                    self.fills += 1
                    self.info(f"✅ 成交：{'买入' if r['side'] == 'buy' else '卖出'} {self.contracts} 张 @ {lv:,.6g}")
                elif total > 0:
                    self.slot_filled[key] = total
            self.done.add(oid)
            if status != "closed" and not r.get("canceling") and time.time() - r.get("t", 0) < 3 and r["i"] >= 0:
                # 刚挂上就被撤：多半是 post-only 单会立即成交而被交易所拒绝，等价格走开再挂
                self.fail_until[(r["ver"], r["i"])] = time.time() + 3
            self.need_sync = True

    # ------------------------------------------------------------ 推送
    async def ws_price(self):
        while True:
            try:
                self.price = await self.okx.watch_price()
                self.price_time = time.time()
                if self.q.empty():
                    self.q.put_nowait(("tick",))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.warn_throttled("wsp", f"价格推送断开，自动重连中：{str(e)[:100]}")
                await asyncio.sleep(2)

    async def ws_orders(self):
        while True:
            try:
                for o in await self.okx.watch_orders():
                    self.q.put_nowait(("order", o["id"], o["status"], o))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.ws_order_err_t = time.time()
                self.warn_throttled("wso", f"订单推送断开，自动重连中（期间靠定期对账）：{str(e)[:100]}")
                await asyncio.sleep(2)

    # ------------------------------------------------------------ 定期任务
    async def _open_orders(self):
        if hasattr(self.okx, "open_orders"):
            return await self.okx.open_orders()
        return [{"id": i} for i in await self.okx.open_order_ids()]

    async def _order_info(self, oid):
        if hasattr(self.okx, "order_info"):
            return await self.okx.order_info(oid)
        return {"id": oid, "status": await self.okx.order_status(oid)}

    async def reconcile(self):
        """以交易所为准对账：挂单、成交量、手续费、未确认的操作、持仓。
        持仓和账本对不上时不按现价补平：持续对不上（超过 30 秒、连续 3 次）就标记待核对并停止。"""
        okx = self.okx
        opens = await self._open_orders()
        open_map = {o["id"]: o for o in opens}
        now = time.time()
        for o in opens:
            cid = o.get("client_id") or ""
            intent_id = self._intent_id(o["id"], cid)
            if intent_id:
                self._book_intent(intent_id, o, book_pos=False)
            elif o["id"] in self.orders:
                r = self.orders[o["id"]]
                if o.get("filled") is not None:
                    self._apply_fill(o["id"], r, o["filled"], o, book_pos=False)
                if r["canceling"] and now - r.get("cancel_t", r.get("t", 0)) > 10:
                    r["cancel_t"] = now
                    await okx.cancel(o["id"])          # 之前没撤掉的单，继续撤
            elif cid in self.pending:                   # 下单响应丢了，但交易所其实受理了：接管
                p = self.pending.pop(cid)
                self._track(o["id"], p["i"], p["side"], p["ver"], p.get("price"), cid,
                            p.get("amount"), p.get("base_filled", 0.0))
                if o.get("filled"):
                    self._apply_fill(o["id"], self.orders[o["id"]], o["filled"], o, book_pos=False)
                self.info(f"找回一笔下单响应丢失的挂单（{cid}），已接管，不会重复下单")
            elif cid.startswith(self.cycle_tag):        # 本周期下的、但已经不在跟踪里的单：接管后撤掉（成交照样记账）
                self.orders[o["id"]] = {"i": -1, "side": o.get("side") or "", "ver": -1, "canceling": True, "t": now,
                                        "cancel_t": now, "filled": 0.0, "fee": 0.0, "cost": 0.0,
                                        "price": o.get("price"), "cid": cid}
                if o.get("filled"):
                    self._apply_fill(o["id"], self.orders[o["id"]], o["filled"], o, book_pos=False)
                await okx.cancel(o["id"])
        for oid in [o for o in self.orders if o not in open_map]:
            await self._settle(oid)
        await self.settle_unsettled()
        await self.refresh_completed()
        await self.resolve_pending()
        for cid in list(self.intents):
            await self._resolve_intent(cid)
        cur = await okx.position()
        self.pos = cur * okx.contract_size
        diff = self.pos - self.ledger.pos
        if abs(diff) > self._tol() * okx.contract_size:
            m = self.mismatch or {"t": now, "n": 0}
            m["n"] += 1
            self.mismatch = m
            self.warn_throttled("mismatch", f"⚠️ 对账：交易所持仓比策略账本多 {diff:+.6g} {okx.coin}，继续核对中"
                                            f"（期间不挂新单）", every=60)
            if m["n"] >= 3 and now - m["t"] >= 30 and not self.review:
                self.review = (f"交易所持仓和策略账本持续对不上（相差 {diff:+.6g} {okx.coin}），"
                               f"可能有手动交易或漏记的成交")
        else:
            self.mismatch = None
        if hasattr(okx, "funding_paid") and getattr(self, "start_ms", None) and time.time() - self.funding_t > 600:
            self.funding_t = time.time()
            f = await okx.funding_paid(self.start_ms)
            if f is not None:
                self.ledger.funding = f                 # 周期开始以来的累计值：重复查询不会重复计算
        self.save_state(force=True)
        self.last_reconcile = time.time()
        self.need_sync = True

    async def check_bar(self):
        await self.refresh_upc()
        candles = await self.okx.closed_candles(self.tf, 200)
        if not candles or candles[-1][0] <= self.last_bar:
            return
        self.last_bar = candles[-1][0]
        inds = ind_mod.compute(candles, self.cfg)
        try:
            self.write_journal()
        except Exception:
            pass
        ev = self.eng.on_bar(inds[-1])
        if self.shadow:
            self.shadow.bar(inds[-1])
        eng = self.eng
        if ev == "pause":
            self.info(f"📉📈 识别到{eng.regime_cn()}：暂停逆势加仓")
            self.need_sync = True
        elif ev == "flatten":
            self.info(f"识别到{eng.regime_cn()}：撤单并平仓观望")
            await self._clear_and_move(0, "撤单并平仓观望")
        elif ev == "follow":
            target = eng.build(self.price, await self.okx.funding_rate(), int(time.time() * 1000))
            self.info(f"📈📉 识别到{eng.regime_cn()}：切换顺势单边网格")
            print(eng.describe(self.price, self.okx.coin, self.contracts))
            await self._clear_and_move(target, "切换顺势单边网格")
            self.need_sync = True
        elif ev == "resume":
            target = eng.resume(self.price, await self.okx.funding_rate(), int(time.time() * 1000))
            if target is None:
                self.info("回到震荡：恢复网格（保留持仓）")
            else:
                self.info("回到震荡：以当前价格重建网格")
                print(eng.describe(self.price, self.okx.coin, self.contracts))
                await self._clear_and_move(target, "以当前价格重建网格")
            self.need_sync = True

    async def collect_data(self):
        """多因子关闭时：只在后台下载并保存因子数据，不影响交易。"""
        if self.sent_task is None:
            if time.time() >= self.sent_next:
                self.sent_task = asyncio.create_task(asyncio.to_thread(self.collect_fn, self.cfg))
            return
        if not self.sent_task.done():
            return
        task, self.sent_task = self.sent_task, None
        self.sent_next = time.time() + self.collect_every
        try:
            task.result()
        except Exception as e:
            self.warn_throttled("collect", f"后台采集因子数据失败（不影响交易）：{str(e)[:120]}", every=3600)

    async def check_sentiment(self):
        """后台更新情绪分（不阻塞交易），算好后应用。"""
        if not self.sent_on:
            await self.collect_data()
            return
        if self.sent_task is None and time.time() >= self.sent_next:
            self.sent_task = asyncio.create_task(asyncio.to_thread(self.sent_fn, self.cfg, False))
            return
        if self.sent_task is None or not self.sent_task.done():
            return
        task, self.sent_task = self.sent_task, None
        self.sent_next = time.time() + self.sent_every
        try:
            score, fac = task.result()
        except Exception as e:
            self.warn_throttled("sent", f"情绪数据更新失败，保持原方向：{str(e)[:120]}", every=600)
            return
        eng = self.eng
        if self.shadow:
            self.shadow.sentiment(score)
        res = eng.on_sentiment(score, int(time.time() * 1000), self.price)
        self.record_signal(score, fac)
        while eng.gov_events:
            self.info(eng.gov_events.pop(0)[1])
        if res == "rebias":
            self.info(f"🧭 情绪倾向分 {score:+.2f}，{eng.bias_cn()}：按新方向重建网格")
            target = eng.build(self.price, await self.okx.funding_rate(), int(time.time() * 1000))
            print(eng.describe(self.price, self.okx.coin, self.contracts))
            await self._clear_and_move(target, "按新方向重建网格")

    # ------------------------------------------------------------ 持续学习
    async def reconfigure(self, new_cfg, why):
        """换用新参数：保留战绩记录和情绪状态，以当前价格重建网格。
        新参数超过仓位上限时不采用，返回 False。"""
        old = self.eng
        eng = self._new_engine(new_cfg, old.qty)
        if old.ind:
            eng.on_bar(old.ind)
        for k in ("samples", "results", "cautious", "proposed"):
            setattr(eng, k, getattr(old, k))
        if old.sent_score is not None:
            eng.on_sentiment(old.sent_score, int(time.time() * 1000), self.price)
        target = eng.build(self.price, await self.okx.funding_rate())
        try:
            check_position_limit(eng, self.price, new_cfg)
        except ConfigError as e:
            self.info(f"⚠️ 新参数没有采用（继续用原参数）：{e}")
            return False
        self.cfg, self.eng = new_cfg, eng
        self.sent_on = bool((new_cfg.get("sentiment") or {}).get("enabled", False))
        if self.sent_on and self.sent_task is None:
            self.sent_next = 0.0                       # 多因子刚打开：尽快算一次方向分
        self.info(f"🧠 {why}")
        print(eng.describe(self.price, self.okx.coin, self.contracts))
        await self._clear_and_move(target, "换用新参数")
        if self.shadow:
            self.shadow.reconfigure(new_cfg)
        self.update_session()
        return True

    async def check_auto_optimize(self):
        lc = self.cfg.get("learning", {}) or {}
        if not lc.get("auto_optimize", True):
            return
        if self.opt_task is None:
            if time.time() - self.opt_check_t < 600:
                return
            self.opt_check_t = time.time()
            if autoopt.due(self.cfg):
                self.info("🧠 开始后台自动优化参数（需要几分钟，不影响交易）")
                self.opt_task = asyncio.create_task(asyncio.to_thread(self.opt_fn, self.cfg))
            return
        if not self.opt_task.done():
            return
        task, self.opt_task = self.opt_task, None
        try:
            ok, params, summary = task.result()
        except Exception as e:
            self.info(f"自动优化出错，继续使用当前参数：{str(e)[:150]}")
            return
        if not ok:
            self.info(f"🧠 {summary}")
            return
        desc = autoopt.describe_params(params)
        if self.okx.mode == "demo":
            autoopt.write_override("demo", params, "（模拟盘自动采用）")
            autoopt.mark_handled("demo")
            new_cfg, _ = autoopt.apply_override(self.cfg, "demo")
            await self.reconfigure(new_cfg, f"自动优化找到更好的参数，模拟盘已自动采用：{desc}（{summary}）")
        else:
            self.info(f"🧠 自动优化找到一组通过三关检验的新参数：{desc}（{summary}）")
            self.info("   实盘不会自动更换。下次启动实盘或在菜单 6 中确认后才会采用。")

    def record_signal(self, score, fac):
        """把这次实际收到的方向信号原样记下来（之后不改写）：信号时间、数据截止、模型版本、原始分、
        建议方向、实际执行方向、没采用的原因。写到 logs/signals_{模式}_{币种}.csv，并显示在状态里。"""
        import csv
        meta = (fac or {}).get("_meta") or {}
        sug, exe, why = self.eng.signal_explain(int(time.time() * 1000))
        fmt = lambda ms: datetime.fromtimestamp(ms / 1000).strftime("%Y-%m-%d %H:%M") if ms else ""
        self.signal = {"t": time.time(), "cutoff": meta.get("cutoff"), "start": meta.get("start"),
                       "source": meta.get("source"), "model": meta.get("model"), "raw": score,
                       "weighted": meta.get("weighted"), "confidence": meta.get("confidence"),
                       "suggest": sug, "exec": exe, "why": why}
        try:
            # 2026-11-12 起写 signals2_*（旧的 signals_* 不再追加、原样保留）：多了 UTC 毫秒时间戳（不受时区影响）；
            # 同一小时只在第一次、或方向 / 执行方向变了时才记（原来每次重算都记，同一小时 4 条以上）
            path = os.path.join(BASE_DIR, "logs", f"signals2_{self.okx.mode}_{safe_sym(self.okx.inst_id)}.csv")
            cut = meta.get("cutoff")
            key = (cut, sug or "", exe)
            if self._sig_last is None:
                self._sig_last = _last_signal_key(path)
            if key != self._sig_last:
                why_row = "本小时第一条" if (self._sig_last or (None,))[0] != cut else "本小时内建议 / 执行方向变了"
                new = not os.path.exists(path)
                with open(path, "a", newline="", encoding="utf-8-sig") as f:
                    w = csv.writer(f)
                    if new:
                        w.writerow(SIGNAL_HEADER)
                    w.writerow([f"{datetime.now():%Y-%m-%d %H:%M:%S}", fmt(cut), fmt(meta.get("start")),
                                {"model": "机器学习模型", "weighted": "加权综合分（模型未就绪 / 关闭）"}.get(meta.get("source"), ""),
                                meta.get("model") or "", "" if score is None else round(score, 4),
                                "" if meta.get("weighted") is None else round(meta["weighted"], 4),
                                "" if meta.get("confidence") is None else round(meta["confidence"], 3),
                                sug or "", exe, why, ((self.cycle or {}).get("session") or {}).get("id", ""),
                                int(time.time() * 1000), "" if cut is None else int(cut), why_row])
                self._sig_last = key
        except Exception:
            pass

    def write_journal(self):
        """每小时记一行：方向判断、护栏、盈亏，用来复盘和学习。"""
        import csv
        import os
        from common import BASE_DIR
        if self.journal is None:
            os.makedirs(os.path.join(BASE_DIR, "logs"), exist_ok=True)
            self.journal = os.path.join(BASE_DIR, "logs", f"journal_{self.okx.mode}_{safe_sym(self.okx.inst_id)}_{datetime.now():%Y%m%d_%H%M%S}.csv")
            with open(self.journal, "w", newline="", encoding="utf-8-sig") as f:
                csv.writer(f).writerow(["时间", "价格", "市场状态", "倾向分", "原始方向判断", "执行方向", "护栏暂停",
                                        "近7天方向命中率", "盈亏", "影子盈亏", "成交次数"])
        eng = self.eng
        rate, n = eng.gov_rate()
        with open(self.journal, "a", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerow([
                f"{datetime.now():%Y-%m-%d %H:%M}", self.price, eng.regime_cn(),
                "" if eng.sent_score is None else round(eng.sent_score, 4), eng.proposed, eng.bias,
                "是" if eng.cautious else "否", "" if rate is None else f"{rate * 100:.1f}%（{n}次）",
                round(self.pnl, 4), round(self.shadow.pnl(), 4) if self.shadow else "", self.fills])

    def hard_risk_hit(self):
        """启动恢复和主循环共用的本地止损 / 止盈判断，不发网络请求。"""
        self.pnl = self.ledger.pnl(self.price)
        eng = self.eng
        return bool((eng.max_loss and self.pnl <= -eng.max_loss)
                    or (eng.take_profit and self.pnl >= eng.take_profit))

    async def handle_risk(self):
        """返回 True 表示需要停机。"""
        eng = self.eng
        res = eng.check(self.price, self.pnl, int(time.time() * 1000))
        if not res:
            return False
        kind, why = res
        if kind == "stop":
            self.info(f"🛑 触发风控：{why}")
            return True
        if kind == "wait":
            self.info(f"⚠️ {why}")
            await self._clear_and_move(0, "平仓观望")
        else:   # rebuild
            self.info(f"🔄 {why}")
            target = eng.build(self.price, await self.okx.funding_rate(), int(time.time() * 1000), count=True)
            print(eng.describe(self.price, self.okx.coin, self.contracts))
            await self._clear_and_move(target, "重建网格")
        self.need_sync = True
        return False

    def status(self):
        tty = sys.stdout.isatty()
        if not tty and time.time() - getattr(self, "_status_t", 0) < 60:
            return                                       # 日志文件里每秒一行太多（每个交易每天 7~8MB）：改为每分钟一行
        self._status_t = time.time()
        bias = f" {self.eng.bias_cn()} |" if self.sent_on else ""
        if self.shadow:
            bias += self.shadow.status_text()
        print(f"\r[{datetime.now():%H:%M:%S}] {self.price:,.6g} | {self.eng.regime_cn()} |{bias} "
              f"持仓 {self.pos / self.okx.contract_size:+.4g} 张 | 盈亏 {self.pnl:+.2f} | "
              f"网格成交 {self.fills} | 挂单 {len(self.orders)}    ", end="" if tty else "\n", flush=True)
        self._status_on = tty

    @staticmethod
    def _exch_backoff(n):
        """交易所不可用时第 n 次重试前等多久（秒）：4、8、16、32、60、60……"""
        return min(2 * 2 ** min(n, 5), 60)

    def _take_stop(self, req):
        self.info("收到网页控制台的停止指令" + ("（撤单并平仓）" if req["close"] else "（只撤单，保留持仓）"))
        self.stop_close = req["close"]
        self.keep_cycle = req.get("keep_cycle", False)
        return "stop"

    async def main_loop(self):
        t_rec = t_bar = t_eq = t_sync = t_st = time.time()
        errors = 0
        while True:
            if self.sig_stop:
                return "signal"
            try:
                try:
                    ev = await asyncio.wait_for(self.q.get(), timeout=self.loop_wait)
                    evs = [ev]
                    while not self.q.empty():
                        evs.append(self.q.get_nowait())
                except asyncio.TimeoutError:
                    evs = []
                for e in evs:
                    if e[0] == "order":
                        self.on_order(e[1], e[2], e[3] if len(e) > 3 else None)
                now = time.time()
                # 本地停止指令和策略止损不能依赖余额、K 线等辅助接口成功。
                if self.hard_risk_hit():
                    await self.handle_risk()            # 硬风控只返回 stop，不触发联网重建
                    return "risk"
                req = self.stop_requested()
                if req is not None:
                    return self._take_stop(req)
                if await self.handle_risk():
                    return "risk"
                self.update_events()
                if now - self.price_time > 10:          # 价格推送没更新时，用 REST 补
                    self.price = await self.okx.price()
                    self.price_time = now
                    self.pnl = self.ledger.pnl(self.price)
                    if await self.handle_risk():
                        return "risk"
                if now - t_eq >= self.equity_s:
                    try:
                        self.account_pnl = await self.okx.equity() - self.start_equity
                    except Exception as e:
                        self.warn_throttled("equity", f"账户权益暂时读取失败（策略风控继续运行）：{str(e)[:100]}")
                    t_eq = now
                if now - t_bar >= self.bar_check_s:
                    await self.check_bar()
                    t_bar = now
                if now - t_rec >= self.reconcile_s or self.force_reconcile:
                    self.force_reconcile = False
                    await self.reconcile()
                    t_rec = now
                    if self.exch_down_since:                # 交易所恢复：完整对账已经做完，才恢复挂单
                        self.info(f"✅ 交易所已恢复（暂停约 {(time.time() - self.exch_down_since) / 60:.0f} 分钟），"
                                  f"已完成对账，恢复挂单")
                        self.exch_down_since, self.exch_down_n = None, 0
                        self.need_sync = True
                    self.pnl = self.ledger.pnl(self.price)
                    if await self.handle_risk():
                        return "risk"
                await self.check_sentiment()
                await self.check_auto_optimize()
                if await self.handle_risk():
                    return "risk"
                if self.review:
                    self.info(f"⛔ 需要你核对：{self.review}。为安全起见停止（撤单，保留持仓）")
                    return "review"
                if self.need_sync or now - t_sync >= self.sync_every:
                    await self.sync()
                    t_sync = now
                if now - t_st >= 1:
                    self.status()
                    self.write_status()
                    t_st = now
                    self.save_state()
                if self.shadow:
                    self.shadow.track(self.price)
                    if self.shadow.funding_due():
                        if hasattr(self.okx, "funding_info"):
                            self.shadow.apply_funding(*(await self.okx.funding_info()))
                        else:
                            self.shadow.apply_funding(await self.okx.funding_rate())
                    if now - self.shadow.last_log >= self.shadow_log_s:
                        self.shadow.last_log = now
                        self.shadow.log_row(self.pnl, self.fills, self.price)
                    if now - self.shadow.t0 >= self.shadow_next_report:
                        self.shadow_next_report += self.shadow_report_s
                        for line in self.shadow.summary(self.pnl, self.fills, self.mode_cn):
                            self.info(line)
                errors = 0
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if isinstance(e, ccxt.NetworkError):
                    # 交易所侧的临时问题（50013 系统繁忙 / 50001 维护 / 限频 / 超时 / 断网）：不算程序出错，不停机。
                    # 暂停挂新单（risk_block），退避重试；恢复后先完整对账再挂单。持续超过上限才停下（守护冷却后会再试）。
                    # 11-13 21:15 一分钟的 50013 让四个币种按「连续出错 30 次」停了 22 小时
                    if not self.exch_down_since:
                        self.exch_down_since, self.exch_down_n = time.time(), 0
                        self.info(f"⏸ 交易所暂时不可用（{type(e).__name__}: {str(e)[:120]}）：暂停挂新单，"
                                  f"自动重试；恢复后先对账再挂单")
                    self.exch_down_n += 1
                    self.force_reconcile = True
                    down = time.time() - self.exch_down_since
                    if down >= self.exch_down_max_s:
                        self.info(f"交易所持续不可用 {down / 60:.0f} 分钟（上限 {self.exch_down_max_s / 60:.0f} 分钟），"
                                  f"停下等恢复（守护会在冷却后自动重试）")
                        return "exchange_down"
                    self.warn_throttled("exch_down", f"交易所仍不可用（已 {down / 60:.0f} 分钟，第 {self.exch_down_n} 次重试）："
                                                     f"{type(e).__name__}: {str(e)[:100]}", every=300)
                    # 退避等待拆成不超过 5 秒的小段：每段写一次状态（界面不误报「心跳停了」）、检查停止指令
                    end = time.time() + self._exch_backoff(self.exch_down_n)
                    while True:
                        if self.sig_stop:
                            return "signal"
                        req = self.stop_requested()
                        if req is not None:
                            return self._take_stop(req)
                        self.write_status()
                        left = end - time.time()
                        if left <= 0:
                            break
                        await asyncio.sleep(min(5, left))
                    continue
                errors += 1
                self.info(f"出错（连续第 {errors} 次）：{type(e).__name__}: {str(e)[:150]}")
                if errors >= 30:
                    self.info("连续出错 30 次，为安全起见停止")
                    return "error"
                await asyncio.sleep(2)

    async def shutdown(self, close_position):
        """撤单（可选平仓），并以交易所真实状态核实。没做完时记录 cleanup_error，状态显示「收尾失败」。"""
        if self._status_on:
            print()
            self._status_on = False
        errors = []
        try:
            n = await self.reset_orders()
            await self.refresh_completed(force=True)
            self.log.info(f"已撤销 {n} 个挂单（已核实交易所上没有挂单）")
        except Exception as e:
            errors.append(f"撤单没有完成：{str(e)[:150]}")
        try:
            for cid in list(self.intents):
                await self._resolve_intent(cid, polls=3)
        except Exception as e:
            errors.append(f"调仓单最终结果未查清：{str(e)[:150]}")
        if close_position:
            try:
                await self.move_position_to(0)
                self.log.info("已平仓（已核实交易所持仓为 0）")
            except Exception as e:
                errors.append(f"平仓没有完成：{str(e)[:150]}")
        try:
            final = await self.okx.equity()
            pnl = self.ledger.pnl(self.price)
            self.log.info(f"本策略盈亏 {pnl:+.2f} USDT（手续费 {self.ledger.fees:.2f}，资金费 {self.ledger.funding:+.2f}），"
                          f"账户权益 {final:,.2f} USDT（变化 {final - self.start_equity:+.2f}，含转账等），网格整格成交 {self.fills} 次")
            if self.shadow:
                self.shadow.log_row(pnl, self.fills, self.price)
                for line in self.shadow.summary(pnl, self.fills, self.mode_cn):
                    self.log.info(line)
        except Exception as e:
            errors.append(f"读取账户失败：{str(e)[:100]}")
        if self.unsettled or self.intents or self.pending:
            errors.append(f"账本还不完整：{len(self.unsettled)} 笔订单最终成交未查清、{len(self.intents)} 笔调仓单"
                          f"和 {len(self.pending)} 笔挂单结果未确认")
        if errors:
            self.cleanup_error = "；".join(errors)
            self.log.info(f"⚠️ 收尾没有完成：{self.cleanup_error}。请立即打开欧易 App 检查 {self.okx.inst_id} 的挂单和持仓！")

    async def safe_shutdown(self, close_position):
        """收尾有时间上限（run.shutdown_timeout，默认 90 秒）：超时记为收尾失败并保存未完成状态，不报告成功。"""
        limit = float((self.cfg.get("run") or {}).get("shutdown_timeout", 90))
        try:
            await asyncio.wait_for(self.shutdown(close_position), timeout=limit)
        except asyncio.TimeoutError:
            self.cleanup_error = (self.cleanup_error + "；" if self.cleanup_error else "") + \
                f"收尾超过 {limit:.0f} 秒没有完成（撤单 / 平仓状态未确认）"
            self.log.info(f"⚠️ {self.cleanup_error}。请立即打开欧易 App 检查 {self.okx.inst_id} 的挂单和持仓！")

    async def run(self):
        tasks = [asyncio.create_task(self.ws_price()), asyncio.create_task(self.ws_orders())]
        if self.shadow:
            tasks.append(asyncio.create_task(self.shadow.run()))
        try:
            why = "risk" if self.startup_risk else await self.main_loop()
            self.exit_reason = why
            self.state = "stopping"
            self.write_status()
            close = why == "risk" or (why == "stop" and getattr(self, "stop_close", False)) or \
                (why == "signal" and self.signal_close())
            await self.safe_shutdown(close)
        except asyncio.CancelledError:
            self.exit_reason = "interrupted"
            self.state = "stopping"
            self.log.info("被中断：按预定策略收尾" + ("（撤单并平仓）" if self.signal_close() else "（撤单，保留持仓）"))
            await self.safe_shutdown(self.signal_close())
        finally:
            if self.sent_task:
                tasks.append(self.sent_task)
            if self.opt_task:
                tasks.append(self.opt_task)
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self.shadow:
                await self.shadow.close()
            self.state = "needs_review" if self.review else ("cleanup_failed" if self.cleanup_error else "stopped")
            # 正常停止（你点了停止 / 风控）且收尾完整 → 本风险周期结束；其余情况下次启动接着这个周期
            closed = (self.exit_reason in ("stop", "risk") and not self.cleanup_error and not self.review
                      and not self.keep_cycle)
            self.save_state(force=True, closed=closed)
            self.write_status()


def install_signal_handlers(runner):
    """SIGTERM（服务器关机、kill）和 SIGINT（Ctrl+C）都走统一收尾，不依赖终端输入。Windows 上保持原来的 Ctrl+C 行为。"""
    import signal
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, runner.request_signal_stop, sig.name)
        except (NotImplementedError, RuntimeError, ValueError):
            pass


async def _main(cfg, mode, okx=None):
    from botlock import trading_lock
    with trading_lock(mode, cfg.get("symbol")):
        await _run_locked(cfg, mode, okx)


async def _run_locked(cfg, mode, okx=None):
    from exchange import AsyncOKX
    log = setup_logging(f"{mode}_{safe_sym(cfg)}")
    okx = okx or AsyncOKX(cfg, mode)
    if (cfg.get("scalp") or {}).get("enabled"):
        from scalp_live import ScalpRunner
        runner = ScalpRunner(cfg, okx, log)
    else:
        runner = LiveRunner(cfg, okx, log)
    runner.new_cycle = os.environ.get("OKX_NEW_CYCLE") == "1"
    install_signal_handlers(runner)
    try:
        if await runner.prepare():
            await runner.run()
    finally:
        if runner.state not in ("cleanup_failed", "needs_review"):
            runner.state = "stopped"
        runner.write_status()
        await okx.close()


def run_live(cfg, mode):
    if sys.version_info < (3, 11):
        print("⚠️ 你的 Python 版本较旧，按 Ctrl+C 停止时可能无法自动撤单。建议安装 Python 3.11 或更新版本。")
    if sys.platform == "win32":
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(_main(cfg, mode))
    except KeyboardInterrupt:
        print("\n已强制退出。请打开欧易 App 检查挂单和持仓。")
