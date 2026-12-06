"""
交易执行者内的事件保护判定（grid / scalp 共用）。采集进程不下单；这里只读本地控制快照和策略文件。

三个维度分开：environment（demo / live）、strategy（grid / scalp）、event_mode（observation / protect）。
· observation：只记录「本来会怎样保护」，不改变任何订单
· protect：活动原因集合非空时，阻止所有会增加敞口的动作（由 live.py 的各入口检查），止损 / 对账 / 减仓 / 停止照常
· 执行者自己保存最近一次核验过的日历，按时间独立进入窗口；控制快照超过 30 秒没更新 → protect 范围加「control_stale」
· 关闭功能或把 protect 改回 observation：已经生效的保护不会被直接清掉，要等原因按正常条件解除
· 缺必要结果的「等待数据或核对」一旦生效，只能由结果通过校验或人工核对解除，不随时间或日历快照范围消失
· 进入过保护的事件（window / await）连同日历条目记在 tracked 里随状态保存：窗口内停机很久、日历快照已清理，
  再启动时窗口已过、结果没取得 → 转为 await，不会因为中间没运行而直接解除
· 保护状态（活动原因 / tracked）一变就由执行者立即落盘（live.update_events），不等周期保存；保存失败时 protect 范围暂停新增敞口
· 重启时再用「上次保存时刻 + 保存时的已核验日历」补一道：窗口在停机期间开始过、结果没取得的事件同样转为 await
  （覆盖保护转换后、落盘前崩溃的情况）。这段停机在第一次判定消费之前随状态保存（downtime），
  恢复过程中提前保存状态、再次崩溃也不会丢掉原来的水位
· 控制快照逐项核验结构（时间必须是有限数字）；结构不对的快照不替换最近有效状态。判定本身出错时：按当前策略（不是上一次的模式）
  属于 protect 范围就暂停新增敞口（guard_error）
· 策略文件：从没配置过 = observation；配置过之后文件读不到 / 损坏 / 被删 = 读取故障，沿用最近一次有效配置（随状态保存），
  protect 范围再加「policy_error」原因（暂停新增敞口），不会悄悄降为 observation
· 决策记录写 logs/event_guard_<环境>_<币种>.jsonl（决策身份：事件、策略版本、账户、环境、币种；带 strategy / event_mode）
"""
import hashlib
import json
import os
import time

import events_rules as R
from common import BASE_DIR, safe_sym

POLICY_FILE = "events_policy.json"
GUARD_STATE_VERSION = 3       # 2：保存最近有效策略、已生效的等待原因不过期；3：记住进入过保护的事件（tracked），窗口内长停机后转为等待
#                               回滚工具据此判断旧版本能否接住仍在生效的保护 / 最近有效策略
READ_EVERY_S = 2.0


def load_policy(ctrl_dir):
    """返回策略 + state：ok = 读到有效文件；absent = 文件不存在；error = 文件存在但读不了 / 格式不对（error 里写原因）。"""
    path = os.path.join(ctrl_dir, POLICY_FILE)
    state, err = "ok", None
    try:
        with open(path, encoding="utf-8") as f:
            p = json.load(f)
        if not isinstance(p, dict) or not isinstance(p.get("protect", []), list):
            raise ValueError("格式不对")
        win = p.get("window") or list(R.DEFAULT_WINDOW)
        win = (int(win[0]), int(win[1]))
        for r in p.get("protect") or []:
            if not isinstance(r, dict):
                raise ValueError("protect 条目格式不对")
    except FileNotFoundError:
        p, win, state = {}, tuple(R.DEFAULT_WINDOW), "absent"
    except (OSError, ValueError, TypeError, IndexError) as e:
        p, win, state, err = {}, tuple(R.DEFAULT_WINDOW), "error", f"{type(e).__name__}: {str(e)[:120]}"
    return {"enabled": bool(p.get("enabled", True)), "protect": list(p.get("protect") or []),
            "window": win, "state": state, "error": err}


def mode_for(policy, environment, symbol):
    if not policy["enabled"]:
        return "observation"
    for r in policy["protect"]:
        if r.get("environment") == environment and r.get("symbol") in ("*", symbol):
            return "protect"
    return "observation"


class EventGuard:
    def __init__(self, ctrl_dir_fn, environment, symbol, strategy, log_dir=None):
        self.ctrl_dir_fn = ctrl_dir_fn if callable(ctrl_dir_fn) else (lambda: ctrl_dir_fn)
        self.environment, self.symbol, self.strategy = environment, symbol, strategy
        self.account_id = f"okx-{environment}-main"           # 非秘密的内部账户标识
        self.log_dir = log_dir or os.path.join(BASE_DIR, "logs")
        self.snap = None                                      # 最近一次核验过的控制快照（会随运行状态保存）
        self.read_t = 0.0
        self.mode = "observation"
        self.active = set()                                   # protect 范围内正在生效的原因
        self.would = set()                                    # 不论模式，「本来会」生效的原因（观察用）
        self.last = {"reasons": [], "resume_at": None, "unmet": []}
        self.version = 0                                      # 保护状态每变一次加 1（意图记录它，提交前复查）
        self.decided = set()
        self.policy_last = None                               # 最近一次读到的有效策略（读取故障时沿用，随状态保存）
        self.policy_error = None
        self.tracked = {}                                     # 进入过保护、还没正常解除的事件：cal_id -> 日历条目
        self.snap_error = None
        self.downtime = None                                  # 重启后第一次判定用：(上次保存时刻毫秒, 保存时的已核验日历)

    # ---------------- 持久化
    def to_state(self):
        return {"snap": self.snap, "active": sorted(self.active), "mode": self.mode, "version": self.version,
                "decided": sorted(self.decided)[-300:], "policy_last": self.policy_last, "tracked": self.tracked,
                "guard_state_version": GUARD_STATE_VERSION, "saved_at": int(time.time() * 1000),
                # 还没补判的停机段（重启后第一次判定才消费）：随状态保存，恢复过程中再次崩溃也不会被新的保存时刻覆盖
                "downtime": [self.downtime[0], self.downtime[1]] if self.downtime else None}

    def from_state(self, d, saved_s=None):
        """saved_s：外层运行状态的保存时刻（秒）；本对象自己记了 saved_at 时以它为准。"""
        d = d or {}
        self.snap = d.get("snap") or self.snap
        self.active = set(d.get("active") or [])
        self.mode = d.get("mode") or self.mode
        self.version = int(d.get("version") or 0)
        self.decided = set(d.get("decided") or [])
        self.policy_last = d.get("policy_last") or self.policy_last
        self.tracked = dict(d.get("tracked") or {})
        if self.snap and R.snapshot_problem(self.snap):
            self.snap = None                                  # 状态里带回的快照结构不对：当作没有有效快照（protect 范围会过期保护）
        for e in (self.snap or {}).get("calendar") or []:     # 旧版本状态没有 tracked：从保存的快照补上已生效事件的条目
            if e["cal_id"] not in self.tracked and any(r.partition(":")[2] == e["cal_id"] for r in self.active):
                self.tracked[e["cal_id"]] = e
        saved_ms = d.get("saved_at") or (saved_s * 1000 if saved_s else None)
        pend = d.get("downtime")
        cal = list((self.snap or {}).get("calendar") or [])
        if isinstance(pend, (list, tuple)) and len(pend) == 2 and not R._bad_time(pend[0]) and isinstance(pend[1], list):
            # 上一次恢复还没完成补判就又停了：水位用那次更早的保存时刻，日历合并（同一事件以保存时的已核验条目为准）
            have = {e.get("cal_id") for e in pend[1] if isinstance(e, dict)}
            self.downtime = (float(pend[0]), [e for e in pend[1] if isinstance(e, dict)]
                             + [e for e in cal if e.get("cal_id") not in have])
        elif saved_ms and self.snap:
            self.downtime = (float(saved_ms), cal)

    # ---------------- 读取快照
    def _read(self):
        p = os.path.join(self.ctrl_dir_fn(), "events_control.json")
        try:
            with open(p, encoding="utf-8") as f:
                s = json.load(f)
        except (OSError, ValueError) as e:
            if not isinstance(e, FileNotFoundError):
                self.snap_error = f"控制快照读不了：{type(e).__name__}"
            return                                            # 读不到：沿用上次核验过的快照，不当作「没有事件」
        bad = R.snapshot_problem(s)
        if bad:
            self.snap_error = f"控制快照结构不对：{bad}"        # 不替换最近有效状态；protect 范围按快照过期处理
            return
        self.snap_error = None
        if not self.snap or s["written_at"] >= self.snap.get("written_at", 0):
            self.snap = s

    def protect_scope(self):
        """按当前生效的策略（读取故障时沿用最近有效策略），这个币种属于 protect 范围吗（含关闭后仍生效的保护）。"""
        try:
            return mode_for(self.policy(), self.environment, self.symbol) == "protect" or bool(self.active)
        except Exception:
            return self.mode == "protect" or bool(self.active) or bool(self.policy_last)

    def update(self, now_ms=None, force=False):
        """返回 protect 范围内的阻止原因文字（None = 不阻止）。observation 范围永远返回 None。"""
        now_ms = now_ms or int(time.time() * 1000)
        if force or time.time() - self.read_t >= READ_EVERY_S:
            self.read_t = time.time()
            self._read()
        pol = self.policy()
        mode = mode_for(pol, self.environment, self.symbol)
        sticky = mode != "protect" and bool(self.active)      # 关掉功能时已生效的保护继续，直到正常解除
        scope = mode == "protect" or sticky
        s = self.snap or {}
        age = now_ms - s["written_at"] if s.get("written_at") else None
        cal = list(s.get("calendar") or [])
        have = {e["cal_id"] for e in cal}
        cal += [e for cid, e in self.tracked.items() if cid not in have]   # 快照已清理的已生效事件：用记住的条目继续判断
        missed = set()
        if self.downtime:                                     # 重启后第一次判定：停机期间开始过窗口的事件按「进入过保护」处理
            saved_ms, old_cal = self.downtime
            self.downtime = None
            w0, w1 = pol["window"]
            for e in old_cal:
                if not (R.EVENT_TYPES.get(e["type"]) or {}).get("protectable") or e.get("status") == "canceled":
                    continue
                if e["scheduled_at"] + w0 * 1000 <= now_ms and e["scheduled_at"] + w1 * 1000 >= saved_ms:
                    missed.add(f"window:{e['cal_id']}")
                    if e["cal_id"] not in have:
                        self.tracked.setdefault(e["cal_id"], e)
                        cal.append(e)
        try:
            p = R.protection(now_ms, cal, s.get("results") or {}, s.get("acks") or {}, pol["window"],
                             s.get("calendar_verified_at"), age, protect_scope=scope, active=self.active | missed)
            would = R.protection(now_ms, cal, s.get("results") or {}, s.get("acks") or {},
                                 pol["window"], s.get("calendar_verified_at"), age, protect_scope=True,
                                 active=self.active | self.would | missed)["reasons"]
        except Exception as e:                                # 规则出错：protect 范围保守暂停，observation 不改订单
            p = {"reasons": ["guard_error"], "resume_at": None, "unmet": [f"事件保护判定出错：{type(e).__name__}"]}
            would = ["guard_error"]
        reasons = set(p["reasons"])
        if self.snap_error and scope:
            p = dict(p, unmet=list(p["unmet"]) + [self.snap_error])
        self.would = set(would) | ({"policy_error"} if self.policy_error else set())
        for r in reasons | set(would):                        # 记住进入保护的事件（连同条目），直到正常解除
            k, _, cid = r.partition(":")
            if k in ("window", "await") and cid in have:
                self.tracked[cid] = next(e for e in s["calendar"] if e["cal_id"] == cid)
        live_ids = {r.partition(":")[2] for r in reasons | set(would)}
        self.tracked = {cid: e for cid, e in self.tracked.items() if cid in live_ids}
        if self.policy_error and (mode == "protect" or sticky):
            reasons.add("policy_error")
            p = dict(p, unmet=list(p["unmet"]) + [f"事件保护配置读取失败（{self.policy_error}），沿用上次有效配置并暂停新增敞口"])
        new_active = reasons if (mode == "protect" or sticky) else set()
        if new_active != self.active or mode != self.mode:
            self.version += 1
            self._log(now_ms, mode, self.active, new_active, p)
        self.active, self.mode, self.last = new_active, ("protect" if sticky and new_active else mode), p
        if not self.active:
            if self.would and mode == "observation":
                self._observe(now_ms, p)
            return None
        return self.block_text()

    def policy(self):
        """当前生效的策略：读取故障时沿用最近一次有效策略（从没有过有效策略、且上次也不是 protect 时才按 observation）。"""
        pol = load_policy(self.ctrl_dir_fn())
        if pol["state"] == "ok":
            self.policy_last = {"enabled": pol["enabled"], "protect": pol["protect"], "window": list(pol["window"])}
            self.policy_error = None
            return pol
        if pol["state"] == "absent" and self.policy_last is None and self.mode != "protect":
            self.policy_error = None
            return pol                                         # 从没配置过：observation
        self.policy_error = pol["error"] or "策略文件不见了（之前配置过）"
        if self.policy_last:
            last = self.policy_last
            return dict(last, window=tuple(last["window"]), state="last_valid", error=self.policy_error)
        # 没有可沿用的配置，但上次运行就是 protect：按 protect 处理本币种（宁可多停，不悄悄放开）
        return dict(pol, enabled=True, protect=[{"environment": self.environment, "symbol": self.symbol}],
                    state="assumed_protect")

    def block_text(self):
        if not self.active:
            return None
        names = []
        for r in sorted(self.active):
            k, _, cid = r.partition(":")
            typ = cid.split(":")[0] if cid else ""
            nm = R.EVENT_TYPES.get(typ, {}).get("name", typ)
            names.append({"window": f"{nm}保护窗口", "await": f"{nm}等待数据或核对", "calendar_stale": "事件日历过期",
                          "control_stale": "事件控制快照过期", "policy_error": "事件保护配置读取失败",
                          "guard_error": "事件保护判定出错"}.get(k, r))
        return "事件保护：" + "、".join(names)

    # ---------------- 决策记录（幂等）
    def _decision_id(self, reasons):
        key = json.dumps([sorted(reasons), R.POLICY_VERSION, self.account_id, self.environment, self.symbol])
        return hashlib.sha256(key.encode()).hexdigest()[:16]

    def _write(self, rec):
        try:
            os.makedirs(self.log_dir, exist_ok=True)
            with open(os.path.join(self.log_dir, f"event_guard_{self.environment}_{safe_sym(self.symbol)}.jsonl"), "a",
                      encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        except OSError:
            pass

    def _log(self, now_ms, mode, old, new, p):
        rec = {"t": now_ms, "decision_id": self._decision_id(new), "environment": self.environment,
               "strategy": self.strategy, "event_mode": mode, "symbol": self.symbol, "account_id": self.account_id,
               "policy_version": R.POLICY_VERSION, "rule_version": R.RULE_VERSION, "reasons": sorted(new),
               "added": sorted(new - old), "removed": sorted(old - new), "resume_at": p["resume_at"],
               "unmet": p["unmet"], "action": "protect" if new else "resume", "guard_version": self.version}
        self._write(rec)

    def _observe(self, now_ms, p):
        did = "obs-" + self._decision_id(self.would)
        if did in self.decided:
            return
        self.decided.add(did)
        self._write({"t": now_ms, "decision_id": did, "environment": self.environment, "strategy": self.strategy,
                     "event_mode": "observation", "symbol": self.symbol, "account_id": self.account_id,
                     "policy_version": R.POLICY_VERSION, "reasons": sorted(self.would), "unmet": p["unmet"],
                     "resume_at": p["resume_at"], "action": "would_protect（观察模式：没有改变订单）"})

    def status(self, now_ms=None):
        now_ms = now_ms or int(time.time() * 1000)
        s = self.snap or {}
        cal = R.upcoming(s.get("calendar") or [], now_ms, 3 * 86400_000)
        nxt = next((e for e in cal if e["scheduled_at"] >= now_ms and e.get("status") != "canceled"), None)
        return {"event_mode": self.mode, "environment": self.environment, "strategy": self.strategy,
                "active": sorted(self.active), "would": sorted(self.would), "block": self.block_text(),
                "resume_at": self.last.get("resume_at"), "unmet": self.last.get("unmet"),
                "control_age_ms": now_ms - s["written_at"] if s.get("written_at") else None,
                "next_event": nxt, "version": self.version, "policy_error": self.policy_error,
                "snapshot_error": self.snap_error}

    def identity(self):
        """影响执行行为的事件配置身份（进入验证会话；observation 不改变行为）。"""
        pol = self.policy()
        m = mode_for(pol, self.environment, self.symbol)
        return None if m == "observation" else f"events-r{R.RULE_VERSION}-p{R.POLICY_VERSION}-{pol['window'][0]}_{pol['window'][1]}"
