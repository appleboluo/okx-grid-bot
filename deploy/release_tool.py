"""
服务器端的受控升级 / 回滚工具（只用标准库；deploy.sh 通过 SSH 调用 `upgrade`，也可以在服务器上手动运行）。

为什么需要它：服务端 okx-grid 用 KillMode=process，重启服务不会重启交易进程；直接把新文件 rsync 到运行目录，
正在跑的交易进程还是旧代码，之后才启动的进程会看到新文件 —— 新旧代码可能混跑。旧版本（EXEC5）的服务端不认识
维护标记，只要看到 desired 里 restart=true 就会马上把交易拉起来。

`upgrade` 的顺序（兼容当前生产旧版本 EXEC5）：
  1. precheck   目标版本能接住现有状态：状态文件版本一致；有仍生效的事件保护 / 配置过的保护时，目标版本必须认识它们。
                不通过 → 退出码 1，什么都没改
  2. 记录       每个交易的 desired（运行意图）原样备份到 data/control/upgrade_desired_before.json；
                在跑的交易 = 状态文件里进程还活着的 ∪ 进程表里本目录的 main.py
  3. 冻结       写维护标记（新版本服务端认识）；在跑交易的 desired 临时标 user_stopped、去掉 restart（旧服务端也不会拉起）；
                用户停掉的币种不碰
  4. 静止       systemctl stop 必须成功并确认不是 active → 停事件采集并确认退出 → 给在跑交易写
                {"close": false, "keep_cycle": true}（撤单、保留持仓和风险周期），等进程退出 → 逐个严格核对最终状态
                （按真实执行者的读取契约：版本 / 品种 / 模式、closed 严格为 false、风险周期身份完整且不变、
                账本 cash / pos / fees / funding 都是有限数字、orders（含撤单中）/ pending / intents / unsettled 全空、没有待核对）
                → 复查本目录不再有任何交易 / 采集进程
  5. 备份代码   运行目录当前代码复制到 <发布目录>/prev-<发布标识>，按代码清单核对完全一致
  6. 切换       rsync 目标版本整体进运行目录，退出码 0 且按清单和目标完全一致，才写 RELEASE
  7. 启动       冻结中启动服务端并确认 active（这时不会拉起交易）→ desired 恢复原样、只给第 4 步核对通过的交易加 restart
                → 去掉维护标记 → 核对每个交易进程都是切换之后启动的目标版本、事件采集快照新鲜（状态结构不对也算核对失败，不抛异常）

失败恢复（受控，不强行）：
  · 还没切换代码：解除冻结（停服务端失败等什么都没停的情况直接复原）；已停下且核对通过的交易冻结中重启服务端后接着原周期拉起；
    核对没通过的交易保持冻结（风险周期没有结束），结果为「需要人工」
  · 已切换代码（新服务端 / 新交易可能已经启动）：先重新冻结并再次静止（停服务端、采集、新进程，严格核对最终状态和风险周期），
    确认安全才用备份换回旧代码（清单核对）并恢复 RELEASE，再冻结中启动、恢复意图、核对旧进程；
    停不下、状态核对不过（例如撤单没确认）→ 不在原地换文件，停在维护状态
  · 换回旧代码之前，在最终静止状态上重新做兼容性预检查（新版本可能留下旧版本接不住的保护状态）；接不住就停在维护状态
  · 每一个准备拉起的交易，都按「现在」磁盘上的最终状态重新严格核对（历史上核对通过不算数），没通过的保持停止
  · 恢复中任何一步失败：保留维护标记和冻结的运行意图，upgrade_last.json 写明 phase / code_on / 人工步骤
  · recover：有 prev 备份时按清单判断是否切换过；备份前就停下（没有 prev）时，必须和升级开始时记录的原代码清单一致才恢复

退出码：0 完成；1 被拒绝（什么都没改）；3 升级没完成但已受控恢复并核对（旧代码 + 原运行意图 + 原风险周期）；
        2 需要人工（phase=recovery_failed：维护标记和冻结保留；phase=recovered_partial：旧代码在跑，核对没通过的交易保持停止）
人工处理好原因后：python release_tool.py recover --dir 运行目录（重新静止核对 → 必要时换回旧代码 → 恢复原运行意图 → 核对）
工具身份：deploy.sh 传 --expect-tool-sha（本机已审核版本的 SHA256），服务器上的工具不一致直接拒绝（回滚也用这份固定工具，
         不从回滚目标复制——旧 EXEC5 备份本来就没有这个工具）

用法：python release_tool.py <命令> --dir 运行目录 [--target 目标代码目录] [--release 发布标识] [--expect-tool-sha …]
  status / precheck / upgrade / recover / resume / verify / sha
"""
import argparse
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import time

MODES = ("demo", "live")
# 运行目录里属于用户 / 运行数据、升级时不能动的路径（和 deploy.sh 的排除项一致）
KEEP = (".venv", "data", "logs", "backtest_results", "config.yaml", "client.json", "research.yaml", "RELEASE",
        ".deploy_manifest", "backups", ".git", "macapp", "__pycache__", ".DS_Store")
KEEP_PREFIX = ("config_override_",)
KEEP_SUFFIX = (".pyc",)


class UpgradeError(Exception):
    def __init__(self, msg, ok=None, bad=None):
        super().__init__(msg)
        self.msg, self.ok, self.bad = msg, list(ok or []), list(bad or [])

    def __str__(self):
        return self.msg


def ctrl_dir(base):
    return os.path.join(base, "data", "control")


def read_json(p):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def write_json(p, obj):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = f"{p}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, p)


def pid_alive(pid, needle="main.py"):
    if not pid:
        return False
    try:
        os.kill(int(pid), 0)
    except (OSError, ValueError):
        return False
    try:
        with open(f"/proc/{int(pid)}/cmdline", "rb") as f:
            return needle.encode() in f.read()
    except OSError:
        return True                                   # 没有 /proc（本机测试）：只按进程存在判断


def project_procs(base, kinds=("demo", "live", "events-worker")):
    """本运行目录下的 main.py 进程：[(pid, 种类, 币种或 None)]。用 /proc 的 cwd 和命令行判断，不会误认别的项目。"""
    out = []
    if not os.path.isdir("/proc"):
        return out                                    # 本机测试环境没有 /proc：由调用方注入
    base_r = os.path.realpath(base)
    for d in os.listdir("/proc"):
        if not d.isdigit() or int(d) == os.getpid():
            continue
        try:
            with open(f"/proc/{d}/cmdline", "rb") as f:
                args = [a.decode("utf-8", "replace") for a in f.read().split(b"\0") if a]
            cwd = os.path.realpath(os.readlink(f"/proc/{d}/cwd"))
        except OSError:
            continue
        if cwd != base_r or not any(a.endswith("main.py") for a in args):
            continue
        i = next(k for k, a in enumerate(args) if a.endswith("main.py"))
        kind = args[i + 1] if len(args) > i + 1 else ""
        if kind in kinds:
            sym = args[args.index("--symbol") + 1] if "--symbol" in args and args.index("--symbol") + 1 < len(args) else None
            out.append((int(d), kind, sym))
    return out


def bots(base):
    """[(模式, 币种文件名部分, 状态)]：按状态文件列出全部交易，running = 进程还活着。"""
    out = []
    for fn in sorted(os.listdir(ctrl_dir(base))) if os.path.isdir(ctrl_dir(base)) else []:
        m = re.match(r"^status_(demo|live)_(.+)\.json$", fn)
        if not m:
            continue
        st = read_json(os.path.join(ctrl_dir(base), fn)) or {}
        out.append({"mode": m.group(1), "key": m.group(2), "symbol": st.get("symbol") or m.group(2),
                    "pid": st.get("pid"), "running": pid_alive(st.get("pid")) and st.get("state") not in ("stopped",),
                    "status": st})
    return out


def _const(path, name):
    try:
        with open(path, encoding="utf-8") as f:
            m = re.search(rf"^{name}\s*=\s*(\d+)", f.read(), re.M)
        return int(m.group(1)) if m else None
    except OSError:
        return None


def _guard_version(target):
    return _const(os.path.join(target, "event_guard.py"), "GUARD_STATE_VERSION") or \
        (1 if os.path.exists(os.path.join(target, "event_guard.py")) else 0)


def precheck(base, target, current_guard=None):
    """返回问题列表（空 = 可以切换到 target）。current_guard = 当前运行版本的事件保护状态版本（默认读运行目录）。"""
    problems = []
    tgt_state = _const(os.path.join(target, "live.py"), "STATE_VERSION")
    tgt_guard = _guard_version(target)
    cur_guard = current_guard if current_guard is not None else _guard_version(base)
    if tgt_state is None:
        problems.append(f"目标目录 {target} 里找不到 live.py 的 STATE_VERSION，不是有效的程序版本")
    c = ctrl_dir(base)
    pol = read_json(os.path.join(c, "events_policy.json"))
    if os.path.exists(os.path.join(c, "events_policy.json")) and pol is None:
        problems.append("events_policy.json 读不了：无法确认保护配置，先修好再切换")
    configured = bool((pol or {}).get("protect")) and (pol or {}).get("enabled", True)
    for fn in sorted(os.listdir(c)) if os.path.isdir(c) else []:
        m = re.match(r"^state_(demo|live)_(.+)\.json$", fn)
        if not m:
            continue
        st = read_json(os.path.join(c, fn))
        if st is None:
            problems.append(f"{fn} 读不了，无法确认风险周期能否保留")
            continue
        if tgt_state is not None and st.get("version") != tgt_state:
            problems.append(f"{fn} 是状态版本 {st.get('version')}，目标版本只认 {tgt_state}：会无法接着原风险周期")
        eg = st.get("event_guard") or {}
        active = eg.get("active") or []
        need = 3 if any(str(r).startswith("window:") for r in active) else 2   # 窗口中长停机转等待需要 3
        if active and tgt_guard < need:
            problems.append(f"{fn} 还有仍在生效的事件保护 {active}，目标版本（事件保护状态版本 {tgt_guard}）不能完整接住"
                            f"（窗口 / 等待原因的长停机处理）。请等保护按正常条件解除，或人工核对后自行处理")
        if ((eg.get("policy_last") or {}).get("protect") or configured) and tgt_guard < 2:
            problems.append(f"{fn}：已配置过事件保护（最近有效配置 / 当前配置），目标版本不认识「最近有效配置」，"
                            f"配置文件出故障时会退成观察模式。请先把保护改回观察并确认，或不要回滚到这个版本")
    return problems


def code_manifest(d):
    """运行代码清单：相对路径 -> SHA256（不含用户数据、配置、日志、虚拟环境、RELEASE）。"""
    out = {}
    for root, dirs, files in os.walk(d):
        rel_root = os.path.relpath(root, d)
        if rel_root == ".":
            dirs[:] = [x for x in dirs if x not in KEEP and not x.startswith(KEEP_PREFIX)]
        dirs[:] = [x for x in dirs if x != "__pycache__"]
        for fn in files:
            rel = os.path.normpath(os.path.join(rel_root, fn))
            top = rel.split(os.sep)[0]
            if top in KEEP or top.startswith(KEEP_PREFIX) or fn.endswith(KEEP_SUFFIX) or fn == ".DS_Store":
                continue
            p = os.path.join(root, fn)
            if os.path.islink(p):
                out[rel] = "link:" + os.readlink(p)
                continue
            h = hashlib.sha256()
            with open(p, "rb") as f:
                for chunk in iter(lambda: f.read(1 << 20), b""):
                    h.update(chunk)
            out[rel] = h.hexdigest()
    return out


def manifest_id(m):
    return hashlib.sha256(json.dumps(sorted(m.items())).encode()).hexdigest()[:16]


def _sh(cmd, timeout=120):
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or "") + (p.stderr or "")
    except (OSError, subprocess.TimeoutExpired) as e:
        return 999, str(e)


def sync_code(src, dst, run=_sh):
    """把 src 的代码整体同步到 dst（保留 dst 的用户数据），rsync 退出码必须为 0，并按清单核对完全一致。"""
    ex = []
    for k in KEEP:
        ex += ["--exclude", k]
    for k in KEEP_PREFIX:
        ex += ["--exclude", k + "*"]
    ex += ["--exclude", "*.pyc"]
    rc, out = run(["rsync", "-a", "--delete"] + ex + [src.rstrip("/") + "/", dst.rstrip("/") + "/"])
    if rc != 0:
        raise UpgradeError(f"复制代码失败（rsync 退出码 {rc}）：{out[-300:]}")
    a, b = code_manifest(src), code_manifest(dst)
    if a != b:
        diff = sorted(set(a.items()) ^ set(b.items()))[:5]
        raise UpgradeError(f"复制后代码和来源不一致（{len(set(a.items()) ^ set(b.items()))} 处），例如 {diff}")
    return manifest_id(b)


def service_stop(service, run=_sh):
    rc, out = run(["sudo", "-n", "systemctl", "stop", service])
    if rc != 0:
        raise UpgradeError(f"停止服务端失败（退出码 {rc}）：{out[-200:]}")
    rc, out = run(["systemctl", "is-active", service])
    if out.strip() == "active":
        raise UpgradeError("systemctl stop 之后服务端仍是 active")


def service_start(service, run=_sh):
    rc, out = run(["sudo", "-n", "systemctl", "start", service])
    if rc != 0:
        raise UpgradeError(f"启动服务端失败（退出码 {rc}）：{out[-200:]}")
    for _ in range(10):
        rc, out = run(["systemctl", "is-active", service])
        if out.strip() == "active":
            return
        time.sleep(1)
    raise UpgradeError("服务端启动后没有变成 active")


def stop_worker(timeout=30, base=None, scan=None):
    """停止本目录的事件采集进程，确认全部退出才返回停掉的进程号；超时抛 UpgradeError（不能当成功）。"""
    if scan is not None:
        pids = [p for p, kind, _ in scan() if kind == "events-worker"]
    elif base is not None and os.path.isdir("/proc"):
        pids = [p for p, kind, _ in project_procs(base, ("events-worker",))]
    else:
        out = subprocess.run(["pgrep", "-f", "main.py events-worker"], capture_output=True, text=True).stdout
        pids = [int(x) for x in out.split() if x.strip().isdigit() and int(x) != os.getpid()]
    for p in pids:
        try:
            os.kill(p, signal.SIGTERM)
        except OSError:
            pass
    t0 = time.time()
    while any(pid_alive(p, "events-worker") for p in pids):
        if time.time() - t0 >= timeout:
            raise UpgradeError(f"事件采集进程 {pids} 在 {timeout:.0f} 秒内没有退出")
        time.sleep(0.5)
    return pids


def _state_path(base, mode, key):
    return os.path.join(ctrl_dir(base), f"state_{mode}_{key}.json")


LEDGER_FIELDS = ("cash", "pos", "fees", "funding")      # 和 live.Ledger.FIELDS 一致（EXEC5 起不变）


def _finite(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and v not in (float("inf"), float("-inf"))


def final_state_problem(base, mode, key, cycle_before, state_version, symbol=None):
    """维护停止后的持久状态严格核对（按真实执行者 load_state / Ledger.from_dict 的契约）：返回问题说明，None = 通过。
    要求：版本 / 品种 / 模式一致；closed 严格为 false；风险周期身份完整且和停止前一致；账本四个字段都是有限数字；
    挂单（orders，含撤单中）、未决挂单、调仓意图、未结算订单全部为空；没有待核对。"""
    st = read_json(_state_path(base, mode, key))
    if not isinstance(st, dict):
        return "最终状态文件不存在或读不了"
    if st.get("version") != state_version:
        return f"状态版本 {st.get('version')} ≠ {state_version}"
    if st.get("mode") != mode or (symbol and st.get("symbol") != symbol):
        return f"状态文件属于 {st.get('symbol')} {st.get('mode')}，不是 {symbol or key} {mode}"
    if st.get("closed") is not False:
        return f"closed={st.get('closed')!r}（必须严格为 false：风险周期不能结束）"
    cyc = st.get("cycle") if isinstance(st.get("cycle"), dict) else {}
    if not cyc.get("id") or cyc.get("id") != cycle_before:
        return f"风险周期 {cyc.get('id')} 和停止前 {cycle_before} 不一致"
    if not isinstance(cyc.get("tag"), str) or not cyc["tag"] or not _finite(cyc.get("start_ms")) or not cyc["start_ms"]:
        return "风险周期缺 tag / start_ms，执行者无法接着这个周期"
    led = st.get("ledger")
    if not isinstance(led, dict) or any(not _finite(led.get(k)) for k in LEDGER_FIELDS):
        return f"账本不完整（需要 {'、'.join(LEDGER_FIELDS)} 都是有限数字）：{str(led)[:80]}"
    for k in ("orders", "pending", "intents", "unsettled"):
        v = st.get(k)
        if not isinstance(v, dict):
            return f"状态里缺少 {k}（无法确认没有未完成的订单）"
        if v:
            what = {"orders": "挂单 / 撤单中的订单", "pending": "未决挂单", "intents": "调仓意图",
                    "unsettled": "未结算订单"}[k]
            return f"还有未处理的{what}：{len(v)} 笔（撤单 / 成交没确认，不能认定已静止）"
    if st.get("review"):
        return f"待核对：{st['review']}"
    return None


def quiesce(base, timeout=240, why="升级维护", scan=None, state_version=None):
    """维护停止在跑的交易。返回 (停下的交易列表, 问题列表)；不改 desired（由 upgrade 统一处理）。"""
    c = ctrl_dir(base)
    sv = state_version if state_version is not None else _const(os.path.join(base, "live.py"), "STATE_VERSION")
    running = {(b["mode"], b["key"]): b for b in bots(base) if b["running"]}
    for pid, kind, sym in (scan() if scan else project_procs(base)):
        if kind in MODES and sym:
            key = re.sub(r"[^A-Za-z0-9_\-]", "_", sym)
            running.setdefault((kind, key), {"mode": kind, "key": key, "symbol": sym, "pid": pid, "running": True})
    running = list(running.values())
    m = read_json(os.path.join(c, "maintenance.json")) or {}
    write_json(os.path.join(c, "maintenance.json"), dict(m, t=time.time(), why=why,
                                                          bots=[[b["mode"], b["key"], b["symbol"]] for b in running]))
    problems = []
    for b in running:
        st = read_json(_state_path(base, b["mode"], b["key"]))
        b["cycle_before"] = ((st or {}).get("cycle") or {}).get("id")
        if not b["cycle_before"]:
            problems.append(f"{b['symbol']}（{b['mode']}）停止前的状态文件读不到风险周期，不停止它")
    if problems:
        return running, problems
    for b in running:
        write_json(os.path.join(c, f"stop_{b['mode']}_{b['key']}.json"),
                   {"close": False, "keep_cycle": True, "maintenance": True, "t": time.time()})
    t0 = time.time()
    while any(pid_alive(b["pid"]) for b in running):
        if time.time() - t0 >= timeout:
            break
        time.sleep(1)
    for b in running:
        st = read_json(os.path.join(c, f"status_{b['mode']}_{b['key']}.json")) or {}
        name = f"{b['symbol']}（{b['mode']}）"
        if pid_alive(b["pid"]):
            problems.append(f"{name} 在 {timeout:.0f} 秒内没有退出")
            continue
        if st.get("state") != "stopped" or st.get("cleanup_error") or st.get("review"):
            problems.append(f"{name} 收尾没有完成：state={st.get('state')} {st.get('cleanup_error') or st.get('review') or ''}")
        bad = final_state_problem(base, b["mode"], b["key"], b["cycle_before"], sv, b.get("symbol"))
        if bad:
            problems.append(f"{name} 最终状态核对没通过：{bad}")
        elif st.get("state") == "stopped" and not st.get("cleanup_error") and not st.get("review"):
            b["final_ok"] = True                          # 只有核对通过的才会在之后被接着原周期拉起
    return running, problems


def resume(base):
    try:
        os.remove(os.path.join(ctrl_dir(base), "maintenance.json"))
    except OSError:
        pass


def _desired_files(base):
    c = ctrl_dir(base)
    return {fn: read_json(os.path.join(c, fn)) for fn in sorted(os.listdir(c)) if fn.startswith("desired_")} \
        if os.path.isdir(c) else {}


def _restore_desired(base, saved, restart_keys):
    """desired 恢复成升级前的原样；只给刚才停下的交易加 restart=true（用户停掉的币种不会被拉起）。"""
    c = ctrl_dir(base)
    for fn, d in saved.items():
        if d is not None:
            write_json(os.path.join(c, fn), d)
    for mode, key in restart_keys:
        fn = f"desired_{mode}_{key}.json"
        d = dict(saved.get(fn) or {"run": True})
        d.update(run=True, restart=True, user_stopped=False, why_resume="升级 / 回滚维护后接着原风险周期启动")
        write_json(os.path.join(c, fn), d)


def _freeze(base, saved, keys, why):
    """冻结：写维护标记（新版本服务端认识）+ 这些交易的 desired 标 user_stopped、去掉 restart（旧版本服务端也不会拉起）。"""
    c = ctrl_dir(base)
    m = read_json(os.path.join(c, "maintenance.json")) or {}
    write_json(os.path.join(c, "maintenance.json"), dict(m, t=time.time(), why=why))
    for mode, key in keys:
        fn = f"desired_{mode}_{key}.json"
        d = dict(saved.get(fn) or {})
        d.pop("restart", None)
        d.update(user_stopped=True, why="升级维护中（完成后恢复原样）")
        write_json(os.path.join(c, fn), d)


def verify(base, release, expect, timeout=240, worker=True, since=None):
    """expect = [[模式, 文件名部分, 币种]]。返回问题列表（状态文件结构不对也算问题，不抛异常）。
    release = 目标发布标识（新版本会在状态里报告）；回滚到不报告发布标识的旧版本时用 since：进程必须是切换之后启动的。"""
    c = ctrl_dir(base)
    t0 = time.time()
    while True:
        problems = []
        for mode, key, sym in expect:
            st = read_json(os.path.join(c, f"status_{mode}_{key}.json"))
            st = st if isinstance(st, dict) else {}
            code = st.get("code")
            if not pid_alive(st.get("pid")) or st.get("state") != "running":
                problems.append(f"{sym}（{mode}）还没有恢复运行（state={st.get('state')}）")
            elif release and not isinstance(code, dict):
                problems.append(f"{sym}（{mode}）状态里的版本信息结构不对：{str(code)[:60]}")
            elif release and code.get("release") != release:
                problems.append(f"{sym}（{mode}）运行的版本是 {code.get('release')}，不是 {release}")
            elif since and (not _finite(st.get("started")) or float(st["started"]) < since):
                problems.append(f"{sym}（{mode}）的进程是切换代码之前启动的（可能还是旧代码）")
        if worker:
            snap = read_json(os.path.join(c, "events_control.json"))
            w = snap.get("written_at") if isinstance(snap, dict) else None
            if not _finite(w) or time.time() * 1000 - w > 30_000:
                problems.append("事件采集控制快照不新鲜（采集进程可能没起来）")
        if not problems or time.time() - t0 > timeout:
            return problems
        time.sleep(3)


# 退出码（deploy.sh 按它给出说明；upgrade_last.json 的 phase / code_on 写明实际状态）
RC_DONE = 0          # 升级完成：新版本在跑、核对通过、维护标记已去掉
RC_REFUSED = 1       # 预检查拒绝 / 参数错误：什么都没改（没停任何进程、没动代码和运行意图）
RC_MANUAL = 2        # 需要人工：恢复失败或被安全条件阻断。维护标记和冻结的运行意图保留（服务端不会自动拉起交易），
#                      code_on 写明运行目录现在是哪个版本，原运行意图备份在 data/control/upgrade_desired_before.json
RC_RECOVERED = 3     # 升级没完成，但已安全恢复：旧代码（按清单核对）+ 原运行意图 + 原风险周期，旧进程已核对在跑
RC_TEXT = {RC_DONE: "done", RC_REFUSED: "refused", RC_MANUAL: "manual", RC_RECOVERED: "recovered"}


class _Ctx:
    def __init__(self, base, target, release, rels, service, run, scan, quiesce_timeout, worker_timeout,
                 verify_timeout, check_worker, say, log, last):
        self.base, self.target, self.release, self.rels, self.service = base, target, release, rels, service
        self.run, self.scan, self.say, self.log, self.last = run, scan, say, log, last
        self.quiesce_timeout, self.worker_timeout, self.verify_timeout = quiesce_timeout, worker_timeout, verify_timeout
        self.check_worker = check_worker
        self.prev = os.path.join(rels, f"prev-{release}")

    def step(self, msg):
        self.log["steps"].append([round(time.time(), 1), msg])
        write_json(self.last, self.log)
        self.say("== " + msg)

    def save(self, **kw):
        self.log.update(kw)
        write_json(self.last, self.log)

    def procs(self):
        return self.scan() if self.scan else project_procs(self.base)

    def running_keys(self):
        keys = {(b["mode"], b["key"]) for b in bots(self.base) if b["running"]}
        for pid, kind, sym in self.procs():
            if kind in MODES and sym:
                keys.add((kind, re.sub(r"[^A-Za-z0-9_\-]", "_", sym)))
        return keys


def _quiet(ctx, why):
    """让运行目录真正静止：停服务端（确认不是 active）→ 停采集（确认退出）→ 维护停止所有在跑交易并严格核对最终状态
    → 复查进程。返回 (核对通过、可接着原周期拉起的交易, 核对没通过的交易)；停不下 / 进程还在就抛 UpgradeError。"""
    service_stop(ctx.service, ctx.run)
    ctx.log["service_stopped"] = True
    stop_worker(ctx.worker_timeout, base=ctx.base, scan=ctx.scan)
    stopped, probs = quiesce(ctx.base, ctx.quiesce_timeout, why, scan=ctx.scan)
    ok = [(b["mode"], b["key"]) for b in stopped if b.get("final_ok")]
    bad = [(b["mode"], b["key"]) for b in stopped if not b.get("final_ok")]
    cyc = ctx.log.setdefault("cycles", {})
    for b in stopped:                                     # 再次静止时（新版本跑过一会）风险周期也必须和最初一致
        k = f"{b['mode']}/{b['key']}"
        if b.get("cycle_before") and cyc.setdefault(k, b["cycle_before"]) != b["cycle_before"]:
            probs.append(f"{b['symbol']}（{b['mode']}）风险周期从 {cyc[k]} 变成了 {b['cycle_before']}")
            bad.append((b["mode"], b["key"]))
            ok = [x for x in ok if x != (b["mode"], b["key"])]
    ctx.save(quiesce_problems=probs)
    left = ctx.procs()
    if left:
        raise UpgradeError(f"仍有本目录的交易 / 采集进程：{left}", ok, bad)
    if any(pid_alive(b.get("pid")) for b in stopped):
        raise UpgradeError("有交易进程在超时内没有退出：" + "；".join(probs), ok, bad)
    return ok, bad, probs


def _start_and_release(ctx, saved, restart_keys, hold, release, since):
    """静止状态下启动服务端：先在冻结中启动（确认 active，这时不会拉起交易）→ 恢复原运行意图（只给 restart_keys 加 restart；
    hold 里的交易保持 user_stopped）并去掉维护标记 → 核对。启动失败时维护标记和冻结都还在。返回核对问题列表。"""
    service_start(ctx.service, ctx.run)
    ctx.log["service_stopped"] = False
    _restore_desired(ctx.base, saved, restart_keys)
    if hold:
        c = ctrl_dir(ctx.base)
        for mode, key in hold:
            fn = f"desired_{mode}_{key}.json"
            d = dict(saved.get(fn) or {})
            d.pop("restart", None)
            d.update(user_stopped=True, why="升级维护：最终状态核对没通过，待人工核对后再启动（风险周期没有结束）")
            write_json(os.path.join(c, fn), d)
    resume(ctx.base)
    want = {tuple(k) for k in restart_keys}
    expect = [x for x in ctx.log.get("bots") or [] if (x[0], x[1]) in want]
    return verify(ctx.base, release, expect, ctx.verify_timeout, worker=ctx.check_worker, since=since)


def _manual(ctx, saved, keys, err, code_on):
    """恢复失败 / 被阻断：保持冻结（维护标记 + desired 不自动拉起），写清当前代码版本和人工处理步骤。"""
    try:
        _freeze(ctx.base, saved, keys, f"升级到 {ctx.release} 失败，等待人工处理")
    except Exception as e:                                # 连冻结都写不进去：照实记录
        err += f"；重新冻结也失败：{e}"
    ctx.save(phase="recovery_failed", recovery_error=err, code_on=code_on, rc=RC_MANUAL,
             manual_steps=["不要直接启动服务端或交易：先看 upgrade_last.json 的 recovery_error / quiesce_problems / code_on",
                           "处理好原因（进程停不下、未决订单 / 撤单没确认、账本或风险周期不对、服务端起不来等）后运行："
                           f"python3 <发布目录>/release_tool.py recover --dir {ctx.base}",
                           "recover 会重新静止并严格核对，再（必要时）换回旧代码、恢复原运行意图并核对；"
                           "原运行意图备份在 data/control/upgrade_desired_before.json"])
    ctx.say(f"⛔ {err}。维护标记和冻结的运行意图已保留（服务端不会自动拉起交易），运行目录当前代码：{code_on}。"
            f"请人工处理（记录在 {ctx.last}）")
    return RC_MANUAL


def _restore_release(ctx):
    try:
        os.remove(os.path.join(ctx.base, "RELEASE.tmp"))
    except OSError:
        pass
    old_rel = ctx.log.get("prev_release")
    if old_rel is None:
        try:
            os.remove(os.path.join(ctx.base, "RELEASE"))
        except OSError:
            pass
    else:
        with open(os.path.join(ctx.base, "RELEASE"), "w") as f:
            f.write(old_rel + "\n")


def _recover(ctx, saved, keys, restart_keys, hold, switched, requiet):
    """受控恢复。requiet（新版本可能启动过 / 人工恢复）→ 先重新冻结并让运行目录真正静止、严格核对，才换回旧代码；
    已切换代码时只要有一个交易的状态核对不过、或停不下，就停在维护状态（RC_MANUAL），不在原地换文件。"""
    code_on = "new" if switched else "old"
    restart_keys, hold = {tuple(k) for k in restart_keys}, {tuple(k) for k in hold}
    try:
        _freeze(ctx.base, saved, keys, f"升级到 {ctx.release} 失败，恢复中")
        if not requiet and ctx.log.get("service_stopped") is False and not restart_keys and not hold:
            # 还没停任何东西（例如停服务端失败）：解除冻结即可，交易一直在原代码上运行
            _restore_desired(ctx.base, saved, [])
            resume(ctx.base)
            ctx.save(phase="recovered", code_on="old", rc=RC_RECOVERED, restarted=[])
            ctx.say("✅ 已恢复：什么都没有切换或停止，交易一直在原代码上运行，运行意图恢复原样")
            return RC_RECOVERED
        if requiet:
            ctx.step("恢复：重新冻结并静止（停服务端 / 采集 / 可能已启动的交易），严格核对后才动代码")
            ok, bad, probs = _quiet(ctx, f"升级到 {ctx.release} 失败，恢复中")
            restart_keys = (restart_keys | set(ok)) - set(bad)
            hold = (hold | set(bad)) - set(ok)
            if bad and switched:
                raise UpgradeError("代码已切换、且有交易的最终状态核对没通过，不能在原地换回代码："
                                   + "；".join(probs or [str(sorted(bad))]))
        if switched:
            # 新版本跑过、可能留下旧版本接不住的保护状态（生效中的原因 / 最近有效配置）：在最终静止状态上重新核对兼容性，
            # 接不住就停在维护状态（不擦保护状态、不硬换代码）
            probs = precheck(ctx.base, ctx.prev, current_guard=_guard_version(ctx.base))
            if probs:
                raise UpgradeError("旧代码接不住新版本留下的最终状态，不能自动换回：" + "；".join(probs))
            ctx.step("恢复：用备份换回旧代码并按清单核对")
            sync_code(ctx.prev, ctx.base, ctx.run)
            code_on = "old"
            _restore_release(ctx)
        # 每一个准备拉起的交易，都按「现在」磁盘上的最终状态再严格核对一次（历史上核对通过不算数）
        sv = _const(os.path.join(ctx.base, "live.py"), "STATE_VERSION")
        cyc = ctx.log.get("cycles") or {}
        for k in sorted(restart_keys):
            sym = next((x[2] for x in ctx.log.get("bots") or [] if (x[0], x[1]) == k), None)
            bad = "停止前的风险周期没有记录" if not cyc.get(f"{k[0]}/{k[1]}") else \
                final_state_problem(ctx.base, k[0], k[1], cyc[f"{k[0]}/{k[1]}"], sv, sym)
            if bad:
                restart_keys.discard(k)
                hold.add(k)
                ctx.log.setdefault("hold_reasons", {})[f"{k[0]}/{k[1]}"] = bad
        ctx.step("恢复：冻结中启动服务端，再恢复原运行意图（只拉起核对通过的交易）并核对旧进程")
        t = time.time()
        if ctx.log.get("service_stopped") is False:
            service_stop(ctx.service, ctx.run)            # 服务端还在跑：确认停下后在冻结中重新启动
        vp = _start_and_release(ctx, saved, sorted(restart_keys), sorted(hold), None, t)
        if vp:
            raise UpgradeError("恢复后核对没通过：" + "；".join(vp))
        ctx.log["restart_keys"] = sorted([list(k) for k in restart_keys])
        if hold:
            ctx.save(phase="recovered_partial", code_on="old", rc=RC_MANUAL, held=sorted([list(k) for k in hold]))
            ctx.say(f"⚠️ 已恢复旧代码，核对通过的交易已接着原风险周期运行；{sorted(hold)} 的最终状态核对没通过，"
                    f"保持停止（运行意图冻结、风险周期没有结束），需要人工核对")
            return RC_MANUAL
        ctx.save(phase="recovered", code_on="old", rc=RC_RECOVERED, restarted=sorted([list(k) for k in restart_keys]))
        ctx.say("✅ 已恢复：运行代码和升级前一致（按清单核对），刚才停下的交易已接着原风险周期运行")
        return RC_RECOVERED
    except Exception as e:
        return _manual(ctx, saved, keys, f"自动恢复没有完成：{type(e).__name__}: {e}", code_on)


def upgrade(base, target, release, *, releases_dir=None, service="okx-grid", run=_sh, scan=None,
            quiesce_timeout=240, worker_timeout=30, verify_timeout=300, check_worker=True, say=print):
    """完整受控升级 / 回滚。返回 RC_DONE / RC_REFUSED / RC_MANUAL / RC_RECOVERED（含义见上）。"""
    c = ctrl_dir(base)
    rels = releases_dir or os.path.join(os.path.dirname(os.path.abspath(base)), "okx_releases")
    log = {"t": time.time(), "release": release, "target": target, "prev": os.path.join(rels, f"prev-{release}"),
           "releases_dir": rels, "phase": "precheck", "steps": []}
    last = os.path.join(c, "upgrade_last.json")
    ctx = _Ctx(base, target, release, rels, service, run, scan, quiesce_timeout, worker_timeout, verify_timeout,
               check_worker, say, log, last)
    probs = precheck(base, target)
    if probs:
        for p in probs:
            say("❌ " + p)
        ctx.save(phase="precheck_failed", problems=probs, code_on="old", rc=RC_REFUSED)
        return RC_REFUSED
    log["base_manifest_before"] = manifest_id(code_manifest(base))   # 原代码身份：没切换就失败时，recover 据此确认仍是原代码
    saved = _desired_files(base)
    write_json(os.path.join(c, "upgrade_desired_before.json"), saved)       # 原运行意图备份（人工恢复也用它）
    log["desired_before"] = saved
    keys = ctx.running_keys()
    log["running_before"] = sorted([list(k) for k in keys])
    syms = {(b["mode"], b["key"]): b["symbol"] for b in bots(base)}
    log["bots"] = [[m, k, syms.get((m, k)) or k] for m, k in sorted(keys)]
    log["service_stopped"] = None
    restart_keys, hold, switched = [], [], False
    try:
        ctx.step("冻结：写维护标记，在跑交易的运行意图临时标为不自动拉起（旧服务端也不会重启它们）")
        _freeze(base, saved, keys, f"升级到 {release}")
        ctx.step("静止：停服务端、停事件采集（确认退出）、维护停止交易（撤单、保留持仓和风险周期）并严格核对最终状态")
        log["service_stopped"] = False
        try:
            restart_keys, hold, probs = _quiet(ctx, f"升级到 {release}")
        except UpgradeError as e:
            restart_keys, hold = e.ok, e.bad
            raise
        log["restart_keys"] = sorted([list(k) for k in restart_keys])
        log["not_restartable"] = sorted([list(k) for k in hold])
        if probs:
            raise UpgradeError("；".join(probs), restart_keys, hold)
        ctx.step(f"备份当前运行代码到 {ctx.prev}")
        os.makedirs(ctx.prev, exist_ok=True)
        log["prev_manifest"] = sync_code(base, ctx.prev, run)
        try:
            with open(os.path.join(base, "RELEASE"), encoding="utf-8") as f:
                log["prev_release"] = f.read().strip()
        except OSError:
            log["prev_release"] = None
        ctx.step(f"切换代码到 {release}")
        switched = True
        log["new_manifest"] = sync_code(target, base, run)
        with open(os.path.join(base, "RELEASE.tmp"), "w") as f:
            f.write(release + "\n")
        os.replace(os.path.join(base, "RELEASE.tmp"), os.path.join(base, "RELEASE"))
        ctx.step("冻结中启动服务端 → 恢复原运行意图（只给刚才停下的交易加 restart）并去掉维护标记 → 核对新版本")
        new_reports = "RELEASE_ID" in (open(os.path.join(base, "common.py"), encoding="utf-8").read()
                                       if os.path.exists(os.path.join(base, "common.py")) else "")
        vp = _start_and_release(ctx, saved, restart_keys, [], release if new_reports else None, time.time())
        if vp:
            for p in vp:
                say("❌ " + p)
            ctx.save(verify_problems=vp)
            raise UpgradeError("新版本核对没通过：" + "；".join(vp))
        ctx.save(phase="done", code_on="new", rc=RC_DONE)
        say(f"✅ 升级完成：{release}（代码清单 {log['new_manifest']}）")
        return RC_DONE
    except Exception as e:
        ctx.save(phase="failed", error=f"{type(e).__name__}: {e}", code_on="new" if switched else "old",
                 restart_keys=sorted([list(k) for k in restart_keys]), not_restartable=sorted([list(k) for k in hold]))
        say(f"❌ 升级失败：{e}。开始受控恢复（新版本可能启动过时先确认静止，再换回旧代码和原运行意图）")
        # 已切换代码（新服务端 / 交易可能已经启动）→ 必须重新静止核对后才换回
        return _recover(ctx, saved, keys, restart_keys, hold, switched, requiet=switched)


def recover_cmd(base, service="okx-grid", run=_sh, scan=None, quiesce_timeout=240, worker_timeout=30,
                verify_timeout=300, check_worker=True, say=print):
    """人工处理后再次受控恢复（按上次 upgrade_last.json）：重新静止并严格核对 → 运行目录代码和升级前不同就换回
    （换回前在最终状态上重新核对兼容性）→ 每个准备拉起的交易按现在的最终状态重新核对 → 恢复原运行意图 → 核对。
    没切换过代码（例如备份前就停下）时不需要 prev 备份，但当前代码必须和升级开始时记录的清单一致。"""
    c = ctrl_dir(base)
    last = os.path.join(c, "upgrade_last.json")
    log = read_json(last)
    if not isinstance(log, dict) or log.get("phase") not in ("recovery_failed", "recovered_partial", "failed"):
        say("没有需要恢复的失败升级记录（upgrade_last.json 的 phase 不是 recovery_failed / recovered_partial）")
        return RC_REFUSED
    saved = read_json(os.path.join(c, "upgrade_desired_before.json"))
    if not isinstance(saved, dict):
        say("原运行意图备份 upgrade_desired_before.json 读不了，不能自动恢复（什么都没改）")
        return RC_REFUSED
    prev = log.get("prev")
    if prev and os.path.isdir(prev):
        switched = code_manifest(base) != code_manifest(prev)
    elif not log.get("new_manifest") and log.get("base_manifest_before") \
            and manifest_id(code_manifest(base)) == log["base_manifest_before"]:
        switched = False                                  # 备份前就停下：从没切换过，当前就是原代码（按清单确认）
    else:
        say("运行目录代码无法确认是升级前的原代码（没有备份、或清单和升级开始时不一致），不能自动恢复（什么都没改）")
        return RC_REFUSED
    ctx = _Ctx(base, log.get("target"), log.get("release"), log.get("releases_dir") or os.path.dirname(prev or base),
               service, run, scan, quiesce_timeout, worker_timeout, verify_timeout, check_worker, say, log, last)
    if prev:
        ctx.prev = prev
    keys = {tuple(k) for k in log.get("running_before") or []}
    log["service_stopped"] = True
    ctx.step("人工处理后的受控恢复")
    # 准备拉起的 = 升级前在跑的全部交易；_recover 会按现在的最终状态逐个重新核对，不沿用上次的结论
    return _recover(ctx, saved, keys, keys, set(), switched, requiet=True)


def tool_sha():
    with open(os.path.abspath(__file__), "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["status", "precheck", "upgrade", "recover", "resume", "verify", "sha"])
    ap.add_argument("--dir", default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    ap.add_argument("--target")
    ap.add_argument("--release")
    ap.add_argument("--releases-dir")
    ap.add_argument("--service", default="okx-grid")
    ap.add_argument("--timeout", type=float, default=300)
    ap.add_argument("--no-worker", action="store_true")
    ap.add_argument("--since", type=float)
    ap.add_argument("--expect-tool-sha", help="deploy.sh 传入本机已审核工具的 SHA256：服务器上的工具不一致就拒绝执行")
    a = ap.parse_args(argv)
    if a.cmd == "sha":
        print(tool_sha())
        return 0
    if a.expect_tool_sha and a.expect_tool_sha != tool_sha():
        print(f"❌ 服务器上的升级工具（{os.path.abspath(__file__)}，SHA256 {tool_sha()[:16]}…）和本机已审核的版本"
              f"（{a.expect_tool_sha[:16]}…）不一致，拒绝执行。什么都没改")
        return RC_REFUSED
    if a.cmd == "status":
        for b in bots(a.dir):
            st = b["status"]
            print(f"{b['symbol']:<18} {b['mode']:<5} {'运行中' if b['running'] else '未运行':<4} state={st.get('state')} "
                  f"release={(st.get('code') or {}).get('release')} exec={(st.get('code') or {}).get('exec_version')}")
        for p in project_procs(a.dir):
            print("进程", p)
        last = read_json(os.path.join(ctrl_dir(a.dir), "upgrade_last.json"))
        if isinstance(last, dict):
            print(f"上次升级：{last.get('release')} phase={last.get('phase')} rc={last.get('rc')} code_on={last.get('code_on')}")
        return 0
    if a.cmd == "precheck":
        probs = precheck(a.dir, a.target or a.dir)
        for p in probs:
            print("❌", p)
        print("✅ 目标版本可以接住当前状态" if not probs else "不能切换（什么都没改）")
        return RC_REFUSED if probs else RC_DONE
    if a.cmd == "upgrade":
        if not a.target or not a.release:
            print("需要 --target 和 --release（什么都没改）")
            return RC_REFUSED
        return upgrade(a.dir, a.target, a.release, releases_dir=a.releases_dir, service=a.service,
                       verify_timeout=a.timeout, check_worker=not a.no_worker)
    if a.cmd == "recover":
        return recover_cmd(a.dir, service=a.service, verify_timeout=a.timeout, check_worker=not a.no_worker)
    if a.cmd == "resume":
        resume(a.dir)
        print("已去掉维护标记（运行意图没有改动；冻结的交易仍不会被自动拉起）")
        return 0
    if a.cmd == "verify":
        last = read_json(os.path.join(ctrl_dir(a.dir), "upgrade_last.json")) or {}
        probs = verify(a.dir, a.release, last.get("bots") or [], a.timeout, worker=not a.no_worker, since=a.since)
        for p in probs:
            print("❌", p)
        print("✅ 每个交易进程都在运行目标版本，事件采集正常" if not probs else "核对没有通过")
        return 1 if probs else 0


if __name__ == "__main__":
    sys.exit(main())
