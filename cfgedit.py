"""config.yaml 逐行修改（保留中文注释），以及密钥状态。网页控制台 / Mac 客户端使用。"""
import json
import os
import re
import stat
import sys
import tempfile
import threading

import yaml

from common import CONFIG_PATH

PLACEHOLDER = "在这里填"


def _indent(line):
    return len(line) - len(line.lstrip(" "))


def _meaningful(line):
    t = line.strip()
    return t and not t.startswith("#")


def _find(lines, path):
    """找到 a.b.c 这个键所在的行号。按缩进层级逐级查找。"""
    lo, hi, parent = 0, len(lines), -1
    idx = None
    for seg in path.split("."):
        idx = None
        child = None
        for i in range(lo, hi):
            if not _meaningful(lines[i]):
                continue
            ind = _indent(lines[i])
            if ind <= parent:
                hi = i
                break
            if child is None:
                child = ind
            if ind == child and re.match(rf"^\s*{re.escape(seg)}\s*:", lines[i]):
                idx = i
                break
        if idx is None:
            return None
        parent = _indent(lines[idx])
        lo, hi = idx + 1, len(lines)
        for j in range(idx + 1, len(lines)):
            if _meaningful(lines[j]) and _indent(lines[j]) <= parent:
                hi = j
                break
    return idx


def _fmt(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    return json.dumps(str(v), ensure_ascii=False)


_LOCK = threading.Lock()


class _FileLock:
    """跨进程锁：读改写 config.yaml 期间，别的进程（另一个窗口 / 自动优化）不能同时写。"""

    def __init__(self, path):
        self.path = path + ".lock"

    def __enter__(self):
        self.f = open(self.path, "a+")
        try:
            if sys.platform == "win32":
                import msvcrt
                msvcrt.locking(self.f.fileno(), msvcrt.LK_LOCK, 1)
            else:
                import fcntl
                fcntl.flock(self.f.fileno(), fcntl.LOCK_EX)
        except OSError:
            pass
        return self

    def __exit__(self, *a):
        try:
            if sys.platform != "win32":
                import fcntl
                fcntl.flock(self.f.fileno(), fcntl.LOCK_UN)
        finally:
            self.f.close()


def set_config_values(values, path=CONFIG_PATH):
    """把 {"grid.grid_count": 10, ...} 写进 config.yaml，保留原有注释。校验通过后原子替换，保留原文件权限。
    整个「读取 → 修改 → 写回」在锁里完成，两次同时保存不会互相覆盖。"""
    with _LOCK, _FileLock(path):
        _set_config_values(values, path)


def _set_config_values(values, path):
    with open(path, encoding="utf-8") as f:
        original = f.read()
    lines = original.split("\n")
    for key, v in values.items():
        i = _find(lines, key)
        if i is None:
            raise ValueError(f"config.yaml 里找不到 {key}")
        m = re.match(r"^(\s*[^:#]+:)(\s*)([^#]*?)(\s+#.*)?$", lines[i])
        if not m:
            raise ValueError(f"无法修改 {key} 这一行")
        comment = m.group(4) or ""                      # 含前导空格，保持注释原来的位置
        base = f"{m.group(1)} {_fmt(v)}"
        lines[i] = base.ljust(len(lines[i]) - len(comment)) + comment if comment else base
    text = "\n".join(lines)
    cfg = yaml.safe_load(text)
    for key, v in values.items():
        d = cfg
        for seg in key.split("."):
            d = d[seg]
        if d != v and not (isinstance(v, float) and isinstance(d, (int, float)) and abs(d - v) < 1e-12):
            raise ValueError(f"{key} 写入后读出来是 {d!r}")
    mode = stat.S_IMODE(os.stat(path).st_mode)
    fd, tmp = tempfile.mkstemp(prefix=".config-", dir=os.path.dirname(os.path.abspath(path)))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            os.chmod(tmp, mode)
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)  # 读者只会看到完整的旧版本或新版本。
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def get_value(cfg, key):
    d = cfg
    for seg in key.split("."):
        if not isinstance(d, dict) or seg not in d:
            return None
        d = d[seg]
    return d


def key_status(cfg):
    out = {}
    for mode in ("demo", "live"):
        a = (cfg.get("api") or {}).get(mode) or {}
        k = str(a.get("api_key") or "")
        ok = all(a.get(f) and PLACEHOLDER not in str(a.get(f)) for f in ("api_key", "secret", "passphrase"))
        out[mode] = {"set": ok, "hint": ("····" + k[-4:]) if ok and len(k) >= 4 else ""}
    return out
