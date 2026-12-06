"""
网页端登录网关：公网用户 → Caddy（HTTPS）→ 本网关（127.0.0.1:8770，管理员登录）→ 控制台（127.0.0.1:8765）

· 没登录只能看到登录页；登录后的请求原样转给控制台（界面和 Mac 客户端完全相同）
· 管理员账号存在 data/control/admin.json：只保存 PBKDF2-SHA256（60 万次迭代）摘要，不保存密码本身。用 admin.py 设置
· 防暴力破解：同一 IP 连续输错 5 次锁 15 分钟；全站 1 小时内输错 20 次，所有登录暂停 15 分钟
· 登录状态：HttpOnly + Secure + SameSite=Strict Cookie，12 小时后需要重新登录；服务端重启后也需要重新登录
"""
import hashlib
import hmac
import html
import http.client
import json
import os
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from common import BASE_DIR

ADMIN_FILE = os.path.join(BASE_DIR, "data", "control", "admin.json")
GATE_PORT = 8770
SESSION_HOURS = 12
COOKIE = "okxgrid_session"
UPSTREAM = ("127.0.0.1", 8765)

_sessions = {}            # token -> {"user", "expires"}
_fails = {}               # ip -> [时间戳...]
_global_fails = []
_lock = threading.Lock()


# ====================================================================== 账号
ITERATIONS = 600_000


def hash_password(password, salt=None, iterations=ITERATIONS):
    salt = salt or secrets.token_bytes(16)
    h = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return salt.hex(), h.hex()


def set_admin(username, password):
    salt, h = hash_password(password)
    os.makedirs(os.path.dirname(ADMIN_FILE), exist_ok=True)
    tmp = ADMIN_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"username": username, "algo": "pbkdf2_sha256", "iterations": ITERATIONS,
                   "salt": salt, "hash": h, "updated": time.time()}, f)
    os.chmod(tmp, 0o600)
    os.replace(tmp, ADMIN_FILE)
    with _lock:
        _sessions.clear()          # 改密码后，所有已登录的浏览器都要重新登录


def load_admin():
    try:
        with open(ADMIN_FILE, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def check_login(username, password, admin=None):
    a = admin if admin is not None else load_admin()
    if not a:
        return False
    _, h = hash_password(password, bytes.fromhex(a["salt"]), int(a.get("iterations", ITERATIONS)))
    return hmac.compare_digest(h, a["hash"]) & hmac.compare_digest(username.encode(), a["username"].encode())


# ====================================================================== 防暴力破解
def locked(ip):
    now = time.time()
    with _lock:
        _global_fails[:] = [t for t in _global_fails if now - t < 3600]
        mine = _fails.get(ip, [])
        mine = [t for t in mine if now - t < 900]
        _fails[ip] = mine
        if len(mine) >= 5:
            return "这个网络连续输错太多次，请 15 分钟后再试"
        if len(_global_fails) >= 20 and now - _global_fails[-1] < 900:
            return "最近输错次数太多，登录已暂停 15 分钟"
    return None


def record_fail(ip):
    with _lock:
        _fails.setdefault(ip, []).append(time.time())
        _global_fails.append(time.time())


# ====================================================================== 会话
def admin_version(admin):
    return (admin.get("username"), admin.get("salt"), admin.get("hash")) if admin else None


def new_session(user, admin=None):
    admin = admin if admin is not None else load_admin()
    if not admin:
        raise RuntimeError("管理员账号不可用")
    tok = secrets.token_urlsafe(32)
    with _lock:
        _sessions[tok] = {"user": user, "expires": time.time() + SESSION_HOURS * 3600,
                          "credentials": admin_version(admin)}
    return tok


def session_of(cookie_header):
    if not cookie_header:
        return None
    version = admin_version(load_admin())  # admin.py 在独立进程改密，不能只清当前进程的内存。
    for part in cookie_header.split(";"):
        k, _, v = part.strip().partition("=")
        if k == COOKIE:
            with _lock:
                s = _sessions.get(v)
                if s and s["expires"] > time.time() and version is not None and s.get("credentials") == version:
                    return v
                _sessions.pop(v, None)
    return None


# ====================================================================== 页面
LOGIN_HTML = """<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>登录 · OKX 网格量化终端</title>
<style>
:root{--bg:#090d13;--panel:#0e131b;--line:#263243;--text:#d6dde8;--muted:#7b8799;--cyan:#22d3ee;--red:#f43f5e}
*{box-sizing:border-box}body{margin:0;min-height:100vh;display:grid;place-items:center;background:var(--bg);color:var(--text);
font:14px/1.5 -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;padding:16px}
.box{width:100%;max-width:380px;background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:28px 26px}
.mk{width:34px;height:34px;border-radius:7px;background:linear-gradient(140deg,#22d3ee,#0e7490 60%,#134e4a);display:grid;place-items:center;
font:700 15px ui-monospace,Menlo,monospace;color:#031317;margin-bottom:12px}
h1{margin:0 0 4px;font:700 17px ui-monospace,"SF Mono",Menlo,monospace;letter-spacing:.5px}p{margin:0 0 20px;color:var(--muted);font-size:12.5px}
label{display:block;font:11px ui-monospace,Menlo,monospace;color:var(--muted);margin:0 0 5px}
input{width:100%;height:38px;background:#070b11;border:1px solid var(--line);color:var(--text);border-radius:6px;padding:0 11px;font-size:14px;margin-bottom:14px}
input:focus{outline:none;border-color:var(--cyan)}
button{width:100%;height:40px;border:none;border-radius:6px;background:var(--cyan);color:#03161b;font-weight:700;font-size:14px;cursor:pointer;margin-top:4px}
.err{background:#22080f;border:1px solid #5b1426;color:#fecdd3;border-radius:6px;padding:9px 11px;font-size:12.5px;margin-bottom:14px}
</style></head><body><form class="box" method="post" action="/login" autocomplete="on">
<div class="mk">▦</div><h1>OKX GRID QUANT</h1><p>管理员登录 · 永续合约网格量化终端</p>__ERR__
<label for="u">用户名</label><input id="u" name="username" autocomplete="username" required autofocus>
<label for="p">密码</label><input id="p" name="password" type="password" autocomplete="current-password" required>
<button type="submit">登录</button></form></body></html>"""

NO_ADMIN_HTML = LOGIN_HTML.replace("__ERR__", '<div class="err">还没有设置管理员账号。请在服务器上运行：<br>'
                                              '<code>cd ~/okx_grid_bot &amp;&amp; .venv/bin/python admin.py</code></div>')


class Gate(BaseHTTPRequestHandler):
    server_version = "okx-gate"
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def client_ip(self):
        # 只在本机监听，前面一定是 Caddy；Caddy 会把真实来源 IP 放在 X-Forwarded-For 的最后
        return (self.headers.get("X-Forwarded-For") or self.client_address[0]).split(",")[-1].strip()

    def _send(self, code, body=b"", ctype="text/html; charset=utf-8", headers=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def login_page(self, err="", code=200):
        if not load_admin():
            return self._send(code, NO_ADMIN_HTML.encode())
        box = f'<div class="err">{html.escape(err)}</div>' if err else ""
        return self._send(code, LOGIN_HTML.replace("__ERR__", box).encode())

    def redirect(self, to, headers=None):
        h = {"Location": to}
        h.update(headers or {})
        self._send(303, b"", headers=h)

    # ---------------- 路由
    def handle_any(self, method):
        path = urlparse(self.path).path
        if path == "/login":
            if method == "POST":
                return self.do_login()
            return self.login_page()
        if path == "/logout":
            if method == "HEAD":
                return self.redirect("/login")
            tok = session_of(self.headers.get("Cookie"))
            if tok:
                with _lock:
                    _sessions.pop(tok, None)
            return self.redirect("/login", {"Set-Cookie": f"{COOKIE}=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Strict"})
        if not session_of(self.headers.get("Cookie")):
            if path.startswith("/api/"):
                return self._send(401, b'{"error":"login required"}', "application/json; charset=utf-8")
            return self.redirect("/login")
        return self.proxy(method)

    def do_login(self):
        ip = self.client_ip()
        why = locked(ip)
        if why:
            return self.login_page(why, 429)
        n = min(int(self.headers.get("Content-Length") or 0), 4096)
        form = parse_qs(self.rfile.read(n).decode("utf-8", "replace"))
        u, p = (form.get("username") or [""])[0].strip(), (form.get("password") or [""])[0]
        admin = load_admin()
        if not admin:
            return self.login_page()
        if not check_login(u, p, admin):
            record_fail(ip)
            time.sleep(1)                                   # 减慢猜密码
            return self.login_page("用户名或密码不对", 401)
        tok = new_session(u, admin)
        return self.redirect("/", {"Set-Cookie": f"{COOKIE}={tok}; Path=/; Max-Age={SESSION_HOURS * 3600}; "
                                                  f"HttpOnly; Secure; SameSite=Strict"})

    def proxy(self, method):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else None
        hdrs = {"Host": f"{UPSTREAM[0]}:{UPSTREAM[1]}"}
        for k in ("Content-Type", "X-Token", "Accept"):
            if self.headers.get(k):
                hdrs[k] = self.headers[k]
        try:
            c = http.client.HTTPConnection(*UPSTREAM, timeout=60)
            # 网关会向 HTML 注入退出按钮；用 GET 计算与最终页面一致的 Content-Length。
            c.request("GET" if method == "HEAD" else method, self.path, body=body, headers=hdrs)
            r = c.getresponse()
            data = r.read()
            ctype = r.getheader("Content-Type", "application/octet-stream")
            c.close()
        except OSError:
            return self._send(502, "服务端暂时连不上，请稍后刷新".encode(), "text/plain; charset=utf-8")
        if r.status == 200 and ctype.startswith("text/html") and self.path in ("/", "/index.html"):
            # 网页端：右上角加「退出登录」
            data = data.replace(b'<button class="ib" onclick="go(\'settings\')" title="',
                                '<a class="ib" href="/logout" title="退出登录" style="text-decoration:none">⏻</a>'
                                '<button class="ib" onclick="go(\'settings\')" title="'.encode(), 1)
        self._send(r.status, data, ctype)

    def do_GET(self):
        self.handle_any("GET")

    def do_HEAD(self):
        self.handle_any("HEAD")

    def do_POST(self):
        self.handle_any("POST")


def serve_gate():
    srv = ThreadingHTTPServer(("127.0.0.1", GATE_PORT), Gate)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return GATE_PORT
