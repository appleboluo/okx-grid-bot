"""网页端登录网关：未登录拦截、密码错误、暴力破解锁定、登录后转发、退出登录、改密码踢下线。"""
import http.client
import os
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import webgate  # noqa: E402

webgate.ADMIN_FILE = os.path.join(tempfile.mkdtemp(), "admin.json")
webgate.time.sleep = lambda s: None


class Upstream(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        body = (b'<button class="ib" onclick="go(\'settings\')" title="x">' if self.path == "/" else b'{"ok":1}')
        assert self.headers["Host"].startswith("127.0.0.1:"), self.headers["Host"]
        self.send_response(200)
        self.send_header("Content-Type", "text/html" if self.path == "/" else "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


up = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
threading.Thread(target=up.serve_forever, daemon=True).start()
webgate.UPSTREAM = ("127.0.0.1", up.server_address[1])
gate = ThreadingHTTPServer(("127.0.0.1", 0), webgate.Gate)
threading.Thread(target=gate.serve_forever, daemon=True).start()
PORT = gate.server_address[1]


def req(method, path, body=None, cookie=None, ip="1.2.3.4"):
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=5)
    h = {"X-Forwarded-For": ip}
    if cookie:
        h["Cookie"] = cookie
    if body is not None:
        h["Content-Type"] = "application/x-www-form-urlencoded"
    c.request(method, path, body=body, headers=h)
    r = c.getresponse()
    data = r.read()
    return r.status, dict(r.getheaders()), data


# 没设置管理员：登录页提示运行 admin.py
s, h, d = req("GET", "/login")
assert s == 200 and "admin.py" in d.decode()
webgate.set_admin("boss", "correct-horse-battery")

# 未登录：页面跳登录，接口 401
assert req("GET", "/")[0] == 303 and req("GET", "/")[1]["Location"] == "/login"
assert req("GET", "/api/state")[0] == 401
print("未登录：页面跳登录页、接口返回 401 ✓")

# 密码错误 → 401；同一 IP 连续 5 次 → 锁定（正确密码也进不去）
for _ in range(5):
    assert req("POST", "/login", "username=boss&password=wrong", ip="9.9.9.9")[0] == 401
s, _, d = req("POST", "/login", "username=boss&password=correct-horse-battery", ip="9.9.9.9")
assert s == 429 and "15 分钟" in d.decode(), s
print("连续输错 5 次：锁定 15 分钟 ✓")

# 正确登录（另一个 IP）→ Cookie 安全属性齐全 → 转发到控制台
s, h, _ = req("POST", "/login", "username=boss&password=correct-horse-battery")
ck = h["Set-Cookie"]
assert s == 303 and all(x in ck for x in ("HttpOnly", "Secure", "SameSite=Strict")), ck
cookie = ck.split(";")[0]
s, h, d = req("GET", "/", cookie=cookie)
assert s == 200 and b"/logout" in d                      # 网页端加上了「退出登录」
assert req("GET", "/api/state", cookie=cookie)[2] == b'{"ok":1}'
print("正确登录：安全 Cookie，请求转发到控制台 ✓")

# 退出登录后 Cookie 失效
req("GET", "/logout", cookie=cookie)
assert req("GET", "/api/state", cookie=cookie)[0] == 401
print("退出登录：原登录状态失效 ✓")

# 改密码 → 所有登录踢下线
s, h, _ = req("POST", "/login", "username=boss&password=correct-horse-battery", ip="5.5.5.5")
cookie = h["Set-Cookie"].split(";")[0]
webgate.set_admin("boss", "another-long-password")
assert req("GET", "/api/state", cookie=cookie)[0] == 401
assert oct(os.stat(webgate.ADMIN_FILE).st_mode & 0o777) == "0o600"
assert "correct-horse" not in open(webgate.ADMIN_FILE).read()
print("改密码：已登录的全部下线；账号文件只存摘要、权限 600 ✓")
