"""
Mac 客户端：在原生窗口里打开控制台。由「OKX网格量化.app」启动，也可以 .venv/bin/python app.py。

两种模式：
· 远程模式（项目里有 client.json）：服务端跑在云服务器上，客户端只通过 SSH 加密隧道显示和操作。
  关掉客户端，服务器照常运行（自动研究、交易都不停）；打开就实时显示服务器上的数据。
· 本机模式（没有 client.json）：在这台电脑上启动服务端。关掉窗口 = 后台的自动研究停止；交易不受影响。
没装 pywebview 时退回到浏览器里打开。
"""
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser

BASE = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE)
sys.path.insert(0, BASE)
NAME = "OKX网格量化"
ICON = os.path.join(BASE, "web", "AppIcon.png")


def alert(title, msg):
    if sys.platform == "darwin":
        os.system(f"osascript -e 'display alert \"{title}\" message \"{msg}\"' >/dev/null 2>&1")
    print(f"{title}：{msg}")


def mac_branding():
    """菜单栏和 Dock 显示「OKX网格量化」和图标，而不是 Python。"""
    try:
        from Foundation import NSBundle
        info = NSBundle.mainBundle().localizedInfoDictionary() or NSBundle.mainBundle().infoDictionary()
        info["CFBundleName"] = NAME
    except Exception:
        pass


def set_dock_icon():
    try:
        from AppKit import NSApplication, NSImage
        img = NSImage.alloc().initWithContentsOfFile_(ICON)
        if img:
            NSApplication.sharedApplication().setApplicationIconImage_(img)
    except Exception:
        pass


def remote_config():
    p = os.path.join(BASE, "client.json")
    try:
        with open(p, encoding="utf-8") as f:
            d = json.load(f)
        return d if d.get("host") else None
    except (OSError, ValueError):
        return None


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Tunnel:
    """SSH 加密隧道：本机 127.0.0.1:端口 → 服务器上只监听本机的控制台。断了自动重连。"""

    def __init__(self, rc):
        self.rc, self.port, self.proc, self.stopped = rc, free_port(), None, False

    def _start(self):
        rc = self.rc
        cmd = ["ssh", "-N", "-L", f"{self.port}:127.0.0.1:{int(rc.get('remote_port', 8765))}",
               "-i", os.path.expanduser(rc.get("key", "~/.ssh/okx_server")),
               "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes", "-o", "ConnectTimeout=10",
               "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
               "-o", "StrictHostKeyChecking=accept-new", f"{rc.get('user', 'admin')}@{rc['host']}"]
        self.proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

    def up(self, timeout=15):
        """等隧道连通（能打开服务器上的控制台页面）。"""
        t0 = time.time()
        while time.time() - t0 < timeout:
            if self.proc.poll() is not None:
                return False
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{self.port}/", timeout=3).read(64)
                return True
            except Exception:
                time.sleep(0.5)
        return False

    def keep(self):
        while not self.stopped:
            time.sleep(3)
            if self.proc.poll() is not None and not self.stopped:
                self._start()           # 网络断了 / 电脑睡眠醒来：重连（页面会自动恢复）

    def open(self):
        self._start()
        if not self.up():
            err = (self.proc.stderr.read() or b"").decode(errors="replace")[-300:] if self.proc.poll() is not None else ""
            self.close()
            raise RuntimeError(f"连不上服务器 {self.rc['host']}。请检查网络，或服务器是否在运行。{err.strip()}")
        threading.Thread(target=self.keep, daemon=True).start()
        return f"http://127.0.0.1:{self.port}/"

    def close(self):
        self.stopped = True
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()


def main():
    rc = remote_config()
    tunnel = None
    if rc:
        tunnel = Tunnel(rc)
        try:
            url = tunnel.open()
        except RuntimeError as e:
            alert(NAME, str(e))
            return
        title = f"OKX 网格量化终端 · 服务器 {rc['host']}"
    else:
        import console
        try:
            url = console.serve(open_browser=False)
        except RuntimeError as e:
            alert(NAME, str(e))
            return
        title = "OKX 网格量化终端"
    try:
        import webview
    except ImportError:
        webbrowser.open(url)
        print(f"没有安装 pywebview，已在浏览器打开 {url}。关闭这个窗口即退出。")
        while True:
            time.sleep(3600)
    if sys.platform == "darwin":
        mac_branding()
    webview.create_window(title, url, width=1480, height=940, min_size=(1000, 680),
                          background_color="#090d13", text_select=True)
    try:
        webview.start(set_dock_icon)
    finally:
        if tunnel:
            tunnel.close()           # 只断开隧道；服务器上的服务照常运行
        else:
            import console
            console.JOBS.shutdown()  # 关窗口时结束正在跑的研究任务；交易程序不受影响


if __name__ == "__main__":
    main()
