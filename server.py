"""
服务器（无界面）模式：在云服务器上作为系统服务运行（见 deploy/okx-grid.service）。

    .venv/bin/python server.py

只监听服务器本机 127.0.0.1:8765，公网访问不到；Mac 客户端通过 SSH 加密隧道连接。
后台：自动研究（多因子 / 回测 / 参数优化）、数据采集、交易意外退出后自动恢复。
"""
import signal
import sys
import time

import console


def main():
    console.SERVER_MODE = True
    try:
        url = console.serve(open_browser=False)
    except RuntimeError as e:
        print(f"❌ {e}", flush=True)
        sys.exit(1)
    print(f"服务端已启动：{url}（只监听本机，通过 SSH 隧道访问）", flush=True)
    import webgate
    webgate.UPSTREAM = ("127.0.0.1", console.PORT)
    port = webgate.serve_gate()
    print(f"网页端登录网关已启动：127.0.0.1:{port}（由 Caddy 提供 HTTPS 对外访问）", flush=True)

    def stop(*_):
        console.JOBS.shutdown()          # 结束正在跑的研究任务；交易程序是独立进程，不受影响
        print("服务端已停止", flush=True)
        sys.exit(0)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
