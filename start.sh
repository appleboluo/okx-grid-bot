#!/bin/bash
# Mac / Linux 启动脚本。第一次运行会自动安装需要的组件（约 1~2 分钟），之后直接启动。
#   ./start.sh            打开菜单
#   ./start.sh sentiment  直接运行某一项（backtest / optimize / sentiment / demo / live / learn）
#   ./start.sh console    在浏览器里打开控制台
#   ./start.sh app        生成 Mac 客户端「OKX网格量化.app」（推荐）
#   ./start.sh install    重新安装组件
cd "$(dirname "$0")"
[ -f config.yaml ] || { cp config.example.yaml config.yaml && chmod 600 config.yaml && echo "已从 config.example.yaml 生成 config.yaml，请在里面填写 API 密钥（或在控制台「设置与密钥」页填写）。"; }
export PYTHONWARNINGS="ignore"      # 隐藏 Mac 自带 Python 的 SSL 英文警告（不影响使用）

if [ "$1" == "install" ] || [ ! -x .venv/bin/python ]; then
    echo "正在安装需要的组件，请稍等……"
    python3 -m venv .venv || { echo "安装失败：请先安装 Python 3（https://www.python.org/downloads/）"; exit 1; }
    .venv/bin/python -m pip install -q --disable-pip-version-check --upgrade pip >/dev/null 2>&1
    .venv/bin/python -m pip install -q --disable-pip-version-check -r requirements.txt || { echo "组件安装失败，请检查网络后重试：./start.sh install"; exit 1; }
    if [ "$(uname)" == "Darwin" ]; then   # Mac 客户端的原生窗口
        .venv/bin/python -m pip install -q --disable-pip-version-check --only-binary=:all: -r requirements-mac.txt \
            || echo "（Mac 窗口组件安装失败，客户端会改用浏览器打开）"
    fi
    echo "安装完成。"
    [ "$1" == "install" ] && exit
fi
if [ "$1" == "app" ]; then
    exec ./make_app.sh
fi
if [ "$1" == "console" ]; then
    shift
    exec .venv/bin/python console.py "$@"
fi
.venv/bin/python main.py "$@"
