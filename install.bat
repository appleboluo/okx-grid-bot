@echo off
chcp 65001 >nul
cd /d "%~dp0"
if not exist config.yaml copy config.example.yaml config.yaml >nul
echo 正在安装依赖库，请稍候...
python -m pip install -r requirements.txt -i https://pypi.org/simple
echo.
echo 安装完成！现在可以双击 start.bat 运行。
pause
