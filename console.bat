@echo off
chcp 65001 >nul
cd /d "%~dp0"
if not exist config.yaml copy config.example.yaml config.yaml >nul
echo 正在打开网页控制台……（第一次使用请先双击 install.bat 安装组件）
set PYTHONWARNINGS=ignore
python console.py
pause
