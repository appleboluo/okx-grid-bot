#!/bin/bash
# 生成 Mac 客户端「OKX网格量化.app」，放在程序文件夹的上一级（和 okx_grid_bot 并排）。
# 双击这个 App 就会自动安装组件（第一次）、启动后台服务、打开窗口。
set -e
cd "$(dirname "$0")"
PROJ="$(pwd)"
NAME="OKX网格量化"
APP="$(dirname "$PROJ")/$NAME.app"

rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"
cp web/AppIcon.icns "$APP/Contents/Resources/AppIcon.icns"

cat > "$APP/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>CFBundleName</key><string>$NAME</string>
  <key>CFBundleDisplayName</key><string>$NAME</string>
  <key>CFBundleIdentifier</key><string>com.local.okxgridquant</string>
  <key>CFBundleVersion</key><string>6.2</string>
  <key>CFBundleShortVersionString</key><string>6.2</string>
  <key>CFBundleExecutable</key><string>launcher</string>
  <key>CFBundleIconFile</key><string>AppIcon</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>LSMinimumSystemVersion</key><string>11.0</string>
  <key>NSHighResolutionCapable</key><true/>
</dict></plist>
PLIST

cat > "$APP/Contents/Resources/launch.sh" <<LAUNCH
#!/bin/bash
# 找程序文件夹：优先找和 App 并排的 okx_grid_bot，找不到再用生成 App 时的位置
HERE="\$(cd "\$(dirname "\$0")/../../.." && pwd)"   # launch.sh 在 App/Contents/Resources/ 里
PROJ="\$HERE/okx_grid_bot"
[ -f "\$PROJ/app.py" ] || PROJ="$PROJ"
if [ ! -f "\$PROJ/app.py" ]; then
  osascript -e 'display alert "找不到程序文件夹" message "请把 OKX网格量化.app 和 okx_grid_bot 文件夹放在同一个文件夹里。"'
  exit 1
fi
cd "\$PROJ"
# macOS 保护「文稿」文件夹：第一次需要你允许这个 App 访问
if ! head -c 1 app.py >/dev/null 2>&1; then
  osascript -e 'display alert "需要你授权一次" message "macOS 需要你允许「$NAME」访问「文稿」文件夹（程序和数据都在那里）。\n\n接下来会打开系统设置：在「文件与文件夹」里找到「$NAME」，打开「文稿文件夹」开关，然后重新打开本 App。\n\n如果列表里没有它，请到「完全磁盘访问权限」里点 + 号添加本 App。"'
  open "x-apple.systempreferences:com.apple.preference.security?Privacy_FilesAndFolders"
  exit 1
fi
mkdir -p logs
export PYTHONWARNINGS=ignore
if [ ! -x .venv/bin/python ] || ! .venv/bin/python -c "import ccxt, yaml, webview" >/dev/null 2>&1; then
  osascript -e 'display notification "第一次打开，正在安装需要的组件（约 1~3 分钟）…" with title "$NAME"'
  if ! ./start.sh install >> logs/app_install.log 2>&1; then
    osascript -e 'display alert "安装失败" message "请检查网络后重新打开。详细信息在 okx_grid_bot/logs/app_install.log"'
    exit 1
  fi
fi
exec .venv/bin/python app.py >> logs/app.log 2>&1
LAUNCH
chmod +x "$APP/Contents/Resources/launch.sh"
# 原生启动程序（macOS 只对原生程序正常弹出「是否允许访问文稿」）
xcrun clang -O2 -o "$APP/Contents/MacOS/launcher" macapp/launcher.c
# 本地签名（只在这台电脑上有效）：macOS 才会正常询问「是否允许访问文稿」并记住你的选择
xattr -cr "$APP"
codesign --force --deep -s - "$APP" >/dev/null 2>&1 || echo "（签名失败，不影响使用）"
touch "$APP"
echo "已生成：$APP"
echo "双击它即可打开客户端。第一次打开时，macOS 会问是否允许访问「文稿」，请点「允许」。"
echo "注意：每次重新生成 App，macOS 都会当成新 App，需要重新允许一次。"
