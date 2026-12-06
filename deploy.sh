#!/bin/bash
# 把程序部署 / 更新到云服务器（在 Mac 上运行）：./deploy.sh
# 回滚到服务器上保存过的某个发布：ROLLBACK=<发布目录名> ./deploy.sh      （发布目录在服务器 ~/okx_releases/ 下，
#   包括每次升级自动备份的 prev-<发布标识>；旧版本目录里没有升级工具也可以）
# 只做检查、不停任何程序：DRY_RUN=1 ./deploy.sh（会把暂存版本传到 ~/okx_releases/ 并跑 precheck；运行目录和进程都不动）
# 服务器地址等在 client.json 里。只同步代码：服务器上的 config.yaml（含密钥）、数据、日志、研究结果不会被覆盖。
# 第一次部署时：上传已积累的数据，以及去掉 API 密钥的 config.yaml（密钥请在客户端「设置与密钥」里重新填写）。
#
# 受控升级（不是原地覆盖）：
#   1. 服务器代码必须和上次部署的清单一致（防止覆盖别人在服务器上的改动）
#   2. 新代码先传到 ~/okx_releases/<发布标识>/ 暂存目录（运行目录完全不动）
#   3. 服务器上运行 deploy/release_tool.py upgrade（兼容当前生产旧版本）：precheck → 冻结运行意图 → 停服务端 / 采集并确认退出
#      → 维护停止交易并严格核对风险周期 → 复查进程 → 备份当前代码 → 切换并按清单核对 → 写 RELEASE → 恢复原运行意图
#      → 冻结中启服务端 → 恢复原运行意图 → 逐进程核对版本。退出码：0 完成；1 被拒绝（什么都没改）；
#      3 失败但已受控恢复（新版本可能启动过时先重新静止核对再换回旧代码）；2 需要人工（维护标记 / 冻结保留，见 upgrade_last.json）
# 回滚（ROLLBACK=prev-<发布标识>）用运行目录外固定位置的升级工具，按 SHA256 核对和本机已审核版本一致，不从回滚目标复制
set -e
# 变量一律写成 ${VAR}：macOS 自带 bash 3.2 在 UTF-8 下会把紧跟的中文全角标点首字节吞进变量名，提示变成乱码
cd "$(dirname "$0")"
read_cfg() { python3 -c "import json,os;d=json.load(open('client.json'));print(os.path.expanduser(d.get('$1','$2')))"; }
HOST=$(read_cfg host ""); USER_=$(read_cfg user admin); KEY=$(read_cfg key ~/.ssh/okx_server); DIR=$(read_cfg remote_dir /home/admin/okx_grid_bot)
[ -n "${HOST}" ] || { echo "client.json 里没有 host"; exit 1; }
SSH="ssh -i ${KEY} -o BatchMode=yes -o ConnectTimeout=10 ${USER_}@${HOST}"
RELS="$(dirname "${DIR}")/okx_releases"
TOOL="${RELS}/release_tool.py"                 # 工具放在运行目录外：回滚到没有这个工具的旧版本时也能用
PY="${DIR}/.venv/bin/python"
EXCLUDES=(--exclude .venv --exclude data --exclude logs --exclude backtest_results --exclude config.yaml
  --exclude 'config_override_*' --exclude client.json --exclude __pycache__ --exclude '*.pyc'
  --exclude .DS_Store --exclude macapp --exclude 'web/AppIcon.*' --exclude .deploy_manifest
  --exclude research.yaml --exclude 'events_policy.json' --exclude RELEASE --exclude backups --exclude .git)
run() { if [ "${DRY_RUN:-0}" = "1" ]; then echo "[DRY_RUN] $*"; else "$@"; fi; }

# 1. 防止覆盖别人在服务器上的改动
MANIFEST_CMD="cd ${DIR} && find . -name '*.py' -o -name '*.html' -o -name '*.sh' -o -name '*.service' -o -name 'Caddyfile' | grep -v -e './.venv/' -e './data/' -e './logs/' -e '__pycache__' | sort | xargs sha256sum"
if ${SSH} "test -f ${DIR}/.deploy_manifest" && [ "${FORCE_DEPLOY:-0}" != "1" ]; then
  if ! ${SSH} "${MANIFEST_CMD} | diff -q - ${DIR}/.deploy_manifest >/dev/null"; then
    echo "❌ 服务器上的代码和上次部署的不一致（可能有人在服务器上改过）。为避免覆盖，已停止部署。"
    ${SSH} "${MANIFEST_CMD} | diff - ${DIR}/.deploy_manifest | head -20"
    exit 1
  fi
fi

# 2. 暂存目标版本
TOOL_SHA=$(shasum -a 256 deploy/release_tool.py | cut -d' ' -f1)   # 本机（已审核）升级工具的身份
if [ -n "${ROLLBACK:-}" ]; then
  # 回滚目标（例如自动备份的 prev-<发布标识>，旧 EXEC5 版本本来就没有 release_tool.py）只当代码来源；
  # 用的工具是运行目录外固定位置那份（上次升级时从已审核版本装好），按 SHA256 核对身份，不从回滚目标复制
  REL_ID="${ROLLBACK}"; STAGE="${RELS}/${REL_ID}"; FIRST=0
  ${SSH} "test -f ${STAGE}/live.py" || { echo "❌ 服务器上没有发布目录 ${STAGE}"; exit 1; }
  echo "== 回滚目标：${STAGE}（升级工具：${TOOL}，须与本机 deploy/release_tool.py 一致）"
else
  TREE=$(find . -type f \( -name '*.py' -o -name '*.html' -o -name '*.sh' -o -name '*.service' -o -name '*.txt' \) \
         -not -path './.venv/*' -not -path './data/*' -not -path './logs/*' -not -path './backups/*' -not -name '*.pyc' \
         | LC_ALL=C sort | xargs shasum -a 256 | shasum -a 256 | cut -c1-12)
  REL_ID="$(date +%Y%m%d-%H%M%S)-${TREE}"; STAGE="${RELS}/${REL_ID}"
  echo "== 暂存新版本到 ${USER_}@${HOST}:${STAGE}（运行目录不动）"
  ${SSH} "mkdir -p ${STAGE}"                       # 暂存目录在运行目录之外：DRY_RUN 也照常上传，供 precheck 检查
  rsync -az -e "ssh -i ${KEY} -o BatchMode=yes" "${EXCLUDES[@]}" ./ "${USER_}@${HOST}:${STAGE}/" || { echo "❌ 上传暂存目录失败，服务器运行目录没有改动"; exit 1; }
  # 工具放在运行目录外的固定位置：以后回滚到没有这个工具的旧版本时也能用；来源是刚上传的（已审核）暂存版本
  ${SSH} "cp ${STAGE}/deploy/release_tool.py ${TOOL}" || { echo "❌ 复制升级工具失败，服务器运行目录没有改动"; exit 1; }
  if ! ${SSH} "test -f ${DIR}/config.yaml"; then FIRST=1; else FIRST=0; fi
fi

if [ "${FIRST}" = "1" ]; then
  echo "== 第一次部署：直接放置代码"
  run ${SSH} "mkdir -p ${DIR} && rsync -a ${STAGE}/ ${DIR}/ && echo ${REL_ID} > ${DIR}/RELEASE" || { echo "❌ 放置代码失败"; exit 1; }
else
  # 3–6. 全部由 release_tool.py upgrade 完成（工具先核对自己的 SHA256 和本机一致，不一致直接拒绝）
  echo "== 受控升级到 ${REL_ID}"
  if [ "${DRY_RUN:-0}" = "1" ]; then
    ${SSH} "python3 ${TOOL} precheck --dir ${DIR} --target ${STAGE} --expect-tool-sha ${TOOL_SHA}" \
      || { echo "❌ precheck 没通过或升级工具身份不符（什么都没改）"; exit 1; }
    echo "[DRY_RUN] 只做了 precheck，没有停任何程序"; exit 0
  fi
  set +e
  ${SSH} "python3 ${TOOL} upgrade --dir ${DIR} --target ${STAGE} --release ${REL_ID} --releases-dir ${RELS} --expect-tool-sha ${TOOL_SHA}"
  rc=$?
  set -e
  case ${rc} in
    0) ;;
    1) echo "❌ 升级被拒绝（预检查没通过 / 升级工具身份不符 / 参数错误）：什么都没改，交易照常运行"; exit 1 ;;
    3) echo "❌ 升级没有完成，已受控恢复：旧代码（按清单核对）+ 原运行意图 + 原风险周期，旧进程已核对在跑"
       echo "   详细记录：服务器 ${DIR}/data/control/upgrade_last.json"; exit 3 ;;
    2) echo "⛔ 需要人工处理：恢复失败 / 被安全条件阻断，或有交易的最终状态核对没通过"
       echo "   phase=recovery_failed：维护标记和冻结的运行意图保留（服务端不会自动拉起交易）；code_on 写明运行目录现在的版本"
       echo "   phase=recovered_partial：旧代码在跑、核对通过的交易已恢复，没通过的保持停止（风险周期没结束）"
       echo "   查看：ssh 到服务器后 python3 ${TOOL} status --dir ${DIR}；处理好原因后：python3 ${TOOL} recover --dir ${DIR}"
       exit 2 ;;
    *) echo "⛔ 升级工具异常退出（退出码 ${rc}）：状态未知，请到服务器查看 ${DIR}/data/control/upgrade_last.json，不要直接重启"; exit ${rc} ;;
  esac
  run ${SSH} "${MANIFEST_CMD} > ${DIR}/.deploy_manifest"
fi

if [ "${FIRST}" = "1" ]; then
  echo "== 第一次部署：上传数据和去掉密钥的 config.yaml"
  python3 - <<'PY' > /tmp/okx_config_nokeys.yaml
import re
s = open("config.yaml", encoding="utf-8").read()
s = re.sub(r'^(\s*(api_key|secret|passphrase):\s*).*$', lambda m: m.group(1) + '""', s, flags=re.M)
print(s, end="")
PY
  run scp -q -i "${KEY}" /tmp/okx_config_nokeys.yaml "${USER_}@${HOST}:${DIR}/config.yaml"
  rm -f /tmp/okx_config_nokeys.yaml
  run ${SSH} "chmod 600 ${DIR}/config.yaml"
  [ -d data ] && run rsync -az -e "ssh -i ${KEY} -o BatchMode=yes" --exclude control data/ "${USER_}@${HOST}:${DIR}/data/"
  [ -d backtest_results ] && run rsync -az -e "ssh -i ${KEY} -o BatchMode=yes" backtest_results/ "${USER_}@${HOST}:${DIR}/backtest_results/"
  run ${SSH} "${MANIFEST_CMD} > ${DIR}/.deploy_manifest"
fi

DOMAINS=$(python3 -c "import json;print(json.load(open('client.json')).get('domain',''))")

echo "== 运行环境 / 网页端"
[ "${DRY_RUN:-0}" = "1" ] && { echo "[DRY_RUN] 远程：pip install、安装 service、Caddy"; exit 0; }
${SSH} "bash -s" <<REMOTE
set -e
cd ${DIR}
if ! python3 -c 'import ensurepip' 2>/dev/null || [ ! -x .venv/bin/python ]; then
  dpkg -s python3-venv >/dev/null 2>&1 || (sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-venv >/dev/null)
fi
[ -x .venv/bin/python ] || python3 -m venv .venv
.venv/bin/python -m pip install -q --disable-pip-version-check -r requirements.txt
sed -e "s#__USER__#${USER_}#g" -e "s#__DIR__#${DIR}#g" deploy/okx-grid.service | sudo tee /etc/systemd/system/okx-grid.service >/dev/null
sudo systemctl daemon-reload
sudo systemctl enable okx-grid >/dev/null 2>&1
if [ "${FIRST}" = "1" ]; then sudo systemctl restart okx-grid; fi     # 升级时服务端已由 release_tool 启动并核验，不再重启
sleep 2
systemctl is-active okx-grid && curl -s -o /dev/null -w "服务端响应：%{http_code}\n" http://127.0.0.1:8765/
if [ -n "${DOMAINS}" ]; then        # 网页端：Caddy 负责 HTTPS
  command -v caddy >/dev/null || (sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq caddy >/dev/null)
  sudo mkdir -p /var/log/caddy
  sed -e "s#__DOMAINS__#\$(echo ${DOMAINS} | sed 's/ /, /g')#" deploy/Caddyfile | sudo tee /etc/caddy/Caddyfile >/dev/null
  sudo systemctl enable caddy >/dev/null 2>&1
  sudo systemctl reload caddy 2>/dev/null || sudo systemctl restart caddy
  echo "网页端：https://\$(echo ${DOMAINS} | cut -d' ' -f1)"
fi
REMOTE
echo "== 完成（发布标识 ${REL_ID}；回滚：ROLLBACK=<上一个发布目录名> ./deploy.sh）"
