#!/bin/bash
# 一键跑全部测试（Mac / Linux）。
# 先把代码复制到临时文件夹再跑：测试会生成 data/ logs/ config_override_* 等文件，
# 不能和你真实积累的数据、参数覆盖文件混在一起。
cd "$(dirname "$0")/.."
ROOT="$(pwd)"
PY="$ROOT/.venv/bin/python"
[ -x "$PY" ] || { echo "请先运行一次 ./start.sh install"; exit 1; }
export PYTHONWARNINGS="ignore"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
# 不复制任何凭据 / 连接配置 / 用户数据：config.yaml（可能有密钥）、client.json、research.yaml、.env*
rsync -a --exclude .venv --exclude data --exclude logs --exclude backtest_results \
      --exclude 'config_override_*' --exclude __pycache__ --exclude config.yaml --exclude client.json \
      --exclude research.yaml --exclude '.env*' --exclude docs --exclude .git ./ "$TMP/" || exit 1
cd "$TMP" || exit 1
for f in config.yaml client.json research.yaml; do
    [ -e "$TMP/$f" ] && { echo "❌ 测试副本里不应该有 $f"; exit 1; }
done
# 子进程不继承账户 / 密钥 / 远程连接相关的环境变量
for v in $(env | grep -oE '^(OKX_[A-Z_]*|API_[A-Z_]*|SSH_AUTH_SOCK|AWS_[A-Z_]*)=' | tr -d '='); do unset "$v"; done
export OKX_TEST_SANDBOX="$TMP"     # 已经在临时副本里：common.py 不再另外复制（要在上面清理 OKX_ 变量之后设置）

fail=0
run() {
    local s=$(date +%s)
    if "$PY" "tests/$1" "${@:2}" > "$TMP/out.log" 2>&1 < /dev/null; then
        echo "  ✅ $* （$(( $(date +%s) - s )) 秒）"
    else
        echo "  ❌ $* —— 最后几行输出："; tail -15 "$TMP/out.log" | sed 's/^/       /'; fail=1
    fi
}
fingerprint() {
    if "$PY" tests/fingerprint_check.py > "$TMP/fp.json" 2>/dev/null && cmp -s tests/fp_before.json "$TMP/fp.json"; then
        echo "  ✅ fingerprint_check.py（回归结果逐位一致）"
    else
        echo "  ❌ fingerprint_check.py：回归结果和 fp_before.json 不一致"; fail=1
    fi
}

echo "正在跑全部测试（约 3 分钟）……"
fingerprint
run test_liq_gap.py
run test_collect.py
run test_bt2.py
run test_sent.py
run test_ml.py
run test_gov.py
run test_panel.py
run test_opt3.py signal
run test_opt3.py noise
run test_live5.py 11
run test_stop.py
run test_orders.py
run test_p0.py
run test_startup_recovery.py
run test_p1.py
run test_scalp.py
run test_research.py
run test_p2.py
run test_events.py
run test_events_audit.py
run test_events_audit2.py
run test_events_audit3.py
run test_events_audit4.py
run test_event_reactions.py
run test_direction.py
run test_review_20261110.py
run test_dataquality_20261112.py
run test_restart_regrid_20261115.py
run test_tradfi_20261117.py
run test_release_upgrade.py
run test_audit2.py
run test_supervisor.py
run test_webgate.py
run test_web_audit_fixes.py
run test_trade_audit_fixes.py
run test_sim_audit_fixes.py
run test_method_versions.py
run test_trend_follow_20261213.py
[ $fail -eq 0 ] && echo "全部通过。" || echo "有测试没通过，见上面的输出。"
exit $fail
