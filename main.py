"""
OKX 永续合约网格交易机器人 v6 —— 程序入口
用法：
    python main.py              显示菜单
    python main.py backtest     回测
    python main.py optimize     参数优化
    python main.py sentiment    多因子分析
    python main.py demo         模拟盘
    python main.py live         实盘
    python main.py learn        学习中心
"""
import os
import sys
import traceback

MENU = """
╔════════════════════════════════════════════╗
║      OKX 永续合约 网格交易机器人 v6        ║
╠════════════════════════════════════════════╣
║  1. 回测（历史数据测试，三个版本对比）     ║
║  2. 参数优化（自动找更稳的参数）           ║
║  3. 多因子分析（现在偏多还是偏空？）       ║
║  4. 模拟盘（欧易模拟交易，不花真钱）       ║
║  5. 实盘（真金白银，谨慎！）               ║
║  6. 学习中心（自动优化建议 / 参数覆盖）    ║
║  0. 退出                                   ║
╚════════════════════════════════════════════╝"""

HINTS = {
    "AuthenticationError": "API 密钥不对。检查：①三项是否填对 ②模拟盘要用模拟盘的密钥 ③API 是否绑定了 IP",
    "PermissionDenied": "API 权限不够，创建 API 时需要勾选「交易」权限",
    "InsufficientFunds": "账户余额不足",
    "NetworkError": "网络连不上欧易，检查网络",
    "RequestTimeout": "网络超时，检查网络后重试",
    "ExchangeNotAvailable": "欧易服务器暂时不可用，稍后再试",
}


def learn_center():
    import os
    import autoopt
    print("\n" + "=" * 60)
    print("  学习中心")
    print("=" * 60)
    for mode, cn in (("demo", "模拟盘"), ("live", "实盘")):
        ov = autoopt.load_override(mode)
        print(f"  {cn}当前使用的自动优化参数：" + (autoopt.describe_params(ov) if ov else "无（使用 config.yaml）"))
    sug = autoopt.pending_for("live")
    if sug:
        autoopt.ask_live_suggestion()
    else:
        print("  暂时没有新的待确认建议。")
        print("  （自动优化会在模拟盘/实盘运行时每隔几天在后台进行，也可以用菜单 2 手动优化）")
    if any(os.path.exists(autoopt.override_path(m)) for m in ("demo", "live")):
        if input("\n要删除参数覆盖文件、恢复 config.yaml 的设置吗？输入 y 删除，其他键跳过：").strip().lower() == "y":
            for m in ("demo", "live"):
                if os.path.exists(autoopt.override_path(m)):
                    os.remove(autoopt.override_path(m))
            print("  已恢复。")


def main():
    try:
        import ccxt  # noqa: F401
        import yaml  # noqa: F401
    except ImportError:
        print("缺少依赖库，请先运行 install.bat（Windows）或 ./start.sh install（Mac）")
        return

    from common import ConfigError, load_config

    args = sys.argv[1:]
    if args and args[0] == "events-worker":       # 金融事件采集进程（单实例，不下单）
        import events_worker
        return events_worker.main()
    if args and args[0] == "research":            # 独立研究流程：只读研究配置和本地快照，不读交易配置 / 密钥
        import research
        return research.cli(args[1:])
    symbol = None
    if "--symbol" in args:                      # 多币种：控制台按币种启动研究 / 交易
        i = args.index("--symbol")
        symbol = args[i + 1].upper() if i + 1 < len(args) else None
        args = args[:i] + args[i + 2:]
    choice = args[0] if args else None
    if not choice:
        print(MENU)
        choice = {"1": "backtest", "2": "optimize", "3": "sentiment", "4": "demo", "5": "live", "6": "learn"}.get(
            input("请输入数字后回车：").strip(), "")
    if choice not in ("backtest", "optimize", "sentiment", "demo", "live", "learn", "compare", "events-replay"):
        return

    try:
        cfg = load_config()
        if symbol:
            import symbols
            cfg = symbols.symbol_config(cfg, symbol, "live" if choice == "live" else "demo")
        if choice == "backtest":
            from backtest import run_backtest
            run_backtest(cfg)
        elif choice == "learn":
            learn_center()
        elif choice == "sentiment":
            from sentiment import run_panel
            run_panel(cfg)
        elif choice == "optimize":
            from optimize import run_optimize
            run_optimize(cfg)
        elif choice == "compare":
            from backtest import run_compare
            run_compare(cfg)
        elif choice == "events-replay":
            import events_replay
            events_replay.run(cfg)
        else:
            # 从 Mac 客户端 / 网页控制台启动时，确认已经在界面里完成（实盘需在界面输入「我确认」）
            confirmed = os.environ.get("OKX_CONSOLE_CONFIRMED") == "1"
            if choice == "live" and not confirmed:
                print("\n⚠️  你选择了【实盘】，会用真实资金下单，可能亏损。")
                print("    建议先在模拟盘跑至少一周，确认程序和参数都没问题。")
                if input("如果确定，请输入“我确认”三个字后回车：").strip() != "我确认":
                    print("已取消。")
                    return
            import autoopt
            if choice == "live" and not confirmed:     # 客户端里在「学习中心」确认建议
                autoopt.ask_live_suggestion()
            cfg, ov = (cfg, {}) if symbol else autoopt.apply_override(cfg, choice)
            if ov:
                print(f"\n  ℹ️ 正在使用自动优化的参数（{autoopt.override_path(choice)}）：")
                print(f"     {autoopt.describe_params(ov)}")
                print("     删除这个文件即可恢复 config.yaml 里你自己的设置。")
            from live import run_live
            run_live(cfg, choice)
    except ConfigError as e:
        print(f"\n❌ {e}")
        return 1
    except KeyboardInterrupt:
        print("\n已退出")
        return 130
    except Exception as e:
        name = type(e).__name__
        print(f"\n❌ 出错了：{name}: {e}")
        hint = next((v for k, v in HINTS.items() if k in [c.__name__ for c in type(e).__mro__]), None)
        if hint:
            print(f"   提示：{hint}")
        else:
            traceback.print_exc()
        return 1
    return 0


if __name__ == "__main__":
    code = main()
    if len(sys.argv) <= 1:      # 双击菜单运行时，结束后等回车再关窗口
        try:
            input("\n按回车键关闭窗口")
        except EOFError:
            pass
    sys.exit(code or 0)      # 出错时返回非 0，控制台据此判断任务失败
