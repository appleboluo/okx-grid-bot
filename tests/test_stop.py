"""网页控制台的停止指令：写 stop 文件 → 模拟盘撤单（可选平仓）并退出，状态文件变成 stopped。
复用 test_live5 的假交易所，只跑一小段行情。"""
import os, sys, json, asyncio, tempfile, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.argv = [sys.argv[0], "11"]
import test_live5 as T      # noqa: E402  导入时不运行（main 在 __main__ 判断里）

import live


async def one(close):
    f = T.Fake(); log = T.setup_logging("test_stop")
    r = live.LiveRunner(T.cfg, f, log); r.bar_check_s = 0.05; r.equity_s = 0.05
    r.ctrl_dir = tempfile.mkdtemp()
    r.sent_fn = lambda c, full=False: (None, {})
    r.collect_fn = lambda c: None
    r.shadow_on = False
    r.opt_fn = lambda c: (False, None, "")
    import autoopt
    autoopt.due = lambda c: False
    assert await r.prepare()
    st = json.load(open(r._ctrl("status")))
    assert st["state"] == "running", st
    task = asyncio.create_task(r.run())
    await asyncio.sleep(1.5)                 # 假交易所自己推进行情，先跑一会儿
    with open(r._ctrl("stop"), "w") as fh:
        json.dump({"close": close}, fh)
    t0 = time.time()
    while not task.done() and time.time() - t0 < 10:
        await asyncio.sleep(0.05)
    assert task.done(), "收到停止指令后 10 秒内没有退出"
    st = json.load(open(r._ctrl("status")))
    assert st["state"] == "stopped", st
    assert not os.path.exists(r._ctrl("stop")), "停止指令文件应被删除"
    assert len(f.book) == 0, "停止后应撤掉所有挂单"
    if close:
        assert abs(f.pos) < 1e-12, f"选择平仓后持仓应为 0，实际 {f.pos}"
    print(f"停止（{'平仓' if close else '保留持仓'}）通过：挂单 {len(f.book)}，持仓 {f.pos:+g}")


asyncio.run(one(False))
asyncio.run(one(True))
