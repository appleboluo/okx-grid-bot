"""多因子关闭时的后台数据采集：按时触发、失败不影响交易、不重复启动。"""
import os, sys, asyncio, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import live


class Dummy:
    collect_data = live.LiveRunner.collect_data

    def __init__(self, fn):
        self.cfg, self.collect_fn, self.collect_every = {}, fn, 3600
        self.sent_task, self.sent_next, self.warns = None, 0.0, []

    def warn_throttled(self, key, msg, every=30):
        self.warns.append(msg)


async def drive(r, rounds=20):
    for _ in range(rounds):
        await r.collect_data()
        await asyncio.sleep(0.01)


async def main():
    calls = []
    r = Dummy(lambda cfg: calls.append(1))
    await drive(r)
    assert len(calls) == 1, f"一小时内只应采集 1 次，实际 {len(calls)}"
    assert r.sent_next > time.time() + 3500 and r.sent_task is None
    r.sent_next = 0                      # 一小时到了
    await drive(r)
    assert len(calls) == 2
    print("按时触发 通过")

    def boom(cfg):
        raise RuntimeError("网络断了")
    r = Dummy(boom)
    await drive(r)
    assert r.warns and "不影响交易" in r.warns[0] and r.sent_task is None
    print("失败只提示、不报错 通过")

    def slow(cfg):
        time.sleep(0.2); calls.append(1)
    r, calls[:] = Dummy(slow), []
    await drive(r, rounds=5)             # 还没下完时不会再启动第二个
    assert r.sent_task is not None and len(calls) == 0
    await drive(r, rounds=40)
    assert len(calls) == 1
    print("不重复启动 通过")


asyncio.run(main())
