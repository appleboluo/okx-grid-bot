"""网格重启的真实 prepare 路径：假交易所，无网络、真实配置或账户数据。"""
import asyncio
import copy
import json
import logging
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(__file__))
import test_orders as T

live = T.live
CFG = copy.deepcopy(T.CFG)
CFG['grid'].update(grid_count=10, usdt_per_grid=20)
os.environ['OKX_CONSOLE_CONFIRMED'] = '1'


class Exchange(T.Fake):
    def __init__(self):
        super().__init__()
        self.setup_calls = 0
        self.events = []
        self.lookup_fails = False
        self.setup_fails = False
        self.at_setup = None

    async def load(self):
        pass

    async def price(self):
        return self.mark

    async def closed_candles(self, *args):
        return []

    def coin_to_contracts(self, q):
        return self.round_contracts(q)

    async def cancel(self, oid):
        self.events.append(('cancel', oid))
        return await super().cancel(oid)

    async def order_info(self, oid=None, client_id=None):
        if self.lookup_fails:
            raise T.ccxt.NetworkError('终态暂时查不到')
        info = await super().order_info(oid, client_id)
        if info['filled']:
            info['fee'] = .03
        self.events.append(('settled', info['id']))
        return info

    async def setup(self, leverage):
        self.setup_calls += 1
        self.events.append(('setup', leverage))
        if len(await self.open_order_ids()) > 5:
            raise T.ccxt.ExchangeError('59670: more than 5 open orders')
        assert not await self.open_order_ids(), '旧挂单必须全部核实撤销'
        self.at_setup = copy.deepcopy(self.runner.load_state())
        assert not any(self.at_setup[k] for k in ('orders', 'pending', 'intents', 'unsettled'))
        assert abs(self.at_setup['ledger']['pos'] - self.pos) < 1e-9
        if self.setup_fails:
            raise T.ccxt.NetworkError('设置杠杆请求失败')
        return []


def fresh(f, directory):
    r = live.LiveRunner(copy.deepcopy(CFG), f, logging.getLogger('startup-recovery'))
    r.ctrl_dir = directory
    r.write_status = lambda: None
    f.runner = r
    return r


async def seed(f, directory, partial=False, loss=9):
    r = fresh(f, directory)
    r.price = 100
    r.contracts = .2
    r.eng = T.GridEngine(r.cfg, .2)
    r.eng.build(100)
    r.begin_cycle(0, '已有风险周期')
    r.ledger.cash -= loss
    r.ledger.fees = .17
    r.ledger.funding = .23
    await r.sync()
    assert len(await f.open_order_ids()) == 10
    assert r.save_state(force=True)
    original = copy.deepcopy(r.load_state())
    if partial:
        oid = next(k for k, o in f.book.items() if o['side'] == 'buy')
        f.fill(oid, .05)  # 模拟停机期间的成交：尚未记入本地账本。
    return original


async def resume_and_preserve():
    with tempfile.TemporaryDirectory() as directory:
        f = Exchange()
        original = await seed(f, directory, partial=True)
        missed = next(o for o in f.book.values() if o['filled'])
        old_ids = set(f.book)
        r = fresh(f, directory)
        assert await r.prepare()
        at = f.at_setup
        for key in ('id', 'tag', 'start_ms', 'started'):
            assert at['cycle'][key] == original['cycle'][key]
        before = original['ledger']
        assert abs(at['ledger']['cash'] - (before['cash'] - .05 * missed['price'])) < 1e-9
        assert abs(at['ledger']['pos'] - .05) < 1e-9
        assert abs(at['ledger']['fees'] - (before['fees'] + .03)) < 1e-9
        assert at['ledger']['funding'] == before['funding']
        setup_index = next(i for i, ev in enumerate(f.events) if ev[0] == 'setup')
        settled = {ev[1] for ev in f.events[:setup_index] if ev[0] == 'settled'}
        assert old_ids <= settled
        assert f.setup_calls == 1 and r.state == 'running'
        assert r.load_state()['cycle']['id'] == original['cycle']['id']
    print('PASS: 10个旧挂单、停机部分成交和费用补记，沿用原账本与风险周期后才设置杠杆')


async def recovery_failure(kind):
    with tempfile.TemporaryDirectory() as directory:
        f = Exchange()
        original = await seed(f, directory)
        if kind == 'cancel':
            f.cancel_fails = True
        elif kind == 'terminal':
            f.lookup_fails = True
        elif kind == 'position':
            f.pos = 1
        elif kind == 'corrupt':
            with open(os.path.join(directory, 'state_demo_BTC-USDT-SWAP.json'), 'w') as h:
                h.write('{broken')
        r = fresh(f, directory)
        count = len(f.book)
        assert not await r.prepare(), kind
        assert f.setup_calls == 0 and not f.market_calls and len(f.book) == count
        assert r.state == 'needs_review', (kind, r.state)
        if kind != 'corrupt':
            saved = r.load_state()
            assert saved['cycle']['id'] == original['cycle']['id']
            assert saved['ledger'] == original['ledger']
    print('PASS:', kind, '恢复不完整时拒绝设置杠杆及新增订单，不重置账本')


async def setup_failure_retry():
    with tempfile.TemporaryDirectory() as directory:
        f = Exchange()
        original = await seed(f, directory, partial=True)
        f.setup_fails = True
        r = fresh(f, directory)
        try:
            await r.prepare()
            raise AssertionError('必须保留设置失败')
        except T.ccxt.NetworkError:
            pass
        saved = r.load_state()
        assert saved['cycle']['id'] == original['cycle']['id']
        assert saved['ledger']['pos'] == .05 and not f.market_calls
        f.setup_fails = False
        r2 = fresh(f, directory)
        assert await r2.prepare()
        assert f.at_setup['ledger'] == saved['ledger'], '重试不能重复计成交或费用'
        assert r2.load_state()['cycle']['id'] == original['cycle']['id']
    print('PASS: 设置杠杆失败后重启，已补记成交不丢失、不重复，原周期延续')


async def hard_risk_first():
    with tempfile.TemporaryDirectory() as directory:
        f = Exchange()
        original = await seed(f, directory, loss=60)
        r = fresh(f, directory)
        assert await r.prepare()
        assert r.startup_risk and f.setup_calls == 0
        assert len(f.book) == 10 and not f.market_calls
        assert r.cycle['id'] == original['cycle']['id']
    print('PASS: 旧账本已触发硬风控时直接收尾，不设置杠杆、不建新仓')


async def first_start():
    with tempfile.TemporaryDirectory() as directory:
        f = Exchange()
        # 无旧账本的首次启动也须先清理该合约的旧挂单。
        for i in range(10):
            await f.place_limit('buy', .01, 90)
        r = fresh(f, directory)
        assert await r.prepare() and f.setup_calls == 1
        assert r.cycle['why'] == '第一次运行'
    print('PASS: 首次运行且有旧挂单，先清理再完成正常启动')


async def main():
    await resume_and_preserve()
    for kind in ('cancel', 'terminal', 'position', 'corrupt'):
        await recovery_failure(kind)
    await setup_failure_retry()
    await hard_risk_first()
    await first_start()
    print('8 STARTUP SCENARIOS PASSED')


if __name__ == '__main__':
    asyncio.run(main())
