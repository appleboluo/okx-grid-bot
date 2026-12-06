import os
import sys, asyncio, builtins, itertools, time
sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),"..")); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import live, indicators as im
from common import load_config, setup_logging
from testcfg import TEST_CFG
from synth import make
cfg=load_config(TEST_CFG); cfg["run"]["reconcile_seconds"]=0.5
builtins.input=lambda *a: "y"
SEED=int(sys.argv[1]) if len(sys.argv)>1 else 11
candles,_=make(days=20, seed=SEED)
H=3600000
class Fake:
    mode="demo"; inst_id="BTC-USDT-SWAP"; coin="BTC"; contract_size=0.01; min_contracts=0.01
    def __init__(s):
        s.idx=250; s.p=candles[s.idx][4]; s.book={}; s.status={}; s.ev=asyncio.Queue(); s.ids=itertools.count(1)
        s.pos=0.0; s.cash=1000.0; s.markets=0; s.fills=0
    async def load(s): pass
    async def close(s): pass
    def round_contracts(s,c): return round(c+1e-9,2)
    def coin_to_contracts(s,q): return max(0.01, round(q/0.01,2))
    async def price(s): return s.p
    def _trade(s, side, c, px):
        q=c if side=="buy" else -c; s.pos=round(s.pos+q,8); s.cash-=q*0.01*px + abs(q)*0.01*px*0.0002
    async def watch_price(s):
        await asyncio.sleep(0.003)
        if s.idx>=len(candles)-1: await asyncio.sleep(3600)
        s.idx+=1; ts,o,h,l,c,_=candles[s.idx]
        for oid,(side,cc,px) in list(s.book.items()):
            if (side=="buy" and l<px) or (side=="sell" and h>px):
                s._trade(side,cc,px); del s.book[oid]; s.status[oid]="closed"; s.fills+=1
                if s.fills%7: s.ev.put_nowait([{"id":oid,"status":"closed"}])   # 故意丢掉部分推送，测试对账
        s.p=c; return c
    async def watch_orders(s): return await s.ev.get()
    async def closed_candles(s, tf, limit=200):
        now=candles[s.idx][0]; agg=im.aggregate(candles[:s.idx+1], H)
        return [k for k in agg if k[0]+H<=now][-limit:]
    async def funding_rate(s): return 0.0004
    async def setup(s,l): return []
    async def equity(s): return s.cash + s.pos*0.01*s.p
    async def position(s): return s.pos
    async def place_limit(s, side, c, price):
        oid=str(next(s.ids))
        if (side=="buy" and price>=s.p) or (side=="sell" and price<=s.p):
            s._trade(side,c,price); s.status[oid]="closed"; s.ev.put_nowait([{"id":oid,"status":"closed"}])
        else: s.book[oid]=(side,c,price); s.status[oid]="open"
        return oid
    async def place_market(s, side, c, reduce_only=False): s._trade(side,c,s.p); s.markets+=1
    async def cancel(s, oid):
        if oid in s.book: del s.book[oid]; s.status[oid]="canceled"; s.ev.put_nowait([{"id":oid,"status":"canceled"}]); return True
        return False
    async def order_status(s, oid): return s.status.get(oid,"open")
    async def open_order_ids(s): return set(s.book)
    async def cancel_all(s):
        n=len(s.book)
        for o in list(s.book): await s.cancel(o)
        return n
async def main():
    f=Fake(); log=setup_logging("test")
    r=live.LiveRunner(cfg,f,log); r.bar_check_s=0.05; r.equity_s=0.05
    import sentiment as sm, indicators as imod
    from synth_sent import make_store
    st=make_store(candles, predictive=True, strength=0.5)
    h1=imod.aggregate(candles,H); sent=sm.compute(st,[(k[0],k[4]) for k in h1[:-1]],cfg)
    r.sent_fn=lambda c, full=False: (sm.score_at(sent, candles[f.idx][0]), {})
    r.sent_every=0.1
    r.collect_fn=lambda c: None
    class FakeFeedEx:
        async def fetch_ticker(self, sym): return {"last": f.p*1.0001}
    class FakeFeed:
        symbol="BTC/USDT:USDT"; ex=FakeFeedEx()
        def __init__(s): s.last=-1
        async def load(s): pass
        async def close(s): pass
        async def watch(s):
            while f.idx==s.last: await asyncio.sleep(0.001)
            s.last=f.idx; ts,o,h,l,c,_=candles[f.idx]; k=1.0001
            path=[o,l,h,c] if c>=o else [o,h,l,c]
            return [(ts,p*k) for p in path]
    r.feed_factory=FakeFeed
    import autoopt
    calls={"n":0}
    def fake_due(cfg):
        calls["n"]+=1; return calls["n"]==1
    autoopt.due=fake_due
    def fake_opt(cfg):
        import time as T; T.sleep(0.5); return True, {"grid.grid_count":10,"grid.range_atr_mult":12}, "滚动验证合计 +1.00%（3/4 轮赚钱）"
    r.opt_fn=fake_opt
    r.shadow_report_s=4; r.shadow_next_report=4; r.shadow_log_s=1
    import engine as E
    E_on=E.GridEngine.on_sentiment
    def on_s(self, score, ts, price=None): return E_on(self, score, candles[f.idx][0], price)
    E.GridEngine.on_sentiment=on_s
    assert await r.prepare()
    t=asyncio.create_task(r.run())
    while f.idx < len(candles)-1 and not t.done(): await asyncio.sleep(0.2)
    await asyncio.sleep(1)
    if not t.done(): t.cancel()
    await asyncio.gather(t, return_exceptions=True)
    print(f"\nRESULT idx={f.idx}/{len(candles)} book={len(f.book)} pos={f.pos} fake_fills={f.fills} runner_fills={r.fills} markets={f.markets} equity={await f.equity():.2f}")
    print("engine stats", r.eng.stats, "regime", r.eng.regime, "grid n now", r.eng.plan.n if r.eng.plan else None, "shadow n", r.shadow.core.eng.plan.n)
    import os; print("override exists", os.path.exists(autoopt.override_path("demo"))); print(open(autoopt.override_path("demo"),encoding="utf-8").read())
if __name__ == "__main__":
    asyncio.run(main())
