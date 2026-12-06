import os
import sys, copy; sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),"..")); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from common import load_config; import backtest as bt
from testcfg import TEST_CFG
from synth import make; from synth_sent2 import make_store
from datetime import datetime
cfg=load_config(TEST_CFG); c,f=make(days=100, seed=11)
st=make_store(c, strength=1.0)   # 大户因子后半段反向
cfg["sentiment"]["adaptive"]=False; cfg["sentiment"]["weights"]={k:0 for k in cfg["sentiment"]["weights"]}; cfg["sentiment"]["weights"]["top_trader"]=1; cfg["sentiment"]["weights"]["taker_flow"]=0.01
prep=bt.prepare(cfg,c)
for gov in (False, True):
    cc=copy.deepcopy(cfg); cc["learning"]={"governor":gov,"model":False}
    sent,_=bt.prepare_sentiment(cc,c,f,st)
    r=bt.simulate(cc,c,f,prep,sent=sent)
    print(f"\n护栏{'开' if gov else '关'}：收益 {r['ret']:+.2f}%  回撤 {r['max_dd']:.2f}%  换向 {r['engine'].stats['rebias']} 次")
    for ts,t in r["events"]:
        if "🛡️" in t or "✅" in t: print("  ", datetime.fromtimestamp(ts/1000).strftime("%m-%d"), t[:70])
    print("   后半段开始于", datetime.fromtimestamp(c[len(c)//2][0]/1000).strftime("%m-%d"))
