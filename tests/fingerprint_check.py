import os
import sys, copy, json; sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),"..")); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from common import load_config; import backtest as bt
from testcfg import TEST_CFG
from synth import make; from synth_sent2 import make_store
cfg=load_config(TEST_CFG); cfg["backtest"]["fill_through_pct"]=0; cfg["learning"]={"governor":False}; out=[]
for seed in (7,11,23):
    c,f=make(days=70, seed=seed); st=make_store(c)
    prep=bt.prepare(cfg,c); sent,_=bt.prepare_sentiment(cfg,c,f,st)
    for name,cc,s in [("full",cfg,sent),("nosent",bt.no_sentiment_cfg(cfg),None),("base",bt.baseline_cfg(cfg),None)]:
        for fl in ("pause","flatten"):
            c2=copy.deepcopy(cc); c2["trend"]["on_trend"]=fl
            r=bt.simulate(c2,c,f,prep,sent=s)
            out.append([seed,name,fl,round(r["final"],6),r["acc"].fills,r["acc"].market_orders,len(r["trades"]),len(r["events"]),r["stop_reason"]])
print(json.dumps(out))
