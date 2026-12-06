import os
import sys, copy, time; sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),"..")); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from common import load_config; import sentiment as sm, indicators as im, learner
from testcfg import TEST_CFG
from synth import make; from synth_sent2 import make_store
cfg=load_config(TEST_CFG); cfg["learning"]={"model":True}
c,f=make(days=100, seed=11); h1=im.aggregate(c,3600000); hourly=[(k[0],k[4]) for k in h1[:-1]]
for name,st in [("有效但会失效的因子",make_store(c)),("强且稳定的信号",make_store(c,strength=1.0,decay_top=False)),("纯噪音",make_store(c,noise_all=True))]:
    t=time.time(); s=sm.compute(st,hourly,cfg)
    rows=sm.evaluate(s,hourly); d={r["key"]:r for r in rows}
    print(f"\n### {name}  ({time.time()-t:.1f}s)")
    for k in ("weighted","combined"):
        r=d[k]; print(f"  {k:9} IC={r['corr']:+.3f}  命中率={r['hit'] if r['hit'] is None else round(r['hit'],1)}  信号数={r['signals']}")
    learner.describe(s)
