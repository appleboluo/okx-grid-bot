import os
import sys, time; sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),"..")); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from common import load_config; from backtest import run_backtest; from synth import make
from testcfg import TEST_CFG
cfg=load_config(TEST_CFG)
for seed in (7, 11, 23):
    c,f=make(seed=seed); t=time.time()
    print(f"\n######## seed {seed}")
    run_backtest(cfg, c, f); print("time", round(time.time()-t,1))
