import os
import sys, time; sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),"..")); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from common import load_config; from optimize import run_optimize; from synth import make; from synth_sent2 import make_store
from testcfg import TEST_CFG
cfg=load_config(TEST_CFG); c,f=make(days=100, seed=11); t=time.time()
run_optimize(cfg,c,f,make_store(c, noise_all=sys.argv[1]=="noise")); print("time",round(time.time()-t,1))
