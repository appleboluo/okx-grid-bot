import os
import sys; sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),"..")); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from common import load_config; from backtest import run_backtest; from synth import make; from synth_sent import make_store
from testcfg import TEST_CFG
cfg=load_config(TEST_CFG)
c,f=make(seed=11)
for pred in (True, False):
    print("\n################ 情绪数据：", "有预测力" if pred else "纯噪音")
    run_backtest(cfg, c, f, make_store(c, predictive=pred, strength=0.5))
