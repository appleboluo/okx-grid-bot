import random, math
H=3600000
def make_store(candles, predictive=True, seed=5, strength=1.0):
    random.seed(seed)
    hrs={}
    for c in candles: hrs.setdefault(c[0]//H*H, c[4])
    ts=sorted(hrs); closes=[hrs[t] for t in ts]; n=len(ts)
    fwd=[(closes[min(i+24,n-1)]/closes[i]-1) for i in range(n)]
    sd=(sum(f*f for f in fwd)/n)**0.5 or 1
    st={k:{} for k in ["retail","top","taker","oi","funding","fng"]}
    a=0; oi=1e9; fg=50
    for i,t in enumerate(ts):
        sig = fwd[i]/sd*strength if predictive else 0
        a=0.9*a+random.gauss(0,0.3)
        st["retail"][t]=[math.exp(0.2+0.15*(a - 0.6*sig + random.gauss(0,0.5)))]
        st["top"][t]=[math.exp(0.15*(0.8*sig + random.gauss(0,0.8)))]
        buy=1000*math.exp(0.1*(0.5*sig+random.gauss(0,0.8))); st["taker"][t]=[1000.0,buy]
        oi*=math.exp(random.gauss(0,0.01)); st["oi"][t]=[oi]
        if i%8==0: st["funding"][t]=[0.0001+0.0002*(-0.3*sig+random.gauss(0,0.8))]
        if i%24==0:
            fg=max(5,min(95,fg+random.gauss(0,6)-0.0*(fg-50) - (8*sig if predictive else 0)*0.3)); st["fng"][t]=[fg]
    return st
