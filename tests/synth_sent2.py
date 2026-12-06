import random, math
H=3600000
def make_store(candles, seed=5, strength=0.5, decay_top=True, noise_all=False):
    random.seed(seed)
    hrs={}
    for c in candles: hrs.setdefault(c[0]//H*H, c[4])
    ts=sorted(hrs); closes=[hrs[t] for t in ts]; n=len(ts)
    fwd=[(closes[min(i+24,n-1)]/closes[i]-1) for i in range(n)]
    sd=(sum(f*f for f in fwd)/n)**0.5 or 1
    st={k:{} for k in ["retail","top","taker","oi","funding","fng","spot","liq","opt"]}
    a=0; oi=1e9; fg=50
    for i,t in enumerate(ts):
        sig = 0 if noise_all else fwd[i]/sd*strength
        topsig = sig if (not decay_top or i < n//2) else -sig*1.5
        a=0.9*a+random.gauss(0,0.3)
        st["retail"][t]=[math.exp(0.2+0.15*(a - 0.3*sig + random.gauss(0,0.8)))]
        st["top"][t]=[math.exp(0.15*(1.2*topsig + random.gauss(0,0.6)))]
        st["taker"][t]=[1000.0,1000*math.exp(0.1*(0.2*sig+random.gauss(0,0.8)))]
        oi*=math.exp(random.gauss(0,0.01)); st["oi"][t]=[oi]
        st["spot"][t]=[closes[i]/(1+0.0003+0.0002*(0.3*sig+random.gauss(0,1)))]
        st["liq"][t]=[abs(random.gauss(0,1e5))*math.exp(-0.3*sig), abs(random.gauss(0,1e5))*math.exp(0.3*sig)]
        if i%8==0:
            st["funding"][t]=[0.0001+0.0002*(-0.2*sig+random.gauss(0,0.8))]
            st["opt"][t]=[math.exp(0.1*(-0.2*sig+random.gauss(0,1))), 1.0]
        if i%24==0:
            fg=max(5,min(95,fg+random.gauss(0,6))); st["fng"][t]=[fg]
    return st
