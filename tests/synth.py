import random, math
def make(days=65, seed=7, p=100000):
    random.seed(seed); out=[]; t=1_760_000_000_000; n=days*288
    regime_len=0; drift=0; center=p
    for k in range(n):
        if regime_len<=0:
            r=random.random()
            if r<0.6: drift=0; center=p; regime_len=random.randint(800,3000)   # 震荡
            else: drift=random.choice([-1,1])*random.uniform(0.0002,0.0005); regime_len=random.randint(300,1200)
        regime_len-=1
        o=p; pts=[]
        for _ in range(5):
            mr = 0 if drift else -0.002*(p-center)/center
            p=p*(1+drift/5+mr/5+random.gauss(0,0.0012/2.2)); pts.append(p)
        out.append([t+k*300000,o,max([o]+pts),min([o]+pts),pts[-1],1.0])
    funding=[(t+h*8*3600000, random.gauss(0.0001,0.0002)) for h in range(days*3)]
    return out, funding
