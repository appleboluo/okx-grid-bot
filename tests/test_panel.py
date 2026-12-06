import os
import sys, random, math; sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),"..")); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import ccxt, sentiment as sm, time
from common import load_config
from testcfg import TEST_CFG
H=3600000; NOW=int(time.time()*1000)//H*H
random.seed(3); N=1440
hours=[NOW-(N-i)*H for i in range(N)]
price=[100000]; 
for i in range(1,N+400): price.append(price[-1]*math.exp(random.gauss(0,0.004)))
class Fake:
    def __init__(s,*a,**k): s.markets={"BTC/USDT:USDT":{"id":"BTC-USDT-SWAP","symbol":"BTC/USDT:USDT","base":"BTC","quote":"USDT","contractSize":0.01},"BTC/USDT":{"id":"BTC-USDT","symbol":"BTC/USDT"}}; s.calls=0
    def load_markets(s): pass
    def milliseconds(s): return NOW+60000
    def _page(s, req, mk):
        s.calls+=1
        assert req["period"]=="1H" and req["instId"]=="BTC-USDT-SWAP"
        end=int(req.get("end", NOW+H)); lim=int(req["limit"])
        rows=[mk(t) for t in reversed(hours) if t<end][:lim]
        return {"code":"0","data":rows}
    def publicGetRubikStatContractsLongShortAccountRatioContract(s,req): return s._page(req, lambda t:[str(t), f"{1.5+random.random():.4f}"])
    def publicGetRubikStatContractsLongShortPositionRatioContractTopTrader(s,req): return s._page(req, lambda t:[str(t), f"{0.8+random.random()*0.4:.4f}"])
    def publicGetRubikStatTakerVolumeContract(s,req): return s._page(req, lambda t:[str(t), f"{1000+random.random()*100}", f"{1000+random.random()*100}"])
    def publicGetRubikStatContractsOpenInterestHistory(s,req): return s._page(req, lambda t:[str(t),"1","2", f"{3e9*(1+random.random()*0.05)}"])
    def publicGetRubikStatOptionOpenInterestVolumeRatio(s,req):
        assert req["ccy"]=="BTC" and req["period"]=="8H"
        end=int(req.get("end", NOW+H)); return {"data":[[str(t), f"{0.8+random.random()}", "1.1"] for t in reversed(hours) if t<end and t%(8*H)==0][:100]}
    def fetch_funding_rate_history(s,sym,since=None,limit=None,params={}):
        return [{"timestamp":t,"fundingRate":0.0001+random.gauss(0,0.0001)} for t in hours if t%(8*H)==0]
    def fetch_ohlcv(s,sym,tf,since=None,limit=100):
        k = 0.9995 if sym=="BTC/USDT" else 1.0
        rows=[[t,0,0,0,price[i]*k,0] for i,t in enumerate(hours+[NOW])]
        if since: rows=[r for r in rows if r[0]>=since]
        else: rows=rows[-limit:]
        return rows[:limit] if since else rows
ccxt.okx=Fake
sm.time.sleep=lambda x: None
LIQ=[]
for t in hours[-200:]:
    LIQ.append({"ts":str(t+1000),"sz":str(random.randint(1,500)),"bkPx":"90000","side":random.choice(["buy","sell"]),"posSide":random.choice(["long","short","net"])})
def fake_http(url, timeout=20):
    assert "liquidation-orders" in url
    import urllib.parse as up; q=dict(up.parse_qsl(url.split("?")[1]))
    after=int(q.get("after", NOW*2)); d=[x for x in reversed(LIQ) if int(x["ts"])<after][:100]
    return {"code":"0","data":[{"details":d,"instFamily":"BTC-USDT"}] if d else []}
sm._http_json=fake_http
sm.fetch_fear_greed=lambda timeout=20, limit=0: {NOW-d*86400000:[float(random.randint(10,90))] for d in range(400)}
cfg=load_config(TEST_CFG)
sm.run_panel(cfg)
st=sm.load_store("BTC-USDT-SWAP"); print("store sizes", {k:len(v) for k,v in st.items()})
print("latest_score", sm.latest_score(cfg)[0])
