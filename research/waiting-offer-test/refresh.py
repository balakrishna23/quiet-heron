"""Stage 1b. A bot that refreshes its offer every R seconds. Keeps its first fill per market, outcome, rule and price band.
Uses no outcome information. Args: processes, blocks a:b:c, seconds."""
import sys,time,concurrent.futures as cf
import numpy as np,pandas as pd,pyarrow.compute as pc
import extract as X
from extract import BIG,TAUS,H
OUT=H/"refresh"; EVERY=(5,20); LAG=2; OFFS=(0,.01,.03)
def fills(ts,m,px,tbuy,tok1,END):
    ts,m,px,tbuy,tok1=map(np.asarray,(ts,m,px,tbuy,tok1)); up=tbuy==tok1; p1=np.where(tok1,px,1-px); out=[]
    k=m<len(END); ts,m,up,p1=ts[k],m[k],up[k],p1[k]
    o=np.argsort(m*BIG+ts,kind="stable"); m,ts,p1,up=m[o],ts[o],p1[o],up[o]
    for t1 in(True,False):
        # for this outcome: s* = people selling it (hit bids), a* = people buying it (lift asks)
        S,A=(~up,up) if t1 else (up,~up); v=p1 if t1 else 1-p1
        sm,st,sp=m[S],ts[S],v[S]; am,at,ap=m[A],ts[A],v[A]; sK=sm*BIG+st; aK=am*BIG+at
        if not len(sm) or not len(am): continue
        def last(K,mm,tt,pp,M,T):
            i=np.searchsorted(K,M*BIG+T,side="right")-1; j=np.maximum(i,0); return np.where((i>=0)&(mm[j]==M),pp[j],np.nan),T-tt[j]
        for tau in TAUS:
            T0=END[sm]-tau; w=(st>T0+LAG)&(st<=T0+tau//2); M,t,p,T=sm[w],st[w],sp[w],T0[w]; stale=min(900,tau//4)
            for R in EVERY:
                ti=T+((t-1-LAG-T)//R)*R                    # the refresh whose offer is live at time t: live over (ti+LAG, ti+LAG+R]
                bid,ab=last(sK,sm,st,sp,M,ti); ask,aa=last(aK,am,at,ap,M,ti); live,_=last(aK,am,at,ap,M,ti+LAG)
                good=(ab<=stale)&(aa<=stale)&~np.isnan(bid)&~np.isnan(ask)
                for off in OFFS:
                    b=np.round(bid-off,4); g=good&(b>=.05-1e-9)&(b<=.95+1e-9)&(b<=ask-5e-4)&(b<=live-5e-4)
                    for strict in(True,False):
                        h=g&(p<=b+(-5e-4 if strict else 5e-5)); x=pd.DataFrame({"m":M[h],"t":t[h],"p":b[h],"sold":p[h]})
                        x["band"]=np.digitize(x.p+1e-9,[.40,.60]).astype("int8")
                        x=x.drop_duplicates(["m","band"]); out.append(x.assign(tau=tau,R=R,off=off,strict=strict,t1=t1))
    return pd.concat(out,ignore_index=True) if out else pd.DataFrame()
def run(k):
    o=OUT/f"{k}.parquet"
    if o.exists(): return k,0
    for a in range(3):
        try: t=X.pf().read_row_group(k,columns=X.COL); break
        except Exception:
            X._pf=None
            if a==2: raise
            time.sleep(2)
    x=fills(t["timestamp"].to_numpy().astype("int64"),pc.cast(t["market_id"],"int64").to_numpy(),t["price"].to_numpy(),
        pc.equal(t["taker_direction"],"BUY").to_numpy(zero_copy_only=False),pc.equal(t["nonusdc_side"],"token1").to_numpy(zero_copy_only=False),np.load(H/"end.npy"))
    x.to_parquet(o,index=False); return k,len(x)
if __name__=="__main__":
    OUT.mkdir(exist_ok=True); ks=[k for a in sys.argv[2].split(",") for k in range(*map(int,a.split(":")))]; t0=time.time(); n=done=0
    ex=cf.ProcessPoolExecutor(int(sys.argv[1])); fs=[ex.submit(run,k) for k in ks]
    try:
        for f in cf.as_completed(fs,timeout=float(sys.argv[3])): n+=f.result()[1]; done+=1
    except cf.TimeoutError: print("time limit; rerun to resume")
    ex.shutdown(wait=True,cancel_futures=True); print("blocks",done,"/",len(ks),"fills",n,"secs",round(time.time()-t0,1))
