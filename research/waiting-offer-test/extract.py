"""Stage 1. Per market, token and time-before-end: the last traded bid/ask, and the lowest price anyone then
sold at while our offer was waiting. Uses no outcome information. Args: processes, blocks a:b:c, seconds."""
import sys,time,concurrent.futures as cf,pathlib
import numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc,fsspec
URL="https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/v2026-12-24/2026-12-24/trades.parquet"
COL=["timestamp","market_id","price","taker_direction","nonusdc_side"]
TAUS=(240,600,3600,21600); DELAY=10; SHORT=60; BIG=10**11
H=pathlib.Path(__file__).parent; OUT=H/"orders"; _pf=None
def pf():
    global _pf
    if _pf is None: _pf=pq.ParquetFile(fsspec.open(URL,block_size=2**20).open(),pre_buffer=True)
    return _pf
def orders(ts,m,px,tbuy,tok1,END):
    """tbuy: taker bought; tok1: the traded token is token 1. A taker who sells token X at p hits a bid for X at p;
    a taker who buys the other token at 1-p does the same, because the two books are merged."""
    ts,m,px,tbuy,tok1=map(np.asarray,(ts,m,px,tbuy,tok1))
    up=(tbuy==tok1); p1=np.where(tok1,px,1-px)        # up: taker lifts token 1's ask; else hits its bid; p1 in token-1 terms
    o=np.argsort(m*BIG+ts,kind="stable"); m,ts,p1,up=m[o],ts[o],p1[o],up[o]
    side={}
    for u in(True,False): k=up==u; side[u]=(m[k]*BIG+ts[k],m[k],ts[k],p1[k])
    M=np.unique(m); M=M[M<len(END)]; out=[]
    def last(u,T,stale):
        K,mm,tt,pp=side[u]; i=np.searchsorted(K,M*BIG+T,side="right")-1; j=np.maximum(i,0)
        if not len(K): return np.full(len(M),np.nan)
        return np.where((i>=0)&(mm[j]==M)&(T-tt[j]<=stale),pp[j],np.nan)
    def low(u,a,b,sign):                                # lowest sign*price printed in (a, b]
        K,_,_,pp=side[u]; v=np.append(sign*pp,np.inf); lo=np.searchsorted(K,M*BIG+a,side="right"); hi=np.searchsorted(K,M*BIG+b,side="right")
        r=np.minimum.reduceat(v,np.column_stack([lo,hi]).ravel())[::2]; return np.where(hi>lo,r,np.inf)
    for tau in TAUS:
        T=END[M]-tau; stale=min(900,tau//4); ask=last(True,T,stale); bid=last(False,T,stale); a=T+DELAY
        for t1 in(True,False):
            b,k=(bid,ask) if t1 else (1-ask,1-bid)
            f=(lambda L:low(False,a,a+L,1)) if t1 else (lambda L:1+low(True,a,a+L,-1))
            x=pd.DataFrame({"m":M,"tau":tau,"t1":t1,"T":T,"bid":b,"ask":k,"lo_s":f(SHORT),"lo_l":f(tau//2)}); out.append(x[x.bid.notna()&x.ask.notna()])
    return pd.concat(out,ignore_index=True)
def run(k):
    o=OUT/f"{k}.parquet"
    if o.exists(): return k,0
    for a in range(3):
        try: t=pf().read_row_group(k,columns=COL); break
        except Exception:
            global _pf; _pf=None
            if a==2: raise
            time.sleep(2)
    x=orders(t["timestamp"].to_numpy().astype("int64"),pc.cast(t["market_id"],"int64").to_numpy(),t["price"].to_numpy(),
        pc.equal(t["taker_direction"],"BUY").to_numpy(zero_copy_only=False),pc.equal(t["nonusdc_side"],"token1").to_numpy(zero_copy_only=False),np.load(H/"end.npy"))
    x.to_parquet(o,index=False); return k,len(x)
if __name__=="__main__":
    OUT.mkdir(exist_ok=True); ks=[k for a in sys.argv[2].split(",") for k in range(*map(int,a.split(":")))]; t0=time.time(); n=done=0
    ex=cf.ProcessPoolExecutor(int(sys.argv[1])); fs=[ex.submit(run,k) for k in ks]
    try:
        for f in cf.as_completed(fs,timeout=float(sys.argv[3])): n+=f.result()[1]; done+=1
    except cf.TimeoutError: print("time limit; rerun to resume")
    ex.shutdown(wait=True,cancel_futures=True); print("blocks",done,"/",len(ks),"orders",n,"secs",round(time.time()-t0,1))
