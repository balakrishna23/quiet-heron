"""All purchases of 'No' in the candidate markets for 3 days after the bot's signal, with dollars spent. Args: processes, a:b:c, seconds."""
import sys,time,pathlib,concurrent.futures as cf,numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc,fsspec
from daily import BASE,H
OUT=H/"size"; COL=["timestamp","market_id","price","token_amount","taker_direction","nonusdc_side"]; _pf=None; _c=None
def run(k):
    global _pf,_c
    o=OUT/f"{k}.parquet"
    if o.exists(): return k,0
    if _c is None: c=pd.read_parquet(H/"cand.parquet",columns=["m","ts"]); _c=c.groupby("m").ts.agg(["min","max"]).sort_index()
    for a in range(4):
        try:
            if _pf is None: _pf=pq.ParquetFile(fsspec.open(BASE+"trades.parquet",block_size=2**20).open(),pre_buffer=True)
            t=_pf.read_row_group(k,columns=COL); break
        except Exception:
            _pf=None
            if a==3: raise
            time.sleep(3*(a+1))
    m=pc.cast(t["market_id"],"int64").to_numpy(); ts=t["timestamp"].to_numpy().astype("int64"); ids=_c.index.to_numpy(); i=np.minimum(np.searchsorted(ids,m),len(ids)-1)
    ok=(ids[i]==m)&(ts>=_c["min"].to_numpy()[i])&(ts<=_c["max"].to_numpy()[i]+3*86400); tb=pc.equal(t["taker_direction"],"BUY").to_numpy(zero_copy_only=False); s1=pc.equal(t["nonusdc_side"],"token1").to_numpy(zero_copy_only=False)
    ok&=(tb!=s1); px=np.where(tb,t["price"].to_numpy(),1-t["price"].to_numpy()); pd.DataFrame({"m":m[ok],"ts":ts[ok],"px":px[ok],"usd":(px*t["token_amount"].to_numpy())[ok]}).to_parquet(o,index=False); return k,int(ok.sum())
if __name__=="__main__":
    OUT.mkdir(exist_ok=True); ks=list(range(*map(int,sys.argv[2].split(":")))); t0=time.time(); n=done=0
    ex=cf.ProcessPoolExecutor(int(sys.argv[1])); fs=[ex.submit(run,k) for k in ks]
    try:
        for f in cf.as_completed(fs,timeout=float(sys.argv[3])): n+=f.result()[1]; done+=1
    except cf.TimeoutError: print("time limit; rerun to resume")
    ex.shutdown(wait=True,cancel_futures=True); print("blocks",done,"/",len(ks),"trades",n,"secs",round(time.time()-t0))
