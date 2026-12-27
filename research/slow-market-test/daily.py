"""Per slow market, day and outcome: the first price paid, and the next price paid 60+ seconds later. Args: processes, a:b:c, seconds."""
import sys,time,pathlib,concurrent.futures as cf,numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc,fsspec
H=pathlib.Path(__file__).parent; OUT=H/"daily"; BASE="https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/v2026-12-24/2026-12-24/"
COL=["timestamp","market_id","price","taker_direction","nonusdc_side"]; _pf=None; _ids=None
def markets():
    o=H/"mk.parquet"
    if o.exists(): return
    t=pq.ParquetFile(fsspec.open(BASE+"markets.parquet",block_size=2**22).open(),pre_buffer=True).read(columns=["id","question","slug","answer1","answer2","closed","outcome_prices","event_id","created_at","end_date","neg_risk"]).to_pandas()
    t["m"]=t.id.astype("int64"); a=t.created_at.astype("datetime64[s, UTC]").astype("int64"); e=t.end_date.astype("datetime64[s, UTC]").astype("int64"); t["c0"],t["e0"]=a,e
    k=(e-a>=3*86400)&~t.slug.str.lower().str.contains("updown|up-or-down",regex=True); t[k].drop(columns=["id","created_at","end_date"]).sort_values("m").to_parquet(o,index=False)
def pick(ts,m,px,tb,s1,ids):
    """Every trade is one buyer paying p for one outcome (a sale of X at p is a purchase of the other at 1-p)."""
    k=np.isin(m,ids); d=pd.DataFrame({"m":m[k],"ts":ts[k],"t1":(tb==s1)[k],"px":np.where(tb,px,1-px)[k]}); d["day"]=d.ts//86400
    d=d.sort_values(["m","t1","day","ts"],kind="stable"); f=d.drop_duplicates(["m","t1","day"]); x=d.merge(f[["m","t1","day","ts"]],on=["m","t1","day"],suffixes=("","0"))
    n=x[x.ts>=x.ts0+60].drop_duplicates(["m","t1","day"])[["m","t1","day","px"]].rename(columns={"px":"px2"}); return f.merge(n,on=["m","t1","day"],how="left")
def run(k):
    global _pf,_ids
    o=OUT/f"{k}.parquet"
    if o.exists(): return k,0
    if _ids is None: _ids=pd.read_parquet(H/"mk.parquet",columns=["m"]).m.to_numpy()
    for a in range(4):
        try:
            if _pf is None: _pf=pq.ParquetFile(fsspec.open(BASE+"trades.parquet",block_size=2**20).open(),pre_buffer=True)
            t=_pf.read_row_group(k,columns=COL); break
        except Exception:
            _pf=None
            if a==3: raise
            time.sleep(3*(a+1))
    x=pick(t["timestamp"].to_numpy().astype("int64"),pc.cast(t["market_id"],"int64").to_numpy(),t["price"].to_numpy(),pc.equal(t["taker_direction"],"BUY").to_numpy(zero_copy_only=False),pc.equal(t["nonusdc_side"],"token1").to_numpy(zero_copy_only=False),_ids)
    x.to_parquet(o,index=False); return k,len(x)
if __name__=="__main__":
    OUT.mkdir(exist_ok=True); markets(); ks=list(range(*map(int,sys.argv[2].split(":")))); t0=time.time(); n=done=0
    ex=cf.ProcessPoolExecutor(int(sys.argv[1])); fs=[ex.submit(run,k) for k in ks]
    try:
        for f in cf.as_completed(fs,timeout=float(sys.argv[3])): n+=f.result()[1]; done+=1
    except cf.TimeoutError: print("time limit; rerun to resume")
    ex.shutdown(wait=True,cancel_futures=True); print("blocks",done,"/",len(ks),"rows",n,"secs",round(time.time()-t0))
