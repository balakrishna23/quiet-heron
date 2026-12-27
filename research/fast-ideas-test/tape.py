"""Every trade in the 5- and 15-minute coin markets, as 'a buyer paid px for outcome tok'. Args: processes, blocks, seconds."""
import sys,time,pathlib,concurrent.futures as cf,numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc,fsspec
H=pathlib.Path(__file__).parent; OUT=H/"tape"; _pf=None; COINS=["btc","eth","sol","xrp","doge","bnb","zec"]
URL="https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/v2026-12-24/2026-12-24/trades.parquet"
COL=["timestamp","market_id","price","taker_direction","nonusdc_side"]
def markets():
    m=pd.read_parquet(H/"markets.parquet",columns=["id","slug","closed","outcome_prices"]); x=m.slug.str.extract(r"^(btc|eth|sol|xrp|doge|bnb|zec)-updown-(5|15)m-(\d{10})$"); k=x[0].notna()
    m=pd.DataFrame({"m":m.id[k].astype("int64"),"coin":x[0][k].map(COINS.index).astype("int8"),"L":x[1][k].astype(int)*60,"s0":x[2][k].astype("int64"),"op":m.outcome_prices[k],"closed":m.closed[k]})
    f={}
    for v in m.op.unique():
        try: a=[float(y) for y in v.strip("[]").replace("'","").replace('"',"").split(",")]; f[v]=1 if a==[1,0] or (a[0]>=.99 and a[1]<=.01) else 0 if a[0]<=.01 and a[1]>=.99 else -1
        except Exception: f[v]=-1
    m["up"]=np.where(m.closed==1,m.op.map(f),-1); return m.drop(columns=["op","closed"]).set_index("m").sort_index()
def pf():
    global _pf
    if _pf is None: _pf=pq.ParquetFile(fsspec.open(URL,block_size=2**20).open(),pre_buffer=True)
    return _pf
def run(k):
    global _pf
    o=OUT/f"{k}.parquet"
    if o.exists(): return k,0
    for a in range(3):
        try: t=pf().read_row_group(k,columns=COL); break
        except Exception:
            _pf=None
            if a==2: raise
            time.sleep(2)
    M=pd.read_parquet(H/"mk.parquet"); mid=pc.cast(t["market_id"],"int64").to_numpy(); i=np.searchsorted(M.index,mid); i=np.minimum(i,len(M)-1); ok=M.index.to_numpy()[i]==mid
    ts=t["timestamp"].to_numpy().astype("int64"); r=ts-M.s0.to_numpy()[i]; ok&=(r>=-60)&(r<=M.L.to_numpy()[i]+30)
    tb=pc.equal(t["taker_direction"],"BUY").to_numpy(zero_copy_only=False); s1=pc.equal(t["nonusdc_side"],"token1").to_numpy(zero_copy_only=False); px=t["price"].to_numpy()
    pd.DataFrame({"m":mid[ok],"r":r[ok].astype("int16"),"up":(tb==s1)[ok],"px":np.where(tb,px,1-px)[ok].astype("float32")}).to_parquet(o,index=False); return k,int(ok.sum())
if __name__=="__main__":
    OUT.mkdir(exist_ok=True)
    if not (H/"mk.parquet").exists(): markets().to_parquet(H/"mk.parquet")
    ks=[k for a in sys.argv[2].split(",") for k in range(*map(int,a.split(":")))]; t0=time.time(); n=0
    with cf.ProcessPoolExecutor(int(sys.argv[1])) as ex:
        for k,c in ex.map(run,ks): n+=c
    print("blocks",len(ks),"trades",n,"secs",round(time.time()-t0))
