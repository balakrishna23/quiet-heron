"""Stage 1. For sampled row groups (whole market tapes), list each wallet's FIRST buy of a token in a
market, with the price a copier could have paid after a delay. Uses no outcome information."""
import sys,time,datetime as dt,concurrent.futures as cf,pathlib
import numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc,fsspec
URL="https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/v2026-12-24/2026-12-24/trades.parquet"
COL=["timestamp","market_id","maker","taker","price","usd_amount","maker_direction","taker_direction","nonusdc_side"]
LAGS=(5,60); WAIT=60
END=np.load(pathlib.Path(__file__).parent/"end.npy")
OUT=pathlib.Path(__file__).parent/"copies"; _pf=None
def pf():
    global _pf
    if _pf is None: _pf=pq.ParquetFile(fsspec.open(URL,block_size=2**20).open(),pre_buffer=True)
    return _pf
def run(k):
    o=OUT/f"{k}.parquet"
    if o.exists(): return k,0,0.0
    t0=time.time()
    for a in range(3):
        try: t=pf().read_row_group(k,columns=COL); break
        except Exception:
            global _pf; _pf=None
            if a==2: raise
            time.sleep(2)
    d=pd.DataFrame({"ts":t["timestamp"].to_numpy().astype("int64"),"m":pc.cast(t["market_id"],"int64").to_numpy(),
      "maker":pd.util.hash_array(t["maker"].to_numpy(zero_copy_only=False).astype(object)),
      "taker":pd.util.hash_array(t["taker"].to_numpy(zero_copy_only=False).astype(object)),
      "px":t["price"].to_numpy(),"usd":t["usd_amount"].to_numpy(),
      "mb":pc.equal(t["maker_direction"],"BUY").to_numpy(zero_copy_only=False),"tb":pc.equal(t["taker_direction"],"BUY").to_numpy(zero_copy_only=False),
      "s":pc.equal(t["nonusdc_side"],"token1").to_numpy(zero_copy_only=False)})
    # maker/taker directions are always opposite. A taker "SELL token1 at p" is also how the tape shows a
    # taker BUYING token2 at 1-p (shares minted). So every print is one executable ask on one token:
    e=END[np.clip(d.m.to_numpy(),0,len(END)-1)]; left=e-d.ts.to_numpy()
    d=d[(left<=86400)&(left>=-WAIT)].copy()          # the bot only copies markets ending within 24h
    d["tok"]=np.where(d.tb,d.s,~d.s); d["t_px"]=np.where(d.tb,d.px,1-d.px)
    ask=pd.DataFrame({"key":d.m*2+d.tok.astype(int),"ts":d.ts,"px":d.t_px}).sort_values(["key","ts"],kind="stable")
    # A wallet's FIRST event in a market cannot be a sale of shares it never had, so it is a buy
    # (except a resting SELL, which means it minted a pair: a market maker, dropped).
    ev=pd.concat([pd.DataFrame({"w":d.taker,"m":d.m,"key":d.m*2+d.tok.astype(int),"ts":d.ts,"px":d.t_px,"usd":d.usd,"tk":True,"bad":False}),
        pd.DataFrame({"w":d.maker,"m":d.m,"key":d.m*2+d.s.astype(int),"ts":d.ts,"px":d.px,"usd":d.usd,"tk":False,"bad":~d.mb})])
    buys=ev.sort_values("ts",kind="stable").drop_duplicates(["w","m"]); buys=buys[~buys.bad].drop(columns=["bad","m"])
    buys=buys[(buys.px>=.05)&(buys.px<=.95)]
    buys=buys[END[buys.key.to_numpy()//2]-buys.ts.to_numpy()>=120]   # bot skips the last 2 minutes
    BIG=10**11; ak=ask.key.to_numpy()*BIG+ask.ts.to_numpy(); ap=ask.px.to_numpy(); ats=ask.ts.to_numpy(); akey=ask.key.to_numpy()
    for L in LAGS:
        i=np.searchsorted(ak,buys.key.to_numpy()*BIG+buys.ts.to_numpy()+L); ok=i<len(ak); j=np.where(ok,i,0)
        ok&=(akey[j]==buys.key.to_numpy())&(ats[j]<=buys.ts.to_numpy()+L+WAIT)
        buys[f"c{L}"]=np.where(ok,ap[j],np.nan).astype("float32")
    buys["px"]=buys.px.astype("float32"); buys["usd"]=buys.usd.astype("float32"); buys.to_parquet(o,index=False)
    return k,len(buys),time.time()-t0
if __name__=="__main__":
    ks=[int(x) for x in sys.argv[2].split(",")] if "," in sys.argv[2] else list(range(*map(int,sys.argv[2].split(":"))))
    t0=time.time(); n=0; done=0; limit=float(sys.argv[3])
    ex=cf.ProcessPoolExecutor(int(sys.argv[1])); fs=[ex.submit(run,k) for k in ks]
    try:
        for f in cf.as_completed(fs,timeout=limit): k,c,s=f.result(); n+=c; done+=1
    except cf.TimeoutError: print("time limit; rerun to resume")
    ex.shutdown(wait=True,cancel_futures=True)
    print("groups",done,"/",len(ks),"copies",n,"secs",round(time.time()-t0,1))
