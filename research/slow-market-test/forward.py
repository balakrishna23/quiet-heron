"""Practice tracker for the one rule that passed. It reads public data only: no wallet, no orders, no contact with Polymarket.
   python forward.py            uses the newest public data and markets created since 24 December 2026
   python forward.py --start 2026-10-20 --until 2026-11-01      check against the study
The rule is frozen: one answer out of several, buy the second outcome ("No") at 50-75c, market at least 1 day old,
more than 30 days left, one bet per market, $100 limit order for 3 days, at most 25% of what others really spent."""
import argparse,json,re,time,urllib.request,pathlib,concurrent.futures as cf,numpy as np,pandas as pd,pyarrow.parquet as pq,pyarrow.compute as pc,fsspec
import daily,slow
from money import fill,dollar
R="https://huggingface.co/api/datasets/SII-WANGZJ/Polymarket_data"; HOME=pathlib.Path(__file__).parent/"forward"; RULE=dict(age=1,type="one of several",t1=False,band=3,lt=2)
def newest():
    get=lambda u:json.load(urllib.request.urlopen(u,timeout=60)); tags=[t["name"] for t in get(R+"/refs")["tags"]]
    tag=max(tags,key=lambda s:[int(x) for x in re.findall(r"\d+",s)]); fold=[f["path"] for f in get(f"{R}/tree/{tag}") if f["type"]=="directory" and re.fullmatch(r"\d{4}-\d\d-\d\d",f["path"])]
    return tag,f"https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/{tag}/{max(fold)}/"
_pf=_ids=None
def block(job):
    """Read one block of trades and save the daily prices and the purchases of "No" for our markets. Runs in its own process."""
    global _pf,_ids
    base,W,g,s0=job; W=pathlib.Path(W)
    if _ids is None: m=pd.read_parquet(W/"mk.parquet",columns=["m","c0","neg_risk"]); _ids=np.sort(m.m[(m.c0>=s0)&(m.neg_risk==1)].to_numpy())
    for a in range(4):
        try:
            if _pf is None: _pf=pq.ParquetFile(fsspec.open(base+"trades.parquet",block_size=2**20).open(),pre_buffer=True)
            t=_pf.read_row_group(g,columns=["timestamp","market_id","price","token_amount","taker_direction","nonusdc_side"]); break
        except Exception:
            _pf=None
            if a==3: raise
            time.sleep(3*(a+1))
    ids=_ids; q=t["timestamp"].to_numpy().astype("int64"); k=pc.cast(t["market_id"],"int64").to_numpy(); p=t["price"].to_numpy(); tb=pc.equal(t["taker_direction"],"BUY").to_numpy(zero_copy_only=False); s=pc.equal(t["nonusdc_side"],"token1").to_numpy(zero_copy_only=False)
    daily.pick(q,k,p,tb,s,ids).to_parquet(W/"daily"/f"{g}.parquet",index=False); ok=np.isin(k,ids)&(tb!=s); px=np.where(tb,p,1-p); pd.DataFrame({"m":k[ok],"ts":q[ok],"px":px[ok],"usd":(px*t["token_amount"].to_numpy())[ok]}).to_parquet(W/"size"/f"{g}.parquet",index=False)
def main():
    a=argparse.ArgumentParser(); a.add_argument("--start",default="2026-12-24"); a.add_argument("--until",default="2100-01-01"); a=a.parse_args(); s0,s1=slow.ts(a.start),slow.ts(a.until)
    tag,base=newest(); W=HOME/f"{a.start}_{tag}"; (W/"daily").mkdir(parents=True,exist_ok=True); (W/"size").mkdir(exist_ok=True); print("public data version",tag)
    daily.BASE=base; daily.H=slow.H=W; daily.markets(); m=pd.read_parquet(W/"mk.parquet"); m=m[(m.c0>=s0)&(m.neg_risk==1)]; ids=np.sort(m.m.to_numpy()); print("new slow markets of this type:",len(ids))
    f=pq.ParquetFile(fsspec.open(base+"trades.parquet",block_size=2**20).open(),pre_buffer=True); md=f.metadata; ti=[md.schema.column(i).name for i in range(md.num_columns)].index("timestamp"); st=[md.row_group(g).column(ti).statistics for g in range(md.num_row_groups)]
    gs=[g for g,s in enumerate(st) if s.max>=s0 and s.min<s1]; print("data blocks to read:",len(gs),flush=True)
    todo=[(base,str(W),g,s0) for g in gs if not (W/"size"/f"{g}.parquet").exists()]
    if todo:
        with cf.ProcessPoolExecutor(min(3,len(todo))) as ex: list(ex.map(block,todo))
    if not sum(pq.ParquetFile(p).metadata.num_rows for p in (W/"daily").glob("*.parquet")): print("No trades in new markets yet. Run again when newer public data is out."); return
    d=slow.load(); c=slow.first(d[(d.c0>=s0)&(d.ts<s1)],RULE).copy(); x=pd.concat([pd.read_parquet(p) for p in (W/"size").glob("*.parquet")]); 
    if not len(c): print("No signals yet. Run again when newer public data is out."); return
    c["spent"]=fill(c,x,100); c["profit"]=c.spent*c.roi; c=c.merge(m[["m","question"]],on="m"); c["bought"]=pd.to_datetime(c.ts,unit="s").dt.date; c["ends"]=pd.to_datetime(c.e0,unit="s").dt.date
    c["status"]=np.where(c.res<0,"open","finished"); c[["bought","ends","question","px2","spent","status","profit","m","event_id"]].rename(columns={"px2":"price"}).to_csv(W/"bets.csv",index=False); z=c[c.res>=0]
    print(f"\nsignals {len(c)}, finished {len(z)}, still open {len(c)-len(z)}; list saved in {W/'bets.csv'}")
    if len(z)>=30: mu,ci=dollar(z,z.spent.to_numpy(),1.96); print(f"finished bets: spent ${z.spent.sum():,.0f}, profit ${z.profit.sum():+,.0f} = {mu:+.1f}% +/- {ci:.1f} per dollar")
    print("Verdict:","PASS" if len(z)>=300 and mu>ci else "FAIL" if len(z)>=300 and mu<=0 else "too early (needs 300 finished bets and a profit above its margin of error)")
    print("Early results lean on bets that finish quickly, so do not judge before most bets have finished.")
if __name__=="__main__": main()
