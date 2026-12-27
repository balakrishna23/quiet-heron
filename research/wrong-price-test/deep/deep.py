"""A bot that leaves buy offers at fixed low prices on both outcomes. First fill per market, outcome and price level."""
import sys,time,pathlib,concurrent.futures as cf,numpy as np,pandas as pd,pyarrow.compute as pc
import extract as X
BIG=X.BIG; OUT=pathlib.Path(__file__).parent/"fills"; LEVELS=(.05,.08,.10,.12,.15,.20)
def fills(ts,m,px,tbuy,tok1,END):
    ts,m,px,tbuy,tok1=map(np.asarray,(ts,m,px,tbuy,tok1)); k=m<len(END); k[k]&=(END[m[k]]-ts[k]<=86400)&(END[m[k]]-ts[k]>=120); ts,m,px,up,tok1=ts[k],m[k],px[k],(tbuy==tok1)[k],tok1[k]
    p1=np.where(tok1,px,1-px); o=np.argsort(m*BIG+ts,kind="stable"); m,ts,p1,up=m[o],ts[o],p1[o],up[o]; out=[]
    if not len(m): return pd.DataFrame(columns=["m","t","sold","t1","L","strict"])
    f=pd.DataFrame({"m":m,"ts":ts,"p1":p1}); g=f.drop_duplicates("m").set_index("m")               # first trade seen in the last 24 hours
    t0=g.ts.reindex(m).to_numpy(); q0=g.p1.reindex(m).to_numpy()
    for t1 in(True,False):
        sale=~up if t1 else up; v=p1 if t1 else 1-p1; start=q0 if t1 else 1-q0
        for L in LEVELS:
            base=sale&(ts>t0+10)&(start>L+.01)                                                     # offer placed only while the price was above it
            for strict in(True,False):
                h=base&(v<=L+(-5e-4 if strict else 5e-5)); x=pd.DataFrame({"m":m[h],"t":ts[h],"sold":v[h]}).drop_duplicates("m"); out.append(x.assign(t1=t1,L=L,strict=strict))
    return pd.concat(out,ignore_index=True)
def run(k):
    o=OUT/f"{k}.parquet"
    if o.exists(): return k,0
    for a in range(3):
        try: t=X.pf().read_row_group(k,columns=X.COL); break
        except Exception:
            X._pf=None
            if a==2: raise
            time.sleep(2)
    x=fills(t["timestamp"].to_numpy().astype("int64"),pc.cast(t["market_id"],"int64").to_numpy(),t["price"].to_numpy(),pc.equal(t["taker_direction"],"BUY").to_numpy(zero_copy_only=False),
        pc.equal(t["nonusdc_side"],"token1").to_numpy(zero_copy_only=False),np.load(X.H/"end.npy")); x.to_parquet(o,index=False); return k,len(x)
if __name__=="__main__":
    OUT.mkdir(exist_ok=True); ks=[k for a in sys.argv[2].split(",") for k in range(*map(int,a.split(":")))]; t0=time.time(); n=0
    with cf.ProcessPoolExecutor(int(sys.argv[1])) as ex:
        for k,c in ex.map(run,ks): n+=c
    print("blocks",len(ks),"fills",n,"secs",round(time.time()-t0))
