"""See PLAN.md. 'practice' as argument stops before the exam."""
import sys,pathlib,itertools,numpy as np,pandas as pd
H=pathlib.Path(__file__).parent; ts=lambda x:int(pd.Timestamp(x,tz="UTC").timestamp())
def load():
    m=pd.read_parquet(H/"mk.parquet"); f={}
    for v in m.outcome_prices.unique():
        try: a=[float(y) for y in v.strip("[]").replace("'","").replace('"',"").split(",")]; f[v]=1 if a[0]>=.99 else 0 if a[0]<=.01 and len(a)==2 and a[1]>=.99 else .5 if a==[.5,.5] else -1
        except Exception: f[v]=-1
    m["res"]=np.where(m.closed==1,m.outcome_prices.map(f).astype(float),-1.); q=m.question.str.lower()
    match=q.str.contains(r"\bvs\.?\b|spread|handicap|o/u|over/under|moneyline",regex=True)|~m.answer1.isin(["Yes"]); coin=q.str.contains(r"bitcoin|ethereum|solana|\bxrp\b|dogecoin|\bbtc\b|\beth\b",regex=True)&q.str.contains(r"price|reach|dip|hit|above|below|between|\$",regex=True)
    m["type"]=np.select([match,coin,m.neg_risk==1],["sports match","coin price target","one of several"],"single yes/no")
    m["type"]=pd.Categorical(m.type); fs=sorted((H/"daily").glob("*.parquet"),key=lambda p:int(p.stem)); d=pd.concat([pd.read_parquet(p) for p in fs],ignore_index=True)
    d=d.sort_values(["ts"],kind="stable").drop_duplicates(["m","t1","day"])                         # a market's day can be split over two blocks
    d=d.merge(m[["m","res","type","event_id","c0","e0"]],on="m"); d["age"]=(d.ts-d.c0)/86400; d["left"]=(d.e0-d.ts)/86400
    d["ok"]=(d.px2<=d.px+.01+1e-9)&d.px2.between(.03,.97)&(d.left>0); print(f"blocks {len(fs)}, market-days {len(d):,}, markets {d.m.nunique():,}, first {pd.to_datetime(d.ts.min(),unit='s').date()}, share buyable {d.ok.mean():.2f}")
    d=d[d.ok&(d.age>=1)].copy(); p=d.px2.to_numpy("float64"); w=np.where(d.res==.5,.5,np.where(d.t1,d.res,1-d.res)); d["roi"]=np.where(d.res<0,np.nan,w/p-1-.05*(1-p)); d["gross"]=np.where(d.res<0,np.nan,w/p-1)
    d["band"]=np.digitize(p,[.10,.25,.5,.75,.9]).astype("int8"); d["lt"]=np.digitize(d.left,[7,30]).astype("int8"); d["week"]=(d.e0//604800).astype("int32"); d["ev"]=pd.factorize(d.event_id)[0]; return d
BN=["3-10c","10-25c","25-50c","50-75c","75-90c","90-97c"]; LN=["under 7 days left","7-30 days left","over 30 days left"]
def stat(g,keys,z):
    if not keys: g=g.assign(_=0); keys=["_"]
    b=g.groupby(keys,observed=True); a=b.agg(markets=("roi","size"),mu=("roi","mean"),events=("ev","nunique"),weeks=("week","nunique"),gross=("gross","mean"),days=("left","mean")); e=g.merge(a.mu.rename("M"),left_on=keys,right_index=True); e["e"]=e.roi-e.M
    v=[e.groupby(keys+[c],observed=True).e.sum().pow(2).groupby(level=list(range(len(keys))),observed=True).sum() for c in("ev","week")]; a["ci"]=z*np.sqrt(np.maximum(v[0],v[1]))/a.markets; a["t"]=z*a.mu/a.ci; return a
def first(d,r):
    x=d[d.age>=r["age"]]
    for k in("type","t1","band","lt"):
        if k in r: x=x[x[k]==r[k]]
    return x.drop_duplicates("m")
def label(r): return ", ".join([r.get("type","any type"),"buy "+("first/Yes" if r["t1"] else "second/No"),BN[r["band"]] if "band" in r else "any price",f"age {r['age']}d+",LN[r["lt"]] if "lt" in r else "any time left"])
if __name__=="__main__":
    d=load(); C=ts("2026-05-01"); P=d[(d.c0<C)&(d.ts<C)&(d.res>=0)]; X=d[(d.c0>=C)&(d.ts<ts("2026-11-01"))&(d.e0<ts("2026-12-16"))]
    print("practice markets",P.m.nunique(),"exam markets",X.m.nunique(),"no result in practice",round(1-len(P)/((d.c0<C)&(d.ts<C)).sum(),4)); R=[]
    for age in(1,7):
        for l in range(4):
            for c in itertools.combinations(["type","band","lt"],l):
                keys=["t1"]+list(c); a=stat(P[P.age>=age].drop_duplicates(keys+["m"]),keys,1.96); a=a[(a.markets>=300)&(a.events>=50)]
                for ix,row in a.iterrows(): R.append((dict(zip(keys,ix if isinstance(ix,tuple) else (ix,)),age=age),row))
    R.sort(key=lambda r:-r[1].t); T=np.array([r[1].t for r in R]); print(f"\nPRACTICE: {len(R)} rules; reliably above zero {(T>1.96).sum()}, reliably below {(T<-1.96).sum()}; luck alone about {.025*len(R):.0f} above")
    t=pd.DataFrame([dict(rule=label(r),markets=int(a.markets),events=int(a.events),profit=100*a.mu,ci=100*a.ci,before_fee=100*a.gross,days_held=a.days,t=a.t) for r,a in R]); t.to_csv(H/"practice.csv",index=False); pd.set_option("display.width",220,"display.max_colwidth",100); print(t.head(25).round(2).to_string(index=False))
    picks=[]; seen=[]
    for r,a in R:
        s=set(first(P,r).m)
        if all(len(s&o)<=.5*min(len(s),len(o)) for o in seen): picks.append((r,a)); seen.append(s)
        if len(picks)==10: break
    if "practice" in sys.argv: print("\npicks"); [print(" ",label(r),round(a.t,2)) for r,a in picks]; sys.exit()
    print("\nEXAM, 99.5% margins")
    for r,a in picks:
        x=first(X,r); no=(x.res<0).mean(); x=x[x.res>=0]
        if len(x)<30: print("FAIL | too few |",label(r)); continue
        b=stat(x,[],2.807).iloc[0]; h=[100*x.roi[(x.ts<ts("2026-08-01"))==v].mean() for v in(True,False)]; ok=b.mu>b.ci and min(h)>0
        print(f"{('LEAD' if no>.02 else 'PASS') if ok else 'FAIL'} | {label(r)} | practice {100*a.mu:+.1f}% +/- {100*a.ci:.1f} | exam {100*b.mu:+.2f}% +/- {100*b.ci:.2f} ({int(b.markets):,} markets, {int(b.events):,} events), before fee {100*b.gross:+.2f}% | May-Jul {h[0]:+.1f} Aug-Oct {h[1]:+.1f} | no result {no:.1%} | about {b.days:.0f} days held")
