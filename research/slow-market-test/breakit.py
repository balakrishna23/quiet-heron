import numpy as np,pandas as pd,slow
d=slow.load(); ts=slow.ts; C=ts("2026-05-01"); X=d[(d.c0>=C)&(d.ts<ts("2026-11-01"))&(d.e0<ts("2026-12-16"))]; P=d[(d.c0<C)&(d.ts<C)&(d.res>=0)]
RU={"R1 single, any price, 30d+ left":dict(age=1,type="single yes/no",t1=False,lt=2),"R2 one of several, 50-75c, 30d+ left":dict(age=1,type="one of several",t1=False,band=3,lt=2),"R3 single, 10-25c":dict(age=1,type="single yes/no",t1=False,band=1),"R4 any, 10-25c, 7-30d left":dict(age=1,t1=False,band=1,lt=1)}
q=pd.read_parquet("mk.parquet",columns=["m","question","slug"]).set_index("m"); keep=[]
def line(nm,x): 
    if len(x)<20: return
    a=slow.stat(x,[],1.96).iloc[0]; print(f"   {nm:44s} {100*a.mu:+6.1f}% +/- {100*a.ci:5.1f}  n {len(x):5d}  won {np.mean(x.gross>-1):.3f} price {x.px2.mean():.3f}")
for nm,r in RU.items():
    print("\n"+nm)
    for per,Z in(("practice",P),("exam",X)):
        x=slow.first(Z,r); keep.append(x.assign(rule=nm[:2],period=per)); x=x[x.res>=0]; line(per,x)
        if per=="practice": continue
        line("exam, no 50/50 results",x[x.res!=.5]); line("exam, no price jump needed: px2<=px",x[x.px2<=x.px+1e-9])
        g=x.groupby("ev").roi.sum().sort_values(ascending=False); line("exam, without 10 best events",x[~x.ev.isin(g.index[:10])]); line("exam, one market per event",x.drop_duplicates("ev"))
        for b in range(6): line("exam, "+slow.BN[b],x[x.band==b])
        for mth,y in x.groupby(pd.to_datetime(x.ts,unit="s").dt.month): line(f"exam, bought in month {mth}",y)
        inv=slow.first(Z,{**r,"t1":True,**({"band":5-r["band"]} if "band" in r else {})}); line("mirror image: buy Yes instead",inv[inv.res>=0])
        w=x.merge(q,left_on="m",right_index=True); t=w.question.str.lower().str.extract(r"^(will \w+|\w+ \w+)")[0]; print("   common openings:",t.value_counts().head(8).to_dict())
K=pd.concat(keep); K.to_parquet("cand.parquet",index=False); print("\ncandidate markets",K.m.nunique(),K.groupby(["rule","period"]).size().to_dict())
