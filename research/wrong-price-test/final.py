"""Final check of leads A, B and C on fresh data (see PLAN.md)."""
import pathlib,numpy as np,pandas as pd
HB=pathlib.Path(__file__).parent; t_=(HB/"bias.py").read_text(); t_=t_[:t_.index("for taking in(True,False):")]
t_=t_.replace('B=H.parent/("bt" if (H.parent/"bt").exists() else "copy-test")','B=HB/"fresh"'); __file__=str(HB/"bias.py"); exec(t_)
Z=2.576; DEC=ts("2026-12-01"); END_=np.load(HB/"deep"/"end.npy")
def rep(nm,x):
    x=x.drop_duplicates("m"); a=stat(x,[],Z).iloc[0]; h=[100*x.roi[x.dec==v].mean() for v in(False,True)]; ok=a.mu>a.ci and min(h)>0
    print(f"{'above' if ok else 'NOT above'} | {nm:52s} | {100*a.mu:+.2f}% +/- {100*a.ci:.2f} ({int(a.markets):,} markets) | Nov {h[0]:+.1f} Dec {h[1]:+.1f}")
nc=list(names); T=base(True); T=T[T.exam]; rep("A taking XRP Down 20-40c under 1h",T[(T.cat==nc.index("xrp"))&(T.band==1)&(T.tok==0)&(T.tl==0)])
W=base(False); W=W[W.exam]; rep("B waiting 5-20c, real people's fills",W[W.band==0]); rep("C waiting totals second outcome under 1h, real fills",W[(W.form==list(fn).index("total"))&(W.tok==0)&(W.tl==0)])
def prep(g,px):
    w=win[g.m.to_numpy()]; g=g[w>=0].copy(); w=w[w>=0]; g["roi"]=(w==g.t1.to_numpy())/g[px]-1; g["day"]=(END_[g.m.to_numpy()]//86400).astype(int); return g
g=pd.concat([pd.read_parquet(p) for p in sorted((HB/"deep"/"fills").glob("*.parquet"),key=lambda p:int(p.stem))],ignore_index=True); g[["m","t"]]=g[["m","t"]].astype("int64"); g["t1"]=g.t1.astype(bool); g["strict"]=g.strict.astype(bool); g["L"]=g.L.astype(float)
g=prep(g.sort_values("t",kind="stable").drop_duplicates(["m","t1","L","strict"]),"L"); g["dec"]=g.t>=DEC; new=g.t>=ts("2026-11-01"); g["cr"]=np.isin(FO[g.m.to_numpy()],[list(fn).index("coin up/down")])
def rep2(nm,x):                                      # both outcomes of a market can fill, so group by market first
    mu=x.roi.mean(); e=(x.roi-mu).groupby(x.day).sum(); ci=Z*np.sqrt((e**2).sum())/len(x); h=[100*x.roi[x.dec==v].mean() for v in(False,True)]; print(f"{'above' if mu>ci else 'NOT above'} | {nm:52s} | {100*mu:+.2f}% +/- {100*ci:.2f} ({len(x):,} fills) | Nov {h[0]:+.1f} Dec {h[1]:+.1f}")
for st in(True,False):
    print(f"\nB, simulated bot, {'strict' if st else 'hopeful'} fills, Nov-Dec"); x=g[new&(g.strict==st)]; rep2("all six prices together",x)
    for L in sorted(x.L.unique()): rep2(f"  offer at {round(100*L)}c",x[x.L==L])
    rep2("  coin up/down only",x[x.cr]); rep2("  everything else",x[~x.cr])
print("\nSep-Oct, for information"); [rep2(f"all prices, {'strict' if st else 'hopeful'}",g[~new&(g.strict==st)]) for st in(True,False)]
r=pd.concat([pd.read_parquet(p) for p in sorted((HB.parent/"waiting-offer-test"/"refresh").glob("*.parquet"),key=lambda p:int(p.stem))],ignore_index=True); r=r[(r.tau==3600)&(r.off==0)&~r.t1&(FO[r.m.to_numpy()]==list(fn).index("total"))]
r=prep(r.sort_values("t",kind="stable").drop_duplicates(["m","R","strict"]),"p"); r["dec"]=r.t>=DEC; r=r[r.t>=ts("2026-11-01")]; print("\nC, simulated refreshing bot, Nov-Dec")
for R in(5,20):
    for st in(True,False): rep2(f"refresh {R}s, {'strict' if st else 'hopeful'}",r[(r.R==R)&(r.strict==st)])
