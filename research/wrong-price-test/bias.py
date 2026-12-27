"""See PLAN.md. Uses ../bt (copy-test data)."""
import pathlib,sys,itertools,numpy as np,pandas as pd
H=pathlib.Path(__file__).parent; B=H.parent/("bt" if (H.parent/"bt").exists() else "copy-test")
src=(B/"analyse.py").read_text(); exec(src[:src.index("DAY=86400")].replace("__file__",repr(str(B/"analyse.py"))))
def ts(x): return int(pd.Timestamp(x,tz="UTC").timestamp())
sl=s.str.replace(r"^polyv2","",regex=True); cat=sl.str.split("-").str[0]
form=np.select([sl.str.contains("updown|up-or-down",regex=True),q.str.contains("temperature"),sl.str.contains("total|over-under",regex=True)|q.str.contains(r"o/u",regex=True),sl.str.contains("spread|handicap",regex=True)|q.str.contains("spread|handicap",regex=True),
   sl.str.endswith("-draw")|q.str.contains("draw"),q.str.contains(r" vs\.? | win ",regex=True)],["coin up/down","temperature","total","spread","draw","winner"],"other")
codes,names=pd.factorize(cat); C=np.zeros(n,"int32"); C[mid]=codes; fc,fn=pd.factorize(form); FO=np.zeros(n,"int8"); FO[mid]=fc
d["cat"]=C[mk]; d["form"]=FO[mk]; d["tok"]=(k%2).astype("int8"); left=(d.end-d.ts).to_numpy(); d["tl"]=np.digitize(left,[3600,21600]).astype("int8")
d["day"]=(d.end//86400).astype("int32"); d["exam"]=d.ts>=ts("2026-11-01")
def base(taking):
    if taking: x=d[d.c5.between(.05,.95)]; p=x.c5.to_numpy("float64"); fee=x.r.to_numpy()*(1-p)
    else: x=d[~d.tk]; p=x.px.to_numpy("float64"); fee=0.0
    y=x[["m","tok","tl","cat","form","day","exam"]].copy(); y["band"]=np.digitize(p,[.2,.4,.6,.8]).astype("int8"); y["roi"]=x.won.to_numpy()/p-1-fee; y["ts"]=x.ts.to_numpy(); y["dec"]=x.ts.to_numpy()>=ts("2026-12-01")
    return y.sort_values("ts",kind="stable").drop_duplicates(["exam","m","tok","tl","band"])    # stays in time order
BN=["5-20c","20-40c","40-60c","60-80c","80-95c"]; TN=["under 1h","1-6h","6-24h"]; SN=["second outcome","first outcome"]
def stat(x,keys,z):
    """The FIRST bet of this kind in each market (averaging all bets would favour markets that ran straight to a win:
    see fair_check.py), then the mean over markets with day-grouped errors."""
    g=x.drop_duplicates(keys+["m"])[keys+["m","day","roi"]].rename(columns={"roi":"v"})
    if not keys: g["_"]=0; keys=["_"]
    a=g.groupby(keys).agg(markets=("v","size"),mu=("v","mean"),days=("day","nunique")); e=g.merge(a.mu.rename("M"),left_on=keys,right_index=True); e["e"]=e.v-e.M
    v=e.groupby(keys+["day"]).e.sum().pow(2).groupby(level=list(range(len(keys)))).sum(); a["ci"]=z*np.sqrt(v)/a.markets; a["t"]=z*a.mu/a.ci; return a
def label(r):
    o=[names[r["cat"]] if "cat" in r else fn[r["form"]] if "form" in r else "any market"]
    if "band" in r: o.append(BN[r["band"]])
    if "tok" in r: o.append(SN[r["tok"]])
    if "tl" in r: o.append(TN[r["tl"]])
    return ", ".join(o)
def sel(x,r):
    for a,b in r.items(): x=x[x[a]==b]
    return x
for taking in(True,False):
    y=base(taking); P,X=y[~y.exam],y[y.exam]; nm="TAKING" if taking else "WAITING"; R=[]
    for top in([],["cat"],["form"]):
        for l in range(4):
            for c in itertools.combinations(["band","tok","tl"],l):
                keys=top+list(c); a=stat(P,keys,1.96); a=a[(a.markets>=300)&(a.days>=30)]
                for ix,row in a.iterrows(): R.append(({} if not keys else dict(zip(keys,ix if isinstance(ix,tuple) else (ix,))),*row[["markets","mu","ci","t"]]))
    R.sort(key=lambda r:-r[4]); T=np.array([r[4] for r in R]); print(f"\n{nm} practice: {len(R):,} kinds; reliably above zero {(T>1.96).sum()}, reliably below {(T<-1.96).sum()}; luck alone would give about {0.025*len(R):.0f} above")
    pd.DataFrame([dict(kind=label(r[0]),markets=r[1],profit=100*r[2],ci=100*r[3],t=r[4]) for r in R]).to_csv(H/f"practice_{nm.lower()}.csv",index=False)
    picks=[]; seen=[]
    for r in R:
        s_=set(sel(P,r[0]).m.unique())
        if all(len(s_&o)<=.5*min(len(s_),len(o)) for o in seen): picks.append(r); seen.append(s_)
        if len(picks)==10: break
    for r in picks:
        e=sel(X,r[0]); 
        if e.m.nunique()<30: print("FAIL | too few |",label(r[0])); continue
        e=e.drop_duplicates("m"); a=stat(e,[],3.023).iloc[0]; h=[100*stat(e[e.dec==v],[],2).iloc[0].mu if (e.dec==v).any() else np.nan for v in(False,True)]; ok=a.mu>a.ci and min(h)>0
        print(f"{'PASS' if ok else 'FAIL'} | {label(r[0]):48s} | practice {100*r[2]:+.1f}% +/- {100*r[3]:.1f} ({int(r[1]):,} markets) | exam {100*a.mu:+.1f}% +/- {100*a.ci:.1f} ({int(a.markets):,}) | Nov {h[0]:+.1f} Dec {h[1]:+.1f}")
