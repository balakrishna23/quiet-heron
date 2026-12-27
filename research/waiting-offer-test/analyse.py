"""Stage 2. Practice on Sep-Oct, pick 5 rules per bot, then one exam on Nov-Dec (see PLAN.md). 'practice' as argument stops before the exam."""
import pathlib,sys,numpy as np,pandas as pd
H=pathlib.Path(__file__).parent; ts=lambda x:int(pd.Timestamp(x,tz="UTC").timestamp())
m=pd.read_parquet(H/"markets.parquet",columns=["id","slug","question","closed","outcome_prices"]); mid=m.id.astype("int64").to_numpy(); n=mid.max()+1
f={}
for x in m.outcome_prices.unique():
    try: a=[float(v) for v in x.strip("[]").replace("'","").replace('"',"").split(",")]; f[x]=1 if a[0]>=.99 else 0 if a[0]<=.01 and len(a)==2 and a[1]>=.99 else -1
    except Exception: f[x]=-1
win=np.full(n,-1,"int8"); win[mid]=np.where(m.closed==1,m.outcome_prices.map(f),-1)
s=m.slug.str.lower(); q=m.question.str.lower()
crypto=s.str.contains(r"updown|up-or-down|bitcoin|ethereum|solana|xrp|dogecoin|btc|\beth\b",regex=True); fast=s.str.contains(r"^btc-updown-(?:5m|15m)",regex=True); wx=q.str.contains("temperature|rain|snow")
TYPES=["BTC 5/15-minute","other crypto","weather","everything else"]; ty=np.full(n,3,"int8"); ty[mid]=np.select([fast,crypto,wx],[0,1,2],3)
d=pd.concat([pd.read_parquet(p) for p in sorted((H/"orders").glob("*.parquet"),key=lambda p:int(p.stem))],ignore_index=True)
raw=len(d); d=d.drop_duplicates(["m","tau","t1"]); w=win[d.m.to_numpy()]; ok=w>=0; d=d[ok].copy(); w=w[ok]
d["won"]=(w==d.t1.to_numpy()).astype("int8"); d["ty"]=ty[d.m.to_numpy()]; d["hour"]=(d["T"]+d.tau)//3600
print(f"offers {len(d):,} in {d.m.nunique():,} markets; repeated rows dropped {raw-len(ok):,}; unresolved dropped {1-ok.mean():.1%}")
BAND={"all prices":(.05,.95),"5-40c":(.05,.40),"40-60c":(.40,.60),"60-95c":(.60,.95)}; FAM={"all":(0,1,2,3),"crypto":(0,1),"other":(2,3)}
RULES=[(t,l,o,b,k) for t in(240,600,3600,21600) for l in("lo_s","lo_l") for o in(0,.01,.03) for b in BAND for k in FAM]
def fills(x,r,strict=True):
    t,l,o,b,k=r; x=x[(x.tau==t)&x.ty.isin(FAM[k])]; p=(x.bid-o).round(4); a,z=BAND[b]
    x=x.assign(p=p)[(p>=a-1e-9)&((p<z-1e-9)|((z==.95)&(p<=z+1e-9)))&(p<=x.ask-.0005)]; return len(x),x[x[l]<=x.p+(-5e-4 if strict else 5e-5)]
def score(x,z=1.96):
    if len(x)<2: return len(x),np.nan,np.nan
    r=x.won/x.p-1; mu=r.mean(); e=(r-mu).groupby(x.hour).sum(); return len(x),100*mu,100*z*np.sqrt((e**2).sum())/len(x)
name=lambda r:f"{r[0]//60} min before, {'60s' if r[1]=='lo_s' else 'half of time left'}, bid -{round(r[2]*100)}c, {r[3]}, {r[4]}"
# --- the refreshing bot ---
E_=np.load(H/"end.npy"); g=pd.concat([pd.read_parquet(p) for p in sorted((H/"refresh").glob("*.parquet"),key=lambda p:int(p.stem))],ignore_index=True)
g=g.sort_values("t",kind="stable").drop_duplicates(["m","t1","tau","R","off","strict","band"]); w=win[g.m.to_numpy()]; g=g[w>=0].copy(); w=w[w>=0]
g["won"]=(w==g.t1.to_numpy()).astype("int8"); g["ty"]=ty[g.m.to_numpy()]; e=E_[g.m.to_numpy()]; g["T"]=e-g.tau; g["hour"]=e//3600
C=dict(list(g.groupby(["tau","R","off","strict"]))); B2={"5-40c":0,"40-60c":1,"60-95c":2}
RULES2=[(t,R,o,b,k) for t in(240,600,3600,21600) for R in(5,20) for o in(0,.01,.03) for b in BAND for k in FAM]
name2=lambda r:f"{r[0]//60} min before, refresh {r[1]}s, bid -{round(r[2]*100)}c, {r[3]}, {r[4]}"
def fills2(lo,hi,r,strict=True):
    t,R,o,b,k=r; x=C.get((t,R,o,strict),g.iloc[:0]); x=x[(x["T"]>=lo)&(x["T"]<hi)&x.ty.isin(FAM[k])]
    return 0,(x[x.band==B2[b]] if b in B2 else x.drop_duplicates(["m","t1"]))
A0,A1,A2=ts("2026-09-01"),ts("2026-11-01"),ts("2027-01-01")
P=d[(d["T"]>=A0)&(d["T"]<A1)]; X=d[d["T"]>=A1]
BOTS={"original":(RULES,name,lambda r,s,ex:fills(X if ex else P,r,s)),"refreshing":(RULES2,name2,lambda r,s,ex:fills2(*((A1,A2) if ex else (A0,A1)),r,s))}
pd.set_option("display.width",230,"display.max_colwidth",90); TOP={}
for bot,(rules,nm,get) in BOTS.items():
    rows=[]
    for r in rules:
        n0,x=get(r,True,False); c,mu,ci=score(x); h=score(get(r,False,False)[1]); rows.append(dict(rule=nm(r),fills=c,strict=mu,ci=ci,hopeful_fills=h[0],hopeful=h[1],hopeful_ci=h[2],t=1.96*mu/ci if ci else np.nan))
    R=pd.DataFrame(rows); R.to_csv(H/f"practice_{bot}.csv",index=False); E=R[R.fills>=1000]
    print(f"\nPRACTICE Sep-Oct, {bot} bot: {len(E)} rules with 1,000+ fills\n strict fills: above zero {(E.strict>0).sum()}, reliably above {(E.strict>E.ci).sum()}, reliably below {(E.strict<-E.ci).sum()}")
    print(f" hopeful fills: above zero {(E.hopeful>0).sum()}, reliably above {(E.hopeful>E.hopeful_ci).sum()}, reliably below {(E.hopeful<-E.hopeful_ci).sum()}")
    top=E.sort_values("t",ascending=False).head(5); TOP[bot]=top.index; print(top.round(2).to_string())
if "practice" in sys.argv: sys.exit()
print("\nEXAM Nov-Dec, 99.5% margins")
Z=2.807; DEC=ts("2026-12-01")
def judge(x):
    c,mu,ci=score(x,Z); nov=score(x[x["T"]<DEC])[1]; dec=score(x[x["T"]>=DEC])[1]; by={k:score(x[x.ty==k])[:2] for k in range(4) if (x.ty==k).sum()>1}
    if not by: return False,"no fills"
    best=max(by,key=lambda k:by[k][1]*by[k][0]); rest=score(x[x.ty!=best])
    return bool(mu>ci and nov>0 and dec>0 and rest[1]>0),f"{mu:+.2f}% +/- {ci:.2f} ({c:,} fills) | Nov {nov:+.2f} Dec {dec:+.2f} | without {TYPES[best]} {rest[1]:+.2f} ({rest[0]:,})"
for bot,(rules,nm,get) in BOTS.items():
    for i in TOP[bot]:
        a,at=judge(get(rules[i],True,True)[1]); b,bt=judge(get(rules[i],False,True)[1])
        print(f"{'PASS' if a else 'UNDECIDED' if b else 'FAIL'} | {bot} | {nm(rules[i])}\n   strict  {at}\n   hopeful {bt}")
