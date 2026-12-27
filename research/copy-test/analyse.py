"""Stage 2. Each week: rank wallets on the previous 28 days only, copy the winners for the next 7 days.
Also a fast version: rank on 1 day, copy the next day (closer to the live bot)."""
import pathlib,sys,numpy as np,pandas as pd,json
H=pathlib.Path(__file__).parent
m=pd.read_parquet(H/"markets.parquet",columns=["id","slug","question","closed","outcome_prices"])
mid=m.id.astype("int64").to_numpy(); n=mid.max()+1
u=m.outcome_prices.unique(); f={}
for x in u:
    try: a=[float(v) for v in x.strip("[]").replace("'","").replace('"',"").split(",")]; f[x]=1 if a[0]>=.99 else 0 if a[0]<=.01 and len(a)==2 and a[1]>=.99 else -1
    except Exception: f[x]=-1
win=np.full(n,-1,"int8"); win[mid]=np.where(m.closed==1,m.outcome_prices.map(f),-1)
s=m.slug.str.lower(); q=m.question.str.lower()
crypto=s.str.contains(r"updown|up-or-down|bitcoin|ethereum|solana|xrp|dogecoin|btc|\beth\b",regex=True)
fast=s.str.contains(r"^btc-updown-(?:5m|15m)",regex=True); wx=q.str.contains("temperature|rain|snow")
rate=np.full(n,.05,"float32"); rate[mid]=np.where(fast,.05,np.where(crypto|wx,.01,.05))
cr=np.zeros(n,bool); cr[mid]=crypto
end=np.load(H/"end.npy")
d=pd.concat([pd.read_parquet(p) for p in sorted((H/"copies").glob("*.parquet"))],ignore_index=True)
k=d.key.to_numpy(); mk=k//2; w=win[mk]; ok=w>=0; d=d[ok]; k,mk,w=k[ok],mk[ok],w[ok]
d["m"]=mk; d["won"]=(w==(k%2)).astype("int8"); d["end"]=end[mk]; d["r"]=rate[mk]; d["cr"]=cr[mk]
d["roi"]=d.won/d.px-1                                   # the wallet's own result, before fees
print(f"bets {len(d):,} wallets {d.w.nunique():,} markets {d.m.nunique():,}; "
      f"{pd.to_datetime(d.ts.min(),unit='s').date()} to {pd.to_datetime(d.ts.max(),unit='s').date()}; unresolved dropped {1-ok.mean():.1%}")
DAY=86400
def ts(x): return int(pd.Timestamp(x,tz="UTC").timestamp())
def rank(T,look,minn):
    h=d[(d.end<T)&(d.ts>=T-look*DAY)]; g=h.groupby("w").agg(n=("won","size"),wr=("won","mean"),mu=("roi","mean"),sd=("roi","std")); g=g[g.n>=minn]
    z=1.96; g["wil"]=(g.wr+z*z/2/g.n-z*np.sqrt(g.wr*(1-g.wr)/g.n+z*z/4/g.n**2))/(1+z*z/g.n); g["t"]=g.mu/(g.sd/np.sqrt(g.n)).clip(lower=1e-6)
    return g
def picks(g):
    b=g[(g.wr>=.60)&(g.wil>=.40)].sort_values("wil",ascending=False); t=g.sort_values("t",ascending=False)
    return {**{f"bot win-rate rank, top {K}":b.index[:K] for K in(10,50,200)},**{f"profit rank, top {K}":t.index[:K] for K in(10,50,200)},"everyone active":g.index}
def folds(T0,T1,look,step,minn):
    out={}
    for T in range(T0,T1,step*DAY):
        nx=d[(d.ts>=T)&(d.ts<min(T+step*DAY,T1))]
        for name,ix in picks(rank(T,look,minn)).items(): out.setdefault(name,[]).append(nx[nx.w.isin(ix)])
    return {a:pd.concat(b) for a,b in out.items()}
def score(x,col,fee):
    c=x[col].to_numpy("float64"); r={"none":0,"published":x.r.to_numpy(),"max":.05}[fee]
    p=x.won.to_numpy()/c-1-r*(1-c); cl=(x.end//3600).to_numpy()       # bets ending in the same hour count as one group
    if len(p)<30: return len(p),np.nan,np.nan
    mu=p.mean(); e=pd.Series(p-mu).groupby(cl).sum().to_numpy(); return len(p),mu*100,1.96*np.sqrt((e**2).sum())/len(p)*100
S0,S1=ts("2026-10-01"),ts("2026-12-19")
res=[]
for tag,F in(("weekly",folds(S0,S1,28,7,30)),("daily",folds(S0,S1,1,1,10))):
    for name,x in F.items():
        own=x.roi.mean()*100
        for lag in(5,60):
            c=f"c{lag}"; y=x[x[c].between(.03,.97)&(x[c]<=x.px+.02+1e-6)]
            for band,z in(("bot 40-55c",y[y[c].between(.40,.55)]),("all prices",y)):
                a=score(z,c,"none"); b=score(z,c,"published"); h=score(z,c,"max")
                half=[score(z[(z.ts<ts("2026-11-10"))==v],c,"published")[1] for v in(True,False)]
                res.append(dict(mode=tag,rule=name,lag=lag,band=band,bets=a[0],wallets=z.w.nunique(),gross=a[1],net=b[1],ci=b[2],net_max=h[1],h1=half[0],h2=half[1],leader=own))
R=pd.DataFrame(res); R.to_csv(H/"results.csv",index=False)
pd.set_option("display.width",220); 
for (t,b,l),g in R.groupby(["mode","band","lag"],sort=False): print(f"\n== {t} re-ranking | {b} | {l}s behind"); print(g.drop(columns=["mode","band","lag"]).round(1).to_string(index=False))
