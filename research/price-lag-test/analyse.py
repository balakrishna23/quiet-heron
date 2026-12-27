"""python analyse.py lag       measure the recording lag on practice data
   python analyse.py practice D   practice stage with total delay D seconds
   python analyse.py exam D       practice stage, then the exam for its 5 best rules"""
import sys,pathlib,numpy as np,pandas as pd
from sim import *
H=pathlib.Path(__file__).parent; ts=lambda x:int(pd.Timestamp(x,tz="UTC").timestamp()); T0=ts("2026-08-31")
CO=["BTC","ETH","SOL","XRP","DOGE","BNB","ZEC"]; MK=pd.read_parquet(H/"mk.parquet"); PX=[np.load(H/"coins"/f"{c}.npy") for c in CO]
PX=[pd.Series(p).ffill().to_numpy() for p in PX]; A0,A1,A2=ts("2026-09-01"),ts("2026-11-01"),ts("2026-12-23")+86400-1000
def chunks(lo,hi,files=None):
    for p in files or sorted((H/"tape").glob("*.parquet")):
        d=pd.read_parquet(p); x=MK.loc[d.m.to_numpy()]
        for L in(300,900):
            k=(x.L.to_numpy()==L)&(x.s0.to_numpy()>=lo)&(x.s0.to_numpy()<hi)&(x.up.to_numpy()>=0)
            if not k.any(): continue
            e=d[k]; ids,mi=np.unique(e.m.to_numpy(),return_inverse=True)
            for a in range(0,len(ids),4000):
                j=(mi>=a)&(mi<a+4000); I=MK.loc[ids[a:a+4000]]; yield L,I,grids(mi[j]-a,e.r.to_numpy()[j].astype(int),e.up.to_numpy()[j],e.px.to_numpy()[j].astype(float),len(I),L)
def fair(I,L):
    F=np.empty((len(I),L)); co=I.coin.to_numpy(); s=I.s0.to_numpy()-T0
    for c in range(7):
        if (co==c).any(): F[co==c]=fair_up(PX[c],s[co==c],L)
    return F
def score(r,c,z):
    if len(r)<2: return np.nan,np.nan
    mu=r.mean(); e=pd.Series(r-mu).groupby(c).sum().to_numpy(); return 100*mu,100*z*np.sqrt((e**2).sum())/len(r)
def collect(lo,hi,D):
    out=[]
    for L,I,G in chunks(lo,hi):
        F=fair(I,L); co=I.coin.to_numpy(); up=I.up.to_numpy(); s0=I.s0.to_numpy(); rate=np.where(co==0,.05,.01)
        for thr,wn,i,s,u,p,f in trade(F,G,L,rate,D): out.append(pd.DataFrame({"L":L,"thr":thr,"win":wn,"m":I.index.to_numpy()[i],"coin":co[i],"t":s0[i]+s,"s":s,"p":p,"f":f,"won":(up[i]==u).astype(int),"end":s0[i]+L,"rate":rate[i]}))
    d=pd.concat(out,ignore_index=True).drop_duplicates(["L","thr","win","m"]); d["roi"]=d.won/d.p-1-d.rate*(1-d.p); return d
RULES=[(L,g,t,w) for L in(300,900) for g in("BTC","others") for t in THR for w in("whole","first half","second half")]
def pick(d,r): L,g,t,w=r; return d[(d.L==L)&(d.thr==t)&(d.win==w)&((d.coin==0) if g=="BTC" else (d.coin>0))]
nm=lambda r:f"{r[0]//60}-min {r[1]}, edge {round(100*r[2])}c+, {r[3]}"
def table(d,z=1.96):
    R=[]
    for r in RULES:
        x=pick(d,r); mu,ci=score(x.roi.to_numpy(),(x.end//3600).to_numpy(),z); g,_=score((x.won/x.p-1).to_numpy(),(x.end//3600).to_numpy(),z)
        R.append(dict(rule=nm(r),fills=len(x),net=mu,ci=ci,gross=g,said=100*x.f.mean(),won=100*x.won.mean(),price=100*x.p.mean(),t=1.96*mu/ci if ci else np.nan))
    return pd.DataFrame(R)
if __name__=="__main__":
    pd.set_option("display.width",200); mode=sys.argv[1]
    if mode=="lag":
        K=np.arange(-6,16); S={L:np.zeros(len(K)) for L in(300,900)}; A=0; B=np.zeros(len(K)); C=np.zeros(len(K)); fs=sorted((H/"tape").glob("*.parquet"),key=lambda p:int(p.stem)); fs=[f for f in fs if int(f.stem)<1322][::5]
        for L,I,G in chunks(A0,A1,fs):
            low=G[True][1][:,:L]; hi=1-np.where(np.isfinite(G[False][1][:,:L]),G[False][1][:,:L],np.nan); ask=np.where(np.isfinite(low),low,np.nan)
            mid=np.where(np.isfinite(ask),ask,hi); dp=mid[:,1:]-mid[:,:-1]                 # consecutive seconds that both traded
            co=I.coin.to_numpy(); s=I.s0.to_numpy()-T0
            for c in range(7):
                q=co==c
                if not q.any(): continue
                x=np.diff(np.log(PX[c])); y=dp[q]; ok=np.isfinite(y); r,cc=np.nonzero(ok); y=y[ok]; base=s[q][r]+cc     # move from second cc to cc+1
                sd=x.std()
                for n,k in enumerate(K): v=x[base-k]/sd; B[n]+=(v*y).sum(); C[n]+=(v*v).sum()
                A+=(y*y).sum()
        for k,b,c in zip(K,B,C): print(f"coin moved {k:3d}s before the trade was recorded: correlation {b/np.sqrt(A*c):+.4f}")
        sys.exit()
    D=int(sys.argv[2]); P=collect(A0,A1,D); R=table(P); R.to_csv(H/f"practice_D{D}.csv",index=False)
    E=R[R.fills>=500]; print(f"PRACTICE, delay {D}s: {len(E)} rules with 500+ fills; reliably above zero {(E.net>E.ci).sum()}; reliably below {(E.net<-E.ci).sum()}"); print(R.round(2).to_string(index=False))
    if mode=="practice": sys.exit()
    top=E.sort_values("t",ascending=False).head(5).index; X=collect(A1,A2,D); X.to_parquet(H/f"exam_D{D}.parquet"); print("\nEXAM Nov-Dec, 99% margins"); Z=2.576; DEC=ts("2026-12-01")
    for i in top:
        r=RULES[i]; x=pick(X,r); f=lambda x:score(x.roi.to_numpy(),(x.end//3600).to_numpy(),Z); mu,ci=f(x); nov,dec=f(x[x.t<DEC])[0],f(x[x.t>=DEC])[0]; ok=mu>ci and nov>0 and dec>0; extra=""
        if r[1]=="others": b=x.groupby("coin").roi.sum().idxmax(); q=f(x[x.coin!=b])[0]; ok&=q>0; extra=f"| without {CO[b]} {q:+.2f}"
        print(f"{'PASS' if ok else 'FAIL'} | {nm(r)} | {mu:+.2f}% +/- {ci:.2f} ({len(x):,} fills) | Nov {nov:+.2f} Dec {dec:+.2f} {extra}")
