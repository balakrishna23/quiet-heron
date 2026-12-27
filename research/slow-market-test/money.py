"""Real-money check (see PLAN.md) and a simple account simulation."""
import sys,numpy as np,pandas as pd,slow
SHARE=.25; Z=2.498
def fill(c,x,size,share=SHARE):
    """c: signals (m, ts, px2). x: purchases (m, ts, px, usd). Dollars spent per signal at the limit price px2, starting 60s after the signal."""
    y=x.merge(c[["m","ts","px2"]].rename(columns={"ts":"t0"}),on="m"); y=y[(y.ts>=y.t0+60)&(y.ts<=y.t0+3*86400)&(y.px<=y.px2+1e-6)]
    return np.minimum(share*y.groupby("m").usd.sum().reindex(c.m).fillna(0).to_numpy(),size)
def dollar(c,sp,z=Z):
    k=sp>0; c=c[k]; sp=sp[k]; mu=np.average(c.roi,weights=sp); e=sp*(c.roi.to_numpy()-mu); s=sp.sum()
    ci=z*np.sqrt(max((pd.Series(e).groupby(c[g].to_numpy()).sum()**2).sum() for g in("ev","week")))/s; return 100*mu,100*ci
def main():
    K=pd.read_parquet("cand.parquet"); fs=sorted(slow.H.joinpath("size").glob("*.parquet"),key=lambda p:int(p.stem)); x=pd.concat([pd.read_parquet(p) for p in fs],ignore_index=True); print("blocks",len(fs),"purchases",f"{len(x):,}"); have=min(int(p.stem) for p in fs)
    for per in(("exam","practice") if have==0 else ("exam",)):
        for r in("R1","R2","R3","R4"):
            c=K[(K.rule==r)&(K.period==per)&(K.res>=0)].drop_duplicates("m"); print(f"\n{r} {per}: {len(c):,} signals")
            for size in(20,100,500):
                sp=fill(c,x,size); mu,ci=dollar(c,sp); v="" if per!="exam" or size!=100 else ("  <-- PASS" if mu>ci else "  <-- FAIL")
                print(f"   ${size:3d} orders: some fill {np.mean(sp>0):.0%}, average filled ${sp.mean():6.2f}, total spent ${sp.sum():9,.0f}, profit ${(sp*c.roi).sum():8,.0f} = {mu:+.1f}% +/- {ci:.1f} per dollar{v}")
            sp=fill(c,x,1e9,1.0); print(f"   everyone's money at those prices: ${sp.sum():,.0f}; median per market ${np.median(sp):.0f}")
if __name__=="__main__": main()
