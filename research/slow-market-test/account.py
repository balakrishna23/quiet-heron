"""What a small account following the one passing rule (R2) would have done. For information only."""
import heapq,numpy as np,pandas as pd,slow
from money import fill
K=pd.read_parquet("cand.parquet"); c=K[(K.rule=="R2")].sort_values("ts").drop_duplicates("m"); c=c[c.res>=0].reset_index(drop=True)
x=pd.concat([pd.read_parquet(p) for p in slow.H.joinpath("size").glob("*.parquet")]); x=x[x.m.isin(c.m)]
last=pd.concat([pd.read_parquet(p,columns=["m","ts"]) for p in slow.H.joinpath("daily").glob("*.parquet")]); last=last[last.m.isin(c.m)].groupby("m").ts.max()
c["free"]=last.reindex(c.m).to_numpy()+3*86400                     # money comes back 3 days after the last trade
def run(cash0,order,per_event,a,b):
    z=c[(c.ts>=slow.ts(a))&(c.ts<slow.ts(b))]; sp=fill(z,x,order); cash=cash0; h=[]; seen={}; eq=[cash0]; tied=0; real=cash0; n=skip=0; staked=0
    for (_,s),q in zip(z.iterrows(),sp):
        while h and h[0][0]<=s.ts: _,back,cost=heapq.heappop(h); cash+=back; tied-=cost; real+=back-cost; eq.append(real)
        if q<1 or seen.get(s.ev,0)>=per_event: continue
        if cash<q: skip+=1; continue
        cash-=q; tied+=q; staked+=q; n+=1; seen[s.ev]=seen.get(s.ev,0)+1; heapq.heappush(h,(s.free,q*(1+s.roi),q))
    while h: _,back,cost=heapq.heappop(h); real+=back-cost; eq.append(real)
    eq=np.array(eq); dd=(1-eq/np.maximum.accumulate(eq)).max(); mo=(slow.ts(b)-slow.ts(a))/86400/30.4
    print(f"  ${cash0:,} account, ${order} orders, {per_event}/event: {n} bets, {skip} skipped (no cash), ended ${real:,.0f} ({100*(real/cash0-1):+.0f}%), about ${(real-cash0)/mo:+.0f} a month of buying, worst fall {dd:.0%}")
for nm,a,b in(("Exam period, bought May-Oct 2026","2026-05-01","2026-11-01"),("Older data, bought Jan 2025-Apr 2026","2025-01-01","2026-05-01")):
    print(nm); [run(*k,a,b) for k in((1000,20,1),(1000,50,1),(5000,50,1),(20000,100,3))]
y=c.assign(y=pd.to_datetime(c.ts,unit="s").dt.to_period("Q").astype(str)); y["sp"]=fill(y,x,100); print("\nby quarter, $100 orders"); print(y.groupby("y").apply(lambda g:pd.Series({"bets":len(g),"spent":g.sp.sum(),"profit":(g.sp*g.roi).sum(),"per_dollar_%":100*(g.sp*g.roi).sum()/g.sp.sum(),"equal_%":100*g.roi.mean()})).round(1).to_string())
