import re,pathlib
src=(pathlib.Path(__file__).parent/"analyse.py").read_text(); exec(src[:src.index("S0,S1=")].replace("__file__",repr(__file__)))
# 1. prices should be close to true odds
b=(d.c5*10).round()/10; x=d[d.c5.notna()].groupby(b).won.agg(["mean","size"]); print("price bucket vs actual win rate\n",x.round(3).to_string())
# 2. a cheating rule that sees the future must win big; random wallets must not
rng=np.random.default_rng(0); N=d[(d.ts>=ts("2026-11-01"))&(d.ts<ts("2026-12-01"))]
g=N.groupby("w").agg(n=("won","size"),mu=("roi","mean")); g=g[g.n>=30]
for nm,ix in(("cheat: best of the SAME month, top 200",g.sort_values("mu").index[-200:]),("200 random wallets",rng.choice(g.index,200,False))):
    z=N[N.w.isin(ix)]; z=z[z.c5.between(.03,.97)&(z.c5<=z.px+.02)]; print(nm,[round(float(v),1) for v in score(z,"c5","none")])
# 3. skill persistence and cost of delay
h=rank(ts("2026-11-01"),28,30); j=h.join(g,rsuffix="2",how="inner"); print("wallets in both months",len(j),"rank correlation of profit",round(j.mu.corr(j.mu2,method="spearman"),3))
z=N[N.c5.notna()]; print("all wallets: avg extra price 5s later (c)",round(100*float((z.c5-z.px).mean()),2),"filled within +2c",round(float((N.c5<=N.px+.02).mean()),3))
