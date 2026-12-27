"""Is the 'best makers keep winning' result broad, or a few wallets / one month?"""
import pathlib
src=(pathlib.Path(__file__).parent/"who_wins.py").read_text(); exec(src[src.index("import pathlib"):src.index("for nm,mask in")].replace("__file__",repr(__file__)))
mk=~d.tk; g=d[mk&H1].groupby("w").agg(n=("won","size"),mu=("roi","mean"),sd=("roi","std")); g=g[g.n>=50]; g["t"]=g.mu/(g.sd/np.sqrt(g.n)); g=g.sort_values("t")
print("columns",list(d.columns)); print("makers with 50+ bets",len(g))
for K in(50,200):
    z=d[mk&~H1&d.w.isin(g.index[-K:])]; line(f"best {K}",z,False)
    a=z.groupby("w").roi.agg(["size","mean","sum"]); print("  active",len(a),"share winning",round((a["mean"]>0).mean(),2),"average wallet %.1f%%"%(100*a["mean"].mean()),"biggest wallet share of bets",round(a["size"].max()/a["size"].sum(),2))
    line(f"best {K} without its most profitable wallet",z[z.w!=a["sum"].idxmax()],False); line(f"best {K} without its busiest wallet",z[z.w!=a["size"].idxmax()],False)
    line(f"best {K} in Nov",z[z.ts<ts("2026-12-01")],False); line(f"best {K} in Dec",z[z.ts>=ts("2026-12-01")],False)
    line(f"best {K} crypto",z[z.cr],False); line(f"best {K} non-crypto",z[~z.cr],False)
line("worst 200",d[mk&~H1&d.w.isin(g.index[:200])],False); line("all with 50+ bets",d[mk&~H1&d.w.isin(g.index)],False)
