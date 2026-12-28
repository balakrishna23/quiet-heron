"""Extra look (after the exam): "Yes" can finish early, "No" on a deadline has to wait. So count only questions whose planned end has passed. Args: folder."""
import pathlib, sys, numpy as np, pandas as pd
import money, ideas
F = pathlib.Path(sys.argv[1]); c = money.signals(F); money.point(F)
x = pd.concat([pd.read_parquet(p) for p in money.size.OUT.glob("*.parquet")], ignore_index=True)
v = ideas.name(money.PASSED[3]); a = c[c.rule == v].drop_duplicates("m")
a = a.assign(usd=money.fill(a, x, 100)); a = a[a.usd > 0]
def line(nm, z):
    n = (z.res < 0).mean(); z = z[z.res >= 0]
    if len(z) < 30: return
    mu, ci = money.per_dollar(z, z.usd.to_numpy()); eq, ce = ideas.score(z, 1.96)
    print(f"  {nm:46s} {len(z):5,} bets, no answer {n:4.0%} | real money {100*mu:+5.1f}% +/- {100*ci*1.96/money.Z:4.1f} | every bet equal {100*eq:+5.1f}% +/- {100*ce:.1f} | won {np.mean(z.roi>0):.1%} at {100*z.px2.mean():.1f}c")
print(v, "(95% margins)")
P = a[a.period == "practice"]; E = a[a.period == "exam"]; end = P.e0 < ideas.EXAM_END
line("older months, all finished", P); line("older months, date has passed", P[end]); line("older months, date still ahead", P[~end]); line("exam months (date has passed)", E)
B = pd.concat([P[end], E]); line("both, date has passed", B)
for y, z in B.groupby(pd.to_datetime(B.ts, unit="s").dt.to_period("Q")): line(f"   bought {y}", z)
z = B[B.res >= 0]; g = (z.usd * z.roi).groupby(z.ev).sum().sort_values(ascending=False); line("both, without the 10 best events", B[~B.ev.isin(g.index[:10])])
for lo, hi in ((0, 50), (50, 101)): line(f"both, filled ${lo}-{min(hi,100)}", B[(B.usd >= lo) & (B.usd < hi)])
for lo, hi in ((30, 60), (60, 120), (120, 400), (400, 9999)): line(f"both, {lo}-{hi} days left", B[(B.left >= lo) & (B.left < hi)])
w = B[B.res >= 0]; early = w.assign(done=w.res == 1)
