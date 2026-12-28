"""Extra look after the exam: how fast does the price of "No" rise after the main rule buys, and does that hold for the money really on sale?
Args: folder with the slow-market study's files. Every line follows the same bets; 'mid' is halfway between what buyers paid and sellers got that day."""
import pathlib, sys, numpy as np, pandas as pd, sell, ideas
F = pathlib.Path(sys.argv[1]); d = ideas.load(F)
sets = {"practice": sell.bets(d[(d.c0 < ideas.CUT) & (d.ts < ideas.CUT) & (d.res >= 0)]), "exam": sell.bets(d[(d.c0 >= ideas.CUT) & (d.ts < ideas.EXAM_BUY) & (d.e0 < ideas.EXAM_END) & (d.res >= 0)])}
del d
t = pd.read_parquet(F / "sell-tape.parquet")
x = pd.concat([pd.read_parquet(p) for p in (F / "size").glob("*.parquet")], ignore_index=True)
def avg(v, w): return np.average(v, weights=w) if w.sum() > 0 else np.nan
for nm, b in sets.items():
    y = x.merge(b[["m", "ts", "px2"]].rename(columns={"ts": "t0"}), on="m")
    y = y[(y.ts >= y.t0 + 60) & (y.ts <= y.t0 + 3 * 86400) & (y.px <= y.px2 + 1e-6)]
    b["usd"] = np.minimum(.25 * y.groupby("m").usd.sum().reindex(b.m).fillna(0).to_numpy(), 100)
    b["size"] = pd.cut(b.usd, [-1, 1, 10, 50, 101], labels=["under $1", "$1-10", "$10-50", "$50-100"])
    print(f"\n{nm}: {len(b):,} bets; money-weighted profit held to the end {100 * avg(b.roi, b.usd):+.1f}%")
    u = t.merge(b[["m", "ts", "px2", "usd"]].rename(columns={"ts": "t0", "px2": "paid"}), on="m")
    u["age"] = (u.ts - u.t0) / 86400
    u["no"] = np.where(u.t1, 1 - u.px, u.px)
    for lo, hi in ((.02, 1), (1, 2), (2, 4), (4, 7), (7, 14), (14, 30), (30, 60)):
        w = u[(u.age > lo) & (u.age <= hi)]
        s, k = w[w.t1].groupby("m").agg(no=("no", "median"), paid=("paid", "first"), usd=("usd", "first")), w[~w.t1].groupby("m").no.median()
        s["buy"] = k.reindex(s.index); s = s.dropna()
        print(f"  day {lo:4.0f}-{hi:<3d} bets seen {len(s):5,} | sellers got {100 * (s.no - s.paid).mean():+5.1f}c, buyers paid {100 * (s.buy - s.paid).mean():+5.1f}c, mid {100 * ((s.no + s.buy) / 2 - s.paid).mean():+5.1f}c | by money: mid {100 * avg((s.no + s.buy) / 2 - s.paid, s.usd):+5.1f}c")
    g = b.groupby("size", observed=True).agg(bets=("m", "size"), held=("roi", "mean"), usd=("usd", "sum"))
    print((g.assign(held=100 * g.held)).round(1).to_string())
    b.loc[:, ["m", "ts", "px2", "usd", "roi", "res", "ev", "week"]].to_parquet(F / f"main-{nm}.parquet", index=False)
