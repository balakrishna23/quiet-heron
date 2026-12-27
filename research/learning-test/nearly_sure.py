"""Extra check: the "buy at 99c and collect" idea from an X post. Slow markets, first purchase per market and outcome in each price band,
bought at the next price 60+ seconds later (at most 1c worse), held to the result. Highest fee charged. Args: study folder."""
import sys, pathlib, numpy as np, pandas as pd, pyarrow.dataset as ds, pyarrow.compute as pc
S = pathlib.Path(sys.argv[1]); sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "slow-market-test"))
from answers import result
d = ds.dataset(S / "daily").to_table(filter=(pc.field("px2") >= .95) & (pc.field("px2") < 1), columns=["m", "t1", "ts", "px", "px2"]).to_pandas()
m = pd.read_parquet(S / "mk.parquet", columns=["m", "event_id", "closed", "outcome_prices", "e0"]); m["res"] = result(m)
d = d[d.px2 <= d.px + .01 + 1e-9].merge(m[["m", "event_id", "res", "e0"]], on="m")
d = d[(d.e0 <= pd.Timestamp("2026-12-01", tz="UTC").timestamp())]
print(f"no answer yet: {(d.res < 0).mean():.2%}"); d = d[d.res >= 0]
d["win"] = np.where(d.res == .5, .5, np.where(d.t1, d.res, 1 - d.res)); d["roi"] = d.win / d.px2 - 1 - .05 * (1 - d.px2); d["week"] = d.e0 // 604800
d["days"] = ((d.e0 - d.ts) / 86400).clip(lower=0)
print(f"{'price':>14} {'bets':>9} {'lost':>7} {'needed to break even':>21} {'profit per bet':>18} {'worst week':>11} {'median days to planned end':>27}")
for a, b in ((.95, .97), (.97, .98), (.98, .99), (.99, .995), (.995, .998), (.998, 1)):
    x = d[(d.px2 >= a - 1e-9) & (d.px2 < b - 1e-9)].sort_values("ts", kind="stable").drop_duplicates(["m", "t1"])
    if len(x) < 100: continue
    mu = x.roi.mean(); e = (x.roi - mu) / len(x); ci = 196 * np.sqrt(max((e.groupby(x[g]).sum()**2).sum() for g in ("event_id", "week")))
    w = x.groupby("week").roi.agg(["mean", "size"]); w = w[w["size"] >= 50]["mean"].min()
    print(f"{100*a:5.1f}-{100*b:5.1f}c {len(x):9,} {(x.win < .5).mean():7.2%} {(1 - x.px2.mean()*(1 + .05*(1 - x.px2.mean()))):21.2%} {f'{100*mu:+.2f}% +/-{ci:.2f}':>18} {100*w:10.1f}% {x.days.median():27.0f}")
