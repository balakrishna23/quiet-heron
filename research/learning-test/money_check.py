"""Real-money check from PLAN.md for the learners that passed: $100 orders, at most 25% of what others really spent in 3 days.
Args: replay file, folder made by size.py for the replay's bets."""
import sys, pathlib, numpy as np, pandas as pd
sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "slow-market-test"))
import replay
from money import fill, dollar
d = pd.read_parquet(sys.argv[1]); fs = list(pathlib.Path(sys.argv[2]).glob("*.parquet")); x = pd.concat([pd.read_parquet(f) for f in fs])
print(f"blocks {len(fs)}, purchases {len(x):,}"); d["ev"] = d.event_id
for name, k in (("all months", d.ts > 0), ("Jan 2025-Apr 2026", d.ts < replay.FAIR), ("May-Oct 2026 (fair)", d.ts >= replay.FAIR)):
    for who in "FCB":
        c = d[k & (d.who == who) & (d.res >= 0) & ((d.week + 1) * 604800 <= 1797379200)].copy(); sp = fill(c, x, 100); mu, ci = dollar(c, sp, replay.Z)
        print(f"{name:20} {replay.NAMES[who]:26} {mu:+5.1f}% +/-{ci:4.1f} per dollar, spent ${sp.sum():9,.0f}, profit ${(sp * c.roi).sum():+8,.0f}  {'above its margin' if mu > ci else 'not proven'}")
