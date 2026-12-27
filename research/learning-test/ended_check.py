"""Extra check, added after the replay was seen: count only bets whose planned end date had passed by 16 December 2026,
so nearly all have an answer. Args: replay file."""
import sys, pandas as pd, replay
d = pd.read_parquet(sys.argv[1]); d = d[(d.week + 1) * 604800 <= pd.Timestamp("2026-12-16", tz="UTC").timestamp()]
for name, x in (("all months", d), ("Jan 2025-Apr 2026", d[d.ts < replay.FAIR]), ("May-Oct 2026 (fair)", d[d.ts >= replay.FAIR])):
    f = x[x.who == "F"]
    for k in "FABC":
        b = x[x.who == k]; m, c, n, ev = replay.line(b); g = replay.gap(b, f) if k != "F" and n >= 30 else None
        print(f"{name:20} {replay.NAMES[k]:26} {m:+6.1f}% +/-{c:4.1f}  bets {n:5,} events {ev:5,} no answer {(b.res < 0).mean():.1%}" + (f"  against frozen {g[0]:+.1f}% +/-{g[1]:.1f}" if g else ""))
