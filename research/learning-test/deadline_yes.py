"""Extra check: "Yes" on release/launch-by-a-date markets, an idea from an X post. First buy per market and price band, held to the result.
Highest fee charged. Args: study folder."""
import sys, numpy as np, pandas as pd
S = sys.argv[1]
q = pd.read_parquet(S + "/mk.parquet", columns=["m", "question"]); t = q.question.str.lower()
q = q[t.str.contains(r"\b(?:releas\w*|launch\w*|announce\w*|ship\w*)\b") & t.str.contains(r"\b(?:by|before|in|on)\b")]
ai = q[q.question.str.contains(r"GPT|Claude|Gemini|Grok|OpenAI|Anthropic|Llama|DeepSeek|xAI", case=False)].m
d = pd.read_parquet(S + "/all.parquet", columns=["m", "ts", "t1", "px2", "res", "roi", "event_id", "week", "e0"], filters=[("m", "in", q.m.tolist())])
d = d[(d.res >= 0) & (d.e0 <= pd.Timestamp("2026-12-16", tz="UTC").timestamp())].sort_values("ts", kind="stable")
for name, x in (("all release markets", d), ("AI release markets", d[d.m.isin(ai)])):
    for side, y in (("Yes", x[x.t1]), ("No", x[~x.t1])):
        for a, b in ((.03, .25), (.25, .5), (.5, .75), (.75, .97)):
            z = y[(y.px2 >= a) & (y.px2 < b)].drop_duplicates("m")
            if len(z) < 50: continue
            mu = z.roi.mean(); e = (z.roi - mu) / len(z); ci = 196 * np.sqrt(max((e.groupby(z[g]).sum()**2).sum() for g in ("event_id", "week")))
            print(f"{name:20} buy {side:3} {100*a:3.0f}-{100*b:2.0f}c  {100*mu:+6.1f}% +/-{ci:4.1f}  ({len(z):,} bets)")
