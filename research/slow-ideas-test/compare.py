"""Extra look after the exam (not part of the pass marks): does each passed tactic beat plain "No" at the same price, in the same kind of question, that does NOT fit the tactic?"""
import sys, numpy as np, pandas as pd
import money, ideas                     # this order: the slow-market test has its own money.py
d = ideas.load(sys.argv[1]); d = d[d.res >= 0]
sets = {"practice": d[(d.c0 < ideas.CUT) & (d.ts < ideas.CUT)], "exam": d[(d.c0 >= ideas.CUT) & (d.ts < ideas.EXAM_BUY) & (d.e0 < ideas.EXAM_END)]}
for v in money.PASSED:
    print("\n" + ideas.name(v))
    for period, z in sets.items():
        a = ideas.pick(z, v)
        k = ~z.t1 & (z.long == v["long"]) & (z.several == (v["tactic"] == "runner-up")) & ~z.m.isin(a.m)
        lo, hi = (v["lo"], v["hi"]) if "lo" in v else (.25, .90) if v["tactic"] == "runner-up" else (.10, .90)
        b = z[k & (z.px2 >= lo) & (z.px2 < hi)].drop_duplicates("m")
        bands = np.arange(.1, .95, .1)                                  # same mix of prices as the tactic
        w = pd.cut(a.px2, bands).value_counts(normalize=True) / pd.cut(b.px2, bands).value_counts(normalize=True)
        q = b.assign(w=pd.cut(b.px2, bands).map(w).astype(float).fillna(0)); base = np.average(q.roi, weights=q.w)
        mu, ci = ideas.score(a, 1.96); e = q.w * (q.roi - base)
        cb = 1.96 * np.sqrt(max((e.groupby(q[g]).sum()**2).sum() for g in ("ev", "week"))) / q.w.sum()
        g = a.groupby("ev").roi.sum().sort_values(ascending=False)
        rest, one = a[~a.ev.isin(g.index[:10])], a.drop_duplicates("ev")
        print(f"  {period:8s} tactic {100*mu:+6.1f}% +/- {100*ci:4.1f} ({len(a):5,}) | plain No, same prices {100*base:+6.1f}% +/- {100*cb:4.1f} ({len(b):6,}) | without 10 best events {100*rest.roi.mean():+6.1f}% | one per event {100*one.roi.mean():+6.1f}% +/- {100*ideas.score(one, 1.96)[1]:.1f}")
