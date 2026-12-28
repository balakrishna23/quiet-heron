"""See PLAN.md. Args: folder with the slow-market study's files, 'practice' or 'exam'."""
import pathlib, sys
import numpy as np, pandas as pd
sys.path[:0] = [str(pathlib.Path(__file__).parents[1] / f) for f in ("slow-ideas-test",)]
import ideas

DAY, FEE = 86400, .05
WAYS = {f"after {n} days": ("days", n) for n in (7, 14, 30, 60)} | {f"at {p}c": ("price", p / 100) for p in (85, 90, 95)} | {"cut losses at -20c": ("loss", .20)}


def bets(d):
    """The main rule's bets: the first fitting day in each market."""
    return d[d.main].sort_values("ts", kind="stable").drop_duplicates("m")[["m", "ts", "px2", "res", "ev", "week", "c0", "e0", "roi"]].reset_index(drop=True)


def tape(folder, ids):
    """Per market and day: what sellers of "No" got first, and next; and each market's last trade."""
    f = pathlib.Path(folder) / "sell-tape.parquet"
    if not f.exists():
        ids, parts = np.sort(np.asarray(ids)), []
        for p in sorted((pathlib.Path(folder) / "daily").glob("*.parquet"), key=lambda p: int(p.stem)):
            x = pd.read_parquet(p)
            parts.append(x[np.isin(x.m.to_numpy(), ids)])
        x = pd.concat(parts, ignore_index=True).sort_values("ts", kind="stable").drop_duplicates(["m", "t1", "day"])
        x.to_parquet(f, index=False)
    return pd.read_parquet(f)


def sell(b, t, way):
    """Adds sold (bool), roi and days for one way of selling. b: bets, t: tape."""
    kind, n = way
    y = t[t.t1].merge(b[["m", "ts", "px2"]].rename(columns={"ts": "t0", "px2": "paid"}), on="m")
    y["see"], y["bid"] = 1 - y.px, 1 - y.px2
    y = y[(y.ts > y.t0 + 60) & (y.bid >= y.see - .01 - 1e-6)]
    fit = (y.ts >= y.t0 + n * DAY) if kind == "days" else (y.see >= n - 1e-6) if kind == "price" else (y.see <= y.paid - n + 1e-6)
    s = y[fit].sort_values("ts", kind="stable").drop_duplicates("m").set_index("m")
    last = t.groupby("m").ts.max()
    out = b.assign(sold=b.m.isin(s.index), when=b.m.map(s.ts), bid=b.m.map(s.bid))
    paid = out.px2 * (1 + FEE * (1 - out.px2))
    # the study's profit is counted per dollar of shares, with the fee on top; the sale is counted the same way
    early = (out.bid - FEE * out.bid * (1 - out.bid) - paid) / out.px2
    out["roi"] = np.where(out.sold, early, b.roi)
    out["days"] = (np.where(out.sold, out.when, b.m.map(last)) - b.ts).clip(lower=DAY) / DAY
    return out


def rate(x):
    return 30 * x.roi.sum() / x.days.sum()


def margin(x, h, z=2.75, times=2000, seed=0):
    """Margin of (rate of x - rate of holding), redrawing whole events."""
    g = pd.DataFrame(dict(ev=x.ev, a=x.roi, b=x.days, c=h.roi.to_numpy(), d=h.days.to_numpy())).groupby("ev").sum().to_numpy()
    r, out = np.random.default_rng(seed), []
    for _ in range(times):
        a, b, c, d = g[r.integers(0, len(g), len(g))].sum(0)
        out.append(30 * a / b - 30 * c / d)
    return z * np.std(out)


def table(b, t, ways, title):
    h = sell(b, t, ("price", 9.))                                   # never sells
    print(f"\n{title}: {len(b):,} bets, {b.ev.nunique():,} events. Holding: {100 * h.roi.mean():+.1f}% +/- {100 * ideas.score(h, 1.96)[1]:.1f} per bet, {h.days.mean():.0f} days, {100 * rate(h):+.2f}% per 30 days")
    better = []
    for k in ways:
        x = sell(b, t, WAYS[k])
        (mu, ci), gain, m = ideas.score(x, 2.75), rate(x) - rate(h), margin(x, h)
        better += [k] if gain > 0 else []
        ok = "" if title.startswith("PRACTICE") else "PASS | " if mu > ci and gain > m else "FAIL | "
        print(f"  {ok}{k:20s} sold {x.sold.mean():4.0%}, {x.days.mean():4.0f} days | {100 * mu:+6.1f}% +/- {100 * ci:4.1f} per bet | {100 * rate(x):+6.2f}% per 30 days, against holding {100 * gain:+.2f} +/- {100 * m:.2f}")
    return better


if __name__ == "__main__":
    d = ideas.load(sys.argv[1])
    P = bets(d[(d.c0 < ideas.CUT) & (d.ts < ideas.CUT) & (d.res >= 0)])
    X = bets(d[(d.c0 >= ideas.CUT) & (d.ts < ideas.EXAM_BUY) & (d.e0 < ideas.EXAM_END) & (d.res >= 0)])
    del d
    t = tape(sys.argv[1], np.concatenate([P.m, X.m]))
    good = table(P, t, WAYS, "PRACTICE")
    if sys.argv[2] == "exam":
        table(X, t, good, "EXAM")
