"""See PLAN.md. Args: work folder."""
import sys, pathlib, numpy as np, pandas as pd
FAIR, END = (pd.Timestamp(t, tz="UTC").timestamp() for t in ("2026-05-01", "2026-12-16"))
SHARE, STAKE, TICK = .25, 100, 1e-6


def filled(c, x, cents, days, strict):
    """Dollars spent per signal by an offer `cents` below the rule's price, left for `days`."""
    y = x.merge(c[["m", "ts", "px2"]].rename(columns={"ts": "t0"}), on="m")
    limit = y.px2 - cents / 100
    y["ours"] = y.usd / y.no * limit                       # the same shares, paid for at our price
    y = y[(y.ts <= y.t0 + days * 86400) & ((y.no < limit - TICK) if strict else (y.no <= limit + TICK))]
    return np.minimum(SHARE * y.groupby("m").ours.sum().reindex(c.m).fillna(0).to_numpy(), STAKE)


def score(c, spent, cents):
    k = spent > 0
    c, spent = c[k], spent[k]
    if len(c) < 30:
        return 0, 0, 0, 0, len(c)
    roi = (1 - c.res).to_numpy() / (c.px2.to_numpy() - cents / 100) - 1           # no fee for waiting offers
    mu = np.average(roi, weights=spent)
    e = pd.Series(spent * (roi - mu))
    ci = 1.96 * np.sqrt(max((e.groupby(c[g].to_numpy()).sum()**2).sum() for g in ("event_id", "week"))) / spent.sum()
    return 100 * mu, 100 * ci, spent.sum(), (spent * roi).sum(), len(c)


def show(name, r):
    print(f"{name:52} {r[0]:+6.1f}% +/-{r[1]:4.1f}  spent ${r[2]:9,.0f}  profit ${r[3]:+8,.0f}  filled {r[4]:,}")


if __name__ == "__main__":
    w = pathlib.Path(sys.argv[1])
    c = pd.read_parquet(w / "cand.parquet")
    c = c[(c.res >= 0) & (c.px2 > .06)]
    fs = list((w / "yes").glob("*.parquet"))
    x = pd.concat([pd.read_parquet(f) for f in fs], ignore_index=True)
    P, X = c[c.ts < FAIR], c[(c.ts >= FAIR) & ((c.week + 1) * 604800 <= END)]
    print(f"blocks {len(fs)}, trades {len(x):,}, practice signals {len(P):,}, exam signals {len(X):,}\n\nPRACTICE (before May 2026)")
    best = None
    for days in (3, 14):
        for cents in (1, 2, 3, 5):
            r = score(P, filled(P, x, cents, days, True), cents)
            show(f"{cents}c cheaper, {days} days, strict", r)
            show(f"{cents}c cheaper, {days} days, hopeful", score(P, filled(P, x, cents, days, False), cents))
            if r[2] >= 10000 and (best is None or r[0] > best[0]):
                best = (r[0], cents, days)
    if not best:
        sys.exit("\nNo version spent $10,000 in practice: nothing to examine.")
    _, cents, days = best
    print(f"\nEXAM (May-October 2026), chosen version only: {cents}c cheaper, {days} days")
    s = filled(X, x, cents, days, True)
    r = score(X, s, cents)
    show("strict (counts)", r)
    show("hopeful", score(X, filled(X, x, cents, days, False), cents))
    print("Verdict:", "PASS" if r[0] > r[1] > 0 else "FAIL")
    print(f"'No' came true: filled {1 - X.res[s > 0].mean():.1%}, not filled {1 - X.res[s == 0].mean():.1%}")
