"""Real-money check for selling early, and what the main rule itself earned per real dollar. Args: folder. Run first_days.py before this."""
import pathlib, sys, numpy as np, pandas as pd, sell
F = pathlib.Path(sys.argv[1]); t = pd.read_parquet(F / "sell-tape.parquet")
B = {n: pd.read_parquet(F / f"main-{n}.parquet") for n in ("practice", "exam")}
def boot(v, ev, f, z, times=2000):
    g = pd.DataFrame(v).groupby(np.asarray(ev)).sum().to_numpy(); r = np.random.default_rng(0)
    return z * np.std([f(g[r.integers(0, len(g), len(g))].sum(0)) for _ in range(times)])
for n, b in B.items():
    b = b[b.usd > 0].reset_index(drop=True); h = sell.sell(b, t, ("price", 9.)); u = b.usd
    base = 30 * (u * h.roi).sum() / (u * h.days).sum()
    print(f"\n{n}, by money: ${u.sum():,.0f}. Holding {100 * (u * h.roi).sum() / u.sum():+.1f}% per dollar, {(u * h.days).sum() / u.sum():.0f} days, {100 * base:+.2f}% per 30 days")
    for k in ("after 7 days", "after 14 days", "after 30 days", "after 60 days", "at 85c", "at 90c"):
        x = sell.sell(b, t, sell.WAYS[k]); mu = (u * x.roi).sum() / u.sum(); gain = 30 * (u * x.roi).sum() / (u * x.days).sum() - base
        m1 = boot(dict(a=u * x.roi, b=u), b.ev, lambda s: s[0] / s[1], 2.64)
        m2 = boot(dict(a=u * x.roi, b=u * x.days, c=u * h.roi, d=u * h.days), b.ev, lambda s: 30 * s[0] / s[1] - 30 * s[2] / s[3], 2.64)
        ok = "" if n == "practice" else "PASS | " if mu > m1 and gain > m2 else "FAIL | "
        print(f"  {ok}{k:15s} {100 * mu:+5.1f}% +/- {100 * m1:4.1f} per dollar | per 30 days against holding {100 * gain:+.2f} +/- {100 * m2:.2f}")
print("\nThe main rule held to the end, per real dollar")
a = pd.concat([b.assign(period=n) for n, b in B.items()]); a = a[a.usd > 0]
for nm, z in (("practice", a[a.period == "practice"]), ("exam", a[a.period == "exam"]), ("both", a), ("both, $50-100 filled (like our live bets)", a[a.usd >= 50]), ("both, under $50 filled", a[a.usd < 50])):
    mu = np.average(z.roi, weights=z.usd); e = pd.Series((z.usd * (z.roi - mu)).to_numpy()); m = 1.96 * np.sqrt(max((e.groupby(z[g].to_numpy()).sum()**2).sum() for g in ("ev", "week"))) / z.usd.sum()
    print(f"  {nm:42s} {100 * mu:+5.1f}% +/- {100 * m:.1f}   {len(z):5,} bets, ${z.usd.sum():9,.0f}, won {np.mean(z.roi > 0):.1%} at an average price of {100 * z.px2.mean():.1f}c")
