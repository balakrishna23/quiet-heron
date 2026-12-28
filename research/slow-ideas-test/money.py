"""Real-money check for the versions that passed the exam (see PLAN.md).
   python money.py FOLDER get PROCESSES SECONDS [practice]     download every purchase of the wanted shares for 3 days after each signal (carries on where it stopped)
   python money.py FOLDER                           the check"""
import concurrent.futures as cf, pathlib, sys, threading, time
import numpy as np, pandas as pd
import ideas                                        # also makes the slow-market-test folder importable
import size

PASSED = [dict(tactic="deadline", lo=.25, hi=.50, long=True), dict(tactic="follow", several=False, yes=False, size=.20, long=True),
          dict(tactic="runner-up", long=False), dict(tactic="deadline", lo=.75, hi=.90, long=True)]
SHARE, Z = .25, 2.498                               # a quarter of what was sold; 98.75% margins for four versions


def signals(folder):
    d, out = ideas.load(folder), []
    X = d[(d.c0 >= ideas.CUT) & (d.ts < ideas.EXAM_BUY) & (d.e0 < ideas.EXAM_END)]
    P = d[(d.c0 < ideas.CUT) & (d.ts < ideas.CUT)]
    for v in PASSED:
        for period, z in (("exam", X), ("practice", P)):
            out.append(ideas.pick(z, v).assign(rule=ideas.name(v), period=period))
    c = pd.concat(out)
    assert not c.t1.any()                           # size.py reads purchases of "No" only
    return c


def point(folder):
    size.H, size.OUT = pathlib.Path(folder) / "ideas-size", pathlib.Path(folder) / "ideas-size" / "blocks"


def get(folder, ks, out, until):
    """Same rows as size.run, but each helper waits for three blocks at a time and uses one processor thread."""
    import fsspec, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
    pa.set_cpu_count(1)
    c = pd.read_parquet(pathlib.Path(folder) / "ideas-size" / "cand.parquet").groupby("m").ts.agg(["min", "max"]).sort_index()
    ids, lo, hi, local = c.index.to_numpy(), c["min"].to_numpy(), c["max"].to_numpy() + 3 * 86400, threading.local()

    def one(k):
        o = out / f"{k}.parquet"
        if o.exists() or time.time() > until:
            return 0
        for turn in range(4):
            try:
                if getattr(local, "pf", None) is None:
                    local.pf = pq.ParquetFile(fsspec.open(size.BASE + "trades.parquet", block_size=2**20).open(), pre_buffer=True)
                t = local.pf.read_row_group(k, columns=size.COL); break
            except Exception:
                local.pf = None
                if turn == 3:
                    raise
                time.sleep(2 + 3 * turn)
        m, ts = pc.cast(t["market_id"], "int64").to_numpy(), t["timestamp"].to_numpy().astype("int64")
        i = np.minimum(np.searchsorted(ids, m), len(ids) - 1)
        ok = (ids[i] == m) & (ts >= lo[i]) & (ts <= hi[i])
        t, m, ts = t.filter(pa.array(ok)), m[ok], ts[ok]
        buy = pc.equal(t["taker_direction"], "BUY").to_numpy(zero_copy_only=False)
        no = buy != pc.equal(t["nonusdc_side"], "token1").to_numpy(zero_copy_only=False)
        px = np.where(buy, t["price"].to_numpy(), 1 - t["price"].to_numpy())
        pd.DataFrame({"m": m[no], "ts": ts[no], "px": px[no], "usd": (px * t["token_amount"].to_numpy())[no]}).to_parquet(o.with_suffix(".part"), index=False)
        o.with_suffix(".part").replace(o)
        return 1

    with cf.ThreadPoolExecutor(3) as ex:
        return sum(ex.map(one, ks))


def fill(c, x, most):
    """Dollars spent per signal at the limit price, starting 60 seconds after the signal."""
    y = x.merge(c[["m", "ts", "px2"]].rename(columns={"ts": "t0"}), on="m")
    y = y[(y.ts >= y.t0 + 60) & (y.ts <= y.t0 + 3 * 86400) & (y.px <= y.px2 + 1e-6)]
    return np.minimum(SHARE * y.groupby("m").usd.sum().reindex(c.m).fillna(0).to_numpy(), most)


def per_dollar(c, spent):
    k = spent > 0
    c, w = c[k], spent[k]
    mu = np.average(c.roi, weights=w)
    e = pd.Series(w * (c.roi.to_numpy() - mu))
    return mu, Z * np.sqrt(max((e.groupby(c[g].to_numpy()).sum()**2).sum() for g in ("ev", "week"))) / w.sum()


def main(folder):
    c = signals(folder)
    point(folder)
    fs = sorted(size.OUT.glob("*.parquet"), key=lambda p: int(p.stem))
    x = pd.concat([pd.read_parquet(p) for p in fs], ignore_index=True)
    print(f"blocks {len(fs)}, purchases {len(x):,}")
    first = pd.read_parquet(pathlib.Path(folder) / "groups.parquet").set_index("g").t0.loc[min(int(p.stem) for p in fs)]
    for (rule, period), g in c.groupby(["rule", "period"], sort=False):
        if g.ts.quantile(.02) < first:              # those months were not downloaded
            continue
        a = g[g.res >= 0].drop_duplicates("m")
        print(f"\n{rule} | {period}: {len(a):,} signals")
        for most in (20, 100, 500):
            w = fill(a, x, most)
            mu, ci = per_dollar(a, w)
            verdict = "" if period != "exam" or most != 100 else "  <-- PASS" if mu > ci else "  <-- FAIL"
            print(f"   ${most:3d} orders: some fill {np.mean(w > 0):.0%}, average ${w.mean():6.2f}, spent ${w.sum():9,.0f}, {100 * mu:+.1f}% +/- {100 * ci:.1f} per dollar{verdict}")


if __name__ == "__main__":
    if len(sys.argv) == 2:
        main(sys.argv[1]); sys.exit()
    folder = sys.argv[1]
    point(folder); size.OUT.mkdir(parents=True, exist_ok=True)
    f = size.H / "cand.parquet"
    if not f.exists():
        signals(folder)[["m", "ts"]].to_parquet(f, index=False)
    s, g = pd.read_parquet(f), pd.read_parquet(pathlib.Path(folder) / "groups.parquet")
    s = s[s.ts < ideas.CUT] if "practice" in sys.argv else s[s.ts >= ideas.CUT]          # the practice months are only for information
    need = [int(b.g) for b in g.itertuples() if ((s.ts <= b.t1) & (s.ts + 3 * 86400 >= b.t0)).any()]
    left = [k for k in need if not (size.OUT / f"{k}.parquet").exists()]
    print("blocks needed", len(need), "still to get", len(left), flush=True)
    t0, n = time.time(), int(sys.argv[3])
    with cf.ProcessPoolExecutor(n) as ex:
        done = sum(ex.map(get, [folder] * n, [left[i::n] for i in range(n)], [size.OUT] * n, [t0 + float(sys.argv[4])] * n))
    print("got", done, "in", round(time.time() - t0), "seconds")
