"""Retest of one rule: bet against two equal results. See PLAN-STREAK.md.
   python streak.py check                 same purchases as the exam program?
   python streak.py get 607:1180          download the retest blocks (2 helpers)
   python streak.py result                the retest, once"""
import concurrent.futures as cf, pathlib, sys, threading, time
import numpy as np, pandas as pd, pyarrow as pa
import ideas, tape

H = pathlib.Path(__file__).parent
OUT = H / "tape-streak"
LO, HI = 30, 150                                  # seconds of the round that are needed


def wanted():
    """Markets whose two earlier results are known and equal."""
    m = ideas.markets()
    return m[(m.up >= 0) & (m.p1 >= 0) & (m.p1 == m.p2)]


def get(ks):
    """Download blocks. Each helper waits for three at a time; one processor thread each, so the PC stays free."""
    import fsspec, pyarrow.compute as pc, pyarrow.parquet as pq
    pa.set_cpu_count(1)
    M = wanted(); ids, s0 = M.index.to_numpy(), M["at"].to_numpy(); local = threading.local()

    def one(k):
        o = OUT / f"{k}.parquet"
        if o.exists():
            return 0
        for turn in range(4):
            try:
                if getattr(local, "pf", None) is None:
                    local.pf = pq.ParquetFile(fsspec.open(tape.URL, block_size=2**20).open(), pre_buffer=True)
                t = local.pf.read_row_group(k, columns=tape.COL); break
            except Exception:
                local.pf = None
                if turn == 3:
                    raise
                time.sleep(2 + 3 * turn)
        mid = pc.cast(t["market_id"], "int64").to_numpy()
        i = np.minimum(np.searchsorted(ids, mid), len(ids) - 1)
        r = t["timestamp"].to_numpy().astype("int64") - s0[i]
        ok = (ids[i] == mid) & (r >= LO) & (r <= HI)
        t = t.filter(pa.array(ok)); mid, r = mid[ok], r[ok]
        tb = pc.equal(t["taker_direction"], "BUY").to_numpy(zero_copy_only=False); s1 = pc.equal(t["nonusdc_side"], "token1").to_numpy(zero_copy_only=False); px = t["price"].to_numpy()
        part = o.with_suffix(".part")
        pd.DataFrame({"m": mid, "r": r.astype("int16"), "up": tb == s1, "px": np.where(tb, px, 1 - px).astype("float32")}).to_parquet(part, index=False)
        part.replace(o)
        return 1

    with cf.ThreadPoolExecutor(3) as ex:
        return sum(ex.map(one, ks))


def bets(d, M, shift=0):
    """One purchase per market, with the exam's own buying code. shift: decide this many seconds later."""
    out = []
    M = M.loc[np.intersect1d(np.unique(d.m), M.index)]
    d = d[d.m.isin(M.index)].sort_values("m", kind="stable")
    for L, I in M.groupby("L"):
        for a in range(0, len(I), 2000):
            J = I.iloc[a:a + 2000]
            e = d.iloc[np.searchsorted(d.m, J.index[0]):np.searchsorted(d.m, J.index[-1], "right")]
            i = J.index.get_indexer(e.m); k = i >= 0; e = e[k]
            G = ideas.grids(i[k], e.r.to_numpy().astype(int), e.up.to_numpy().astype(int), e.px.to_numpy(), len(J), int(L))
            sec = np.arange(int(L))[None]
            early = (sec >= 45 + shift) & (sec <= 120 + shift)
            x, t, u = ideas.first((J.p1 == 0).to_numpy()[:, None] & early, (J.p1 == 1).to_numpy()[:, None] & early, G)
            pay = np.where(u == 1, G[1][1][x, t], G[0][1][x, t]); J = J.iloc[x]
            won, rate = (J.up.to_numpy() == u).astype(float), np.where(J.coin == 0, .05, .01)
            out.append(pd.DataFrame(dict(idea=4, m=J.index, s=t, side=u, pay=pay, won=won, roi=won / pay - 1 - rate * (1 - pay), L=int(L), coin=J.coin.to_numpy(), end=J["at"].to_numpy() + int(L))))
    return pd.concat(out, ignore_index=True)


def show(name, x):
    mu, ci = ideas.score(x)
    print(f"{name:34s} {mu:+6.2f}% +/- {ci:.2f}   {len(x):7,} bets, won {100 * x.won.mean():.2f}%, paid {100 * x.pay.mean():.2f}c")
    return mu, ci


def main():
    ideas.gentle()
    mode, t0 = sys.argv[1], time.time()
    if mode == "check":
        old = pd.read_parquet(H / "exam.parquet")
        old = old[(old.idea == 4) & (old.version == "2 against")]
        M, same, n = wanted(), 0, 0
        for k in (1324, 1352, 1390, 1420):
            new = bets(pd.read_parquet(H / "tape" / f"{k}.parquet"), M).set_index("m")
            o = old[old.block == k].set_index("m")
            j = o.join(new.add_suffix("_new"))
            same += ((j.s == j.s_new) & (j.side == j.side_new) & np.isclose(j.pay, j.pay_new) & np.isclose(j.roi, j.roi_new)).sum(); n += len(o)
        print(f"same purchases: {same:,} of {n:,}")
        sys.exit(same != n)
    if mode == "get":
        OUT.mkdir(exist_ok=True)
        a, b = map(int, sys.argv[2].split(":"))
        with cf.ProcessPoolExecutor(2, initializer=ideas.gentle) as ex:
            print("new blocks", sum(ex.map(get, (range(a, b, 2), range(a + 1, b, 2)))), f"({time.time() - t0:.0f} s)")
        return
    M = wanted()
    M = M[(M["at"] >= ideas.ts("2026-04-01")) & (M["at"] + M.L <= ideas.ts("2026-09-01"))]
    files = sorted(OUT.glob("*.parquet"))
    d = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    print(f"{len(files)} blocks, {len(d):,} trades, {len(M):,} markets after two equal results")
    B = bets(d, M); B.to_parquet(H / "streak.parquet")
    x = B[(B.L == 300) & (B.coin > 0)]
    print("\nTHE RETEST"); mu, ci = show("5 min, other coins", x)
    month = pd.to_datetime(x.end - 1, unit="s").dt.strftime("%Y-%m")
    good = [show("  " + k, g)[0] > 0 for k, g in x.groupby(month)]
    for k, g in x.groupby("coin"):
        show("  " + ideas.COINS[k], g)
    top = x.groupby("coin").roi.sum().idxmax(); rest, _ = show(f"  without {ideas.COINS[top]}", x[x.coin != top])
    print("PASS" if mu > ci and sum(good) >= 4 and rest > 0 else "FAIL", f"| above margin {mu > ci}, months above zero {sum(good)} of {len(good)}, without best coin {rest > 0}")
    print("\nFor information")
    show("15 min, other coins", B[(B.L == 900) & (B.coin > 0)])
    show("5 min, Bitcoin", B[(B.L == 300) & (B.coin == 0)]); show("15 min, Bitcoin", B[(B.L == 900) & (B.coin == 0)])
    late = bets(d, M, 10); show("5 min, other coins, 10 s later", late[(late.L == 300) & (late.coin > 0)])
    print(f"({time.time() - t0:.0f} s)")


if __name__ == "__main__":
    main()
