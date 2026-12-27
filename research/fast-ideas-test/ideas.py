"""Ten ideas for the 5- and 15-minute coin markets. See PLAN.md.
   python ideas.py settle      which averaging the results use (looks at results only, not at profit)
   python ideas.py practice    September and October
   python ideas.py exam        the best version of each idea, once"""
import concurrent.futures as cf, itertools, pathlib, sys, time
import numpy as np, pandas as pd
from scipy.special import ndtr

H = pathlib.Path(__file__).parent
ts = lambda x: int(pd.Timestamp(x, tz="UTC").timestamp())
T0, A0, A1, A2 = ts("2026-08-31"), ts("2026-09-01"), ts("2026-11-01"), ts("2026-12-23") + 86400 - 1000
COINS = ["BTC", "ETH", "SOL", "XRP", "DOGE", "BNB", "ZEC"]
DELAY, WAIT, STALE, SLIP = 4, 3, 10, .01
FRESH = set(range(1324, 1433, 3)) | {1331, 1332}           # exam blocks; the other November-December blocks were used before
fee = lambda p, rate: rate * p * (1 - p)
logit = lambda p: np.log(np.clip(p, .01, .99) / (1 - np.clip(p, .01, .99)))


class Coins:
    """Prices per second and running sums. Index i is the second T0+i; its close is known at i+1."""
    def __init__(self, prices):
        self.c = [pd.Series(p).ffill().bfill().to_numpy() for p in prices]
        self.x = [np.log(c) for c in self.c]
        self.sum = [np.r_[0, np.cumsum(c)] for c in self.c]
        self.var = []
        for x in self.x:
            d = np.zeros(len(x)); d[10:] = (x[10:] - x[:-10])**2 / 10
            self.var.append(np.r_[0, np.cumsum(d)])

    def mean(self, k, a, b):
        return (self.sum[k][b] - self.sum[k][a]) / (b - a)

    def sd(self, k, s, back):
        """Usual move per square-root second over the last `back` seconds, known at s."""
        a = np.maximum(s - back, 0)
        return np.sqrt(np.maximum((self.var[k][s] - self.var[k][a]) / np.maximum(s - a, 1), 1e-14))

    def move(self, k, s, back):
        return self.x[k][s - 1] - self.x[k][np.maximum(s - 1 - back, 0)]


def grids(mi, r, up, px, n, L):
    """Per side (1 = Up, 0 = Down) and second: last price paid, what a purchase decided now would pay, purchases."""
    out = {}
    for u in (1, 0):
        k = (up == u) & (r >= 0) & (r < L + 10)
        a, b, p = mi[k], r[k], px[k].astype(float)
        last, high, count = np.full((n, L + 10), np.nan), np.full((n, L + 10), -np.inf), np.zeros((n, L + 10))
        last[a, b] = p
        np.maximum.at(high, (a, b), p)
        np.add.at(count, (a, b), 1)
        idx = np.maximum.accumulate(np.where(np.isnan(last), -10**6, np.arange(L + 10)[None]), 1)
        seen = np.take_along_axis(last, np.maximum(idx, 0), 1)
        seen[np.arange(L + 10)[None] - idx > STALE] = np.nan
        seen, pay = seen[:, :L], np.full((n, L), np.nan)
        for j in range(DELAY + WAIT, DELAY - 1, -1):            # the first second with a purchase wins
            t = np.full((n, L), -np.inf); part = high[:, j:j + L]; t[:, :part.shape[1]] = part
            pay = np.where(t > 0, t, pay)
        with np.errstate(invalid="ignore"):
            ok = (seen >= .03) & (seen <= .97) & (pay <= seen + SLIP + 1e-6)
        out[u] = (seen, pay, ok, count[:, :L])
    return out


def fair(coins, k, s0, L, average):
    """Chance of "Up" at each second. average: (start is a 60 s average, end is a 60 s average)."""
    s = s0[:, None] + np.arange(L)[None]
    ref = coins.mean(k, s0 - 60, s0)[:, None] if average[0] else coins.c[k][s0 - 1][:, None]
    now, left = coins.c[k][s - 1], (L - np.arange(L))[None]
    sd = coins.sd(k, s, 1800) * now
    if not average[1]:
        return ndtr((now - ref) / (sd * np.sqrt(left)))
    first = (s0 + L - 60)[:, None]
    done = np.maximum(s - first, 0)
    known = np.where(done > 0, coins.sum[k][s] - coins.sum[k][np.minimum(first, s)], 0)
    todo = 60 - done
    guess = (known + todo * now) / 60
    return ndtr((guess - ref) / (sd * todo / 60 * np.sqrt(np.maximum(-(s - first), 0) + todo / 3)))


def first(up, down, G):
    """First second where a side is wanted and can be bought: market, second, side."""
    a, b = up & G[1][2], down & G[0][2]
    h = a | b
    i = np.flatnonzero(h.any(1))
    s = h[i].argmax(1)
    return i, s, a[i, s].astype(int)


def run(coins, I, G, L, average, looks=False):
    """All versions for one group of markets of the same coin. I: s0 (index), coin, up, p1..p3 (earlier results, 1/0/-1)."""
    n, k = len(I), int(I.coin.iloc[0])
    s0, won, rate = I.s0.to_numpy(), I.up.to_numpy(), .05 if k == 0 else .01
    sec, left = np.arange(L)[None], L - np.arange(L)[None]
    P, F = {u: G[u][0] for u in (1, 0)}, {}
    F[1] = fair(coins, k, s0, L, average); F[0] = 1 - F[1]
    rows, s = [], s0[:, None] + sec
    now = lambda a, b: (left <= a) & (left > b) & (left > 5)
    middle = (sec >= 30) & (left > 30)

    def add(idea, version, up, down):
        i, t, u = first(up, down, G)
        pay = np.where(u == 1, G[1][1][i, t], G[0][1][i, t])
        w = (won[i] == u).astype(float)
        rows.append(pd.DataFrame(dict(idea=idea, version=version, m=I.index.to_numpy()[i], s=t, side=u, pay=pay, won=w, roi=w / pay - 1 - rate * (1 - pay))))

    with np.errstate(invalid="ignore"):
        for thr in (.03, .06):
            e = {u: now(90, 5) & (F[u] - P[u] - fee(P[u], rate) >= thr) for u in (1, 0)}
            add(1, f"edge {thr:.0%}", e[1], e[0])
        for thr in (.04, .08):
            e = {u: (sec >= 30) & (left > 90) & (F[u] - P[u] - fee(P[u], rate) >= thr) for u in (1, 0)}
            add(10, f"edge {thr:.0%}", e[1], e[0])
        for (lo, hi), (a, b) in itertools.product(((.80, .90), (.90, .9701)), ((120, 60), (60, 20))):
            e = {u: now(a, b) & (P[u] >= lo) & (P[u] < hi) for u in (1, 0)}
            add(2, f"{lo:.0%}-{hi:.0%}, {b}-{a} s left", e[1], e[0])
        jump = {}
        for u in (1, 0):
            jump[u] = np.full((n, L), np.nan); jump[u][:, 10:] = P[u][:, 10:] - P[u][:, :-10]
        for thr in (.10, .20):
            a, b = middle & (jump[1] >= thr), middle & (jump[0] >= thr)
            add(3, f"{thr:.0%} follow", a, b); add(3, f"{thr:.0%} against", b, a)
        early = (sec >= 45) & (sec <= 120)
        for q in (2, 3):
            past = I[[f"p{j}" for j in range(1, q + 1)]].to_numpy()
            a, b = (past == 1).all(1)[:, None] & early, (past == 0).all(1)[:, None] & early
            add(4, f"{q} follow", a, b); add(4, f"{q} against", b, a)
        z = (coins.x[0][s - 1] - coins.x[0][s0 - 1][:, None]) / (coins.sd(0, s, 1800) * np.sqrt(np.maximum(sec, 1)))
        if k:
            for thr in (1., 1.5):
                add(5, f"{thr} moves", middle & (z >= thr) & (P[1] >= .4) & (P[1] <= .6), middle & (z <= -thr) & (P[0] >= .4) & (P[0] <= .6))
        a, b = (sec >= 10) & (left > 30) & (P[1] <= .40), (sec >= 10) & (left > 30) & (P[0] <= .40)
        i, t, u = first(a, b, G)
        one = np.where(u == 1, G[1][1][i, t], G[0][1][i, t])
        for total in (.95, .90):
            pay2, can = np.where((u == 1)[:, None], G[0][1][i], G[1][1][i]), np.where((u == 1)[:, None], G[0][2][i], G[1][2][i])
            can = can & (sec > (t + DELAY + WAIT)[:, None]) & (left > 5) & (pay2 + one[:, None] <= total + 1e-9)
            has, t2 = can.any(1), can.argmax(1)
            two = np.where(has, pay2[np.arange(len(i)), t2], 0.)
            w = np.where(has, 1., (won[i] == u))
            rows.append(pd.DataFrame(dict(idea=6, version=f"total {total:.0%}", m=I.index.to_numpy()[i], s=t, side=u, pay=one + two, won=w, roi=(w - one - two - fee(one, rate) - fee(two, rate)) / (one + two))))
        nervous = coins.sd(k, s, 300) / coins.sd(k, s, 86400)
        add(7, "nervous, 10-30c side", *(middle & (nervous >= 1.5) & (P[u] >= .1) & (P[u] <= .3) for u in (1, 0)))
        add(7, "calm, 70-90c side", *(middle & (nervous <= 2 / 3) & (P[u] >= .7) & (P[u] <= .9) for u in (1, 0)))
        c = {}
        for u in (1, 0):
            t = np.cumsum(G[u][3], 1); c[u] = t.copy(); c[u][:, 20:] -= t[:, :-20]
        total = c[1] + c[0]
        a, b = (middle & (total >= 20) & (c[u] >= .75 * total) for u in (1, 0))
        add(8, "follow", a, b); add(8, "against", b, a)
    rows = pd.concat(rows, ignore_index=True)
    if not looks:
        return rows, None
    grid = np.arange(30, L - 14, 15 if L == 300 else 30)
    i, g = np.meshgrid(np.arange(n), grid, indexing="ij"); i, g = i.ravel(), g.ravel()
    keep = np.isfinite(P[1][i, g]) & np.isfinite(P[0][i, g]); i, g = i[keep], g[keep]
    a, unit = s0[i] + g, coins.sd(k, s0[i] + g, 1800)
    mid = (P[1][i, g] + 1 - P[0][i, g]) / 2
    hour = 2 * np.pi * ((a + T0) % 86400) / 86400
    X = dict(mid=logit(mid), off=logit(F[1][i, g]) - logit(mid), left=(L - g) / L, long=float(L == 900), btc=float(k == 0), hs=np.sin(hour), hc=np.cos(hour),
             nervous=np.log(nervous[i, g]), jump=np.nan_to_num(jump[1][i, g]), rush=(c[1] - c[0])[i, g] / np.maximum(total[i, g], 1), busy=np.log1p(total[i, g]), lead=z[i, g] * (k > 0),
             p1=I.p1.to_numpy()[i] - .5, p2=I.p2.to_numpy()[i] - .5)
    for h in (5, 15, 60, 300):
        X[f"r{h}"] = coins.move(k, a, h) / unit / np.sqrt(h)
        X[f"b{h}"] = coins.move(0, a, h) / coins.sd(0, a, 1800) / np.sqrt(h) * (k > 0)
    d = pd.DataFrame(X).astype("float32")
    d["m"], d["s"], d["won"] = I.index.to_numpy()[i], g, won[i]
    for u, v in ((1, "u"), (0, "d")):
        d["see" + v], d["pay" + v], d["ok" + v] = P[u][i, g], G[u][1][i, g], G[u][2][i, g]
    return rows, d


def shared():
    """Coin prices as files that all helpers read together, so memory is not filled with copies."""
    names = ("c", "x", "sum", "var")
    folder = H / "shared"
    if not (folder / "done").exists():
        folder.mkdir(exist_ok=True)
        for k, c in enumerate(COINS):
            one = Coins([np.load(H / "coins" / f"{c}.npy")])
            for n in names:
                np.save(folder / f"{n}{k}.npy", getattr(one, n)[0])
        (folder / "done").touch()
    coins = Coins([])
    for n in names:
        setattr(coins, n, [np.load(folder / f"{n}{k}.npy", mmap_mode="r") for k in range(len(COINS))])
    return coins


def gentle():
    """Let everything else on the PC go first."""
    import ctypes
    k = ctypes.windll.kernel32
    k.GetCurrentProcess.restype = ctypes.c_void_p
    k.SetPriorityClass(ctypes.c_void_p(k.GetCurrentProcess()), 0x40)          # lowest priority class


def markets():
    m = pd.read_parquet(H / "mk.parquet")
    r = m.reset_index().set_index(["coin", "L", "s0"]).up
    for j in (1, 2, 3):
        m[f"p{j}"] = r.reindex(pd.MultiIndex.from_arrays([m.coin, m.L, m.s0 - j * m.L])).fillna(-1).to_numpy()
    m["at"] = m.s0
    m["s0"] = m.s0 - T0
    return m


_state = {}


def block(job):
    path, average, looks = job
    if not _state:
        _state.update(coins=shared(), mk=markets())
    d, out, xs = pd.read_parquet(path), [], []
    M = _state["mk"].loc[np.unique(d.m)]
    M = M[(M["at"] >= A0 + 86400) & (M["at"] < A2) & (M.up >= 0)]
    for (coin, L), I in M.groupby(["coin", "L"]):
        for a in range(0, len(I), 1000):
            J = I.iloc[a:a + 1000]
            e = d[d.m.isin(J.index)]
            rows, x = run(_state["coins"], J, grids(J.index.get_indexer(e.m), e.r.to_numpy().astype(int), e.up.to_numpy().astype(int), e.px.to_numpy(), len(J), L), L, average[L], looks)
            for t in (rows, x):
                if t is not None:
                    t["L"], t["coin"], t["block"] = L, coin, int(path.stem)
                    t["end"] = J["at"].reindex(t.m).to_numpy() + L
            out.append(rows); xs.append(x)
    return (pd.concat(out) if out else None), (pd.concat(xs) if looks and xs else None)


def collect(blocks, average, looks=True, workers=2):
    jobs = [(H / "tape" / f"{k}.parquet", average, looks) for k in sorted(blocks)]
    shared()
    with cf.ProcessPoolExecutor(workers, initializer=gentle) as ex:
        got = list(ex.map(block, jobs))
    rows = pd.concat([a for a, _ in got if a is not None], ignore_index=True).drop_duplicates(["idea", "version", "m"])
    x = pd.concat([b for _, b in got if b is not None], ignore_index=True).drop_duplicates(["m", "s"]) if looks else None
    return rows, x


def score(d, z=1.96):
    """Profit per dollar in %, its margin, with bets ending in the same hour linked. Bets are $1 each,
    except the cheap pairs (idea 6): one share of each side, so a finished pair costs more than a single."""
    if len(d) < 2:
        return np.nan, np.nan
    cost = np.where(d.idea == 6, d.pay, 1.)
    mu = (cost * d.roi).sum() / cost.sum()
    return 100 * mu, 100 * z * np.sqrt(((cost * (d.roi - mu)).groupby(d.end // 3600).sum()**2).sum()) / cost.sum()


# The learning bots
NOT = ["m", "s", "won", "seeu", "payu", "oku", "seed", "payd", "okd", "L", "coin", "block", "end"]


def teach(kind, d):
    X, y, base = d.drop(columns=NOT).to_numpy(float), d.won.to_numpy(float), d["mid"].to_numpy(float)
    w = 1 / d.groupby("m").m.transform("size").to_numpy()        # every market counts once
    if kind == "trees":
        import xgboost as xgb
        t = xgb.DMatrix(X, label=y, weight=w, base_margin=base)
        b = xgb.train(dict(objective="binary:logistic", max_depth=4, eta=.05, min_child_weight=50, subsample=.7, colsample_bytree=.7, reg_lambda=10, base_score=.5, nthread=2, seed=1), t, 150)
        return lambda e: b.predict(xgb.DMatrix(e.drop(columns=NOT).to_numpy(float), base_margin=e["mid"].to_numpy(float)))
    mu, sd = X.mean(0), X.std(0) + 1e-9
    Z = np.column_stack([np.ones(len(X)), (X - mu) / sd]); beta = np.zeros(Z.shape[1])
    for _ in range(25):
        q = 1 / (1 + np.exp(-(base + Z @ beta))); v = w * q * (1 - q)
        step = np.linalg.solve((Z * v[:, None]).T @ Z + 50 * np.eye(len(beta)), Z.T @ (w * (y - q)) - 50 * beta)
        beta += step
        if np.abs(step).max() < 1e-7:
            break
    return lambda e: 1 / (1 + np.exp(-(e["mid"].to_numpy(float) + np.column_stack([np.ones(len(e)), (e.drop(columns=NOT).to_numpy(float) - mu) / sd]) @ beta)))


def learned(kind, train, test):
    q, out = teach(kind, train)(test), []
    rate = np.where(test.coin == 0, .05, .01)
    eu, ed = q - test.seeu - fee(test.seeu, rate), 1 - q - test.seed - fee(test.seed, rate)
    for thr in (.02, .04):
        a, b = (eu >= thr) & test.oku, (ed >= thr) & test.okd
        t = test[a | b].assign(side=a[a | b].astype(int)).sort_values(["m", "s"]).drop_duplicates("m")
        r, pay = np.where(t.coin == 0, .05, .01), np.where(t.side == 1, t.payu, t.payd)
        w = (t.won == t.side).astype(float)
        out.append(pd.DataFrame(dict(idea=9, version=f"{kind}, {thr:.0%}", m=t.m, s=t.s, side=t.side, pay=pay, won=w, roi=w / pay - 1 - r * (1 - pay), L=0, coin=t.coin, block=t.block, end=t.end)))
    return pd.concat(out)


def table(d):
    d = d.assign(group=np.where(d.coin == 0, "Bitcoin", "others"))
    R = []
    for k, x in d.groupby(["idea", "version", "L", "group"]):
        mu, ci = score(x)
        R.append(dict(zip(("idea", "version", "L", "group"), k)) | dict(bets=len(x), won=100 * x.won.mean(), paid=100 * x.pay.mean(), profit=mu, margin=ci, t=1.96 * mu / ci))
    return pd.DataFrame(R)


def blocks():
    return {int(p.stem) for p in (H / "tape").glob("*.parquet")}


def main():
    mode, t0 = sys.argv[1], time.time()
    gentle()
    pd.set_option("display.width", 200)
    if mode == "settle":
        C, m = shared(), markets()
        m = m[(m["at"] >= A0 + 86400) & (m["at"] < A1) & (m.up >= 0)]
        for L in (300, 900):
            for av in itertools.product((False, True), repeat=2):
                hit = []
                for k in range(7):
                    x = m[(m.L == L) & (m.coin == k)]; s, e = x.s0.to_numpy(), x.s0.to_numpy() + L
                    a = C.mean(k, s - 60, s) if av[0] else C.c[k][s - 1]
                    b = C.mean(k, e - 60, e) if av[1] else C.c[k][e - 1]
                    hit.append(((b >= a) == x.up.to_numpy()).mean())
                print(f"{L // 60} min, start average {av[0]}, end average {av[1]}: matches", " ".join(f"{100 * h:.2f}%" for h in hit))
        return
    average = {300: AVERAGE, 900: AVERAGE}
    P, X = collect({k for k in blocks() if k < 1322}, average)
    P, X = P[P.end <= A1], X[X.end <= A1]
    cut = ts("2026-10-11")
    P = pd.concat([P] + [learned(k, X[X.end <= cut], X[X.end > cut + 3600]) for k in ("simple", "trees")])
    R = table(P)
    R.round(2).to_csv(H / "practice.csv", index=False)
    E = R[R.bets >= 500]
    print(f"PRACTICE: {len(R)} versions, {len(E)} with 500+ bets; reliably above zero {(E.profit > E.margin).sum()}, reliably below {(E.profit < -E.margin).sum()}; markets {P.m.nunique():,}")
    best = E.sort_values("t", ascending=False).drop_duplicates("idea").sort_values("idea")
    print(best.round(2).to_string(index=False), f"\n({time.time() - t0:.0f} s)")
    if mode == "practice":
        return
    sit = best[best.profit > 0]
    print(f"\nEXAM: {len(sit)} ideas sit it, 99.5% margins")
    Q, Y = collect({k for k in blocks() if k >= 1322}, average)
    Q, Y = Q[Q.end > A1 + 3600], Y[Y.end > A1 + 3600]
    Q = pd.concat([Q] + [learned(k, X, Y) for k in ("simple", "trees")])
    Q["fresh"] = Q.block.isin(FRESH)
    Q.to_parquet(H / "exam.parquet")
    z, dec = 2.807, ts("2026-12-01")
    for r in sit.itertuples():
        x = Q[(Q.idea == r.idea) & (Q.version == r.version) & (Q.L == r.L) & ((Q.coin == 0) == (r.group == "Bitcoin"))]
        f, old = x[x.fresh], x[~x.fresh]
        (mu, ci), nov, de, o = score(f, z), score(f[f.end <= dec])[0], score(f[f.end > dec])[0], score(old, z)
        ok = mu > ci and nov > 0 and de > 0 and o[0] > 0
        extra = ""
        if r.group == "others":
            top = f.groupby("coin").roi.sum().idxmax(); rest = score(f[f.coin != top])[0]
            ok &= rest > 0; extra = f" | without {COINS[top]} {rest:+.1f}%"
        print(f"{'PASS' if ok else 'FAIL'} | idea {r.idea}, {r.version}, {'both lengths' if r.L == 0 else f'{r.L // 60} min'}, {r.group} | {mu:+.1f}% +/- {ci:.1f} ({len(f):,} bets) | Nov {nov:+.1f} Dec {de:+.1f} | other blocks {o[0]:+.1f}% +/- {o[1]:.1f} ({len(old):,}){extra}")
    print("\nEvery version in the exam period, for information (all blocks):")
    print(table(Q).round(1).to_string(index=False), f"\n({time.time() - t0:.0f} s)")


AVERAGE = (True, True)
if __name__ == "__main__":
    main()
