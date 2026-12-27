"""Made-up markets: fair prices must show no profit, and a planted mistake must be found."""
import numpy as np, pandas as pd, pytest, ideas

L, N, AV = 300, 12000, (True, True)


@pytest.fixture(scope="module")
def world():
    return make(3)


def make(seed):
    g = np.random.default_rng(seed)
    coins = ideas.Coins([np.exp(np.cumsum(g.normal(0, 1e-4, 90_000 + N * L // 4 + L))) for _ in range(2)])
    s0 = 87_000 + np.arange(N // 4) * L
    up = lambda k: (coins.mean(k, s0 + L - 60, s0 + L) >= coins.mean(k, s0 - 60, s0)).astype(int)
    return coins, s0, up


def play(world, bend, looks=False):
    """bend 1: prices are the true chance. bend .7: prices are pulled toward 50c."""
    coins, s0, up = world
    rows, xs = [], []
    for k in (0, 1):
        u = up(k); p = lambda j: np.r_[[-1] * j, u[:-j]]
        I = pd.DataFrame(dict(s0=s0, coin=k, up=u, p1=p(1), p2=p(2), p3=p(3)), index=np.arange(len(s0)) + 10**6 * k)
        F = ideas.fair(coins, k, s0, L, AV)
        g = np.random.default_rng(5 + k)
        mi, r = np.nonzero(g.random((len(s0), L)) < .8)
        side = g.integers(0, 2, len(mi)); f = F[mi, np.maximum(r - 3, 0)]            # recorded 3 seconds late
        px = .5 + bend * (np.where(side == 1, f, 1 - f) - .5)
        a, x = ideas.run(coins, I, ideas.grids(mi, r, side, px, len(s0), L), L, AV, looks)
        for t in (a, x) if looks else (a,):
            t["coin"], t["L"], t["block"], t["end"] = k, L, 1, I.s0.reindex(t.m).to_numpy() + L
        rows.append(a); xs.append(x)
    return pd.concat(rows), pd.concat(xs) if looks else None


def gross(d):
    return d.assign(roi=d.won / d.pay - 1)


def test_fair_prices_show_no_profit(world):
    d = gross(play(world, 1.)[0])
    t = [(k, len(v), *ideas.score(v)) for k, v in d.groupby(["idea", "version", "coin"]) if len(v) > 200]
    z = np.array([1.96 * a / b for _, _, a, b in t])
    print(pd.DataFrame(t).round(2).to_string())
    assert len(z) > 25 and np.abs(z).max() < 3.7 and abs(z.mean()) < .6


def test_learning_bots_show_no_profit_on_fair_prices():
    """Four made-up worlds together: one world alone is too small to judge a learning bot (14 were tried by hand; the average was near zero)."""
    got = {"simple": [], "trees": []}
    for seed in range(100, 104):
        x = play(make(seed), 1., True)[1]
        half = x.end.median()
        for k in got:
            got[k].append(gross(ideas.learned(k, x[x.end <= half], x[x.end > half])).assign(end=lambda d: d.end + 10**8 * seed))
    for k in got:
        for _, v in pd.concat(got[k]).groupby(["version", "coin"]):
            mu, ci = ideas.score(v)
            assert abs(1.96 * mu / ci) < 3.3, (k, _, mu, ci)


def test_a_planted_mistake_is_found(world):
    d, x = play(world, .7, True)
    half = x.end.median()
    d = gross(pd.concat([d] + [ideas.learned(k, x[x.end <= half], x[x.end > half]) for k in ("simple", "trees")]))
    for idea, version in ((1, "edge 3%"), (10, "edge 4%"), (9, "simple, 2%"), (9, "trees, 2%")):
        mu, ci = ideas.score(d[(d.idea == idea) & (d.version == version)])
        assert mu > ci, (idea, mu, ci)


def test_purchase_pays_the_next_real_buyer():
    r, up, px = np.array([10, 14, 14, 40, 44]), np.ones(5, int), np.array([.50, .505, .51, .50, .60])
    seen, pay, ok, _ = ideas.grids(np.zeros(5, int), r, up, px, 1, L)[1]
    assert seen[0, 10] == .50 and pay[0, 10] == .51 and ok[0, 10]           # the highest price in that second
    assert pay[0, 40] == .60 and not ok[0, 40]                              # it ran away
    assert np.isnan(seen[0, 30]) and not ok[0, 30]                          # an old price is not used
