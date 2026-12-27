import numpy as np, pandas as pd, learn


def fake(n, bias, seed):
    g = np.random.default_rng(seed)
    p = g.uniform(.12, .88, n)
    d = pd.DataFrame(dict(m=range(n), event_id=(np.arange(n) // 4).astype(str), ts=range(n), px2=p, left=g.uniform(1, 200, n),
                          age=g.uniform(1, 90, n), n=g.integers(2, 20, n), band=0, lt=0))
    for k in learn.TOPICS:
        d[k] = (g.random(n) < .2).astype(float)
    true = 1 / (1 + np.exp(-(learn.logit(p) + bias * (d.left > 30))))
    d["res_no"] = (g.random(n) < true).astype(float)
    return d, true


def test_learns_nothing_from_fair_prices():
    d, _ = fake(40000, 0, 1)
    r = learn.lesson_rows(d)
    for q in (learn.chance_simple(learn.fit_simple(r), d), learn.chance_trees(learn.fit_trees(r), d)):
        assert np.mean(learn.expected(q, d.px2) > learn.BAR) < .03


def test_finds_a_planted_mistake():
    d, _ = fake(40000, .4, 2)
    e, _ = fake(20000, .4, 3)
    r = learn.lesson_rows(d)
    for q in (learn.chance_simple(learn.fit_simple(r), e), learn.chance_trees(learn.fit_trees(r), e)):
        bet = learn.expected(q, e.px2) > learn.BAR
        assert e.left[bet].gt(30).mean() > .9
        assert (e.res_no / e.px2 - 1 - .05 * (1 - e.px2))[bet].mean() > .08


def test_counts_only_answers_that_existed():
    m = pd.DataFrame(dict(event_id=["a", "a", "b"], c0=[10, 50, 5]))
    d = pd.DataFrame(dict(event_id=["a", "a", "b"], ts=[20, 60, 6]))
    assert list(learn.answers_so_far(d, m)) == [1, 2, 1]
