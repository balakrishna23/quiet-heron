"""The learner: starts from the market price and learns how far it is usually off. Used by replay.py and by the weekly tracker."""
import numpy as np, pandas as pd

FEE, BAR = .05, .05
TOPICS = {"sport": r"\b(?:win the|cup|league|champion|finals?|mvp|nba|nfl|nhl|mlb|ufc|grand prix|f1|coach|tournament|season)\b",
          "politics": r"\b(?:election|president|senate|governor|minister|nominee|primary|party|mayor|congress|parliament|vote)\b",
          "business": r"\b(?:ceo|company|ipo|market cap|stock|fed|rate|gdp|inflation|revenue|ai|model)\b",
          "culture": r"\b(?:album|song|movie|film|oscar|grammy|award|box office|spotify|netflix|person of the year)\b"}


def logit(p):
    return np.log(p / (1 - p))


def add_topics(d):
    q = d.question.str.lower()
    for k, r in TOPICS.items():
        d[k] = q.str.contains(r, regex=True).astype("float64")
    return d


def answers_so_far(d, markets):
    """How many answers the event already had when we looked (answers can be added later)."""
    code = pd.Series(np.arange(markets.event_id.nunique()), index=np.sort(markets.event_id.unique()))
    big = 10**11
    keys = np.sort(markets.event_id.map(code).to_numpy() * big + markets.c0.to_numpy())
    e = d.event_id.map(code).to_numpy() * big
    return np.searchsorted(keys, e + d.ts.to_numpy(), "right") - np.searchsorted(keys, e, "left")


def features(d):
    """d needs px2, left, age, n and the topic columns."""
    x = pd.DataFrame(index=d.index)
    lp = logit(d.px2)
    late, mid = (d.left > 30).astype(float), ((d.left > 7) & (d.left <= 30)).astype(float)
    x["one"] = 1.
    x["lp"], x["lp2"] = lp, lp**2
    x["late"], x["mid"] = late, mid
    x["late_lp"], x["mid_lp"] = late * lp, mid * lp
    x["left"], x["age"], x["n"] = np.log1p(d.left.clip(0, 1000)) - 3, np.log1p(d.age) - 2, np.log1p(d.n) - 2
    for k in TOPICS:
        x[k] = d[k]
        x[k + "_late"] = d[k] * late
    return x


def lesson_rows(d):
    """One row per market, price band and time band, so slow quiet markets do not count hundreds of times."""
    r = d.sort_values("ts", kind="stable").drop_duplicates(["m", "band", "lt"]).copy()
    r["w"] = 1 / np.sqrt(r.groupby("event_id").m.transform("size"))
    return r


def fit_simple(r, shrink=50.):
    x, off, w = features(r).to_numpy(), logit(r.px2).to_numpy(), r.w.to_numpy()
    y, b = r.res_no.to_numpy(), np.zeros(features(r.iloc[:1]).shape[1])
    for _ in range(25):
        q = 1 / (1 + np.exp(-(off + x @ b)))
        h = (x * (w * q * (1 - q))[:, None]).T @ x + shrink * np.eye(len(b))
        step = np.linalg.solve(h, x.T @ (w * (y - q)) - shrink * b)
        b += step
        if np.abs(step).max() < 1e-8:
            break
    return b


def chance_simple(b, d):
    return 1 / (1 + np.exp(-(logit(d.px2).to_numpy() + features(d).to_numpy() @ b)))


def fit_trees(r):
    import xgboost as xgb
    m = xgb.DMatrix(features(r).drop(columns="one"), label=r.res_no, weight=r.w, base_margin=logit(r.px2))
    return xgb.train(dict(objective="binary:logistic", max_depth=3, eta=.05, min_child_weight=100, reg_lambda=50,
                          subsample=.7, colsample_bytree=.7, seed=1, nthread=3), m, 150)


def chance_trees(t, d):
    import xgboost as xgb
    return t.predict(xgb.DMatrix(features(d).drop(columns="one"), base_margin=logit(d.px2)))


def expected(chance, price):
    return chance / price - 1 - FEE * (1 - price)
