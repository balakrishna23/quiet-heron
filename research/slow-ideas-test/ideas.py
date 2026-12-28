"""See PLAN.md and PLAN-FAVOURITE.md. Args: folder with the slow-market study's files, 'practice' or 'exam', then 'favourite' for the second plan.
The prepared table is kept as ideas.parquet in that folder; delete it after changing load() or prepare()."""
import itertools, pathlib, sys
import numpy as np, pandas as pd
sys.path[:0] = [str(pathlib.Path(__file__).parents[1] / f) for f in ("slow-market-test", "learning-test")]
import learn, slow

ts = slow.ts
CUT, EXAM_BUY, EXAM_END = ts("2026-05-01"), ts("2026-11-01"), ts("2026-12-16")
DEADLINE = r"\b(?:by|before)\b (?:the )?(?:end of|early|mid|late|january|february|march|april|may|june|july|august|september|october|november|december|jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec|q[1-4]|20\d\d|\d{1,2}/\d|\w+ (?:\d{1,2}|20\d\d)\b)"
TYPES, SIDES = ("one of several", "single yes/no"), (True, False)


def previous(d):
    """Change since the same outcome's last recorded first price, if that was 1-3 days earlier."""
    d = d.sort_values(["m", "t1", "day"], kind="stable")
    same = (d.m.shift() == d.m) & (d.t1.shift() == d.t1)
    gap = d.day - d.day.shift()
    return d.assign(move=np.where(same & gap.between(1, 3), d.px - d.px.shift(), np.nan))


def crowd(d):
    """For every several-answer event and day: total, best and second-best "Yes" price, using only the 1-3 days before."""
    y = d.assign(yes=np.where(d.t1, d.px, 1 - d.px)).sort_values(["m", "day", "t1"], ascending=[True, True, False], kind="stable").drop_duplicates(["m", "day"])[["ev", "m", "day", "yes"]]
    y = pd.concat([y.assign(back=b, day=y.day + b) for b in (1, 2, 3)], ignore_index=True)
    y = y.sort_values("back", kind="stable").drop_duplicates(["m", "day"]).sort_values(["ev", "day", "yes"], ascending=[True, True, False], kind="stable")
    g = y.groupby(["ev", "day"], sort=False)
    y["place"] = g.cumcount()
    out = g.agg(total=("yes", "sum"), known=("m", "size")).reset_index()
    for i, nm in ((0, "first"), (1, "second")):
        k = y[y.place == i][["ev", "day", "m", "yes"]].rename(columns={"m": nm, "yes": nm + "_p"})
        out = out.merge(k, on=["ev", "day"], how="left")
    return out


def load(folder):
    f = pathlib.Path(folder) / "ideas.parquet"
    if not f.exists():
        d = read(folder)
        d.to_parquet(f, index=False)
    return pd.read_parquet(f)


def read(folder):
    H = pathlib.Path(folder)
    slow.H = H
    m = pd.read_parquet(H / "mk.parquet", columns=["m", "question", "answer1", "closed", "outcome_prices", "event_id", "neg_risk", "c0", "e0"])
    q = m.question.str.lower()
    match = q.str.contains(r"\bvs\.?\b|spread|handicap|o/u|over/under|moneyline", regex=True) | ~m.answer1.isin(["Yes"])
    coin = q.str.contains(r"bitcoin|ethereum|solana|\bxrp\b|dogecoin|\bbtc\b|\beth\b", regex=True) & q.str.contains(r"price|reach|dip|hit|above|below|between|\$", regex=True)
    m["several"] = m.neg_risk == 1
    m["deadline"] = q.str.contains(DEADLINE, regex=True)
    for k in ("politics", "sport"):
        m[k] = q.str.contains(learn.TOPICS[k], regex=True)
    m = m[~match & ~coin].copy()
    m["res"] = np.where(m.closed == 1, m.outcome_prices.map({v: result(v) for v in m.outcome_prices.unique()}).astype(float), -1.)
    m["ev"] = pd.factorize(m.event_id)[0].astype("int32")
    m = m[["m", "several", "deadline", "politics", "sport", "res", "ev", "c0", "e0"]]
    ids, parts = np.sort(m.m.to_numpy()), []
    for p in sorted((H / "daily").glob("*.parquet"), key=lambda p: int(p.stem)):
        x = pd.read_parquet(p)
        x = x[np.isin(x.m.to_numpy(), ids)]
        parts.append(x.assign(day=x.day.astype("int32"), px=x.px.astype("float32"), px2=x.px2.astype("float32")))
    d = pd.concat(parts, ignore_index=True)
    del parts
    d = d.sort_values("ts", kind="stable").drop_duplicates(["m", "t1", "day"])
    d = previous(d).merge(m, on="m")
    return prepare(d)


def result(v):
    try:
        a = [float(y) for y in v.strip("[]").replace("'", "").replace('"', "").split(",")]
    except Exception:
        return -1
    return 1 if a[0] >= .99 else 0 if a[0] <= .01 and len(a) == 2 and a[1] >= .99 else .5 if a == [.5, .5] else -1


def prepare(d):
    d = d.merge(crowd(d[d.several]), on=["ev", "day"], how="left")
    d["age"], d["left"] = (d.ts - d.c0) / 86400, (d.e0 - d.ts) / 86400
    d = d[(d.px2 <= d.px + .01 + 1e-6) & d.px2.between(.10, .90) & (d.left > 0) & (d.age >= 1)].copy()
    p = d.px2.to_numpy("float64")
    won = np.where(d.res == .5, .5, np.where(d.t1, d.res, 1 - d.res))
    d["roi"] = np.where(d.res < 0, np.nan, won / p - 1 - .05 * (1 - p))
    d["week"], d["long"] = (d.e0 // 604800).astype("int32"), d.left > 30
    d["main"] = d.several & ~d.t1 & (d.px2 >= .50) & (d.px2 < .75) & d.long
    return d.sort_values("ts", kind="stable")


def favourites():
    for group, long in (("politics", True), ("politics", False), ("sport", True), ("other", True)):
        for lo, hi in ((.60, .75), (.75, .90)):
            yield dict(tactic="favourite", group=group, lo=lo, hi=hi, long=long)


def versions():
    for long in (False, True):
        for several, yes, size in itertools.product((True, False), SIDES, (.10, .20)):
            yield dict(tactic="bounce", several=several, yes=yes, size=size, long=long)
            yield dict(tactic="follow", several=several, yes=yes, size=size, long=long)
        for size in (1.10, 1.25):
            yield dict(tactic="crowded", size=size, long=long)
        yield dict(tactic="leader", long=long)
        yield dict(tactic="runner-up", long=long)
        for lo, hi in ((.25, .50), (.50, .75), (.75, .90)):
            yield dict(tactic="deadline", lo=lo, hi=hi, long=long)


def pick(d, v):
    k, t = d.long == v["long"], v["tactic"]
    if t == "favourite":
        g = d.politics if v["group"] == "politics" else d.sport & ~d.politics if v["group"] == "sport" else ~d.sport & ~d.politics
        return d[k & g & (d.left >= 7) & (d.px2 >= v["lo"]) & (d.px2 < v["hi"])].drop_duplicates("m")
    mid = d.px2.between(.25, .90)
    if t in ("bounce", "follow"):
        move = -d.move if t == "bounce" else d.move
        k &= (d.several == v["several"]) & (d.t1 == v["yes"]) & (move >= v["size"] - 1e-6)
    elif t == "crowded":
        k &= d.several & ~d.t1 & mid & (d.known >= 3) & (d.total >= v["size"])
    elif t in ("leader", "runner-up"):
        k &= d.several & mid & (d.known >= 3) & (d.first_p - d.second_p >= .10)
        k &= (d.t1 & (d.m == d["first"])) if t == "leader" else (~d.t1 & (d.m == d["second"]))
    else:
        k &= ~d.several & d.deadline & ~d.t1 & (d.px2 >= v["lo"]) & (d.px2 < v["hi"])
    return d[k].drop_duplicates("m")


def name(v):
    s = [v["tactic"]]
    if "several" in v:
        s += [TYPES[0] if v["several"] else TYPES[1], "Yes" if v["yes"] else "No", f"{100 * v['size']:.0f}c+"]
    elif "group" in v:
        s += [v["group"], f"{100 * v['lo']:.0f}-{100 * v['hi']:.0f}c"]
    elif "size" in v:
        s.append(f"total {100 * v['size']:.0f}c+")
    elif "lo" in v:
        s.append(f"No {100 * v['lo']:.0f}-{100 * v['hi']:.0f}c")
    return ", ".join(s + ["over 30 days" if v["long"] else "7-30 days" if "group" in v else "up to 30 days"])


def score(x, z):
    mu, e = x.roi.mean(), x.roi - x.roi.mean()
    ci = z * np.sqrt(max((e.groupby(x[g]).sum()**2).sum() for g in ("ev", "week"))) / max(len(x), 1)
    return mu, ci


def practice(d, tries, overlap=.5):
    P, R = d[(d.c0 < CUT) & (d.ts < CUT)], []
    for v in tries:
        a = pick(P, v)
        x = a[a.res >= 0]
        if len(x) >= 300 and x.ev.nunique() >= 50:
            mu, ci = score(x, 1.96)
            R.append((1.96 * mu / ci, v, set(x.m), mu, ci, len(x), x.ev.nunique(), x.main.mean(), 1 - len(x) / len(a)))
    R.sort(key=lambda r: -r[0])
    chosen, seen = [], []
    for r in R:
        if r[3] > 0 and len(chosen) < 8 and all(len(r[2] & o) <= overlap * min(len(r[2]), len(o)) for o in seen):
            chosen.append(r[1]); seen.append(r[2])
    print(f"PRACTICE: {len(R)} of {len(tries)} versions had enough markets; reliably above zero {sum(r[0] > 1.96 for r in R)}, reliably below {sum(r[0] < -1.96 for r in R)}")
    for t, v, s, mu, ci, n, ev, main, no in R:
        print(f"{'*' if v in chosen else ' '} {name(v):58s} {100 * mu:+6.1f}% +/- {100 * ci:5.1f}  markets {n:6,} events {ev:6,}  also our main rule {main:4.0%}  no result {no:.1%}")
    return chosen


def exam(d, chosen):
    X = d[(d.c0 >= CUT) & (d.ts < EXAM_BUY) & (d.e0 < EXAM_END)]
    print("\nEXAM, 99.4% margins")
    passed = []
    for v in chosen:
        a = pick(X, v)
        x, no = a[a.res >= 0], (a.res < 0).mean()
        if len(x) < 30:
            print("FAIL | too few |", name(v)); continue
        (mu, ci), y = score(x, 2.75), x[~x.main]
        halves = [x.roi[(x.ts < ts("2026-08-01")) == h].mean() for h in (True, False)]
        m2, c2 = score(y, 1.96) if len(y) >= 30 else (np.nan, np.nan)
        ok = [mu > ci, min(halves) > 0, bool(m2 > c2), no <= .02]
        print(f"{'PASS' if all(ok) else 'FAIL'} | {name(v)} | {100 * mu:+.1f}% +/- {100 * ci:.1f} ({len(x):,} markets, {x.ev.nunique():,} events) | halves {100 * halves[0]:+.1f} {100 * halves[1]:+.1f} | without main-rule bets {100 * m2:+.1f}% +/- {100 * c2:.1f} ({len(y):,}) | no result {no:.1%} | failed on: {', '.join(n for n, o in zip(('margin', 'halves', 'newness', 'missing results'), ok) if not o) or '-'}")
        if all(ok):
            passed.append(v)
    return passed


if __name__ == "__main__":
    d = load(sys.argv[1])
    print(f"market-days that could be bought {len(d):,}, markets {d.m.nunique():,}")
    c = practice(d, list(favourites()), 1) if "favourite" in sys.argv else practice(d, list(versions()))
    if sys.argv[2] == "exam":
        exam(d, c)
