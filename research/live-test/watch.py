"""The fast learner. Bets take weeks to finish, but prices move every hour, so this learns from price moves.
Each hour it records every live market near our rule, guesses how the "No" price will move, and later marks its own guesses.
A guess is always made by a model that had only seen moves completed before it. It places no bets; see PLAN.md."""
import pathlib, sys, numpy as np, pandas as pd
sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "learning-test"))
import learn

HOURS, FIRST = (3, 24), 400                 # how far ahead it guesses; moves needed before the first model
SQL = """
create table if not exists seen(m integer, ts real, bid real, ask real, left real, age real, n integer, event_id text, volume real, primary key(m, ts));
create table if not exists names(m integer primary key, question text);
create table if not exists guess(m integer, ts real, hours integer, move real, lessons integer, primary key(m, ts, hours));"""


def record(db, markets, now):
    """markets: everything open with more than 30 days left. Keeps those with "No" at 40-85c and a gap of at most 10c."""
    n = pd.Series([m["event_id"] for m in markets]).value_counts()
    k = 0
    for m in markets:
        if m["bid"] is None or m["ask"] is None or not m["open"] or m["outcomes"] is None or now - m["c0"] < 86400 or m["e0"] - now <= 30 * 86400:
            continue
        bid, ask = 1 - m["ask"], 1 - m["bid"]                           # the feed gives "Yes"; "No" is the mirror image
        if not (.40 <= (bid + ask) / 2 <= .85 and 0 < ask - bid <= .10 + 1e-9):
            continue
        db.execute("insert or ignore into seen values(?,?,?,?,?,?,?,?,?)", (m["m"], now, bid, ask, (m["e0"] - now) / 86400, (now - m["c0"]) / 86400, int(n[m["event_id"]]), m["event_id"], m["volume"]))
        db.execute("insert or ignore into names values(?,?)", (m["m"], m["question"]))
        k += 1
    db.commit()
    return k


def load(db):
    d = pd.read_sql("select * from seen join names using(m) order by ts", db)
    d["px2"] = ((d.bid + d.ask) / 2).clip(.02, .98)
    return learn.add_topics(d) if len(d) else d


def moves(d, hours):
    """Each look at a market, joined to the first look at least `hours` later (at most a third later than that)."""
    a = d.sort_values("ts")
    b = a[["m", "ts", "px2"]].rename(columns={"ts": "ts1", "px2": "px1"})
    a = a.assign(want=a.ts + hours * 3600 - 300)
    x = pd.merge_asof(a.sort_values("want"), b.sort_values("ts1"), left_on="want", right_on="ts1", by="m", direction="forward", tolerance=hours * 1200 + 300)
    x = x[x.px1.notna()].copy()
    x["move"] = 100 * (x.px1 - x.px2)
    return x


def inputs(d):
    x = learn.features(d)
    x["gap"], x["volume"] = 100 * (d.ask - d.bid) - 2, np.log1p(d.volume) - 8
    return x.to_numpy()


def fit(x, shrink=200.):
    """Ridge regression; big jumps are trimmed so one piece of news does not decide everything."""
    f, y = inputs(x), x["move"].clip(-10, 10).to_numpy()
    return np.linalg.solve(f.T @ f + shrink * np.eye(f.shape[1]), f.T @ y)


def study(db, now):
    d = load(db)
    if not len(d):
        return
    current = d[d.ts == d.ts.max()]
    for h in HOURS:
        done = moves(d, h)
        if len(done) >= FIRST and current.ts.iloc[0] >= done.ts1.max():
            g = inputs(current) @ fit(done)
            db.executemany("insert or ignore into guess values(?,?,?,?,?)", [(int(m), float(t), h, float(v), len(done)) for m, t, v in zip(current.m, current.ts, g)])
    db.commit()


def margin(e, *groups):
    e = pd.Series(np.asarray(e))
    return 1.96 * np.sqrt(max((e.groupby(np.asarray(g)).sum()**2).sum() for g in groups))


def marks(db):
    """How good were the guesses? Moves of the best fifth minus the worst fifth, in cents."""
    d, out = load(db), []
    g = pd.read_sql("select m, ts, hours, move as guessed, lessons from guess", db)
    for h in HOURS:
        x = moves(d, h) if len(d) else pd.DataFrame()
        row = dict(hours=h, watched=len(d), lessons=len(x), marked=0, edge=None, margin=None, right=None)
        if len(x) and len(g):
            z = x.merge(g[g.hours == h], on=["m", "ts"])
            if len(z) >= 200:
                r = z.groupby("ts").guessed.rank(pct=True)
                top, low = z[r > .8], z[r <= .2]
                if len(top) and len(low):
                    e = pd.concat([(top["move"] - top["move"].mean()) / len(top), -(low["move"] - low["move"].mean()) / len(low)])
                    who = z.loc[e.index]
                    moved = z[z["move"].abs() > 1e-9]
                    row.update(marked=len(z), edge=top["move"].mean() - low["move"].mean(), margin=margin(e, who.event_id, who.ts // 86400 if h > 3 else who.ts),
                               right=(np.sign(moved["move"]) == np.sign(moved.guessed)).mean() if len(moved) else None)
        out.append(row)
    return out


def words(rows):
    out = []
    for r in rows:
        if r["marked"]:
            v = "a real sign of skill" if r["edge"] > r["margin"] else "no clear skill yet"
            out.append(f"{r['hours']} hours ahead: {r['marked']:,} guesses marked, {r['right']:.0%} right direction when the price moved, best minus worst guesses {r['edge']:+.2f}¢ ± {r['margin']:.2f} ({v})")
        else:
            out.append(f"{r['hours']} hours ahead: {r['lessons']:,} price moves collected, guesses not marked yet")
    return out
