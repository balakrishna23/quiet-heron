import sqlite3, numpy as np, pandas as pd, watch


def world(skill, days=4, n=250, seed=1):
    """Fake live markets looked at hourly. With skill, sports questions drift up."""
    g, db = np.random.default_rng(seed), sqlite3.connect(":memory:")
    db.executescript(watch.SQL)
    p, sport = g.uniform(.5, .75, n), np.arange(n) % 2 == 0
    t0 = 1_800_000_000.
    for h in range(24 * days):
        now = t0 + h * 3600
        ms = [dict(m=i, question="Will A win the league?" if sport[i] else "Will it rain?", event_id=str(i), bid=1 - p[i] - .01, ask=1 - p[i] + .01, open=True, outcomes="x",
                   c0=t0 - 9 * 86400, e0=t0 + 90 * 86400, volume=1000.) for i in range(n)]
        watch.record(db, ms, now)
        watch.study(db, now)
        p = np.clip(p + g.normal(0, .003, n) + (skill * .0008 * np.where(sport, 1, -1)), .41, .84)
    return db


def test_finds_real_drift_and_not_noise():
    good, none = watch.marks(world(1))[0], watch.marks(world(0))[0]
    assert good["marked"] > 1000 and good["edge"] > good["margin"]
    assert none["marked"] > 1000 and abs(none["edge"]) < 2 * none["margin"]


def test_a_guess_never_uses_moves_that_finished_later():
    db = world(1, days=1)
    d = watch.load(db)
    for ts, lessons in db.execute("select distinct ts, lessons from guess where hours=3"):
        x = watch.moves(d[d.ts <= ts], 3)
        assert len(x) == lessons and x.ts1.max() <= ts
    assert watch.words(watch.marks(db))


def test_no_is_the_mirror_of_yes():
    db = sqlite3.connect(":memory:"); db.executescript(watch.SQL)
    m = dict(m=1, question="q", event_id="1", bid=.35, ask=.38, open=True, outcomes="x", c0=0., e0=1e9, volume=1.)
    assert watch.record(db, [m, m | dict(m=2, bid=.05, ask=.06)], 2e5) == 1
    b, a = db.execute("select bid, ask from seen").fetchone()
    assert abs(b - .62) < 1e-9 and abs(a - .65) < 1e-9
