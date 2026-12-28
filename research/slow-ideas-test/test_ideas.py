import numpy as np, pandas as pd, ideas
DAY = 86400


def rows(*r):
    """(market, event, day, yes-side, price)"""
    d = pd.DataFrame(r, columns=["m", "ev", "day", "t1", "px"]).assign(several=True, deadline=False, politics=True, sport=True, res=0., c0=0, e0=100 * DAY)
    d["ts"], d["px2"] = d.day * DAY + 60, d.px
    return ideas.prepare(ideas.previous(d))


def test_move_uses_the_same_outcome_and_at_most_three_days():
    d = rows((1, 1, 5, True, .50), (1, 1, 6, True, .30), (1, 1, 12, True, .60), (1, 1, 12, False, .40)).set_index(["day", "t1"]).move
    assert np.isclose(d[(6, True)], -.20) and np.isnan(d[(12, True)]) and np.isnan(d[(12, False)]) and np.isnan(d[(5, True)])


def test_total_never_uses_the_same_day():
    d = rows((1, 1, 5, True, .50), (2, 1, 5, True, .30), (3, 1, 5, False, .60), (1, 1, 6, True, .20), (2, 1, 6, True, .70), (1, 1, 7, True, .20))
    a = d[(d.m == 1) & (d.day == 6)].iloc[0]
    assert np.isclose(a.total, 1.20) and a.known == 3 and a["first"] == 1 and a.second == 3
    b = d[(d.m == 1) & (d.day == 7)].iloc[0]                      # day 6 prices for 1 and 2, day 5 for 3
    assert np.isclose(b.total, .20 + .70 + .40) and b["first"] == 2
    assert np.isnan(d[d.day == 5].total).all()


def test_changing_the_future_changes_nothing_now():
    past = [(1, 1, 5, True, .50), (2, 1, 5, True, .30), (3, 1, 5, True, .40), (1, 1, 6, True, .30)]
    cols = ["move", "total", "known", "first", "second", "first_p", "second_p", "px2"]
    a = rows(*past); b = rows(*past, (2, 1, 6, True, .90), (3, 1, 7, True, .10), (1, 1, 8, True, .88))
    pd.testing.assert_frame_equal(a[a.day <= 6].sort_values(["day", "m"])[cols].reset_index(drop=True), b[(b.day <= 6) & ~((b.day == 6) & (b.m == 2))].sort_values(["day", "m"])[cols].reset_index(drop=True))


def test_profit_and_picks():
    d = rows((1, 1, 5, True, .50), (1, 1, 6, True, .40), (1, 1, 5, False, .50), (1, 1, 6, False, .60))
    no = d[(d.day == 6) & ~d.t1].iloc[0]
    assert np.isclose(no.roi, 1 / .6 - 1 - .05 * .4) and no.main                 # "No" won
    v = dict(tactic="bounce", several=True, yes=True, size=.10, long=True)
    assert len(ideas.pick(d, v)) == 1 and len(ideas.pick(d, v | dict(size=.20))) == 0 and len(ideas.pick(d, v | dict(tactic="follow", yes=False))) == 1


def test_there_are_46_versions_and_deadlines_are_recognised():
    assert len(list(ideas.versions())) == 46
    s = pd.Series(["will x resign by june 30?", "will it launch before 2027?", "ceasefire by end of march?", "will the film by nolan win?", "who will stand by him?", "will it pass by q3?"])
    assert s.str.contains(ideas.DEADLINE, regex=True).tolist() == [True, True, True, False, False, True]


def test_favourite_takes_either_side_once():
    d = rows((1, 1, 5, True, .30), (1, 1, 5, False, .70), (1, 1, 6, False, .72), (2, 2, 5, True, .65))
    v = dict(tactic="favourite", group="politics", lo=.60, hi=.75, long=True)
    x = ideas.pick(d, v).set_index("m").t1
    assert x.to_dict() == {1: False, 2: True} and len(ideas.pick(d, v | dict(group="sport"))) == 0 and len(list(ideas.favourites())) == 8
