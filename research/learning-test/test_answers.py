import sys, pathlib, numpy as np, pandas as pd
sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "slow-market-test"))
import answers, learn


def bets(res, price=.5):
    x = pd.DataFrame(dict(m=[1, 2, 3], ts=[0, 0, 0], e0=[9, 9, 9], px2=[price] * 3, res=res))
    return answers.rows("rule", "official", x, np.array([100., 100., 100.]), pd.Series({1: "a", 2: "b", 3: "c"}))


def test_marks_and_profit():
    b = bets([0., 1., -1.])
    assert list(b.mark) == ["right", "wrong", "waiting"]
    assert list(b.profit) == [97.5, -102.5, 0.]


def test_answers_fill_in_and_corrections_are_counted_but_the_bet_never_changes():
    book = answers.merge_book(None, bets([-1., 1., -1.]), "d1")
    book = answers.merge_book(book, bets([0., 1., -1.], price=.6), "d2")
    one = book.set_index("m").loc[1]
    assert (one.price, one.mark, one.profit, one.answered_on, one.times_corrected) == (.5, "right", 97.5, "d2", 0)
    book = answers.merge_book(book, bets([1., 1., -1.]), "d3").set_index("m")
    assert (book.at[1, "mark"], book.at[1, "profit"], book.at[1, "times_corrected"]) == ("wrong", -102.5, 1)
    assert book.at[2, "times_corrected"] == 0


def test_new_bets_are_added():
    b = bets([0., 1., -1.])
    book = answers.merge_book(answers.merge_book(None, b[b.m < 3], "d1"), b, "d2").set_index("m")
    assert len(book) == 3 and book.at[3, "first_recorded"] == "d2" and book.at[3, "group"] == "official"


def test_a_model_never_judges_bets_from_before_it_was_made():
    d = pd.DataFrame(dict(m=[1, 2], ts=[100, 300], c0=[0, 0], px2=[.6, .6], left=[50., 50.], age=[5., 5.], n=[3, 3], band=3, lt=2))
    for k in learn.TOPICS:
        d[k] = 0.
    b = np.zeros(learn.features(d).shape[1]); b[0] = 1.
    got = answers.learner_bets(d, [dict(name="x", made=200, b=b.tolist())], 0, 10)
    assert list(got.m) == [2]
