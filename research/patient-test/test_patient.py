import numpy as np, pandas as pd, extract


def test_keeps_only_trades_that_hand_us_a_no():
    a = np.array
    # signal at t=0: buy Yes at .4 | sell No at .58 | buy No (wrong side) | sell Yes (wrong side) | too early | too late | other market
    x = extract.keep(a([5] * 6 + [6]), a([100, 100, 100, 100, 30, 15 * 86400, 100]), a([.4, .58, .6, .4, .4, .4, .4]), a([10.] * 7),
                     a([True, False, True, False, True, True, True]), a([True, False, False, True, True, True, True]), a([5]), a([0]))
    assert list(x.no.round(2)) == [.6, .58] and list(x.usd.round(2)) == [6., 5.8]


def test_fills_and_score():
    import analyse
    c = pd.DataFrame(dict(m=[1, 2], ts=[0, 0], px2=[.62, .62], res=[0., 1.], event_id=["a", "b"], week=[1, 1]))
    x = pd.DataFrame(dict(m=[1, 1, 1, 2], ts=[100, 200, 5 * 86400, 100], no=[.60, .59, .50, .58], usd=[60., 59., 5000., 5800.]))
    assert list(analyse.filled(c, x, 2, 3, True).round(6)) == [.25 * 100 * .60, 100]          # only the trade below 60c counts
    assert list(analyse.filled(c, x, 2, 3, False).round(6)) == [.25 * 200 * .60, 100]         # trades at 60c count too
    assert analyse.filled(c, x, 2, 14, True)[0] == 100                                        # the late big trade is reached in 14 days
    many = pd.concat([c] * 20, ignore_index=True)
    r = analyse.score(many, np.full(40, 50.), 2)
    assert abs(r[0] - 100 * (.5 / .60 - 1)) < 1e-9 and r[2] == 2000
