import numpy as np, pandas as pd, sell
DAY = 86400
B = pd.DataFrame(dict(m=[1, 2], ts=[0, 0], px2=[.60, .60], res=[0., 1.], ev=[1, 2], week=[1, 1], c0=0, e0=90 * DAY, roi=[1 / .6 - 1 - .05 * .4, -1 - .05 * .4]))


def tape(*r):
    """(market, day, yes-side, first price, next price)"""
    return pd.DataFrame(r, columns=["m", "day", "t1", "px", "px2"]).assign(ts=lambda d: d.day * DAY + 100)


T = tape((1, 3, True, .30, .30), (1, 8, True, .10, .10), (1, 40, False, .99, .99), (2, 5, True, .65, .65), (2, 9, True, .80, .80), (2, 50, True, .99, .99))


def test_holding_keeps_the_studys_profit():
    x = sell.sell(B, T, ("price", 9.))
    assert not x.sold.any() and np.allclose(x.roi, B.roi) and np.allclose(x.days, [40, 50], atol=.01)


def test_sells_at_the_price_a_seller_got_with_both_fees():
    x = sell.sell(B, T, ("days", 7)).set_index("m")
    assert x.sold.all() and np.allclose(x.days, [8, 9], atol=.01)
    assert np.isclose(x.roi[1], (.90 - .05 * .9 * .1 - .60 - .05 * .6 * .4) / .60) and np.isclose(x.roi[2], (.20 - .05 * .2 * .8 - .60 - .05 * .6 * .4) / .60)


def test_price_and_loss_rules():
    assert sell.sell(B, T, ("price", .90)).sold.tolist() == [True, False] and sell.sell(B, T, ("price", .95)).sold.sum() == 0
    x = sell.sell(B, T, ("loss", .20)).set_index("m")
    assert x.sold.tolist() == [False, True] and np.isclose(x.days[2], 5, atol=.01)


def test_waits_a_day_when_the_next_buyer_pays_much_less():
    t = tape((1, 8, True, .10, .15), (1, 9, True, .12, .12), (1, 40, False, .99, .99))
    x = sell.sell(B[:1], t, ("days", 7))
    assert np.isclose(x.days[0], 9, atol=.01) and np.isclose(x["bid"][0], .88)
