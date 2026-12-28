import numpy as np, scan


def test_bundle_buys_only_while_it_pays():
    s, c, w = scan.bundle([[(.40, 10), (.60, 100)], [(.50, 30)]], [0, 0])        # .90 a set for 10 sets, then 1.10
    assert np.allclose([s, c, w], [10, 9, 1])


def test_fees_can_remove_the_profit():
    assert scan.bundle([[(.50, 10)], [(.49, 10)]], [.05, .05])[0] == 0 and scan.bundle([[(.50, 10)], [(.49, 10)]], [0, 0])[2] > 0


def test_three_answers_pay_two_dollars():
    assert np.allclose(scan.bundle([[(.60, 5)], [(.60, 7)], [(.70, 9)]], [0, 0, 0]), [5, 9.5, .5])
