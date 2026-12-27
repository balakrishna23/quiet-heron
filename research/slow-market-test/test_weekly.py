import pandas as pd, pytest, weekly


def test_totals_and_open_value():
    b = pd.DataFrame(dict(m=[1, 2, 3], price=[.5, .5, .6], spent=[100., 40., 60.], status=["finished", "finished", "open"],
                          profit=[97.5, -41., 0.]))
    _, s = weekly.summarise(b, pd.Series({1: 1., 2: 0., 3: .66}))
    assert (s["signals"], s["finished"], s["won"], s["open"]) == (3, 2, 1, 1)
    assert s["spent_done"] == 140 and s["profit_done"] == pytest.approx(56.5)
    assert s["paper_open"] == pytest.approx(60 * .66 / .6 - 60 - 60 * .05 * .4)      # +10% price move, less the fee


def test_groups_do_not_overlap():
    assert weekly.GROUPS["warm-up"][1] == weekly.GROUPS["official"][0] == "2026-12-24"
