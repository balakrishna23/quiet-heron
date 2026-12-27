"""Code paths that used to crash the moment they were needed."""
import numpy as np
import pandas as pd
import pytest

from agents.polymarket import perp_constants, perp_fbb, polymarket_markov


def test_stock_entry_signal_has_a_target():
    row = dict(stage="BULL ENTR", c=100.0, basis=99.0, dev=2.0, upper_full=101.0, lower_full=97.0,
               upper_618=100.2, lower_618=97.8, shortBxRaw=0.0, longBx=1.0, inSmartZone=True, inBearZone=False)
    signal = perp_fbb.signal(pd.DataFrame([row, row]))
    assert signal["action"] == "ENTER"
    assert signal["target_dist"] == pytest.approx(signal["stop_dist"] * perp_constants.R_MULTIPLE)


def test_price_history_vote_can_be_called_the_way_conviction_calls_it():
    prices = list(np.clip(0.5 + np.cumsum(np.random.default_rng(1).normal(0, 0.01, 200)), 0.05, 0.95))
    assert "side" in polymarket_markov.markov_edge(prices, prices[-1], steps_to_expiry=10)
