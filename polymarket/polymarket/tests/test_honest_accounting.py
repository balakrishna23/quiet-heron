"""Practice fills, wallet-ranking fees, the edge check and the losing-streak stop."""
import random

import pytest

from agents.polymarket import polymarket_risk as risk
from agents.polymarket import polymarket_strategy as strategy
from agents.polymarket.polymarket_copytrade_paper_fill import simulate_buy


def test_bid_below_the_market_does_not_fill():
    assert simulate_buy([(0.50, 1000)], limit=0.40, usd=10) is None


@pytest.mark.parametrize("asks", [None, [], [(0.50, 5)]])
def test_missing_or_thin_book_does_not_fill(asks):
    assert simulate_buy(asks, limit=0.55, usd=10) is None


def test_fill_pays_the_book_and_the_fee():
    f = simulate_buy([(0.52, 1000), (0.50, 10)], limit=0.55, usd=10.2, rate=0.05)
    assert f["shares"] == pytest.approx(20)                       # 10 @ .50, 10 @ .52
    assert f["avg_price"] == pytest.approx(0.51)
    assert f["fee"] == pytest.approx(10 * .05 * .25 + 10 * .05 * .52 * .48)
    assert f["cost"] == pytest.approx(10.2 + f["fee"])


def test_edge_is_measured_against_the_price():
    dear, cheap = {"best_bid": 0.74, "best_ask": 0.76}, {"best_bid": 0.39, "best_ask": 0.40}
    assert strategy.gate_edge(0.60, dear)[0] is False             # 60% chance, costs 76c
    assert strategy.gate_edge(0.55, cheap)[0] is True             # 55% chance, costs 40c
    assert strategy.gate_edge(0.40, dear)[0] is True              # DOWN: 60% chance, costs ~25c
    assert strategy.gate_edge(0.40, cheap)[0] is False            # DOWN: 60% chance, costs ~61c


def test_losing_stop_spares_a_real_edge_but_catches_a_losing_run():
    rng = random.Random(1)

    def halted(p):
        runs = [[1.0 if rng.random() < p else -1.0 for _ in range(50)] for _ in range(1000)]
        return sum(risk.apply_sharpe_degradation({"recent_pnls": r}) for r in runs) / 1000

    assert halted(0.61) < 0.10
    assert halted(0.40) > 0.80
