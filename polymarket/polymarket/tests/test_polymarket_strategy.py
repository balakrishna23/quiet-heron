"""Unit tests for strategy.py — gates and decide()."""

from __future__ import annotations

from agents.polymarket import polymarket_model as model_mod
from agents.polymarket import polymarket_strategy as strategy


def _baseline_market_ctx(**over):
    base = {
        "asset": "BTC", "tf": "15m", "hour_utc": 12,
        "best_bid": 0.50, "best_ask": 0.52,
    }
    base.update(over)
    return base


def _baseline_state(**over):
    s = {
        "daily_trade_count": 0,
        "loss_streak": 0,
        "bankroll": 6.0,
        "starting_bankroll": 6.0,
        "halt_until_ts": 0,
        "last_loss_ts_by_asset": {},
        "open_positions": [],
    }
    s.update(over)
    return s


def test_decide_skips_when_news_blackout():
    m = model_mod.empty_model()
    feats = {"news_blackout": 1.0, "regime": "chop"}
    d = strategy.decide(feats, m, _baseline_state(), _baseline_market_ctx())
    assert d.action == "SKIP"
    assert "news_blackout" in d.reason or "news" in ",".join(d.gates_failed)


def test_decide_skips_low_edge():
    """Empty model returns p=0.5 so edge=0 — should fail edge gate."""
    m = model_mod.empty_model()
    feats = {"regime": "chop", "news_blackout": 0.0}
    d = strategy.decide(feats, m, _baseline_state(), _baseline_market_ctx())
    assert d.action == "SKIP"


def test_decide_skips_wide_spread():
    m = model_mod.empty_model()
    feats = {"regime": "chop"}
    ctx = _baseline_market_ctx(best_bid=0.40, best_ask=0.60)  # 20c spread
    d = strategy.decide(feats, m, _baseline_state(), ctx)
    assert d.action == "SKIP"
    assert any("spread" in g for g in d.gates_failed)


def test_decide_skips_flat_regime():
    m = model_mod.empty_model()
    feats = {"regime": "flat"}
    d = strategy.decide(feats, m, _baseline_state(), _baseline_market_ctx())
    assert d.action == "SKIP"


def test_gate_correlation_blocks_when_max_open():
    state = _baseline_state(open_positions=[
        {"direction": "UP"}, {"direction": "UP"}, {"direction": "DOWN"},
    ])
    ok, msg = strategy.gate_correlation(state, "UP")
    assert ok is False


def test_gate_daily_cap():
    state = _baseline_state(daily_trade_count=strategy.DAILY_TRADE_CAP)
    ok, _ = strategy.gate_daily_cap(state)
    assert ok is False
