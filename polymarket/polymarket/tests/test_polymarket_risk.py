"""Unit tests for risk.py — sizing, drawdown, streak."""

from __future__ import annotations

import time

from agents.polymarket import polymarket_risk as risk


def test_kelly_zero_no_edge():
    # p=0.5 at price=0.5 => no edge
    assert risk.kelly_size(0.5, 0.5, 100.0) == 0.0


def test_kelly_positive_with_edge():
    # p=0.60 at price=0.50 — should give positive stake
    s = risk.kelly_size(0.60, 0.50, 100.0)
    assert s >= risk.BET_MIN
    assert s <= risk.BET_MAX


def test_kelly_caps_at_max():
    # huge edge — should clamp
    s = risk.kelly_size(0.99, 0.10, 10000.0)
    assert s <= risk.BET_MAX


def test_kelly_below_min_returns_zero():
    # Tiny balance + small edge → below floor
    s = risk.kelly_size(0.51, 0.50, 1.0)
    assert s == 0.0


def test_drawdown_breaker_triggers():
    state = {"starting_bankroll": 100.0, "bankroll": 70.0}
    assert risk.apply_drawdown_breaker(state) is True


def test_drawdown_breaker_clear():
    state = {"starting_bankroll": 100.0, "bankroll": 95.0}
    assert risk.apply_drawdown_breaker(state) is False


def test_should_halt_loss_streak():
    state = {"loss_streak": 3, "bankroll": 100, "starting_bankroll": 100}
    halt, reason = risk.should_halt(state)
    assert halt is True
    assert "loss_streak" in reason


def test_on_loss_increments_streak():
    s = {"loss_streak": 1, "last_loss_ts_by_asset": {}}
    s = risk.on_loss(s, "BTC")
    assert s["loss_streak"] == 2
    assert "BTC" in s["last_loss_ts_by_asset"]


def test_on_win_resets_streak():
    s = {"loss_streak": 2}
    s = risk.on_win(s)
    assert s["loss_streak"] == 0


def test_asset_cooldown_active():
    s = {"last_loss_ts_by_asset": {"BTC": int(time.time()) - 60}}
    assert risk.asset_cooldown_active(s, "BTC") is True
    assert risk.asset_cooldown_active(s, "ETH") is False
