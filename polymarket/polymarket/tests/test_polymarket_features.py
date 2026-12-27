"""Unit tests for features.py — each signal is testable in isolation."""

from __future__ import annotations

import math

from agents.polymarket import polymarket_features as ft


def _synthetic_klines(n: int = 100, trend: float = 0.0, base: float = 100.0):
    """Generate deterministic klines with linear trend + sine wiggle."""
    out = []
    for i in range(n):
        c = base + trend * i + math.sin(i / 5) * 0.5
        o = c - 0.1
        h = c + 0.3
        l = c - 0.3
        out.append({
            "open_time": 1_700_000_000 + i * 900,
            "close_time": 1_700_000_000 + (i + 1) * 900,
            "open": o, "high": h, "low": l, "close": c,
            "volume": 100.0, "taker_buy_volume": 55.0,
        })
    return out


def test_bb_revert_centered():
    """BB revert near 0 when no trend."""
    k = _synthetic_klines(50, trend=0.0)
    v = ft.bb_revert(k, {})
    assert v is not None
    assert abs(v) < 2.0


def test_vwap_fade_returns_float():
    k = _synthetic_klines(50, trend=0.01)
    v = ft.vwap_fade(k, {})
    assert isinstance(v, float)


def test_regime_categorical():
    k = _synthetic_klines(50, trend=0.0)
    r = ft.regime(k, {})
    assert r in {"flat", "chop", "mid", "trend", None}


def test_rsi_div_handles_short_input():
    """rsi_div should return None for insufficient data."""
    assert ft.rsi_div([], {}) is None
    assert ft.rsi_div(_synthetic_klines(5), {}) is None


def test_compute_all_returns_all_feature_names():
    k = _synthetic_klines(60, trend=0.01)
    feats = ft.compute_all(k, {})
    assert set(feats.keys()) == set(ft.FEATURE_NAMES)
    assert len(feats) == len(ft.FEATURE_NAMES)


def test_to_model_vector_handles_none():
    """None features should encode as 0.0."""
    feats = {n: None for n in ft.FEATURE_NAMES}
    vec = ft.to_model_vector(feats, {"asset": "BTC", "tf": "15m", "hour_utc": 12})
    # 14 numeric base feats + 4 regime onehots + 3 asset + 2 tf + hour_utc
    assert "asset_BTC" in vec and vec["asset_BTC"] == 1.0
    assert vec["tf_15m"] == 1.0
    assert vec["hour_utc"] == 12.0
    assert vec["rsi_div"] == 0.0


def test_to_model_vector_encodes_smart_money(monkeypatch):
    # Isolate from runtime_overrides.json (smart_money may be auto-dropped at runtime).
    from agents.polymarket import polymarket_overrides as ovr
    monkeypatch.setattr(ovr, "dropped_features", lambda: [])
    feats = {n: None for n in ft.FEATURE_NAMES}
    feats["smart_money"] = "BULL"
    vec = ft.to_model_vector(feats, {})
    assert vec["smart_money"] == 1.0
    feats["smart_money"] = "BEAR"
    vec = ft.to_model_vector(feats, {})
    assert vec["smart_money"] == -1.0
