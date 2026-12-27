"""Unit tests for model.py — version hashing + null prediction."""

from __future__ import annotations

from agents.polymarket import polymarket_model as model_mod


def test_empty_model_predicts_neutral():
    m = model_mod.empty_model()
    assert m.booster is None
    p = m.predict_proba_up({})
    assert p == 0.5


def test_version_hash_deterministic():
    feats = ["a", "b", "c"]
    p = {"max_depth": 3}
    assert model_mod.version_hash(feats, p) == model_mod.version_hash(feats, p)


def test_version_hash_changes_with_params():
    feats = ["a", "b"]
    h1 = model_mod.version_hash(feats, {"max_depth": 3})
    h2 = model_mod.version_hash(feats, {"max_depth": 4})
    assert h1 != h2


def test_predict_returns_dict():
    m = model_mod.empty_model()
    out = model_mod.predict(m, {}, {"asset": "BTC", "tf": "15m"})
    assert "p_up" in out
    assert "edge" in out
    assert "version" in out
    assert out["p_up"] == 0.5
    assert out["edge"] == 0.0


def test_default_feature_names_complete():
    names = model_mod._default_feature_names()
    # 37 numeric + 4 regime + 3 asset + 2 tf + 1 hour = 47
    assert len(names) == 47
    assert "spot_perp_basis" in names
    assert "funding_divergence" in names
    assert "top_trader_lsr" in names
    assert "liquidation_imbalance" in names
    assert "hl_book_imbalance" in names
    assert "hl_taker_flow" in names
    assert "regime_flat" in names
    assert "asset_BTC" in names
    # new HTF / book / poly features
    assert "htf_rsi" in names
    assert "htf_macd" in names
    assert "htf_bb_pos" in names
    assert "book_depth_ratio" in names
    assert "book_wall" in names
    assert "poly_implied_p" in names
    assert "poly_spread_pct" in names
