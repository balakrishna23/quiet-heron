"""
polymarket_quantile.py — Quantile regression for risk-aware sizing.

Trains 3 XGBoost models on log-return target at quantiles {0.25, 0.50, 0.75}.
Output: predicted return distribution → Kelly adjustment by tail width.

How it improves sizing:
    P25 high + P75 high → low variance, confident UP → larger Kelly
    P25 low + P75 high  → high variance, uncertain → smaller Kelly
    All quantiles near 0 → no edge → SKIP

CLI:
    python3 -m agents.polymarket.polymarket_quantile --train
    python3 -m agents.polymarket.polymarket_quantile --predict
"""

from __future__ import annotations

import argparse
import json
import logging
import pickle
import sys
import time
from pathlib import Path

try:
    from .polymarket_store import Store
    from . import polymarket_features as ft
    from . import polymarket_feed as feed
    from . import polymarket_model as model_mod
    from .polymarket_constants import ASSET_TO_BINANCE, tf_seconds
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import (
        polymarket_features as ft, polymarket_feed as feed,
        polymarket_model as model_mod,
    )
    from agents.polymarket.polymarket_constants import (
        ASSET_TO_BINANCE, tf_seconds,
    )

log = logging.getLogger("quantile")

QUANTILES = (0.25, 0.50, 0.75)
QMODEL_PATH = Path(__file__).parent / "data" / "quantile_models.pkl"


def _build_xy_with_returns(st: Store) -> tuple:
    """Load training data with log-return target instead of binary."""
    import numpy as np
    feature_names = model_mod._default_feature_names()
    rows = st.decisions_for_training(since_ts=0)

    X, y = [], []
    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        try:
            feats = json.loads(r["features_json"])
            ctx = json.loads(r.get("context_json") or "{}")
        except Exception:
            continue
        # For training labels, use signed binary as proxy log-return:
        # +1 if UP won, -1 if DOWN won (rough proxy until we re-fetch klines)
        won = int(r["won"])
        bet_up = (r.get("direction") == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
        # Encode as signed: +1=UP_realized, -1=DOWN_realized
        signed_return = 1.0 if actual_up else -1.0
        vec = ft.to_model_vector(feats, ctx)
        X.append([vec.get(n, 0.0) for n in feature_names])
        y.append(signed_return)
    return np.array(X, dtype=float), np.array(y, dtype=float), feature_names


def train_quantile_models() -> dict:
    """Train 3 XGBoost models for quantiles 0.25/0.50/0.75."""
    import numpy as np
    import xgboost as xgb

    st = Store()
    X, y, feature_names = _build_xy_with_returns(st)
    log.info("loaded %d rows", len(X))
    if len(X) < 500:
        raise RuntimeError(f"too few rows ({len(X)})")

    models = {}
    for q in QUANTILES:
        log.info("training quantile %.2f...", q)
        # XGBoost native quantile objective (1.7+)
        clf = xgb.XGBRegressor(
            objective="reg:quantileerror",
            quantile_alpha=q,
            n_estimators=200, max_depth=4, learning_rate=0.05,
            subsample=0.8, colsample_bytree=0.8,
            tree_method="hist", verbosity=0,
        )
        clf.fit(X, y)
        models[q] = clf

    QMODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(QMODEL_PATH, "wb") as f:
        pickle.dump({
            "models": models,
            "feature_names": feature_names,
            "n_train": len(X),
            "trained_at": int(time.time()),
        }, f)
    log.info("saved → %s", QMODEL_PATH)
    return {"n_train": len(X), "quantiles": list(QUANTILES)}


def load_quantile_models() -> dict | None:
    if not QMODEL_PATH.exists():
        return None
    try:
        with open(QMODEL_PATH, "rb") as f:
            return pickle.load(f)
    except Exception:
        return None


def predict_quantiles(features: dict, context: dict) -> dict:
    """Returns {q25, q50, q75, spread, confidence_mult} for sizing."""
    payload = load_quantile_models()
    if payload is None:
        return {"q25": 0, "q50": 0, "q75": 0, "spread": 1.0, "confidence_mult": 1.0}
    import numpy as np
    vec = ft.to_model_vector(features, context)
    x = np.array([[vec.get(n, 0.0) for n in payload["feature_names"]]], dtype=float)
    out = {}
    for q in QUANTILES:
        m = payload["models"][q]
        out[f"q{int(q*100):02d}"] = float(m.predict(x)[0])
    spread = abs(out["q75"] - out["q25"])
    # Tighter spread + same-sign quantiles = confidence boost
    same_sign = (out["q25"] * out["q75"]) > 0
    confidence_mult = 1.0
    if same_sign:
        confidence_mult = max(0.5, min(2.0, 1.0 / (spread + 0.5)))
    out["spread"] = round(spread, 4)
    out["confidence_mult"] = round(confidence_mult, 3)
    return out


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", action="store_true")
    ap.add_argument("--predict", action="store_true",
                    help="Smoke-test predict on first training row")
    args = ap.parse_args()
    if args.train:
        print(json.dumps(train_quantile_models(), indent=2))
    if args.predict:
        st = Store()
        rows = st.decisions_for_training(since_ts=0)
        if not rows:
            print("no rows")
            return
        r = rows[-1]
        feats = json.loads(r["features_json"])
        ctx = json.loads(r.get("context_json") or "{}")
        print(json.dumps(predict_quantiles(feats, ctx), indent=2))
    if not args.train and not args.predict:
        print("Specify --train or --predict")


if __name__ == "__main__":
    main()
