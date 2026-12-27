"""
polymarket_moe.py — Mixture-of-Experts soft routing over regime specialists.

Replaces hard regime routing (if regime=="flat" use specialist_flat).
A small gating network outputs soft weights over 4 specialists.
Final prediction = weighted sum.

Gating net: 1-layer logistic regression on regime + macro features.
Trained to minimize log-loss of mixed prediction.

CLI:
    python3 -m agents.polymarket.polymarket_moe --train
    python3 -m agents.polymarket.polymarket_moe --predict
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
    from . import polymarket_model as model_mod
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import (
        polymarket_features as ft, polymarket_model as model_mod,
    )

log = logging.getLogger("moe")

MOE_PATH = Path(__file__).parent / "data" / "moe_router.pkl"
REGIMES = ("flat", "chop", "mid", "trend")
# Gating input features — subset of full feature set that signal regime/uncertainty
GATING_FEATURES = [
    "realized_vol", "ofi", "htf_align", "rel_strength_btc",
    "regime_flat", "regime_chop", "regime_mid", "regime_trend",
    "hour_utc",
]


def _load_xy_with_specialist_preds(st: Store) -> tuple:
    """Load training data + cache each specialist's prediction per row."""
    import numpy as np
    base_mdl = model_mod.load_latest()
    if not isinstance(base_mdl, model_mod.RegimeModel):
        raise RuntimeError("MoE requires RegimeModel base — train walkforward --calibrate first")

    rows = st.decisions_for_training(since_ts=0)
    feature_names = model_mod._default_feature_names()
    gating_X = []  # gating-net input
    specialist_p = []  # 4 cols: predictions from each specialist
    y = []

    n_no_specialist = 0
    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        try:
            feats = json.loads(r["features_json"])
            ctx = json.loads(r.get("context_json") or "{}")
        except Exception:
            continue
        won = int(r["won"])
        bet_up = (r.get("direction") == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0

        vec = ft.to_model_vector(feats, ctx)
        # Gating features
        gating_X.append([vec.get(n, 0.0) for n in GATING_FEATURES])
        # Specialist predictions (4-vector)
        sp = []
        for reg in REGIMES:
            spec = base_mdl.regime_models.get(reg)
            if spec is None or spec.booster is None:
                # Fallback to global
                sp.append(base_mdl.global_model.predict_proba_up(vec))
                n_no_specialist += 1
            else:
                sp.append(spec.predict_proba_up(vec))
        specialist_p.append(sp)
        y.append(actual_up)

    if n_no_specialist > 0:
        log.info("  %d rows had missing specialist → fell back to global", n_no_specialist)
    return (np.array(gating_X, dtype=float),
            np.array(specialist_p, dtype=float),
            np.array(y, dtype=int))


def train_moe() -> dict:
    """Train gating network as logistic regression with soft attention."""
    import numpy as np
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import log_loss

    st = Store()
    log.info("loading data + specialist predictions...")
    gating_X, sp, y = _load_xy_with_specialist_preds(st)
    log.info("loaded gating_X=%s specialist_p=%s y=%s", gating_X.shape, sp.shape, y.shape)

    # Approach: train 4-class classifier on which specialist would have been
    # right, using gating features. Then at inference, use predicted class probs
    # as soft weights.
    best_specialist = np.argmin(np.abs(sp - y[:, None]), axis=1)  # which spec was closest
    log.info("specialist distribution: %s",
             {REGIMES[i]: int((best_specialist == i).sum()) for i in range(4)})

    gating_clf = LogisticRegression(
        multi_class="multinomial", max_iter=500, C=1.0,
    )
    gating_clf.fit(gating_X, best_specialist)
    weights = gating_clf.predict_proba(gating_X)

    # Compute training mixed prediction
    mixed_p = np.sum(weights * sp, axis=1)
    mixed_p = np.clip(mixed_p, 1e-7, 1 - 1e-7)
    moe_ll = log_loss(y, mixed_p)

    # Compare to hard routing (best specialist always)
    hard_p = sp[np.arange(len(sp)), best_specialist]
    hard_p = np.clip(hard_p, 1e-7, 1 - 1e-7)
    oracle_ll = log_loss(y, hard_p)

    MOE_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(MOE_PATH, "wb") as f:
        pickle.dump({
            "gating_clf": gating_clf,
            "gating_features": GATING_FEATURES,
            "regimes": list(REGIMES),
            "n_train": len(gating_X),
            "moe_logloss": float(moe_ll),
            "oracle_logloss": float(oracle_ll),
            "trained_at": int(time.time()),
        }, f)
    log.info("saved → %s", MOE_PATH)
    return {
        "n_train": len(gating_X),
        "moe_logloss": round(moe_ll, 4),
        "oracle_logloss": round(oracle_ll, 4),
    }


def predict_moe(features: dict, context: dict) -> float:
    """Soft-weighted MoE prediction. Returns p_up."""
    import numpy as np
    if not MOE_PATH.exists():
        return 0.5
    with open(MOE_PATH, "rb") as f:
        payload = pickle.load(f)

    base_mdl = model_mod.load_latest()
    if not isinstance(base_mdl, model_mod.RegimeModel):
        return base_mdl.predict_proba_up(ft.to_model_vector(features, context)) if base_mdl else 0.5

    vec = ft.to_model_vector(features, context)
    gating_x = np.array([[vec.get(n, 0.0) for n in payload["gating_features"]]])
    weights = payload["gating_clf"].predict_proba(gating_x)[0]
    sp = []
    for reg in payload["regimes"]:
        spec = base_mdl.regime_models.get(reg)
        if spec is None or spec.booster is None:
            sp.append(base_mdl.global_model.predict_proba_up(vec))
        else:
            sp.append(spec.predict_proba_up(vec))
    return float(np.sum(weights * np.array(sp)))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", action="store_true")
    ap.add_argument("--predict", action="store_true")
    args = ap.parse_args()
    if args.train:
        print(json.dumps(train_moe(), indent=2))
    if args.predict:
        st = Store()
        rows = st.decisions_for_training(since_ts=0)
        if rows:
            r = rows[-1]
            feats = json.loads(r["features_json"])
            ctx = json.loads(r.get("context_json") or "{}")
            print(f"p_up_moe = {predict_moe(feats, ctx):.4f}")
    if not args.train and not args.predict:
        print("Specify --train or --predict")


if __name__ == "__main__":
    main()
