"""
polymarket_drift.py — Drift detection for auto-retrain trigger.

Two detectors:
    1. Page-Hinkley on prediction error rate (concept drift)
    2. KS-test on feature distributions vs training reference (covariate shift)

Wires into main loop: replaces fixed `RETRAIN_EVERY_N_OUTCOMES=50` with
adaptive trigger.

CLI:
    python3 -m agents.polymarket.polymarket_drift --check
    python3 -m agents.polymarket.polymarket_drift --fit-reference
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
    from agents.polymarket import polymarket_features as ft
    from agents.polymarket import polymarket_model as model_mod

log = logging.getLogger("drift")

REF_PATH = Path(__file__).parent / "data" / "drift_reference.pkl"
KS_THRESHOLD = 0.15      # KS statistic threshold; > this = drift
KS_FEATURES_MIN = 3      # need this many features above threshold
PH_THRESHOLD = 30.0      # Page-Hinkley alarm threshold
PH_DELTA = 0.005         # PH magnitude tolerance


def _load_labeled_rows(st: Store, limit: int | None = None):
    rows = st.decisions_for_training(since_ts=0)
    out = []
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
        out.append({"features": feats, "context": ctx, "actual_up": actual_up,
                    "ts": r["ts"]})
    out.sort(key=lambda r: r["ts"])
    if limit:
        out = out[-limit:]
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Reference distribution snapshot
# ─────────────────────────────────────────────────────────────────────────────
def fit_reference(save: bool = True) -> dict:
    """Snapshot training-time feature distribution as reference for KS test."""
    import numpy as np
    st = Store()
    rows = _load_labeled_rows(st)
    feature_names = model_mod._default_feature_names()
    # Stack feature vectors (numeric only)
    cols: dict[str, list] = {n: [] for n in feature_names}
    for r in rows:
        vec = ft.to_model_vector(r["features"], r["context"])
        for n in feature_names:
            cols[n].append(float(vec.get(n, 0.0)))
    ref = {n: np.array(v) for n, v in cols.items()}
    if save:
        REF_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(REF_PATH, "wb") as f:
            pickle.dump({"reference": ref, "n": len(rows),
                         "fitted_at": int(time.time())}, f)
        log.info("saved drift reference (%d rows, %d features)",
                 len(rows), len(feature_names))
    return {"n_rows": len(rows), "n_features": len(feature_names)}


def _load_reference():
    if not REF_PATH.exists():
        return None
    try:
        with open(REF_PATH, "rb") as f:
            return pickle.load(f)
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Covariate-shift via KS test
# ─────────────────────────────────────────────────────────────────────────────
def check_covariate_drift(recent_window_n: int = 200) -> dict:
    """Compare last N rows vs reference via KS test per feature."""
    import numpy as np
    from scipy.stats import ks_2samp

    ref_d = _load_reference()
    if ref_d is None:
        return {"drift_detected": False, "reason": "no_reference"}
    ref = ref_d["reference"]

    st = Store()
    rows = _load_labeled_rows(st, limit=recent_window_n)
    if len(rows) < 50:
        return {"drift_detected": False, "reason": f"too_few_recent ({len(rows)})"}

    feature_names = model_mod._default_feature_names()
    drifted = []
    stats = {}
    for n in feature_names:
        recent = [float(ft.to_model_vector(r["features"], r["context"]).get(n, 0.0))
                  for r in rows]
        if n not in ref or len(set(ref[n])) < 2 or len(set(recent)) < 2:
            continue
        try:
            ks_stat, p_val = ks_2samp(ref[n], recent)
            stats[n] = {"ks": round(float(ks_stat), 4), "p": round(float(p_val), 4)}
            if ks_stat > KS_THRESHOLD and p_val < 0.05:
                drifted.append(n)
        except Exception:
            continue

    drift_detected = len(drifted) >= KS_FEATURES_MIN
    return {
        "drift_detected": drift_detected,
        "n_recent": len(rows),
        "n_drifted_features": len(drifted),
        "drifted_features": drifted[:10],
        "stats": stats,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Concept drift via Page-Hinkley
# ─────────────────────────────────────────────────────────────────────────────
def check_concept_drift(window_n: int = 100) -> dict:
    """Check if recent prediction error rate diverged from baseline.
    Uses river PageHinkley with threshold PH_THRESHOLD."""
    from river import drift

    mdl = model_mod.load_latest()
    if mdl is None:
        return {"drift_detected": False, "reason": "no_model"}

    st = Store()
    rows = _load_labeled_rows(st, limit=window_n)
    if len(rows) < 30:
        return {"drift_detected": False, "reason": f"too_few ({len(rows)})"}

    ph = drift.PageHinkley(threshold=PH_THRESHOLD, delta=PH_DELTA, min_instances=20)
    errors = []
    alarms = 0
    last_alarm_idx = -1
    for i, r in enumerate(rows):
        vec = ft.to_model_vector(r["features"], r["context"])
        p = mdl.predict_proba_up(vec)
        err = abs(p - r["actual_up"])
        errors.append(err)
        ph.update(err)
        if ph.drift_detected:
            alarms += 1
            last_alarm_idx = i

    return {
        "drift_detected": alarms > 0,
        "n_window": len(rows),
        "n_alarms": alarms,
        "last_alarm_at": last_alarm_idx,
        "mean_error": round(sum(errors) / len(errors), 4) if errors else None,
    }


def check_all() -> dict:
    """Run both drift checks. Returns combined status."""
    cov = check_covariate_drift()
    conc = check_concept_drift()
    return {
        "covariate_drift": cov,
        "concept_drift": conc,
        "should_retrain": cov.get("drift_detected") or conc.get("drift_detected"),
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--fit-reference", action="store_true",
                    help="Snapshot current training-data distribution as reference")
    ap.add_argument("--check", action="store_true", help="Check for drift")
    args = ap.parse_args()
    if args.fit_reference:
        print(json.dumps(fit_reference(), indent=2))
    if args.check:
        print(json.dumps(check_all(), indent=2))
    if not args.fit_reference and not args.check:
        print("Specify --fit-reference or --check")


if __name__ == "__main__":
    main()
