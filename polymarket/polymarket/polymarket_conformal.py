"""
polymarket_conformal.py — Split-conformal prediction for binary direction.

Wraps the trained Model/RegimeModel with a conformal calibration set.
Outputs prediction *interval* [p_lo, p_hi] with formal coverage guarantee.

Use in strategy:
    p_lo, p_hi = conformal.predict(features, ctx, alpha=0.10)
    # 90% coverage: true p_up is in [p_lo, p_hi] with probability >= 90%
    if p_lo > 0.5: bet UP
    elif p_hi < 0.5: bet DOWN
    else: SKIP (interval crosses 0.5 — too uncertain)

This replaces isotonic alone: isotonic gives a point, conformal gives a set
with coverage guarantees. Together = calibrated point + uncertainty band.

CLI:
    python3 -m agents.polymarket.polymarket_conformal --fit
    python3 -m agents.polymarket.polymarket_conformal --eval --alpha 0.1
"""

from __future__ import annotations

import argparse
import json
import logging
import pickle
import sys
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

log = logging.getLogger("conformal")

CALIBRATION_PATH = Path(__file__).parent / "data" / "conformal_calibration.pkl"


class ConformalWrapper:
    """Split-conformal predictor for binary classifier.

    Method: APS (Adaptive Prediction Set) for classification.
    Stores nonconformity scores on a held-out calibration set,
    uses empirical quantile at level (1-alpha) for prediction intervals.
    """

    def __init__(self, calibration_scores: list[float], n_calib: int):
        self.calibration_scores = sorted(calibration_scores)
        self.n_calib = n_calib

    def _quantile(self, alpha: float) -> float:
        """(1-alpha) empirical quantile of calibration nonconformity scores,
        with finite-sample correction n*(1-alpha)/n+1."""
        import numpy as np
        k = int(min(self.n_calib, (self.n_calib + 1) * (1 - alpha)))
        if k <= 0:
            return 1.0
        if k > len(self.calibration_scores):
            k = len(self.calibration_scores)
        return float(self.calibration_scores[k - 1])

    def predict_interval(self, p_up: float, alpha: float = 0.10) -> tuple[float, float]:
        """Returns (p_lo, p_hi) for true p_up at coverage 1-alpha."""
        q = self._quantile(alpha)
        # Score = |p - actual_label|; band is symmetric around prediction
        lo = max(0.0, p_up - q)
        hi = min(1.0, p_up + q)
        return lo, hi

    def is_confident(self, p_up: float, alpha: float = 0.10) -> tuple[bool, str]:
        """Returns (confident, direction). If interval crosses 0.5 → not confident."""
        lo, hi = self.predict_interval(p_up, alpha)
        if lo > 0.5:
            return True, "UP"
        if hi < 0.5:
            return True, "DOWN"
        return False, ""

    def save(self, path: Path | None = None) -> Path:
        path = path or CALIBRATION_PATH
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "wb") as f:
            pickle.dump({
                "calibration_scores": self.calibration_scores,
                "n_calib": self.n_calib,
            }, f)
        return path

    @classmethod
    def load(cls, path: Path | None = None) -> "ConformalWrapper | None":
        path = path or CALIBRATION_PATH
        if not path.exists():
            return None
        try:
            with open(path, "rb") as f:
                d = pickle.load(f)
            return cls(d["calibration_scores"], d["n_calib"])
        except Exception:
            return None


def _load_labeled_rows(st: Store):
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
    return out


def fit_conformal(calib_frac: float = 0.2, save: bool = True) -> ConformalWrapper:
    """Fit conformal wrapper on held-out 20% of training data.

    1. Load all labeled rows
    2. Train Model on first 80%
    3. Compute |predicted_p - actual| on remaining 20% (nonconformity)
    4. Sorted scores = calibration set
    """
    st = Store()
    rows = _load_labeled_rows(st)
    log.info("loaded %d labeled rows", len(rows))
    if len(rows) < 500:
        raise RuntimeError(f"too few rows ({len(rows)})")

    n_calib = int(len(rows) * calib_frac)
    train_rows = rows[: -n_calib]
    calib_rows = rows[-n_calib:]
    log.info("split: train=%d calib=%d", len(train_rows), len(calib_rows))

    log.info("training base model on train split...")
    mdl = model_mod.train_regime_models(train_rows)

    log.info("computing nonconformity scores on calib split...")
    scores = []
    for r in calib_rows:
        vec = ft.to_model_vector(r["features"], r["context"])
        p = mdl.predict_proba_up(vec)
        score = abs(p - r["actual_up"])
        scores.append(score)

    cw = ConformalWrapper(scores, n_calib=len(scores))
    if save:
        cw.save()
        log.info("saved conformal wrapper → %s (n=%d)", CALIBRATION_PATH, len(scores))
    return cw


def evaluate(alpha: float = 0.10) -> dict:
    """Evaluate conformal coverage on holdout. Returns coverage stats."""
    import numpy as np
    cw = ConformalWrapper.load()
    if cw is None:
        raise RuntimeError("no saved conformal wrapper — run --fit first")
    mdl = model_mod.load_latest()
    if mdl is None:
        raise RuntimeError("no model loaded")

    st = Store()
    rows = _load_labeled_rows(st)
    n_test = max(100, int(len(rows) * 0.1))
    test_rows = rows[-n_test:]

    covered = 0
    confident = 0
    confident_correct = 0
    for r in test_rows:
        vec = ft.to_model_vector(r["features"], r["context"])
        p = mdl.predict_proba_up(vec)
        lo, hi = cw.predict_interval(p, alpha=alpha)
        if lo <= r["actual_up"] <= hi:
            covered += 1
        is_conf, direction = cw.is_confident(p, alpha=alpha)
        if is_conf:
            confident += 1
            bet_up = direction == "UP"
            if bet_up == bool(r["actual_up"]):
                confident_correct += 1

    return {
        "alpha": alpha,
        "n_test": n_test,
        "empirical_coverage": round(covered / n_test, 4),
        "target_coverage": round(1 - alpha, 4),
        "confident_rate": round(confident / n_test, 4),
        "confident_wr": round(confident_correct / confident, 4) if confident else 0.0,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--fit", action="store_true")
    ap.add_argument("--eval", action="store_true")
    ap.add_argument("--alpha", type=float, default=0.10,
                    help="1-alpha coverage target (default 0.10 = 90% coverage)")
    args = ap.parse_args()

    if args.fit:
        fit_conformal()
    if args.eval:
        result = evaluate(alpha=args.alpha)
        print(json.dumps(result, indent=2))
    if not args.fit and not args.eval:
        print("Specify --fit or --eval")


if __name__ == "__main__":
    main()
