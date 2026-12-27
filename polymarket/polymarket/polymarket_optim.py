"""
polymarket_optim.py — Optuna Bayesian hyperparameter search for XGBoost.

Replaces hand-tuned DEFAULT_PARAMS. Uses TPE sampler with stratified k-fold CV
on training data. Saves best params to data/best_xgb_params.json.

CLI:
    python3 -m agents.polymarket.polymarket_optim --trials 50
    python3 -m agents.polymarket.polymarket_optim --trials 100 --cv-folds 5
"""

from __future__ import annotations

import argparse
import json
import logging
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

log = logging.getLogger("optim")

BEST_PARAMS_PATH = Path(__file__).parent / "data" / "best_xgb_params.json"  # legacy

def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d




def _load_xy(st: Store, max_rows: int | None = None):
    """Load training matrix from v2 store. Returns (X, y, feature_names)."""
    import numpy as np

    rows = st.decisions_for_training(since_ts=0)
    feature_names = model_mod._default_feature_names()
    X, y = [], []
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
        X.append([vec.get(n, 0.0) for n in feature_names])
        y.append(actual_up)
        if max_rows and len(X) >= max_rows:
            break
    return np.array(X, dtype=float), np.array(y, dtype=int), feature_names


def optimize(n_trials: int = 50, cv_folds: int = 3, max_rows: int | None = None,
             seed: int = 42) -> dict:
    """Run Optuna search. Returns dict {best_params, best_score, n_trials}."""
    import optuna
    import numpy as np
    import xgboost as xgb
    from sklearn.model_selection import StratifiedKFold
    from sklearn.metrics import log_loss

    optuna.logging.set_verbosity(optuna.logging.WARNING)

    st = Store()
    X, y, _ = _load_xy(st, max_rows=max_rows)
    log.info("loaded %d rows for optimization", len(X))
    if len(X) < 500:
        raise RuntimeError(f"not enough rows: {len(X)} (need 500+)")

    skf = StratifiedKFold(n_splits=cv_folds, shuffle=True, random_state=seed)

    def objective(trial: optuna.Trial) -> float:
        params = {
            "objective": "binary:logistic",
            "eval_metric": "logloss",
            "tree_method": "hist",
            "max_depth": trial.suggest_int("max_depth", 3, 8),
            "n_estimators": trial.suggest_int("n_estimators", 100, 500),
            "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.20, log=True),
            "subsample": trial.suggest_float("subsample", 0.5, 1.0),
            "colsample_bytree": trial.suggest_float("colsample_bytree", 0.5, 1.0),
            "min_child_weight": trial.suggest_int("min_child_weight", 1, 10),
            "reg_alpha": trial.suggest_float("reg_alpha", 1e-8, 1.0, log=True),
            "reg_lambda": trial.suggest_float("reg_lambda", 1e-8, 1.0, log=True),
            "gamma": trial.suggest_float("gamma", 1e-8, 1.0, log=True),
            "verbosity": 0,
        }
        scores = []
        for tr, va in skf.split(X, y):
            clf = xgb.XGBClassifier(**params)
            clf.fit(X[tr], y[tr])
            p = clf.predict_proba(X[va])[:, 1]
            p = np.clip(p, 1e-7, 1 - 1e-7)
            scores.append(log_loss(y[va], p))
        return float(np.mean(scores))

    study = optuna.create_study(direction="minimize",
                                sampler=optuna.samplers.TPESampler(seed=seed))
    study.optimize(objective, n_trials=n_trials, show_progress_bar=True)

    best = dict(study.best_params)
    best.update({
        "objective": "binary:logistic",
        "eval_metric": "logloss",
        "tree_method": "hist",
    })

    BEST_PARAMS_PATH.parent.mkdir(parents=True, exist_ok=True)
    _db().kv_set("best_xgb_params", {
            "params": best,
            "best_logloss": study.best_value,
            "n_trials": n_trials,
            "n_rows": len(X),
        })

    log.info("best logloss: %.4f", study.best_value)
    log.info("saved → %s", BEST_PARAMS_PATH)
    return {"best_params": best, "best_score": study.best_value, "n_trials": n_trials}


def load_best_params() -> dict | None:
    """Load saved best params. Returns None if not found."""
    if not BEST_PARAMS_PATH.exists():
        return None
    try:
        return (_db().kv_get("best_xgb_params") or {}).get("params")
    except Exception:
        return None


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=50)
    ap.add_argument("--cv-folds", type=int, default=3)
    ap.add_argument("--max-rows", type=int, default=None,
                    help="Cap rows for faster iteration (default: all)")
    args = ap.parse_args()
    result = optimize(n_trials=args.trials, cv_folds=args.cv_folds,
                      max_rows=args.max_rows)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
