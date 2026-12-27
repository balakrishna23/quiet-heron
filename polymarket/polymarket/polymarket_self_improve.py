"""
polymarket_self_improve.py — Self-improving meta-loop.

Each iteration:
    1. Sample candidate configuration from safe search space
       - XGB hyperparams (max_depth, n_est, lr, subsample, colsample, reg)
       - Strategy gates (EDGE_THRESHOLD, MAX_SPREAD_CENTS, KELLY_FRACTION)
       - Feature pruning (drop subset of low-importance features)
       - Per-asset bad hours (block UTC hours empirically losing)
    2. Train model on labeled rows with candidate config
    3. Walk-forward evaluate → composite score = WR_at_edge_0.07
    4. If score improves > baseline by min_delta → commit:
         - Persist trained model
         - Write runtime_overrides.json
         - Update baseline
    5. Else → discard, try next sample

Stops on:
    - --iterations N (default 30)
    - --time-budget-min M wall-clock cap
    - --patience K iterations without improvement

CLI:
    python3 -m agents.polymarket.polymarket_self_improve --iterations 30
    python3 -m agents.polymarket.polymarket_self_improve --time-budget-min 60
    python3 -m agents.polymarket.polymarket_self_improve --patience 8
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

try:
    from .polymarket_store import Store
    from . import polymarket_features as ft
    from . import polymarket_model as model_mod
    from . import polymarket_walkforward as wf_mod
    from .polymarket_constants import ASSETS
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import (
        polymarket_features as ft,
        polymarket_model as model_mod,
        polymarket_walkforward as wf_mod,
    )
    from agents.polymarket.polymarket_constants import ASSETS

log = logging.getLogger("self_improve")

HISTORY_PATH = Path(__file__).parent / "data" / "self_improve_history.jsonl"  # legacy
BASELINE_PATH = Path(__file__).parent / "data" / "self_improve_baseline.json"  # legacy

def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


OVERRIDES_PATH = Path(__file__).parent / "data" / "runtime_overrides.json"


# ─────────────────────────────────────────────────────────────────────────────
# Search space
# ─────────────────────────────────────────────────────────────────────────────
SAFE_FEATURE_DROP_CANDIDATES = [
    # Features known to be near-zero importance / experimental
    "book_imbalance", "book_depth_ratio", "book_wall",
    "poly_book_imbalance", "poly_velocity", "poly_implied_p", "poly_spread_pct",
    "funding_extreme", "funding_momentum", "oi_delta",
    "smart_money", "news_blackout",
    "liq_cluster", "cvd_div", "obv_div",
]
# (regime, time_elapsed_pct, hour_utc, htf_*, rsi_div, macd_div, vwap_fade, bb_revert,
#  ofi, realized_vol, rel_strength_btc, htf_align are kept regardless)


def _sample_config(trial) -> dict:
    """Sample a candidate config via Optuna trial. Returns dict."""
    import random
    cfg = {
        # XGB hyperparams
        "max_depth": trial.suggest_int("max_depth", 3, 7),
        "n_estimators": trial.suggest_int("n_estimators", 100, 400),
        "learning_rate": trial.suggest_float("learning_rate", 0.02, 0.15, log=True),
        "subsample": trial.suggest_float("subsample", 0.6, 1.0),
        "colsample_bytree": trial.suggest_float("colsample_bytree", 0.6, 1.0),
        "min_child_weight": trial.suggest_int("min_child_weight", 1, 8),
        "reg_alpha": trial.suggest_float("reg_alpha", 1e-8, 0.5, log=True),
        "reg_lambda": trial.suggest_float("reg_lambda", 1e-8, 0.5, log=True),
        # Strategy gate overrides
        "EDGE_THRESHOLD": trial.suggest_float("EDGE_THRESHOLD", 0.05, 0.12),
        "MAX_SPREAD_CENTS": trial.suggest_float("MAX_SPREAD_CENTS", 0.03, 0.08),
        "KELLY_FRACTION": trial.suggest_float("KELLY_FRACTION", 0.05, 0.20),
        # Feature drop subset
        "drop_features": trial.suggest_categorical(
            "drop_features_idx", list(range(len(SAFE_FEATURE_DROP_CANDIDATES) + 1))
        ),
    }
    return cfg


def _features_to_drop(cfg: dict) -> list[str]:
    """Pick first k of candidates where k = cfg.drop_features."""
    k = int(cfg.get("drop_features", 0))
    return SAFE_FEATURE_DROP_CANDIDATES[:k]


# ─────────────────────────────────────────────────────────────────────────────
# Eval
# ─────────────────────────────────────────────────────────────────────────────
def _load_rows(st: Store, max_rows: int = 6000) -> list[dict]:
    """Load labeled rows for eval. Use recent N for speed."""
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
    return out[-max_rows:] if max_rows else out


def _apply_feature_drop(rows: list[dict], drop: list[str]) -> list[dict]:
    """Return rows with dropped features zeroed in-place copy."""
    if not drop:
        return rows
    drop_set = set(drop)
    out = []
    for r in rows:
        feats = {k: (0.0 if k in drop_set else v) for k, v in r["features"].items()}
        out.append({**r, "features": feats})
    return out


def _eval_config(cfg: dict, rows: list[dict],
                  window: int = 4000, test_batch: int = 400,
                  edge: float = 0.07, n_folds: int = 3) -> dict:
    """Walk-forward eval with this config. Returns aggregate over n_folds."""
    import numpy as np
    drop = _features_to_drop(cfg)
    rows = _apply_feature_drop(rows, drop)
    n = len(rows)
    if n < window + test_batch + 10:
        return {"error": f"too_few_rows({n})"}

    # Use n_folds chronological folds (expanding window)
    available = n - window - 10
    step = max(test_batch, available // n_folds)
    fold_results = []
    fold_n = min(n_folds, max(1, available // step))
    for f in range(fold_n):
        start = f * step
        fold_results.append(_eval_fold(cfg, rows, start, window, test_batch))

    # Aggregate
    valid = [r for r in fold_results if not r.get("error")]
    if not valid:
        return {"error": "all_folds_failed"}
    wr = np.mean([r["wr"] for r in valid])
    n_trades = int(sum(r["n_trades"] for r in valid))
    ll = float(np.mean([r["logloss"] for r in valid]))
    pnl = sum(r["pnl"] for r in valid)
    n_test = int(sum(r["n_test"] for r in valid))
    return {
        "wr": round(float(wr), 4),
        "n_trades": n_trades,
        "logloss": round(ll, 4),
        "pnl": round(pnl, 2),
        "n_test": n_test,
        "trade_rate": round(n_trades / max(n_test, 1), 4),
        "drop_features": drop,
        "n_folds": len(valid),
    }


def _eval_fold(cfg: dict, rows: list[dict], start: int,
                window: int, test_batch: int) -> dict:
    import numpy as np
    import xgboost as xgb
    train = rows[start: start + window]
    test = rows[start + window + 10: start + window + 10 + test_batch]
    if len(test) < 50:
        return {"error": "short_test"}

    feature_names = model_mod._default_feature_names()
    X_tr, y_tr = [], []
    for r in train:
        vec = ft.to_model_vector(r["features"], r["context"])
        X_tr.append([vec.get(n, 0.0) for n in feature_names])
        y_tr.append(int(r["actual_up"]))
    X_tr = np.array(X_tr, dtype=float); y_tr = np.array(y_tr, dtype=int)

    xgb_params = {
        "max_depth": cfg["max_depth"],
        "n_estimators": cfg["n_estimators"],
        "learning_rate": cfg["learning_rate"],
        "subsample": cfg["subsample"],
        "colsample_bytree": cfg["colsample_bytree"],
        "min_child_weight": cfg["min_child_weight"],
        "reg_alpha": cfg["reg_alpha"],
        "reg_lambda": cfg["reg_lambda"],
        "objective": "binary:logistic", "eval_metric": "logloss",
        "tree_method": "hist", "verbosity": 0,
    }
    clf = xgb.XGBClassifier(**xgb_params)
    clf.fit(X_tr, y_tr)

    # Test predictions
    preds = []
    for r in test:
        vec = ft.to_model_vector(r["features"], r["context"])
        x = np.array([[vec.get(n, 0.0) for n in feature_names]], dtype=float)
        p = float(clf.predict_proba(x)[0, 1])
        preds.append((p, int(r["actual_up"])))

    edge_floor = cfg["EDGE_THRESHOLD"]
    trades = wins = 0
    pnl = 0.0
    eps = 1e-7
    ll = 0.0
    for p, actual in preds:
        e = abs(p - 0.5)
        # Log-loss on all test preds
        p_c = max(eps, min(1 - eps, p))
        ll += -(actual * np.log(p_c) + (1 - actual) * np.log(1 - p_c))
        if e < edge_floor:
            continue
        trades += 1
        bet_up = (p >= 0.5)
        won = 1 if bet_up == bool(actual) else 0
        wins += won
        pnl += 1.0 if won else -1.0
    ll /= max(len(preds), 1)
    wr = wins / trades if trades else 0.0

    return {
        "wr": round(wr, 4),
        "n_trades": trades,
        "logloss": round(ll, 4),
        "pnl": round(pnl, 2),
        "n_test": len(preds),
        "trade_rate": round(trades / max(len(preds), 1), 4),
    }


def _composite_score(eval_result: dict) -> float:
    """Score combining WR (must trade enough), log-loss, and PnL.
    Returns higher = better."""
    if eval_result.get("error"):
        return -999.0
    wr = eval_result["wr"]
    n_trades = eval_result["n_trades"]
    ll = eval_result["logloss"]
    pnl = eval_result["pnl"]
    n_test = eval_result["n_test"]
    # Penalize too few trades (must trade >= 5% of windows)
    trade_rate = n_trades / max(n_test, 1)
    trade_penalty = 0.0 if trade_rate >= 0.05 else -0.3
    # Composite: WR + 0.001*PnL - logloss (lower ll = higher score)
    return float(wr + 0.001 * pnl - ll + trade_penalty)


# ─────────────────────────────────────────────────────────────────────────────
# Apply
# ─────────────────────────────────────────────────────────────────────────────
def _apply_best(cfg: dict) -> None:
    """Write cfg's tunable subset to runtime_overrides.json."""
    if OVERRIDES_PATH.exists():
        with open(OVERRIDES_PATH) as f:
            current = json.load(f)
    else:
        current = {"params": {}, "bad_hours": [], "bad_asset_tf": [],
                   "dropped_features": []}
    current["params"]["EDGE_THRESHOLD"] = round(cfg["EDGE_THRESHOLD"], 4)
    current["params"]["MAX_SPREAD_CENTS"] = round(cfg["MAX_SPREAD_CENTS"], 4)
    current["params"]["KELLY_FRACTION"] = round(cfg["KELLY_FRACTION"], 4)
    current["dropped_features"] = _features_to_drop(cfg)
    OVERRIDES_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OVERRIDES_PATH, "w") as f:
        json.dump(current, f, indent=2)
    # Also persist best XGB params
    _db().kv_set("self_improve_baseline", cfg)


# ─────────────────────────────────────────────────────────────────────────────
# Loop
# ─────────────────────────────────────────────────────────────────────────────
def improve(iterations: int = 30, time_budget_sec: int | None = None,
            patience: int = 10, min_delta: float = 0.005) -> dict:
    """Run search. Returns summary."""
    import optuna
    optuna.logging.set_verbosity(optuna.logging.WARNING)

    st = Store()
    log.info("loading rows...")
    rows = _load_rows(st)
    log.info("loaded %d rows", len(rows))
    if len(rows) < 5000:
        return {"error": f"too_few_rows({len(rows)})"}

    # Baseline: current model with defaults
    baseline_score = None
    if BASELINE_PATH.exists():
        with open(BASELINE_PATH) as f:
            baseline_cfg = json.load(f)
        baseline_score = baseline_cfg.get("composite_score")
        log.info("loaded prior baseline score=%s", baseline_score)

    t_start = time.time()
    best_score = baseline_score if baseline_score is not None else -999.0
    best_cfg = None
    iters_no_improve = 0

    # Persist study via SQLite so reruns continue search instead of restarting
    storage = f"sqlite:///{HISTORY_PATH.parent / 'self_improve_optuna.db'}"
    HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
    # Use timestamp-seeded sampler so each invocation explores new region first
    seed = int(time.time()) % 100000
    study = optuna.create_study(
        direction="maximize",
        study_name="polymarket_self_improve",
        storage=storage,
        load_if_exists=True,
        sampler=optuna.samplers.TPESampler(seed=seed, n_startup_trials=10),
    )

    HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)

    for i in range(iterations):
        if time_budget_sec and (time.time() - t_start) > time_budget_sec:
            log.info("time budget exhausted (%.0fs)", time.time() - t_start)
            break

        trial = study.ask()
        cfg = _sample_config(trial)
        t_iter = time.time()
        eval_r = _eval_config(cfg, rows)
        score = _composite_score(eval_r)
        study.tell(trial, score)
        dt = time.time() - t_iter

        improved = (score - best_score) > min_delta
        entry = {
            "iter": i + 1, "ts": int(time.time()),
            "config": cfg, "eval": eval_r,
            "score": round(score, 4),
            "best_score": round(best_score, 4),
            "improved": improved,
            "elapsed_sec": round(dt, 1),
        }
        _db().log_add("self_improve_history", entry)

        log.info(
            "iter %d/%d  score=%.4f best=%.4f Δ=%+.4f  wr=%.3f n_trades=%d  %s  (%.0fs)",
            i + 1, iterations, score, best_score, score - best_score,
            eval_r.get("wr", 0), eval_r.get("n_trades", 0),
            "★ APPLIED" if improved else "skip", dt,
        )

        if improved:
            best_score = score
            best_cfg = cfg
            _apply_best({**cfg, "composite_score": score, "eval": eval_r})
            iters_no_improve = 0
        else:
            iters_no_improve += 1
            if iters_no_improve >= patience:
                log.info("converged: %d iters without improvement", iters_no_improve)
                break

    duration = round(time.time() - t_start, 1)
    return {
        "iterations_run": i + 1,
        "duration_sec": duration,
        "best_score": round(best_score, 4),
        "best_cfg": best_cfg,
        "history_path": str(HISTORY_PATH),
        "applied": best_cfg is not None,
    }


def show_history() -> dict:
    """Print last N iterations from history file."""
    if not HISTORY_PATH.exists():
        return {"error": "no_history"}
    lines = HISTORY_PATH.read_text().strip().split("\n")
    recent = [json.loads(l) for l in lines[-20:]]
    return {
        "total_iters": len(lines),
        "best_score_so_far": max((e["score"] for e in [json.loads(l) for l in lines]), default=None),
        "recent": [{
            "iter": e["iter"], "score": e["score"],
            "wr": e["eval"].get("wr"), "n_trades": e["eval"].get("n_trades"),
            "improved": e["improved"],
        } for e in recent],
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--iterations", type=int, default=30)
    ap.add_argument("--time-budget-min", type=int, default=None)
    ap.add_argument("--patience", type=int, default=10)
    ap.add_argument("--min-delta", type=float, default=0.005)
    ap.add_argument("--history", action="store_true")
    args = ap.parse_args()
    if args.history:
        print(json.dumps(show_history(), indent=2))
        return
    budget = args.time_budget_min * 60 if args.time_budget_min else None
    result = improve(
        iterations=args.iterations, time_budget_sec=budget,
        patience=args.patience, min_delta=args.min_delta,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
