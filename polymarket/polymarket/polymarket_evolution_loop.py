"""
polymarket_evolution_loop.py — Recursive self-evolving optimizer.

Goal: drive calibrated walkforward WR toward 70%. Search jointly over:
    - XGB hyperparameters
    - Feature engineering (engineered combos from whitelist)
    - Strategy gate params
    - Hypothesis-engine rule discovery params

Each iteration:
    1. Propose candidate config via Bayesian search (Optuna) or
       Claude API (if ANTHROPIC_API_KEY set and --claude flag).
    2. Apply config (overrides + temporary model retrain).
    3. Eval via walkforward + per-tf calibration. Metric: WR at edge=0.05 with
       calibrator on 30% holdout (excl histback).
    4. If improved → commit (persist runtime_overrides + retrain).
    5. Log lineage to data/evolution_history.jsonl.

Halt:
    --target-wr 0.70  (default)
    --max-iterations N
    --time-budget-min M
    --patience K (consecutive iters w/o improvement)

CLI:
    python3 -m agents.polymarket.polymarket_evolution_loop --iterations 50
    python3 -m agents.polymarket.polymarket_evolution_loop --target-wr 0.55 --patience 10
    python3 -m agents.polymarket.polymarket_evolution_loop --history
"""

from __future__ import annotations

import argparse
import json
import logging
import os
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

log = logging.getLogger("evolution")

HISTORY_PATH = Path(__file__).parent / "data" / "evolution_history.jsonl"  # legacy
BEST_PATH    = Path(__file__).parent / "data" / "evolution_best.json"  # legacy

def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


OVERRIDES_PATH = Path(__file__).parent / "data" / "runtime_overrides.json"

# Search space caps — match existing safe-list ranges
PARAM_RANGES = {
    "EDGE_THRESHOLD":      (0.03, 0.20),
    "MAX_SPREAD_CENTS":    (0.02, 0.08),
    "KELLY_FRACTION":      (0.05, 0.25),
    "BET_BANKROLL_PCT_MAX":(0.02, 0.10),
}

# Features we can safely drop (zero-importance candidates already identified)
DROPPABLE_FEATURES = [
    "book_imbalance", "book_depth_ratio", "book_wall", "poly_book_imbalance",
    "poly_velocity", "news_blackout", "smart_money", "htf_align",
    "funding_extreme", "funding_momentum", "oi_delta",
    "spot_perp_basis", "stable_mint_flow", "funding_divergence",
    "top_trader_lsr", "taker_lsr", "liquidation_imbalance",
    "hl_book_imbalance", "hl_taker_flow", "hl_funding_premium", "hl_oi_velocity",
]
# Never drop these — model core
UNDROPPABLE = {"regime", "time_elapsed_pct", "hour_utc", "rsi_div", "macd_div",
               "htf_bb_pos", "ofi", "realized_vol", "rel_strength_btc"}


# ─────────────────────────────────────────────────────────────────────────────
# Data load
# ─────────────────────────────────────────────────────────────────────────────
def _load_labeled_rows(exclude_histback: bool = True) -> list[dict]:
    """Honest labeled rows, sorted chronologically."""
    st = Store()
    rows = st.decisions_for_training(since_ts=0)
    out = []
    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        cid = r.get("condition_id") or ""
        if exclude_histback and cid.startswith("histback_"):
            continue
        try:
            feats = json.loads(r["features_json"])
            ctx = json.loads(r.get("context_json") or "{}")
        except Exception:
            continue
        won = int(r["won"])
        bet_up = (r.get("direction") == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
        out.append({"ts": r["ts"], "features": feats, "context": ctx,
                    "actual_up": actual_up})
    out.sort(key=lambda r: r["ts"])
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Hypothesis evaluation: train + per-tf calibrate + measure holdout WR
# ─────────────────────────────────────────────────────────────────────────────
def _eval_config(cfg: dict, rows: list[dict],
                  window: int = 5000, test_batch: int = 500,
                  edge: float = 0.05) -> dict:
    """Walk-forward eval with cfg applied. Returns metrics."""
    import numpy as np
    import xgboost as xgb
    from collections import defaultdict

    if len(rows) < window + test_batch + 100:
        return {"error": f"too_few_rows ({len(rows)})"}

    drop = set(cfg.get("drop_features", [])) - UNDROPPABLE
    feature_names = [n for n in model_mod._default_feature_names() if n not in drop]

    xgb_params = {
        "max_depth":        cfg.get("max_depth", 4),
        "n_estimators":     cfg.get("n_estimators", 200),
        "learning_rate":    cfg.get("learning_rate", 0.05),
        "subsample":        cfg.get("subsample", 0.8),
        "colsample_bytree": cfg.get("colsample_bytree", 0.8),
        "reg_alpha":        cfg.get("reg_alpha", 1e-7),
        "reg_lambda":       cfg.get("reg_lambda", 1e-7),
        "objective": "binary:logistic", "eval_metric": "logloss",
        "tree_method": "hist", "verbosity": 0,
    }

    # Single fold: train [0:window], test [window+10 : window+10+test_batch*N]
    preds_per_tf: dict[str, list[tuple[float, int]]] = defaultdict(list)
    n_folds = max(1, (len(rows) - window - 10) // test_batch)
    for f in range(n_folds):
        tr_end = window + f * test_batch
        train = rows[:tr_end]
        test = rows[tr_end + 10: tr_end + 10 + test_batch]
        if len(test) < 50:
            break

        X_tr, y_tr = [], []
        for r in train:
            vec = ft.to_model_vector(r["features"], r["context"])
            X_tr.append([vec.get(n, 0.0) for n in feature_names])
            y_tr.append(int(r["actual_up"]))
        X_tr = np.array(X_tr, dtype=float); y_tr = np.array(y_tr, dtype=int)
        if len(set(y_tr.tolist())) < 2:
            continue

        clf = xgb.XGBClassifier(**xgb_params)
        clf.fit(X_tr, y_tr)

        for r in test:
            vec = ft.to_model_vector(r["features"], r["context"])
            x = np.array([[vec.get(n, 0.0) for n in feature_names]], dtype=float)
            p = float(clf.predict_proba(x)[0, 1])
            tf = (r.get("context", {}) or {}).get("tf") or "15m"
            preds_per_tf[tf].append((p, int(r["actual_up"])))

    if not preds_per_tf:
        return {"error": "no_predictions"}

    # Per-tf isotonic calibration on these OOF preds (split 70/30 per tf)
    cal_trades = cal_wins = 0
    for tf, lst in preds_per_tf.items():
        if len(lst) < 100:
            continue
        cut = int(len(lst) * 0.7)
        cal_train, cal_test = lst[:cut], lst[cut:]
        try:
            from sklearn.isotonic import IsotonicRegression
            iso = IsotonicRegression(out_of_bounds="clip", y_min=0.001, y_max=0.999)
            iso.fit([p for p, _ in cal_train], [int(y) for _, y in cal_train])
        except Exception:
            iso = None
        for p, y in cal_test:
            p_cal = float(iso.predict([p])[0]) if iso is not None else p
            if abs(p_cal - 0.5) < edge:
                continue
            bet_up = (p_cal >= 0.5)
            won = 1 if bet_up == bool(y) else 0
            cal_trades += 1
            cal_wins += won

    if cal_trades == 0:
        return {"wr": 0.0, "trades": 0, "edge": edge}
    wr = cal_wins / cal_trades
    # Wilson 95% lower bound for honesty
    import math
    z = 1.96
    p_hat = wr
    denom = 1 + z*z/cal_trades
    center = (p_hat + z*z/(2*cal_trades)) / denom
    margin = (z*math.sqrt(p_hat*(1-p_hat)/cal_trades + z*z/(4*cal_trades*cal_trades))) / denom
    wilson_lower = max(0.0, center - margin)
    return {"wr": round(wr, 4), "trades": cal_trades, "wins": cal_wins,
            "wilson_lower": round(wilson_lower, 4), "edge": edge,
            "n_features_used": len(feature_names),
            "drop_count": len(drop)}


# ─────────────────────────────────────────────────────────────────────────────
# Hypothesis generators
# ─────────────────────────────────────────────────────────────────────────────
def _sample_optuna_config(trial) -> dict:
    """Sample hypothesis from Optuna trial. Search over params + which features
    to drop + XGB hyperparams."""
    cfg = {
        # XGB hyperparams
        "max_depth":        trial.suggest_int("max_depth", 3, 8),
        "n_estimators":     trial.suggest_int("n_estimators", 100, 400),
        "learning_rate":    trial.suggest_float("learning_rate", 0.02, 0.15, log=True),
        "subsample":        trial.suggest_float("subsample", 0.6, 1.0),
        "colsample_bytree": trial.suggest_float("colsample_bytree", 0.5, 1.0),
        "reg_alpha":        trial.suggest_float("reg_alpha", 1e-8, 0.5, log=True),
        "reg_lambda":       trial.suggest_float("reg_lambda", 1e-8, 0.5, log=True),
        # Param overrides
        "EDGE_THRESHOLD":   trial.suggest_float("EDGE_THRESHOLD",
                                                 *PARAM_RANGES["EDGE_THRESHOLD"]),
        "KELLY_FRACTION":   trial.suggest_float("KELLY_FRACTION",
                                                 *PARAM_RANGES["KELLY_FRACTION"]),
        # Feature drop: subset count, deterministic ordering
        "drop_count":       trial.suggest_int("drop_count", 0, len(DROPPABLE_FEATURES)),
    }
    cfg["drop_features"] = DROPPABLE_FEATURES[: cfg["drop_count"]]
    return cfg


def _claude_propose(history_tail: list[dict]) -> dict | None:
    """Ask Claude API for next hypothesis. Returns config dict or None on error."""
    if not os.environ.get("ANTHROPIC_API_KEY"):
        return None
    try:
        import anthropic
    except ImportError:
        return None
    # Recent history (last 5 trials)
    summary = "\n".join(
        f"  iter={h['iter']} wr={h['eval'].get('wr', '?')} cfg_keys={list(h['cfg'].keys())[:6]}"
        for h in history_tail[-5:]
    ) or "  (no history yet)"
    prompt = f"""You are tuning a binary classifier for 15m/1h Polymarket BTC/ETH/SOL Up/Down markets.
Honest baseline WR ~51% on holdout. Goal: 70%. Search space:
- XGB: max_depth(3-8), n_estimators(100-400), learning_rate(0.02-0.15),
  subsample(0.6-1.0), colsample_bytree(0.5-1.0), reg_alpha(1e-8 to 0.5 log), reg_lambda same.
- Strategy: EDGE_THRESHOLD(0.03-0.20), KELLY_FRACTION(0.05-0.25).
- Feature drops: subset of {DROPPABLE_FEATURES[:8]}... (first N from list of 21 droppable).

Recent trials:
{summary}

Propose ONE config as JSON only (no prose, no markdown). Keys must match the above names plus
"drop_count" (int 0-21). Try a config different from history."""
    try:
        client = anthropic.Anthropic(timeout=60.0)
        msg = client.messages.create(
            model="claude-sonnet-4-5",
            max_tokens=600,
            temperature=0.7,
            messages=[{"role": "user", "content": prompt}],
        )
        txt = "".join(b.text for b in msg.content if hasattr(b, "text")).strip()
        # Extract JSON
        import re
        m = re.search(r"\{.*\}", txt, re.DOTALL)
        if not m:
            return None
        cfg = json.loads(m.group(0))
        # Clamp + fill defaults
        cfg["drop_features"] = DROPPABLE_FEATURES[:int(cfg.get("drop_count", 0))]
        return cfg
    except Exception as e:
        log.warning("claude propose failed: %s", e)
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Persistence
# ─────────────────────────────────────────────────────────────────────────────
def _save_best(cfg: dict, eval_r: dict) -> None:
    BEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    _db().kv_set("evolution_best", {"cfg": cfg, "eval": eval_r, "saved_at": int(time.time())})
    # Also push tunable params to runtime_overrides
    try:
        ov = {}
        if OVERRIDES_PATH.exists():
            ov = json.loads(OVERRIDES_PATH.read_text())
        ov.setdefault("params", {})
        if "EDGE_THRESHOLD" in cfg:
            ov["params"]["EDGE_THRESHOLD"] = round(float(cfg["EDGE_THRESHOLD"]), 4)
        if "KELLY_FRACTION" in cfg:
            ov["params"]["KELLY_FRACTION"] = round(float(cfg["KELLY_FRACTION"]), 4)
        ov["dropped_features"] = cfg.get("drop_features", [])
        OVERRIDES_PATH.write_text(json.dumps(ov, indent=2))
    except Exception as e:
        log.warning("override write failed: %s", e)


def _load_best() -> dict | None:
    if not BEST_PATH.exists():
        return None
    try:
        return _db().kv_get("evolution_best")
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Main loop
# ─────────────────────────────────────────────────────────────────────────────
def evolve(target_wr: float = 0.70,
            max_iterations: int = 30,
            time_budget_sec: int | None = None,
            patience: int = 15,
            min_trades: int = 50,
            use_claude: bool = False) -> dict:
    """Recursive evolution loop. Returns summary dict."""
    import optuna
    optuna.logging.set_verbosity(optuna.logging.WARNING)

    rows = _load_labeled_rows()
    log.info("loaded %d honest rows", len(rows))
    if len(rows) < 7000:
        return {"error": f"too_few_rows ({len(rows)})"}
    # Keep the newest 20% as a final exam the search never sees. The best of many
    # tries always looks good on the data it was picked on.
    all_rows, rows = rows, rows[:int(len(rows) * 0.8)]
    candidate: tuple[dict, dict] | None = None

    # Bootstrap baseline from saved best (if any)
    best_payload = _load_best()
    if best_payload:
        best_score = best_payload["eval"].get("wilson_lower", 0.0)
        best_wr = best_payload["eval"].get("wr", 0.0)
        log.info("prior best: wr=%.4f wilson=%.4f", best_wr, best_score)
    else:
        best_score = 0.0
        best_wr = 0.5

    # Persistent Optuna study
    storage = f"sqlite:///{HISTORY_PATH.parent / 'evolution_optuna.db'}"
    HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
    seed = int(time.time()) % 100000
    study = optuna.create_study(
        direction="maximize",
        study_name="polymarket_evolution",
        storage=storage, load_if_exists=True,
        sampler=optuna.samplers.TPESampler(seed=seed, n_startup_trials=8),
    )

    t_start = time.time()
    iters_no_improve = 0
    history: list[dict] = []

    for i in range(max_iterations):
        if time_budget_sec and (time.time() - t_start) > time_budget_sec:
            log.info("time budget exhausted")
            break

        # Pick hypothesis source: alternate Claude (every 3rd) when enabled
        cfg = None
        if use_claude and i % 3 == 1:
            cfg = _claude_propose(history)
            if cfg is not None:
                log.info("iter %d: claude-proposed", i + 1)

        if cfg is None:
            trial = study.ask()
            cfg = _sample_optuna_config(trial)
        else:
            trial = None

        # Eval
        t_iter = time.time()
        eval_r = _eval_config(cfg, rows)
        dt = time.time() - t_iter

        score = eval_r.get("wilson_lower", 0.0) if eval_r.get("trades", 0) >= min_trades else -1.0
        if trial is not None:
            study.tell(trial, score)

        improved = score > best_score + 0.001  # require meaningful gain
        entry = {
            "iter": i + 1, "ts": int(time.time()),
            "cfg": cfg, "eval": eval_r,
            "score": round(score, 4),
            "best_score_before": round(best_score, 4),
            "improved": improved,
            "elapsed_sec": round(dt, 1),
            "source": "claude" if (use_claude and i % 3 == 1) else "optuna",
        }
        history.append(entry)
        _db().log_add("evolution_history", entry)

        log.info(
            "iter %d/%d  wr=%.4f wilson=%.4f trades=%d  %s  (%.0fs) src=%s",
            i + 1, max_iterations,
            eval_r.get("wr", 0), score, eval_r.get("trades", 0),
            "★ BEST SO FAR" if improved else "skip",
            dt, entry["source"],
        )

        if improved:
            best_score = score
            best_wr = eval_r.get("wr", 0.0)
            candidate = (cfg, eval_r)
            iters_no_improve = 0
            # Hard stop on target reached (need both point WR and wilson_lower confirmation)
            if best_wr >= target_wr and best_score >= target_wr - 0.03:
                log.info("🎯 TARGET REACHED: wr=%.4f wilson=%.4f >= %.2f",
                         best_wr, best_score, target_wr)
                break
        else:
            iters_no_improve += 1
            if iters_no_improve >= patience:
                log.info("converged: %d iters w/o improvement", iters_no_improve)
                break

    final_exam, applied = None, False
    if candidate:
        final_exam = _eval_config(candidate[0], all_rows, window=len(rows))
        applied = (final_exam.get("trades", 0) >= min_trades
                   and final_exam.get("wilson_lower", 0.0) > 0.5)
        if applied:
            _save_best(*candidate)
        log.info("final exam on unseen data: %s -> %s", final_exam,
                 "APPLIED" if applied else "REJECTED, settings unchanged")

    return {
        "final_exam": final_exam, "applied": applied,
        "iterations_run": i + 1,
        "duration_sec": round(time.time() - t_start, 1),
        "best_wr": round(best_wr, 4),
        "best_score_wilson": round(best_score, 4),
        "target_wr": target_wr,
        "reached_target": best_wr >= target_wr,
        "history_path": str(HISTORY_PATH),
    }


def show_history(limit: int = 30) -> dict:
    if not HISTORY_PATH.exists():
        return {"error": "no_history"}
    lines = HISTORY_PATH.read_text().strip().split("\n")
    entries = [json.loads(l) for l in lines[-limit:]]
    best_wr = max((e["eval"].get("wr", 0) for e in entries), default=0)
    return {
        "total_iters": len(lines),
        "best_wr_so_far": best_wr,
        "recent": [{
            "iter": e["iter"],
            "wr": e["eval"].get("wr"),
            "wilson": e["eval"].get("wilson_lower"),
            "trades": e["eval"].get("trades"),
            "improved": e["improved"],
            "source": e.get("source"),
        } for e in entries],
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--target-wr", type=float, default=0.70)
    ap.add_argument("--iterations", type=int, default=30)
    ap.add_argument("--time-budget-min", type=int, default=None)
    ap.add_argument("--patience", type=int, default=15)
    ap.add_argument("--min-trades", type=int, default=50)
    ap.add_argument("--claude", action="store_true",
                    help="Use Claude API for ~33%% of hypotheses (needs ANTHROPIC_API_KEY)")
    ap.add_argument("--history", action="store_true")
    args = ap.parse_args()

    if args.history:
        print(json.dumps(show_history(), indent=2))
        return
    budget = args.time_budget_min * 60 if args.time_budget_min else None
    result = evolve(
        target_wr=args.target_wr,
        max_iterations=args.iterations,
        time_budget_sec=budget,
        patience=args.patience,
        min_trades=args.min_trades,
        use_claude=args.claude,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
