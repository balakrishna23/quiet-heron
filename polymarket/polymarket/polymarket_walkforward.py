"""
walkforward.py — Walk-forward validation for v2.

Mirrors v1's protocol:
    - Fixed-window expanding train (default size 5000)
    - Purge window (default 10) between train/test to avoid leakage
    - Evaluate at edge thresholds 0.05, 0.07, 0.10
    - Report WR, trades, PnL per threshold

Usage:
    python3 -m agents.polymarket.polymarket_walkforward
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Iterable

# Allow running as script
try:
    from . import polymarket_features as ft
    from . import polymarket_model as model_mod
    from .polymarket_store import Store
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_features as ft
    from agents.polymarket import polymarket_model as model_mod
    from agents.polymarket.polymarket_store import Store

log = logging.getLogger("walkforward")

WINDOW = 5000
PURGE  = 10
TEST_BATCH = 500          # how many test rows per fold
EDGE_THRESHOLDS = (0.05, 0.07, 0.10)


def _gather_labeled_rows(st: Store, exclude_histback: bool = False) -> list[dict]:
    """Load labeled training rows.

    `exclude_histback=True` skips synthetic rows where won=1 by construction.
    `actual_up` reconstruction is unaffected by histback contamination
    (direction+won uniquely determine actual_up), so model training is honest
    either way. Exclude when measuring real edge or when histback features
    differ structurally from live (e.g., book/poly/funding all zero).
    """
    rows = st.decisions_for_training(since_ts=0)
    out = []
    n_skipped_histback = 0
    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        cid = r.get("condition_id") or ""
        if exclude_histback and cid.startswith("histback_"):
            n_skipped_histback += 1
            continue
        try:
            feats = json.loads(r["features_json"])
            ctx = json.loads(r.get("context_json") or "{}")
        except Exception:
            continue
        won = int(r["won"])
        bet_up = (r.get("direction") == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
        out.append({
            "ts": r["ts"],
            "features": feats,
            "context": ctx,
            "actual_up": actual_up,
        })
    out.sort(key=lambda r: r["ts"])
    if exclude_histback and n_skipped_histback:
        log.info("excluded %d histback rows (label-leak filter)", n_skipped_histback)
    return out


def _train_predict(train_rows: list[dict], test_rows: list[dict]) -> list[tuple[float, int, str]]:
    """Train on train_rows, return [(p_up, actual_up, tf)] for each test row."""
    mdl = model_mod.train(train_rows)
    preds: list[tuple[float, int, str]] = []
    for r in test_rows:
        vec = ft.to_model_vector(r["features"], r["context"])
        p = mdl.predict_proba_up(vec)
        tf = (r.get("context", {}) or {}).get("tf") or "15m"
        preds.append((p, int(r["actual_up"]), tf))
    return preds


def walk_forward(rows: list[dict],
                 window: int = WINDOW,
                 purge: int = PURGE,
                 test_batch: int = TEST_BATCH,
                 edges: Iterable[float] = EDGE_THRESHOLDS,
                 return_preds: bool = False) -> dict:
    """Run walk-forward and return summary by edge threshold.
    If return_preds=True, also returns raw OOF predictions for calibration."""
    if len(rows) < window + purge + test_batch:
        raise RuntimeError(
            f"not enough rows: have {len(rows)}, need "
            f"{window + purge + test_batch}+"
        )

    preds: list[tuple[float, int, str]] = []
    i = window
    n_folds = 0
    while i + purge + test_batch <= len(rows):
        train_slice = rows[i - window: i]
        test_slice = rows[i + purge: i + purge + test_batch]
        try:
            preds.extend(_train_predict(train_slice, test_slice))
        except RuntimeError as e:
            log.warning("fold @ %d failed: %s", i, e)
        n_folds += 1
        i += test_batch
        log.info("fold %d (train end=%d) done; total preds=%d", n_folds, i, len(preds))

    # Evaluate uncalibrated OOF
    summary: dict = {"n_folds": n_folds, "total_preds": len(preds), "by_edge": {}}
    for edge in edges:
        trades = 0
        wins = 0
        pnl = 0.0
        for p, actual, _tf in preds:
            e = abs(p - 0.5)
            if e < edge:
                continue
            trades += 1
            bet_up = (p >= 0.5)
            won = 1 if bet_up == bool(actual) else 0
            wins += won
            pnl += 1.0 if won else -1.0
        wr = (wins / trades) if trades else 0.0
        summary["by_edge"][f"{edge:.2f}"] = {
            "trades": trades, "wins": wins,
            "wr": round(wr, 4),
            "pnl": round(pnl, 2),
        }

    # Fit PER-TF isotonic calibrators on OOF preds
    if preds:
        from collections import defaultdict
        preds_by_tf: dict[str, list[tuple[float, int]]] = defaultdict(list)
        for p, y, tf in preds:
            preds_by_tf[tf].append((p, y))
        tf_isos = model_mod.fit_tf_calibrators(preds_by_tf)
        if tf_isos:
            cal_by_edge_per_tf = {}
            calibrated = []
            for p, y, tf in preds:
                iso = tf_isos.get(tf)
                if iso is not None:
                    p_cal = float(iso.predict([p])[0])
                else:
                    p_cal = p
                calibrated.append((p_cal, y, tf))
            for edge in edges:
                trades = wins = 0; pnl = 0.0
                for p, actual, _tf in calibrated:
                    e = abs(p - 0.5)
                    if e < edge:
                        continue
                    trades += 1
                    bet_up = (p >= 0.5)
                    won = 1 if bet_up == bool(actual) else 0
                    wins += won
                    pnl += 1.0 if won else -1.0
                wr = (wins / trades) if trades else 0.0
                cal_by_edge_per_tf[f"{edge:.2f}"] = {
                    "trades": trades, "wins": wins,
                    "wr": round(wr, 4),
                    "pnl": round(pnl, 2),
                }
            summary["calibrated_by_edge"] = cal_by_edge_per_tf
            summary["per_tf_calibrators_fitted"] = sorted(tf_isos.keys())
            summary["calibrator_fitted"] = True
        else:
            summary["calibrator_fitted"] = False

    if return_preds:
        summary["_preds"] = preds
    return summary


def train_and_calibrate(rows: list[dict], save: bool = True) -> "model_mod.RegimeModel":
    """End-to-end: run walk-forward to get OOF preds, fit isotonic calibrator,
    train final RegimeModel on all rows, attach calibrator, save.
    Returns the trained+calibrated RegimeModel."""
    log.info("walk-forward to get OOF preds for calibration...")
    summary = walk_forward(rows, return_preds=True)
    preds = summary.pop("_preds", [])
    log.info("WF summary: %s", json.dumps(summary, indent=2))

    log.info("training final RegimeModel on all %d rows...", len(rows))
    final_mdl = model_mod.train_regime_models(rows)

    if preds:
        from collections import defaultdict
        preds_by_tf: dict[str, list[tuple[float, int]]] = defaultdict(list)
        for p, y, tf in preds:
            preds_by_tf[tf].append((p, y))
        tf_isos = model_mod.fit_tf_calibrators(preds_by_tf)
        if tf_isos:
            model_mod.attach_calibrator(final_mdl, tf_isos)
            counts = {tf: len(preds_by_tf[tf]) for tf in tf_isos}
            log.info("per-tf calibrators attached: %s", counts)
        else:
            # Fallback to single global calibrator if per-tf fit failed
            oof_p = [p for p, _, _ in preds]
            oof_y = [int(a) for _, a, _ in preds]
            iso = model_mod.fit_calibrator(oof_p, oof_y)
            if iso is not None:
                model_mod.attach_calibrator(final_mdl, iso)
                log.info("global calibrator attached (fitted on %d OOF preds)", len(preds))
            else:
                log.warning("calibrator fit failed — saving model uncalibrated")

    if save:
        path = final_mdl.save()
        log.info("saved: %s", path)
    return final_mdl


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--calibrate", action="store_true",
                    help="After WF, fit isotonic + train final model + save with calibrator")
    ap.add_argument("--exclude-histback", action="store_true",
                    help="Skip histback_* rows (label-leaked: won=1 by construction)")
    args = ap.parse_args()

    st = Store()
    rows = _gather_labeled_rows(st, exclude_histback=args.exclude_histback)
    print(f"Gathered {len(rows)} labeled rows "
          f"(exclude_histback={args.exclude_histback}).")

    if args.calibrate:
        train_and_calibrate(rows, save=True)
    else:
        result = walk_forward(rows)
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
