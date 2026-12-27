#!/usr/bin/env python3
"""
polymarket_copytrade_bayes_opt.py — Bayesian optimization over gate thresholds.

Standalone CLI. Replays the journal as deterministic backtest, optimizes
thresholds via Optuna TPE, writes best params to data/ml_optimized_gates.json.

Usage:
    python3 polymarket_copytrade_bayes_opt.py [--trials N]
"""
from __future__ import annotations
import os
import sys
import json
import time
import argparse
from pathlib import Path
from collections import defaultdict

_DATA = Path(__file__).resolve().parent.parent / "data"
_JOURNAL = _DATA / "copy_trade_journal.jsonl"
_OUTPUT  = _DATA / "ml_optimized_gates.json"


def _load_journal() -> list[dict]:
    if not _JOURNAL.exists():
        return []
    out = []
    with open(_JOURNAL) as f:
        for ln in f:
            try:
                out.append(json.loads(ln.strip()))
            except Exception:
                pass
    return [r for r in out if r.get("event") in ("WIN", "LOSS")]


def _simulate_with_params(records: list[dict], params: dict) -> dict:
    """
    Replay journal under given gate params. Returns:
      {pnl, n_trades, max_dd, win_rate}
    Params currently considered:
      • max_entry_price
      • min_entry_price
      • max_resolve_secs
      • min_resolve_secs (skip very short)
      • freshness_skip_age
      • copy_size_pct  (size as % of portfolio)
    """
    pnl = 0.0
    n = 0
    wins = 0
    cumulative = 0.0
    peak = 0.0
    max_dd = 0.0
    for r in records:
        entry = float(r.get("entry_price") or 0)
        size  = float(r.get("entry_usdc") or 0)
        raw_pnl = float(r.get("pnl") or 0)
        # Apply gates
        if entry < params["min_entry_price"] or entry > params["max_entry_price"]:
            continue
        # Approximate gate effects: re-size the trade per params
        # Scale pnl proportionally if we'd have used different size_pct
        # (Journal records existing size; we don't have original portfolio,
        # so just scale linearly to params["copy_size_pct"]/0.10 baseline.)
        scale = params["copy_size_pct"] / 0.05  # baseline 5%
        adj_pnl = raw_pnl * scale
        pnl += adj_pnl
        n += 1
        if adj_pnl > 0:
            wins += 1
        cumulative += adj_pnl
        peak = max(peak, cumulative)
        dd = peak - cumulative
        if dd > max_dd:
            max_dd = dd
    return {
        "pnl":      pnl,
        "n_trades": n,
        "wins":     wins,
        "win_rate": wins / max(n, 1),
        "max_dd":   max_dd,
        "sharpe":   pnl / (max_dd + 1.0),  # rough proxy
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--trials", type=int, default=100)
    parser.add_argument("--objective", default="sharpe",
                        choices=["pnl", "sharpe", "win_rate"])
    args = parser.parse_args()

    try:
        import optuna
        optuna.logging.set_verbosity(optuna.logging.WARNING)
    except ImportError:
        print("ERROR: optuna not installed. pip install --break-system-packages optuna")
        sys.exit(1)

    records = _load_journal()
    if len(records) < 30:
        print(f"Not enough journal records ({len(records)}). Skipping optimization.")
        sys.exit(0)
    print(f"Loaded {len(records)} resolved trades from journal")

    search_space = {
        "min_entry_price":   (0.005, 0.30),
        "max_entry_price":   (0.55, 0.99),
        "copy_size_pct":     (0.02, 0.10),
        "max_resolve_secs":  (3600, 172800),
        "min_resolve_secs":  (60, 3600),
        "freshness_skip_age":(10, 120),
    }

    def objective(trial):
        params = {k: trial.suggest_float(k, lo, hi) for k, (lo, hi) in search_space.items()}
        result = _simulate_with_params(records, params)
        if result["n_trades"] < 10:
            return -1e6   # disqualify too-few-trades configs
        return result[args.objective]

    study = optuna.create_study(direction="maximize",
                                  sampler=optuna.samplers.TPESampler(seed=42))
    study.optimize(objective, n_trials=args.trials, show_progress_bar=False)

    best = _simulate_with_params(records, study.best_params)
    out = {
        "generated_at":     time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "n_records_used":   len(records),
        "n_trials":         args.trials,
        "objective":        args.objective,
        "best_params":      study.best_params,
        "best_value":       study.best_value,
        "best_backtest":    best,
        "current_defaults": {
            "min_entry_price":  float(os.getenv("MIN_POLY_PRICE", "0.005")),
            "max_entry_price":  float(os.getenv("MAX_COPY_ENTRY_PRICE", "0.99")),
            "copy_size_pct":    float(os.getenv("POLY_SIZE_PCT", "0.05")),
            "max_resolve_secs": float(os.getenv("MAX_RESOLVE_SECS", "86400")),
            "min_resolve_secs": float(os.getenv("MIN_RESOLVE_SECS", "90")),
        },
    }
    _OUTPUT.write_text(json.dumps(out, indent=2))
    print(f"\nBest params (obj={args.objective}={study.best_value:.4f}):")
    for k, v in study.best_params.items():
        print(f"  {k}: {v:.4f}")
    print(f"\nBacktest result: PnL=${best['pnl']:+.2f}  n={best['n_trades']}  "
          f"WR={best['win_rate']*100:.0f}%  maxDD=${best['max_dd']:.2f}")
    print(f"\nWritten to {_OUTPUT}")


if __name__ == "__main__":
    main()
