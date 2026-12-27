#!/usr/bin/env python3
"""
feature_lab.py - Data-driven feature importance for wallet strength.

Purpose: Identify which per-wallet features correlate with realized profitability
         using chain data alone. No API dependency.

Market/Domain: Polymarket copy-trade discovery.
Dependencies: scikit-learn >= 1.3, pandas >= 2.0, numpy. stdlib json/csv.
Config: no env vars; paths are hardcoded relative to agents/.
Run:    python3 feature_lab.py
Output: agents/audits/FEATURE_IMPORTANCE.md
        agents/audits/wallet_features.csv  (one row per wallet)
        agents/thresholds.json              (machine-readable gates for engine)

Method:
  Pass 1 (streaming, 6.1GB file):
    - Filter out exchange-as-wallet rows (patch #1 dead weight).
    - Per wallet: aggregate trade counts, volume, fees, sizes, timespan.
    - Per (wallet, condition_id): track net shares and signed notional.
  Post-aggregation:
    - For each (wallet, cid) with abs(net_shares) < EPS, treat as closed:
      realized_pnl_usdc += (sell_notional - buy_notional).
    - Unclosed positions are carried as open_stake (no PnL attribution).
    - Label: strong = realized_pnl > 0 AND closed_roundtrips >= 3.
  Feature importance:
    - Logistic regression (interpretable, probability-calibrated).
    - Gradient-boosted classifier (catches non-linear interactions).
    - Both with stratified 5-fold cross-validation.
  Thresholds:
    - For each top-k feature: find cut-point where P(strong) > 0.5 (logistic),
      report as threshold. Report both min and max where applicable.
"""
from __future__ import annotations

import csv
import json
import math
import os
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import StratifiedKFold
from sklearn.preprocessing import StandardScaler

# ---------------------------------------------------------------- constants --

from polymarket_copytrade_paths import DATA as AGENTS_DIR  # noqa: E402
CHAIN_PATH = AGENTS_DIR / "chain_trades.jsonl"
AUDITS_DIR = AGENTS_DIR / "audits"
AUDITS_DIR.mkdir(exist_ok=True)

FEATURE_CSV = AUDITS_DIR / "wallet_features.csv"
IMPORTANCE_MD = AUDITS_DIR / "FEATURE_IMPORTANCE.md"
THRESHOLDS_JSON = AGENTS_DIR / "thresholds.json"

EXCHANGE_PREFIXES = ("0x4bfb41d5", "0xc5d563a3")  # CTFExchange standard + neg-risk
EPS_SHARES = 0.01                                  # shares considered "closed"
MIN_TRADES = 10                                    # wallet must have >= 10 trades
MIN_ROUNDTRIPS_STRONG = 3                          # closed roundtrips to qualify as "strong"


# ---------------------------------------------------------------- aggregator --

@dataclass
class WalletAgg:
    """Per-wallet rolling aggregates built in one streaming pass."""

    trade_count: int = 0
    buy_count: int = 0
    sell_count: int = 0
    total_volume_usdc: float = 0.0
    total_fees_usdc: float = 0.0
    sum_size: float = 0.0
    sum_size_sq: float = 0.0
    ts_min: float = float("inf")
    ts_max: float = float("-inf")
    unique_cids: set[str] = field(default_factory=set)
    taker_count: int = 0
    maker_count: int = 0
    role_unknown_count: int = 0
    # Per-cid: [net_shares, signed_notional_usdc]
    #   BUY  : shares +=  size_usdc/price ; notional -= size_usdc
    #   SELL : shares -=  size_usdc/price ; notional += size_usdc
    cids: dict[str, list[float]] = field(default_factory=lambda: defaultdict(lambda: [0.0, 0.0]))


def aggregate_chain(path: Path) -> dict[str, WalletAgg]:
    """Stream chain_trades.jsonl, build per-wallet aggregates.

    Args:
        path: chain_trades.jsonl absolute path.
    Returns:
        dict mapping wallet address (lowercased) -> WalletAgg.
    Raises:
        FileNotFoundError: if the chain file is missing.
    """
    if not path.exists():
        raise FileNotFoundError(f"chain file missing: {path}")

    t0 = time.time()
    n_total = 0
    n_skip_ex = 0
    n_skip_bad = 0
    wallets: dict[str, WalletAgg] = {}

    with open(path, "r") as f:
        for line in f:
            n_total += 1
            if n_total % 1_000_000 == 0:
                print(f"  [{time.time()-t0:.1f}s] agg: processed {n_total:,}  "
                      f"wallets={len(wallets):,}", flush=True)
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                n_skip_bad += 1
                continue
            m = (r.get("maker") or "").lower()
            if not m or m.startswith(EXCHANGE_PREFIXES):
                n_skip_ex += 1
                continue
            # required numerical fields
            try:
                size = float(r.get("size_usdc") or 0.0)
                price = float(r.get("price") or 0.0)
                fee = float(r.get("fee_usdc") or 0.0)
            except (TypeError, ValueError):
                n_skip_bad += 1
                continue
            if size <= 0 or price <= 0 or price >= 1.0:
                n_skip_bad += 1
                continue
            side = r.get("side")
            cid = r.get("condition_id")
            if not cid or side not in ("BUY", "SELL"):
                n_skip_bad += 1
                continue
            ts = r.get("ts")
            role = r.get("role")

            w = wallets.get(m)
            if w is None:
                w = WalletAgg()
                wallets[m] = w

            w.trade_count += 1
            w.total_volume_usdc += size
            w.total_fees_usdc += fee
            w.sum_size += size
            w.sum_size_sq += size * size
            w.unique_cids.add(cid)
            if isinstance(ts, (int, float)) and ts > 0:
                if ts < w.ts_min:
                    w.ts_min = ts
                if ts > w.ts_max:
                    w.ts_max = ts
            if role == "taker":
                w.taker_count += 1
            elif role == "maker":
                w.maker_count += 1
            else:
                w.role_unknown_count += 1

            shares = size / price
            pair = w.cids[cid]
            if side == "BUY":
                w.buy_count += 1
                pair[0] += shares
                pair[1] -= size
            else:  # SELL
                w.sell_count += 1
                pair[0] -= shares
                pair[1] += size

    print(f"  [{time.time()-t0:.1f}s] agg: DONE  total={n_total:,}  "
          f"ex_filtered={n_skip_ex:,}  bad={n_skip_bad:,}  wallets={len(wallets):,}",
          flush=True)
    return wallets


# ---------------------------------------------------------------- features --

def featurize(wallets: dict[str, WalletAgg]) -> pd.DataFrame:
    """Collapse per-wallet aggregates into a feature row.

    Args:
        wallets: output of aggregate_chain().
    Returns:
        DataFrame with columns: address, <features>, realized_pnl_usdc,
        closed_roundtrips, open_cids, label.
    """
    rows: list[dict[str, Any]] = []
    for addr, w in wallets.items():
        if w.trade_count < MIN_TRADES:
            continue
        realized = 0.0
        closed = 0
        open_cids = 0
        open_stake = 0.0
        for cid, (net_sh, signed_notional) in w.cids.items():
            if abs(net_sh) < EPS_SHARES:
                realized += signed_notional  # sell_notional_sum - buy_notional_sum
                closed += 1
            else:
                open_cids += 1
                # magnitude of unmatched buy/sell notional as open-stake proxy
                open_stake += abs(signed_notional)
        mean_size = w.sum_size / w.trade_count
        var_size = max(0.0, w.sum_size_sq / w.trade_count - mean_size * mean_size)
        std_size = math.sqrt(var_size)
        cv_size = std_size / mean_size if mean_size > 0 else 0.0
        active_hrs = (
            (w.ts_max - w.ts_min) / 3600.0 if w.ts_max > w.ts_min else 0.0
        )
        trades_per_hour = (
            w.trade_count / active_hrs if active_hrs > 0 else float(w.trade_count)
        )
        buy_sell_ratio = (
            w.buy_count / max(1, w.sell_count)
        )
        role_tagged = w.taker_count + w.maker_count
        taker_ratio = (
            w.taker_count / role_tagged if role_tagged > 0 else float("nan")
        )
        fee_ratio = (
            w.total_fees_usdc / w.total_volume_usdc if w.total_volume_usdc > 0 else 0.0
        )
        # "strong" = profitable AND demonstrated ability to close positions
        label = int(realized > 0 and closed >= MIN_ROUNDTRIPS_STRONG)
        rows.append({
            "address": addr,
            "trade_count": w.trade_count,
            "buy_count": w.buy_count,
            "sell_count": w.sell_count,
            "buy_sell_ratio": buy_sell_ratio,
            "unique_markets": len(w.unique_cids),
            "total_volume_usdc": w.total_volume_usdc,
            "total_fees_usdc": w.total_fees_usdc,
            "fee_ratio": fee_ratio,
            "mean_size_usdc": mean_size,
            "std_size_usdc": std_size,
            "cv_size": cv_size,
            "active_hours": active_hrs,
            "trades_per_hour": trades_per_hour,
            "taker_ratio": taker_ratio,       # NaN where role data missing
            "closed_roundtrips": closed,
            "open_cids": open_cids,
            "open_stake_usdc": open_stake,
            "realized_pnl_usdc": realized,
            "label": label,
        })
    df = pd.DataFrame(rows)
    return df


# ---------------------------------------------------------------- modeling --

FEATURE_COLS = [
    "trade_count",
    "buy_count",
    "sell_count",
    "buy_sell_ratio",
    "unique_markets",
    "total_volume_usdc",
    "total_fees_usdc",
    "fee_ratio",
    "mean_size_usdc",
    "std_size_usdc",
    "cv_size",
    "active_hours",
    "trades_per_hour",
]


def fit_models(df: pd.DataFrame) -> dict[str, Any]:
    """Fit logistic regression + gradient-boosted trees; return importance & metrics.

    Args:
        df: output of featurize().
    Returns:
        dict with keys: logistic_coef, gbt_importance, auc_logistic, auc_gbt,
        n_strong, n_weak, corr_table.
    """
    X = df[FEATURE_COLS].replace([np.inf, -np.inf], np.nan).fillna(0.0).to_numpy()
    y = df["label"].to_numpy()
    n_strong = int(y.sum())
    n_weak = int(len(y) - n_strong)
    if n_strong < 10 or n_weak < 10:
        print(f"WARN: degenerate label balance strong={n_strong} weak={n_weak}",
              file=sys.stderr)
    scaler = StandardScaler()
    Xs = scaler.fit_transform(X)

    # logistic
    aucs_log: list[float] = []
    coefs: list[np.ndarray] = []
    skf = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)
    for tr, te in skf.split(Xs, y):
        clf = LogisticRegression(
            max_iter=2000, class_weight="balanced", solver="lbfgs"
        )
        clf.fit(Xs[tr], y[tr])
        p = clf.predict_proba(Xs[te])[:, 1]
        aucs_log.append(roc_auc_score(y[te], p))
        coefs.append(clf.coef_[0])
    mean_coef = np.mean(coefs, axis=0)

    # GBT
    aucs_gbt: list[float] = []
    importances: list[np.ndarray] = []
    for tr, te in skf.split(X, y):
        gbt = GradientBoostingClassifier(
            n_estimators=200, max_depth=3, learning_rate=0.05, random_state=42
        )
        gbt.fit(X[tr], y[tr])
        p = gbt.predict_proba(X[te])[:, 1]
        aucs_gbt.append(roc_auc_score(y[te], p))
        importances.append(gbt.feature_importances_)
    mean_imp = np.mean(importances, axis=0)

    # Pearson correlation with label (linear signal, interpretable sign)
    corr_rows = []
    for i, col in enumerate(FEATURE_COLS):
        col_vals = df[col].replace([np.inf, -np.inf], np.nan).fillna(0.0)
        try:
            c = float(np.corrcoef(col_vals, y)[0, 1])
        except Exception:
            c = float("nan")
        corr_rows.append((col, c, float(mean_coef[i]), float(mean_imp[i])))
    return {
        "logistic_coef": {c: float(mean_coef[i]) for i, c in enumerate(FEATURE_COLS)},
        "gbt_importance": {c: float(mean_imp[i]) for i, c in enumerate(FEATURE_COLS)},
        "auc_logistic": float(np.mean(aucs_log)),
        "auc_gbt": float(np.mean(aucs_gbt)),
        "auc_logistic_folds": [float(x) for x in aucs_log],
        "auc_gbt_folds": [float(x) for x in aucs_gbt],
        "n_strong": n_strong,
        "n_weak": n_weak,
        "corr_rows": corr_rows,
    }


def derive_thresholds(df: pd.DataFrame, top_k: int = 6) -> dict[str, Any]:
    """Pick top-k features by GBT importance, derive cut-points via ROC/F1 sweep.

    Args:
        df: featurized wallets.
        top_k: number of features to extract thresholds for.
    Returns:
        dict: {feature: {"threshold": float, "direction": "gte|lte",
                          "precision_at_threshold": float,
                          "recall_at_threshold": float,
                          "coverage": int}}.
    """
    y = df["label"].to_numpy()
    # Fit one GBT on all data to rank features (separate from CV above)
    X = df[FEATURE_COLS].replace([np.inf, -np.inf], np.nan).fillna(0.0).to_numpy()
    gbt = GradientBoostingClassifier(
        n_estimators=200, max_depth=3, learning_rate=0.05, random_state=42
    )
    gbt.fit(X, y)
    imp = gbt.feature_importances_
    ranked = sorted(zip(FEATURE_COLS, imp), key=lambda t: -t[1])[:top_k]

    out: dict[str, Any] = {}
    for feat, _score in ranked:
        vals = df[feat].replace([np.inf, -np.inf], np.nan).fillna(0.0).to_numpy()
        # Sweep: try 50 quantile candidates, record best F1 on strong class
        qs = np.linspace(0.05, 0.95, 50)
        candidates = np.quantile(vals, qs)
        best = {"f1": -1.0, "threshold": 0.0, "direction": "gte",
                "precision": 0.0, "recall": 0.0, "coverage": 0}
        for t in candidates:
            for direction in ("gte", "lte"):
                if direction == "gte":
                    pred = (vals >= t).astype(int)
                else:
                    pred = (vals <= t).astype(int)
                tp = int(((pred == 1) & (y == 1)).sum())
                fp = int(((pred == 1) & (y == 0)).sum())
                fn = int(((pred == 0) & (y == 1)).sum())
                if tp == 0:
                    continue
                prec = tp / (tp + fp) if (tp + fp) > 0 else 0.0
                rec = tp / (tp + fn) if (tp + fn) > 0 else 0.0
                if prec + rec == 0:
                    continue
                f1 = 2 * prec * rec / (prec + rec)
                if f1 > best["f1"]:
                    best = {
                        "f1": f1, "threshold": float(t), "direction": direction,
                        "precision": prec, "recall": rec,
                        "coverage": int(tp + fp),
                    }
        out[feat] = best
    return out


# ---------------------------------------------------------------- report --

def write_importance_md(
    df: pd.DataFrame, metrics: dict[str, Any], thresholds: dict[str, Any]
) -> None:
    """Write human-readable feature importance report to AUDITS_DIR."""
    lines: list[str] = []
    lines.append("# FEATURE_IMPORTANCE — chain-derived wallet strength signals")
    lines.append("")
    lines.append(f"Generated: {time.strftime('%Y-%m-%dT%H:%M:%S')}")
    lines.append(f"Source:    `agents/chain_trades.jsonl` (streaming pass)")
    lines.append(f"Wallets:   {len(df):,} (min {MIN_TRADES} trades each)")
    lines.append(f"Strong:    {metrics['n_strong']:,} "
                 f"(pnl>0 AND >={MIN_ROUNDTRIPS_STRONG} closed roundtrips)")
    lines.append(f"Weak:      {metrics['n_weak']:,}")
    lines.append(f"Base rate: {metrics['n_strong']/(metrics['n_strong']+metrics['n_weak']):.1%}")
    lines.append("")
    lines.append("## Model performance (5-fold CV, ROC-AUC)")
    lines.append("")
    lines.append(f"| Model | mean AUC | folds |")
    lines.append(f"|---|---:|---|")
    lines.append(f"| Logistic (standardized, balanced) | {metrics['auc_logistic']:.3f} | "
                 f"{[round(x,3) for x in metrics['auc_logistic_folds']]} |")
    lines.append(f"| Gradient-boosted trees            | {metrics['auc_gbt']:.3f} | "
                 f"{[round(x,3) for x in metrics['auc_gbt_folds']]} |")
    lines.append("")
    lines.append("AUC interpretation: 0.5 = random, 0.7 = useful, 0.8+ = strong predictive signal.")
    lines.append("")
    lines.append("## Feature ranking — all 13 candidates")
    lines.append("")
    lines.append("| Feature | Pearson corr | Logistic coef (std) | GBT importance |")
    lines.append("|---|---:|---:|---:|")
    for feat, corr, coef, imp in sorted(metrics["corr_rows"], key=lambda t: -t[3]):
        lines.append(f"| `{feat}` | {corr:+.3f} | {coef:+.3f} | {imp:.4f} |")
    lines.append("")
    lines.append("**Sign convention:** Pearson corr positive = feature is higher in profitable wallets.")
    lines.append("Logistic coef same convention (on standardized inputs — magnitudes comparable).")
    lines.append("")
    lines.append(f"## Recommended thresholds — top {len(thresholds)} features by GBT importance")
    lines.append("")
    lines.append("| Feature | Direction | Threshold | Precision | Recall | F1 | Coverage |")
    lines.append("|---|---|---:|---:|---:|---:|---:|")
    for feat, d in thresholds.items():
        arrow = ">=" if d["direction"] == "gte" else "<="
        lines.append(f"| `{feat}` | {arrow} | {d['threshold']:.4g} | "
                     f"{d['precision']:.2%} | {d['recall']:.2%} | "
                     f"{d['f1']:.3f} | {d['coverage']:,} |")
    lines.append("")
    lines.append("**How to read:** F1 is harmonic mean of precision+recall on the strong class.")
    lines.append("Coverage = number of wallets the threshold keeps (precision × coverage ≈ strong wallets caught).")
    lines.append("")
    lines.append("## Caveats")
    lines.append("")
    lines.append("- Window is only 24h of chain history — feature/label correlation may be noisier than multi-week data would show.")
    lines.append("- Open positions (unclosed round-trips) contribute to `open_stake_usdc` but NOT to the realized PnL label.")
    lines.append("- `taker_ratio` excluded from the model: 68% of records predate role tracking. Re-enable after engine restart + ≥7d of post-patch data.")
    lines.append("- Label uses realized PnL > 0 AND >=3 closed roundtrips. Higher closure threshold = cleaner label but smaller strong cohort.")
    lines.append("")
    lines.append("## File manifest")
    lines.append("")
    lines.append("| File | Purpose |")
    lines.append("|---|---|")
    lines.append("| `agents/audits/wallet_features.csv` | One row per wallet, all features + label |")
    lines.append("| `agents/thresholds.json`            | Machine-readable thresholds for engine gate |")
    lines.append("| `agents/audits/FEATURE_IMPORTANCE.md` | This file |")
    lines.append("")

    IMPORTANCE_MD.write_text("\n".join(lines))
    print(f"wrote {IMPORTANCE_MD}", flush=True)


def write_thresholds_json(
    thresholds: dict[str, Any], metrics: dict[str, Any]
) -> None:
    """Emit machine-readable thresholds for engine consumption."""
    payload = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "source": "feature_lab.py",
        "method": "GBT importance + F1 threshold sweep",
        "auc": {
            "logistic": metrics["auc_logistic"],
            "gbt": metrics["auc_gbt"],
        },
        "label_definition": (
            f"realized_pnl>0 AND closed_roundtrips>={MIN_ROUNDTRIPS_STRONG}"
        ),
        "min_trades_filter": MIN_TRADES,
        "thresholds": thresholds,
    }
    THRESHOLDS_JSON.write_text(json.dumps(payload, indent=2))
    print(f"wrote {THRESHOLDS_JSON}", flush=True)


def write_features_csv(df: pd.DataFrame) -> None:
    """Write the full feature frame for reproducibility + ad-hoc analysis."""
    df.to_csv(FEATURE_CSV, index=False)
    print(f"wrote {FEATURE_CSV}  ({len(df):,} rows)", flush=True)


# ---------------------------------------------------------------- main --

def main() -> int:
    t_start = time.time()
    print(f"[{time.strftime('%H:%M:%S')}] feature_lab.py start", flush=True)
    print(f"  chain file: {CHAIN_PATH}  ({CHAIN_PATH.stat().st_size:,} bytes)",
          flush=True)

    wallets = aggregate_chain(CHAIN_PATH)
    df = featurize(wallets)
    print(f"featurized: {len(df):,} wallets (after MIN_TRADES={MIN_TRADES} filter)",
          flush=True)

    if len(df) < 100:
        print(f"ERROR: only {len(df)} wallets — insufficient for modeling",
              file=sys.stderr)
        return 2

    write_features_csv(df)
    metrics = fit_models(df)
    print(f"AUC logistic={metrics['auc_logistic']:.3f} "
          f"GBT={metrics['auc_gbt']:.3f} "
          f"(strong={metrics['n_strong']}, weak={metrics['n_weak']})",
          flush=True)

    thresholds = derive_thresholds(df)
    write_importance_md(df, metrics, thresholds)
    write_thresholds_json(thresholds, metrics)
    print(f"[{time.time()-t_start:.1f}s] DONE", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
