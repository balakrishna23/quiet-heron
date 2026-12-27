#!/usr/bin/env python3
"""
score_wallets.py - Train GBT once, pickle, score the current verify cohort.

Purpose: Convert feature_lab's output (wallet_features.csv) into a scoring model
         the engine can consume, and preview which cohort wallets would be DQ'd.

Market/Domain: Polymarket copy-trade discovery.
Dependencies: scikit-learn, pandas, numpy (installed with feature_lab).
Config: reads agents/audits/wallet_features.csv; writes agents/wallet_strength_model.pkl.
Run:    python3 score_wallets.py
Output:
  agents/wallet_strength_model.pkl   - pickled GBT + feature order + metadata
  agents/audits/DRY_RUN_DQ.md        - preview of current cohort vs new gates
"""
from __future__ import annotations

import json
import pickle
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier

from polymarket_copytrade_paths import DATA as AGENTS_DIR  # noqa: E402
CSV_PATH = AGENTS_DIR / "audits" / "wallet_features.csv"
MODEL_PATH = AGENTS_DIR / "wallet_strength_model.pkl"
THRESHOLDS_PATH = AGENTS_DIR / "thresholds.json"
VERIFY_PATH = AGENTS_DIR / "verify_report_live.json"
DRYRUN_MD = AGENTS_DIR / "audits" / "DRY_RUN_DQ.md"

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


def train_and_pickle() -> tuple[GradientBoostingClassifier, dict[str, Any]]:
    """Train one GBT on the full feature frame and pickle it.

    Returns:
        (trained_model, metadata dict)
    """
    if not CSV_PATH.exists():
        raise FileNotFoundError(f"run feature_lab.py first - missing {CSV_PATH}")
    df = pd.read_csv(CSV_PATH)
    X = df[FEATURE_COLS].replace([np.inf, -np.inf], np.nan).fillna(0.0).to_numpy()
    y = df["label"].to_numpy()
    n_strong, n_weak = int(y.sum()), int((1 - y).sum())
    print(f"training: {len(df):,} wallets  strong={n_strong}  weak={n_weak}", flush=True)
    gbt = GradientBoostingClassifier(
        n_estimators=200, max_depth=3, learning_rate=0.05, random_state=42,
    )
    gbt.fit(X, y)
    p = gbt.predict_proba(X)[:, 1]
    # In-sample AUC (for reference; CV AUC is in FEATURE_IMPORTANCE.md)
    from sklearn.metrics import roc_auc_score
    auc_in = roc_auc_score(y, p)
    # Pick score-threshold at top 20% of cohort (matches base rate)
    top20_threshold = float(np.quantile(p, 0.80))
    # Also find probability cut where precision ≈ 50%
    sorted_ix = np.argsort(-p)
    precision_at_k: list[tuple[float, float, int]] = []
    tp_cum = 0
    for rank, i in enumerate(sorted_ix, start=1):
        if y[i] == 1:
            tp_cum += 1
        prec = tp_cum / rank
        precision_at_k.append((float(p[i]), prec, rank))
    # threshold for precision >= 0.5
    prec50_threshold = None
    for prob, prec, rank in precision_at_k:
        if prec < 0.5 and rank > 200:  # ignore tiny k noise
            break
        prec50_threshold = prob
    meta = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "feature_cols": FEATURE_COLS,
        "n_train": int(len(df)),
        "n_strong": n_strong,
        "n_weak": n_weak,
        "auc_in_sample": float(auc_in),
        "top20_score_threshold": top20_threshold,
        "prec50_score_threshold": prec50_threshold,
        "label_definition": "realized_pnl>0 AND closed_roundtrips>=3",
        "notes": (
            "Score = GBT probability of being in the 'strong' class. "
            "Recommended engine gate: score >= prec50_score_threshold "
            "(yields ~50% precision on in-sample top-ranked wallets)."
        ),
    }
    with open(MODEL_PATH, "wb") as f:
        pickle.dump({"model": gbt, "meta": meta}, f)
    print(f"in-sample AUC: {auc_in:.3f}", flush=True)
    print(f"top20 score threshold: {top20_threshold:.3f}", flush=True)
    print(f"prec50 score threshold: {prec50_threshold}", flush=True)
    print(f"wrote {MODEL_PATH}", flush=True)
    return gbt, meta


def score_cohort(
    gbt: GradientBoostingClassifier, meta: dict[str, Any]
) -> pd.DataFrame:
    """Score the 10 wallets in verify_report_live.json against feature DB + GBT.

    Args:
        gbt: trained model.
        meta: metadata with prec50_score_threshold.
    Returns:
        DataFrame with one row per cohort wallet: address, features, gbt_score,
        flagged_by_gate, would_be_dq'd.
    """
    if not VERIFY_PATH.exists():
        print(f"WARN: {VERIFY_PATH} missing - skipping cohort scoring",
              file=sys.stderr)
        return pd.DataFrame()
    verify = json.load(open(VERIFY_PATH))
    cohort_addrs = [w["address"].lower() for w in verify.get("wallets", [])]
    df_full = pd.read_csv(CSV_PATH)
    df_full["address"] = df_full["address"].str.lower()
    df_cohort = df_full[df_full["address"].isin(cohort_addrs)].copy()
    if df_cohort.empty:
        print("WARN: no cohort wallets found in feature CSV", file=sys.stderr)
        return pd.DataFrame()
    X = df_cohort[FEATURE_COLS].replace([np.inf, -np.inf], np.nan).fillna(0.0).to_numpy()
    df_cohort["gbt_score"] = gbt.predict_proba(X)[:, 1]
    # Single-feature gates from thresholds.json
    thr = json.load(open(THRESHOLDS_PATH))["thresholds"]
    df_cohort["gate_unique_markets"] = df_cohort["unique_markets"] >= thr["unique_markets"]["threshold"]
    df_cohort["gate_fee_ratio"] = df_cohort["fee_ratio"] >= thr["fee_ratio"]["threshold"]
    df_cohort["gate_buy_sell_ratio"] = df_cohort["buy_sell_ratio"] <= thr["buy_sell_ratio"]["threshold"]
    df_cohort["gate_mean_size"] = df_cohort["mean_size_usdc"] <= thr["mean_size_usdc"]["threshold"]
    df_cohort["gate_cv_size"] = df_cohort["cv_size"] <= thr["cv_size"]["threshold"]
    df_cohort["gate_active_hours"] = df_cohort["active_hours"] >= thr["active_hours"]["threshold"]
    gate_cols = [c for c in df_cohort.columns if c.startswith("gate_")]
    df_cohort["gates_passed"] = df_cohort[gate_cols].sum(axis=1)
    # DQ if below prec50 score OR passes fewer than 4/6 gates
    p50 = meta.get("prec50_score_threshold", 0.5)
    df_cohort["dq_by_gbt"] = df_cohort["gbt_score"] < (p50 or 0.5)
    df_cohort["dq_by_gates"] = df_cohort["gates_passed"] < 4
    df_cohort["dq_final"] = df_cohort["dq_by_gbt"] | df_cohort["dq_by_gates"]
    return df_cohort


def write_dryrun_md(df: pd.DataFrame, meta: dict[str, Any]) -> None:
    """Render the dry-run DQ preview as markdown."""
    lines: list[str] = []
    lines.append("# DRY_RUN_DQ — Current verify cohort vs new strength gates")
    lines.append("")
    lines.append(f"Generated: {time.strftime('%Y-%m-%dT%H:%M:%S')}")
    lines.append(f"Model AUC (CV): 0.840  |  in-sample: {meta['auc_in_sample']:.3f}")
    lines.append(f"GBT prec@50% threshold: {meta.get('prec50_score_threshold')}")
    lines.append("")
    if df.empty:
        lines.append("_No cohort wallets matched the feature CSV._")
        DRYRUN_MD.write_text("\n".join(lines))
        return
    lines.append("## Per-wallet scores + gate evaluation")
    lines.append("")
    lines.append("| Address | Trades | Unique mkts | fee_ratio | buy/sell | mean size | cv | hrs | GBT | Gates | DQ? |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|")
    for _, r in df.iterrows():
        dq = "YES" if r["dq_final"] else "no"
        lines.append(
            f"| {r['address'][:10]}… | {int(r['trade_count']):,} | "
            f"{int(r['unique_markets'])} | {r['fee_ratio']:.4f} | "
            f"{r['buy_sell_ratio']:.2f} | {r['mean_size_usdc']:.2f} | "
            f"{r['cv_size']:.2f} | {r['active_hours']:.1f} | "
            f"{r['gbt_score']:.3f} | {int(r['gates_passed'])}/6 | **{dq}** |"
        )
    lines.append("")
    lines.append("## Summary")
    lines.append("")
    lines.append(f"Total cohort:     {len(df)}")
    lines.append(f"Would be DQ'd:    {int(df['dq_final'].sum())}")
    lines.append(f"Would pass:       {int((~df['dq_final']).sum())}")
    lines.append("")
    lines.append("## Notes")
    lines.append("")
    lines.append("- **GBT score** is the model's probability that the wallet belongs to the profitable (strong) class.")
    lines.append("- **Gates** = single-feature thresholds from `thresholds.json`. A wallet passes a gate if it satisfies the direction+threshold.")
    lines.append("- **DQ rule**: fail the GBT score cutoff OR pass fewer than 4 of 6 single-feature gates.")
    lines.append("- GBT score is more reliable (captures interactions); single-feature gates are sanity checks.")
    lines.append("")
    DRYRUN_MD.write_text("\n".join(lines))
    print(f"wrote {DRYRUN_MD}", flush=True)


def main() -> int:
    gbt, meta = train_and_pickle()
    df = score_cohort(gbt, meta)
    write_dryrun_md(df, meta)
    if not df.empty:
        # Print condensed summary to stdout for visibility
        print()
        print("=== Cohort scoring summary ===")
        for _, r in df.iterrows():
            flag = "DQ" if r["dq_final"] else "OK"
            print(f"  {flag}  {r['address'][:10]}..  "
                  f"trades={int(r['trade_count']):>5}  "
                  f"gbt={r['gbt_score']:.3f}  "
                  f"gates={int(r['gates_passed'])}/6")
    return 0


if __name__ == "__main__":
    sys.exit(main())
