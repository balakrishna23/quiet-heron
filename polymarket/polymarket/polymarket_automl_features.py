"""
polymarket_automl_features.py — AutoML feature engineering via tsfresh.

Extracts hundreds of candidate features from kline sequences:
    - Statistical (mean, std, skewness, kurtosis)
    - Spectral (FFT coefficients, autocorrelation)
    - Distributional (entropy, quantiles)
    - Pattern (changepoint counts, longest streaks)

Then ranks by XGBoost importance + correlation with target.
Outputs top-K features as candidate additions to features.py.

CLI:
    python3 -m agents.polymarket.polymarket_automl_features --top 10
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

try:
    from .polymarket_store import Store
    from . import polymarket_feed as feed
    from . import polymarket_features as ft
    from .polymarket_constants import ASSET_TO_BINANCE, htf_for, tf_seconds
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import polymarket_feed as feed
    from agents.polymarket import polymarket_features as ft
    from agents.polymarket.polymarket_constants import (
        ASSET_TO_BINANCE, htf_for, tf_seconds,
    )

log = logging.getLogger("automl_features")

CANDIDATES_PATH = Path(__file__).parent / "data" / "automl_candidates.json"


def _sample_histback_klines(st: Store, max_samples: int = 500) -> list:
    """Sample histback rows + re-fetch their klines for tsfresh."""
    with st._conn() as cx:
        rows = cx.execute(
            """SELECT d.asset, d.tf, d.ts, o.won, t.direction, d.condition_id
               FROM decisions d
               JOIN trades t ON t.decision_id = d.id
               JOIN outcomes o ON o.trade_id = t.id
               WHERE d.condition_id LIKE 'histback_%'
               ORDER BY RANDOM()
               LIMIT ?""",
            (max_samples,)
        ).fetchall()
    return [dict(r) for r in rows]


def _build_tsfresh_input(samples: list, n_bars: int = 50):
    """Fetch klines per sample, format as tsfresh long-form DataFrame.
    Returns (df, y) where df has columns [id, time, value_*]."""
    import pandas as pd
    log.info("fetching klines for %d samples (this takes a while)...", len(samples))

    records = []
    y_list = []
    for i, s in enumerate(samples):
        symbol = ASSET_TO_BINANCE.get(s["asset"])
        if not symbol:
            continue
        # Fetch klines ending at decision time
        end_ms = int(s["ts"]) * 1000
        kl = feed.fetch_binance_klines_until(symbol, s["tf"], end_ms, limit=n_bars)
        if not kl or len(kl) < n_bars:
            continue
        for t, k in enumerate(kl[-n_bars:]):
            records.append({
                "id": i,
                "time": t,
                "close": k["close"],
                "high": k["high"],
                "low": k["low"],
                "volume": k["volume"],
                "taker_buy_volume": k["taker_buy_volume"],
            })
        # Actual_up label
        won = int(s["won"])
        bet_up = s["direction"] == "UP"
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
        y_list.append({"id": i, "actual_up": actual_up})
        if (i + 1) % 50 == 0:
            log.info("  fetched %d/%d", i + 1, len(samples))

    df = pd.DataFrame(records)
    y_df = pd.DataFrame(y_list).set_index("id")["actual_up"]
    return df, y_df


def extract_and_rank(top_k: int = 10, max_samples: int = 300,
                    n_bars: int = 50) -> dict:
    """Run tsfresh extraction + XGBoost ranking. Returns top features."""
    import pandas as pd
    import xgboost as xgb
    from tsfresh import extract_features
    from tsfresh.feature_extraction import MinimalFCParameters
    from tsfresh.utilities.dataframe_functions import impute

    st = Store()
    samples = _sample_histback_klines(st, max_samples=max_samples)
    if len(samples) < 100:
        raise RuntimeError(f"too few histback samples: {len(samples)}")

    df, y = _build_tsfresh_input(samples, n_bars=n_bars)
    if len(df) == 0:
        raise RuntimeError("no klines fetched")

    log.info("extracting tsfresh features (MinimalFCParameters)...")
    # MinimalFCParameters = ~10 stats × N columns; full would be 700+ features
    fc = MinimalFCParameters()
    extracted = extract_features(
        df, column_id="id", column_sort="time",
        default_fc_parameters=fc,
        disable_progressbar=True, n_jobs=2,
    )
    impute(extracted)
    log.info("extracted %d candidate features", extracted.shape[1])

    # Align with y
    common_ids = extracted.index.intersection(y.index)
    X = extracted.loc[common_ids].values
    y_arr = y.loc[common_ids].values
    log.info("training XGBoost to rank features (n=%d)...", len(X))

    clf = xgb.XGBClassifier(
        n_estimators=200, max_depth=4, learning_rate=0.05,
        tree_method="hist", verbosity=0,
    )
    clf.fit(X, y_arr)

    importances = clf.feature_importances_
    feature_names = extracted.columns.tolist()
    paired = sorted(zip(feature_names, importances), key=lambda x: -x[1])

    top = [{"feature": n, "importance": round(float(imp), 5)}
           for n, imp in paired[:top_k]]

    CANDIDATES_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(CANDIDATES_PATH, "w") as f:
        json.dump({
            "top_k": top_k,
            "n_samples": len(X),
            "n_extracted": extracted.shape[1],
            "candidates": top,
        }, f, indent=2)
    log.info("saved → %s", CANDIDATES_PATH)
    return {"candidates": top, "n_extracted": extracted.shape[1]}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--max-samples", type=int, default=300)
    ap.add_argument("--n-bars", type=int, default=50)
    args = ap.parse_args()
    result = extract_and_rank(top_k=args.top, max_samples=args.max_samples,
                              n_bars=args.n_bars)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
