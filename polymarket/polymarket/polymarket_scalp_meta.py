"""
polymarket_scalp_meta.py — Meta-labeling filter on the MR scalp edge.

López de Prado meta-labeling: the mean-reversion RULE is the bet generator
(it says WHEN + WHICH SIDE). A secondary ML model predicts P(this specific
signal wins) from features observable at entry time, and we trade ONLY when
P(win) >= threshold. ML never predicts price (that's efficient/coinflip) — it
filters the rule's own signals to lift WR.

Base rule: meanrev band=0.08, TP=0.05, SL=0.05, time_stop 0.85 (the proven
config: 67.6% WR, +2.53c/trade on raw data).

Meta-features (all computable at entry from the price path alone — book/HL
flow can be appended live later):
    dev_abs        |price - mean|              (signal strength)
    dev_norm       dev_abs / band
    dist_half      |price - 0.50|              (extremity)
    vol10          std of last 10 ticks        (local volatility)
    mom3           price - price[-3]           (short momentum into entry)
    accel          mom3 - (price[-3]-price[-6])(momentum change)
    time_frac      i / n                       (position in window)
    run_len        consecutive same-direction ticks before entry
    side_up        1 if BUY_UP else 0

Walk-forward: train meta-model on earlier markets, test on later, measure WR
at P-thresholds. Reports whether the filter pushes 67.6% -> 70%+.

CLI:
    python3 -m agents.polymarket.polymarket_scalp_meta
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

log = logging.getLogger("scalp_meta")
SERIES_PATH = Path(__file__).parent / "data" / "scalp_series.json"  # legacy (DB now)


def _db_series():
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    return db.get_series()

BAND = 0.08
TP = 0.05
SL = 0.05
TIME_STOP_FRAC = 0.85
LOOKBACK = 10


MODEL_PATH = Path(__file__).parent / "data" / "scalp_meta_model.pkl"
FEAT_NAMES = ["dev_abs", "dev_norm", "dist_half", "vol10", "mom3",
              "accel", "run_len", "side_up"]


def _std(xs: list[float]) -> float:
    if len(xs) < 2:
        return 0.0
    m = sum(xs) / len(xs)
    return (sum((x - m) ** 2 for x in xs) / len(xs)) ** 0.5


def features_at(prices: list[float], i: int, side: str) -> list[float]:
    """Causal meta-features at entry index i (entry-time info only — NO i/n).
    Shared by backtest and live trader so train/serve features never drift."""
    mean = sum(prices[i - LOOKBACK:i]) / LOOKBACK
    dev = prices[i] - mean
    recent = prices[max(0, i - LOOKBACK):i + 1]
    mom3 = prices[i] - prices[i - 3] if i >= 3 else 0.0
    mom6 = prices[i - 3] - prices[i - 6] if i >= 6 else 0.0
    run = 0
    k = i
    step = (prices[i] - prices[i - 1]) if i > 0 else 0.0
    while k > 0 and (prices[k] - prices[k - 1]) * step > 0:
        run += 1; k -= 1
    return [abs(dev), abs(dev) / BAND, abs(prices[i] - 0.5),
            _std(recent), mom3, mom3 - mom6, float(run),
            1.0 if side == "UP" else 0.0]


def features_live(recent_prices: list[float], side: str) -> list[float] | None:
    """Build the meta-feature vector live from a recent UP-mid series.
    recent_prices: chronological UP-token mids, current price = last element."""
    if len(recent_prices) < LOOKBACK + 1:
        return None
    return features_at(recent_prices, len(recent_prices) - 1, side)


def train_and_save() -> dict:
    """Fit the meta-model on all backtest signals; persist with joblib."""
    import numpy as np
    import joblib
    from sklearn.ensemble import GradientBoostingClassifier
    series = _db_series()
    if not series:
        return {"error": "no series in DB"}
    rows = _gen_signals(series)
    if len(rows) < 200:
        return {"error": f"too_few ({len(rows)})"}
    X = np.array([r["feat"] for r in rows])
    y = np.array([r["win"] for r in rows])
    clf = GradientBoostingClassifier(
        n_estimators=120, max_depth=3, learning_rate=0.05,
        subsample=0.8, min_samples_leaf=30)
    clf.fit(X, y)
    joblib.dump({"model": clf, "feat_names": FEAT_NAMES,
                 "n_train": len(rows), "base_wr": float(y.mean())}, MODEL_PATH)
    return {"saved": str(MODEL_PATH), "n_train": len(rows),
            "base_wr": round(float(y.mean()), 4)}


_CACHE = {}


def load_model():
    """Lazy-load persisted meta-model (cached). Returns clf or None."""
    if "m" in _CACHE:
        return _CACHE["m"]
    try:
        import joblib
        _CACHE["m"] = joblib.load(MODEL_PATH).get("model")
    except Exception:
        _CACHE["m"] = None
    return _CACHE["m"]


def p_win(feat: list[float]) -> float | None:
    """P(this MR signal wins) from the meta-model. None if no model/feat."""
    clf = load_model()
    if clf is None or not feat:
        return None
    try:
        import numpy as np
        return float(clf.predict_proba(np.array([feat]))[0, 1])
    except Exception:
        return None


def _gen_signals(series: dict) -> list[dict]:
    """Replay the MR rule over every market; emit one row per entry with
    entry-time features + realized win label (non-overlapping trades)."""
    rows = []
    for cid, pts in series.items():
        prices = [p for _, p in pts]
        n = len(prices)
        if n < 25:
            continue
        i = LOOKBACK
        while i < n - 2:
            mean = sum(prices[i - LOOKBACK:i]) / LOOKBACK
            dev = prices[i] - mean
            side = None
            if dev <= -BAND:
                side = "UP"
            elif dev >= BAND:
                side = "DOWN"
            if side is None:
                i += 1
                continue
            entry = prices[i] if side == "UP" else (1.0 - prices[i])
            target = min(entry + TP, 0.99)
            stop = max(entry - SL, 0.01)
            exit_px = None
            j = i + 1
            while j < n:
                sp = prices[j] if side == "UP" else (1.0 - prices[j])
                if sp >= target:
                    exit_px = target; break
                if sp <= stop:
                    exit_px = stop; break
                if j / n >= TIME_STOP_FRAC:
                    exit_px = sp; break
                j += 1
            if exit_px is None:
                exit_px = prices[-1] if side == "UP" else (1.0 - prices[-1])
            pnl = exit_px - entry
            rows.append({
                "cid_idx": None,  # filled later for ordering
                "feat": features_at(prices, i, side),  # shared causal extractor
                "win": 1 if pnl > 0 else 0,
                "pnl": pnl,
            })
            i = j + 1
    return rows


def run() -> dict:
    series = _db_series()
    if not series:
        return {"error": "no series in DB"}
    # deterministic market order (no Date/random) for walk-forward split
    cids = sorted(series.keys())
    rows = _gen_signals({c: series[c] for c in cids})
    # tag rows with their market order so split is temporal-ish
    # (re-gen per market to keep ordering)
    ordered = []
    for ci, c in enumerate(cids):
        sub = _gen_signals({c: series[c]})
        for r in sub:
            r["cid_idx"] = ci
        ordered.extend(sub)
    rows = ordered
    n = len(rows)
    if n < 200:
        return {"error": f"too_few_signals ({n})"}

    base_wr = sum(r["win"] for r in rows) / n
    base_pnl = 100 * sum(r["pnl"] for r in rows) / n

    # walk-forward by market index: train on first 60%, test on last 40%
    split_idx = sorted(set(r["cid_idx"] for r in rows))
    cut = split_idx[int(len(split_idx) * 0.6)]
    train = [r for r in rows if r["cid_idx"] < cut]
    test = [r for r in rows if r["cid_idx"] >= cut]
    if len(train) < 100 or len(test) < 50:
        return {"error": "bad_split", "train": len(train), "test": len(test)}

    try:
        import numpy as np
        from sklearn.ensemble import GradientBoostingClassifier
        Xtr = np.array([r["feat"] for r in train])
        ytr = np.array([r["win"] for r in train])
        Xte = np.array([r["feat"] for r in test])
        clf = GradientBoostingClassifier(
            n_estimators=120, max_depth=3, learning_rate=0.05,
            subsample=0.8, min_samples_leaf=30)
        clf.fit(Xtr, ytr)
        pwin = clf.predict_proba(Xte)[:, 1]
    except Exception as e:
        return {"error": f"sklearn: {e}"}

    test_base_wr = sum(r["win"] for r in test) / len(test)
    test_base_pnl = 100 * sum(r["pnl"] for r in test) / len(test)

    grid = []
    for thr in (0.50, 0.55, 0.58, 0.60, 0.62, 0.65, 0.68, 0.70):
        sel = [(test[k], pwin[k]) for k in range(len(test)) if pwin[k] >= thr]
        if len(sel) < 20:
            grid.append({"thr": thr, "n": len(sel), "note": "too_few"})
            continue
        w = sum(r["win"] for r, _ in sel) / len(sel)
        pnl = 100 * sum(r["pnl"] for r, _ in sel) / len(sel)
        grid.append({
            "thr": thr, "n": len(sel),
            "trade_rate": round(len(sel) / len(test), 3),
            "wr": round(w, 4), "mean_pnl_cents": round(pnl, 3),
            "wr_lift": round(w - test_base_wr, 4),
        })

    feat_names = ["dev_abs", "dev_norm", "dist_half", "vol10", "mom3",
                  "accel", "run_len", "side_up"]
    try:
        imp = dict(zip(feat_names,
                       [round(float(x), 3) for x in clf.feature_importances_]))
        imp = dict(sorted(imp.items(), key=lambda kv: -kv[1]))
    except Exception:
        imp = {}

    return {
        "signals_total": n,
        "base_wr_all": round(base_wr, 4),
        "base_pnl_all": round(base_pnl, 3),
        "train_n": len(train), "test_n": len(test),
        "test_base_wr": round(test_base_wr, 4),
        "test_base_pnl": round(test_base_pnl, 3),
        "feature_importance": imp,
        "threshold_grid": grid,
        "best_70plus": [g for g in grid
                        if g.get("wr", 0) >= 0.70 and g.get("n", 0) >= 20],
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    print(json.dumps(run(), indent=2))


if __name__ == "__main__":
    main()
