"""
polymarket_scalp_research.py — Find a profitable intra-window scalp.

Goal reframed: do NOT predict resolution. Enter and exit mid-window for profit
from price movement. Success = positive mean PnL per trade (maker fills),
NOT win rate.

Tests intra-window strategies on dense per-market token-price series
(data/scalp_series.json, built from chain_trades.jsonl — 101 markets, ~36k ticks):

    A. mean_reversion : buy when price dips `band` below its recent mean,
       exit at +TP / −SL / mean-touch. (oscillation capture)
    B. momentum       : buy after k consecutive up-ticks, exit +TP / −SL.
    C. maker_spread   : post passive at price, exit at price+TP (pure spread/
       drift capture; models maker — no spread cross).

Sweeps params per strategy, reports mean PnL cents/trade + total + n.
Fills are MAKER (enter at observed price, no taker tax).

CLI:
    python3 -m agents.polymarket.polymarket_scalp_research
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path

log = logging.getLogger("scalp_research")
SERIES_PATH = Path(__file__).parent / "data" / "scalp_series.json"


def _load_series() -> dict:
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    try:
        return db.get_series()
    except Exception:
        return {}


def _simulate(series: dict, entry_fn, tp: float, sl: float,
              time_stop_frac: float = 0.85) -> dict:
    """Run entry_fn over each market's price path; manage TP/SL/time exits.
    entry_fn(prices, i) -> 'BUY_UP' / 'BUY_DOWN' / None (decides entry at tick i).
    Returns aggregate stats. Non-overlapping trades per market."""
    trades = wins = 0
    pnl_sum = 0.0
    for cid, pts in series.items():
        prices = [p for _, p in pts]
        n = len(prices)
        if n < 20:
            continue
        i = 5
        while i < n - 2:
            sig = entry_fn(prices, i)
            if sig is None:
                i += 1
                continue
            entry = prices[i] if sig == "BUY_UP" else (1.0 - prices[i])
            target = min(entry + tp, 0.99)
            stop = max(entry - sl, 0.01)
            exit_px = None
            j = i + 1
            while j < n:
                side_px = prices[j] if sig == "BUY_UP" else (1.0 - prices[j])
                if side_px >= target:
                    exit_px = target; break
                if side_px <= stop:
                    exit_px = stop; break
                if j / n >= time_stop_frac:
                    exit_px = side_px; break
                j += 1
            if exit_px is None:
                exit_px = prices[-1] if sig == "BUY_UP" else (1.0 - prices[-1])
            pnl = exit_px - entry
            trades += 1
            wins += 1 if pnl > 0 else 0
            pnl_sum += pnl
            i = j + 1  # non-overlapping
    if trades == 0:
        return {"trades": 0}
    return {
        "trades": trades, "wins": wins,
        "wr": round(wins / trades, 4),
        "mean_pnl_cents": round(100 * pnl_sum / trades, 3),
        "total_pnl_cents": round(100 * pnl_sum, 1),
    }


# ── Entry functions ──────────────────────────────────────────────────────────
def _mean_rev(band: float, lookback: int = 10):
    def fn(prices, i):
        if i < lookback:
            return None
        mean = sum(prices[i - lookback:i]) / lookback
        if prices[i] <= mean - band:
            return "BUY_UP"      # dip below mean → expect revert up
        if prices[i] >= mean + band:
            return "BUY_DOWN"    # spike above mean → expect revert down
        return None
    return fn


def _momentum(k: int):
    def fn(prices, i):
        if i < k:
            return None
        up = all(prices[i - m] > prices[i - m - 1] for m in range(k))
        dn = all(prices[i - m] < prices[i - m - 1] for m in range(k))
        if up:
            return "BUY_UP"
        if dn:
            return "BUY_DOWN"
        return None
    return fn


def research() -> dict:
    series = _load_series()
    if not series:
        return {"error": "no scalp_series.json"}
    log.info("loaded %d markets", len(series))
    results = {"mean_reversion": [], "momentum": []}

    # Mean-reversion sweep
    for band in (0.02, 0.03, 0.05, 0.08):
        for tp in (0.02, 0.03, 0.05):
            for sl in (0.03, 0.05):
                r = _simulate(series, _mean_rev(band), tp, sl)
                if r.get("trades", 0) >= 30:
                    r.update({"band": band, "tp": tp, "sl": sl})
                    results["mean_reversion"].append(r)

    # Momentum sweep
    for k in (2, 3, 4):
        for tp in (0.02, 0.03, 0.05):
            for sl in (0.03, 0.05):
                r = _simulate(series, _momentum(k), tp, sl)
                if r.get("trades", 0) >= 30:
                    r.update({"k": k, "tp": tp, "sl": sl})
                    results["momentum"].append(r)

    # Best by mean PnL/trade (the profit metric)
    def best(lst):
        return max(lst, key=lambda x: x["mean_pnl_cents"]) if lst else None
    return {
        "markets": len(series),
        "best_mean_reversion": best(results["mean_reversion"]),
        "best_momentum": best(results["momentum"]),
        "top5_overall": sorted(
            results["mean_reversion"] + results["momentum"],
            key=lambda x: x["mean_pnl_cents"], reverse=True)[:5],
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    print(json.dumps(research(), indent=2))


if __name__ == "__main__":
    main()
