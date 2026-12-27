"""
polymarket_poly_backtest.py — Backtest scalp+Markov on REAL Polymarket trade data.

Uses the copytrade on-chain store (agents/copytrade/data/trades.db, 3.14M trades)
which contains dense per-token price ticks for every market — including our
BTC/ETH/SOL Up/Down markets.

For each updown market (condition_ids drawn from histback/live decisions):
    1. Pull its trade-price series from trades.db, ordered by ts.
    2. Walk the series. At each tick (entry candidate), run the markov-confirmed
       scalp_signal using the price history up to that point.
    3. If SCALP → simulate forward through later ticks; exit on TP/SL/time-stop.
    4. Aggregate WR + PnL, split by markov-confirmed vs fair-only.

This validates the technique on REAL price paths NOW, instead of waiting days
for the live scalp_logger to accumulate data.

CLI:
    python3 -m agents.polymarket.polymarket_poly_backtest --markets 300
"""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
import sys
from pathlib import Path

try:
    from . import polymarket_markov as mk
    from . import polymarket_scalp as scalp
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_markov as mk
    from agents.polymarket import polymarket_scalp as scalp

log = logging.getLogger("poly_backtest")

POLY_DB = Path(__file__).parent.parent / "copytrade" / "data" / "trades.db"
BT_DB   = Path(__file__).parent / "data" / "polymarket.db"

ENTRY_EDGE = scalp.ENTRY_EDGE
TAKE_PROFIT = scalp.TAKE_PROFIT
STOP_LOSS = scalp.STOP_LOSS
MIN_HISTORY = 30          # ticks before we trust a markov matrix
MIN_TICKS_FWD = 3         # need forward ticks to simulate exit


def _updown_condition_ids(limit: int) -> list[str]:
    """Updown market condition_ids. Prefer the curated list extracted from the
    chain log (data/updown_cids.json, 146 markets); fall back to bt decisions."""
    curated = Path(__file__).parent / "data" / "updown_cids.json"  # legacy
    if curated.exists():
        try:
            try:
                from . import polymarket_scalp_db as _d
            except ImportError:
                from agents.polymarket import polymarket_scalp_db as _d
            cids = _d.kv_get("updown_cids") or json.loads(curated.read_text()) if curated.exists() else []
            if cids:
                return cids[:limit] if limit else cids
        except Exception:
            pass
    bt = sqlite3.connect(f"file:{BT_DB}?mode=ro", uri=True)
    cur = bt.execute(
        "SELECT DISTINCT condition_id FROM trades WHERE condition_id LIKE '0x%'"
    )
    cids = [r[0] for r in cur.fetchall()]
    bt.close()
    return cids[:limit] if limit else cids


def _price_series(poly: sqlite3.Connection, cid: str) -> list[tuple]:
    """Return [(ts, price)] for a token's trades, ascending ts.
    A market has 2 tokens (UP/DOWN); we take the UP-side token = the one whose
    prices we treat as the YES probability. Use the token with most trades and
    map both to UP convention via price (UP token price = P(up))."""
    rows = poly.execute(
        "SELECT ts, token_id, price FROM trades WHERE condition_id=? ORDER BY ts",
        (cid,)
    ).fetchall()
    if not rows:
        return []
    # Pick dominant token_id (most ticks) as the reference "UP" token
    from collections import Counter
    tok_counts = Counter(r[1] for r in rows)
    up_tok = tok_counts.most_common(1)[0][0]
    return [(int(r[0]), float(r[2])) for r in rows if r[1] == up_tok and 0 < r[2] < 1]


def backtest(max_markets: int = 300) -> dict:
    if not POLY_DB.exists():
        return {"error": f"poly trades.db not found at {POLY_DB}"}
    poly = sqlite3.connect(f"file:{POLY_DB}?mode=ro", uri=True)
    cids = _updown_condition_ids(max_markets)
    log.info("backtesting %d markets", len(cids))

    trades = wins = 0
    pnl_sum = 0.0
    mk_n = mk_wins = 0
    fair_n = fair_wins = 0
    markets_used = 0

    for ci, cid in enumerate(cids):
        series = _price_series(poly, cid)
        if len(series) < MIN_HISTORY + MIN_TICKS_FWD:
            continue
        markets_used += 1
        ts0 = series[0][0]
        tsN = series[-1][0]
        window = max(tsN - ts0, 1)
        prices_only = [p for _, p in series]

        # Walk entry candidates (skip first MIN_HISTORY to have matrix history)
        i = MIN_HISTORY
        while i < len(series) - MIN_TICKS_FWD:
            ts_i, price_i = series[i]
            elapsed_frac = (ts_i - ts0) / window
            if elapsed_frac > scalp.TIME_STOP_FRAC:
                break
            hist = prices_only[:i + 1]

            # Markov edge on history-so-far
            secs_left = max(1, tsN - ts_i)
            steps = max(1, int(len(series) - i) // 2)
            edge = mk.markov_edge(hist, price_i, steps)
            mside = edge.get("side")
            # fair-gap proxy: markov calibrated_prob vs current price already IS
            # the model gap; we use markov side as the entry trigger here.
            if mside is None:
                i += 1
                continue

            # Entry on chosen side. Price of side token:
            #   UP  → price_i ;  DOWN → 1 - price_i
            entry = price_i if mside == "UP" else (1.0 - price_i)
            target = min(entry + TAKE_PROFIT, 0.99)
            stop = max(entry - STOP_LOSS, 0.01)

            # Simulate forward
            exit_px = None
            for j in range(i + 1, len(series)):
                ts_j, price_j = series[j]
                side_px = price_j if mside == "UP" else (1.0 - price_j)
                ef = (ts_j - ts0) / window
                if side_px >= target:
                    exit_px = target; break
                if side_px <= stop:
                    exit_px = stop; break
                if ef >= scalp.TIME_STOP_FRAC:
                    exit_px = side_px; break
            if exit_px is None:
                exit_px = (series[-1][1] if mside == "UP" else 1 - series[-1][1])

            pnl = exit_px - entry
            trades += 1
            won = 1 if pnl > 0 else 0
            wins += won
            pnl_sum += pnl
            if edge.get("confident"):
                mk_n += 1; mk_wins += won
            else:
                fair_n += 1; fair_wins += won

            # Jump past this trade's exit to avoid overlapping entries
            i = j + 1 if exit_px is not None else i + 1
        if (ci + 1) % 100 == 0:
            log.info("  %d/%d markets, %d trades so far", ci + 1, len(cids), trades)

    poly.close()
    return {
        "markets_scanned": len(cids),
        "markets_with_data": markets_used,
        "trades": trades,
        "wins": wins,
        "wr": round(wins / trades, 4) if trades else 0.0,
        "total_pnl_cents": round(100 * pnl_sum, 1),
        "mean_pnl_cents": round(100 * pnl_sum / trades, 3) if trades else 0.0,
        "markov_confident_trades": mk_n,
        "markov_confident_wr": round(mk_wins / mk_n, 4) if mk_n else None,
        "fair_only_trades": fair_n,
        "fair_only_wr": round(fair_wins / fair_n, 4) if fair_n else None,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--markets", type=int, default=300)
    args = ap.parse_args()
    print(json.dumps(backtest(max_markets=args.markets), indent=2))


if __name__ == "__main__":
    main()
