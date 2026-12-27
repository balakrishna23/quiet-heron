"""
whale_tracker.py — Polymarket whale flow signal.

Stolen from NYTEMODEONLY/polyterm (predictions._calculate_whale_signal).
Adapted for our binary Up/Down markets.

Approach:
    1. Fetch recent trades for current market from data-api.polymarket.com
    2. Bucket trades by size: notional > WHALE_MIN_USD = "whale"
    3. Compute directional bias: which side (UP/DOWN) are whales buying?
    4. Return signal value [-1, 1] where +1 = whales all-in on UP, -1 = all-in on DOWN

Why this matters:
    - Polymarket retail doesn't see wallet-level flows
    - Large positions on Up/Down 15m/1h markets often precede the move
    - Even without wallet win-rate tracking (Phase 2), raw size > $1k is a useful filter

CLI smoke test:
    python3 -m agents.polymarket.polymarket_whale_tracker --condition-id 0xe753...
"""

from __future__ import annotations

import logging
import time

from . import polymarket_feed as feed
from .polymarket_constants import DATA_API_HOST

log = logging.getLogger("whale_tracker")

WHALE_MIN_USD = 1000.0        # min notional for whale classification
SMART_MIN_USD = 5000.0        # higher threshold = smarter money (likely informed)
LOOKBACK_SEC = 3600           # 1h window
MIN_TRADES_FOR_SIGNAL = 5     # require >= N whale trades to emit signal
SIGNAL_THRESHOLD = 0.30       # net_flow > 0.30 → directional signal


def _fetch_market_trades(condition_id: str, limit: int = 100) -> list[dict] | None:
    """Fetch recent public trades for a market by condition_id.
    Returns list of trade dicts or None on error."""
    if not condition_id:
        return None
    data = feed._get_json(
        f"{DATA_API_HOST}/trades",
        params={"market": condition_id, "limit": limit},
        timeout=4.0,
    )
    if not isinstance(data, list):
        return None
    return data


def compute_whale_flow(condition_id: str,
                       lookback_sec: int = LOOKBACK_SEC,
                       min_usd: float = WHALE_MIN_USD,
                       limit: int = 100) -> dict:
    """Returns dict:
        {
            'signal': float [-1, 1] — net flow toward UP
            'direction': 'BULL'/'BEAR'/None
            'whale_trades': int — count of trades above min_usd
            'total_usd': float — total whale notional
            'bull_usd': float — whale USD on UP side
            'bear_usd': float — whale USD on DOWN side
            'wallet_count': int — distinct wallets
        }
    """
    empty = {
        "signal": 0.0, "direction": None,
        "whale_trades": 0, "total_usd": 0.0,
        "bull_usd": 0.0, "bear_usd": 0.0,
        "wallet_count": 0,
    }
    trades = _fetch_market_trades(condition_id, limit=limit)
    if not trades:
        return empty

    now = int(time.time())
    cutoff = now - lookback_sec
    bull_usd = 0.0
    bear_usd = 0.0
    n_whale = 0
    wallets: set[str] = set()

    for t in trades:
        try:
            ts = int(t.get("timestamp", 0))
            if ts < cutoff:
                continue
            size = float(t.get("size", 0) or 0)
            price = float(t.get("price", 0) or 0)
            notional = size * price
            if notional < min_usd:
                continue
            side = str(t.get("side", "")).upper()
            outcome = str(t.get("outcome", "")).upper()
            wallet = t.get("proxyWallet", "")
            if wallet:
                wallets.add(wallet)
            # Bull flow: BUY Up OR SELL Down
            # Bear flow: BUY Down OR SELL Up
            is_bull = (
                (side == "BUY" and outcome.startswith("UP")) or
                (side == "SELL" and outcome.startswith("DOWN"))
            )
            is_bear = (
                (side == "BUY" and outcome.startswith("DOWN")) or
                (side == "SELL" and outcome.startswith("UP"))
            )
            if is_bull:
                bull_usd += notional
                n_whale += 1
            elif is_bear:
                bear_usd += notional
                n_whale += 1
        except Exception:
            continue

    total = bull_usd + bear_usd
    if total == 0 or n_whale < MIN_TRADES_FOR_SIGNAL:
        return {
            **empty,
            "whale_trades": n_whale,
            "total_usd": total,
            "bull_usd": bull_usd,
            "bear_usd": bear_usd,
            "wallet_count": len(wallets),
        }

    net_flow = (bull_usd - bear_usd) / total  # [-1, 1]
    direction = None
    if net_flow > SIGNAL_THRESHOLD:
        direction = "BULL"
    elif net_flow < -SIGNAL_THRESHOLD:
        direction = "BEAR"

    return {
        "signal": round(net_flow, 4),
        "direction": direction,
        "whale_trades": n_whale,
        "total_usd": round(total, 2),
        "bull_usd": round(bull_usd, 2),
        "bear_usd": round(bear_usd, 2),
        "wallet_count": len(wallets),
    }


def whale_signal(condition_id: str) -> tuple[str | None, float]:
    """Convenience: returns (direction, signal_strength) for use in features.

    direction: 'BULL', 'BEAR', or None
    signal_strength: |net_flow| in [0, 1]
    """
    flow = compute_whale_flow(condition_id)
    return flow["direction"], abs(flow["signal"])


def smart_money_signal(condition_id: str) -> tuple[str | None, float]:
    """Higher-threshold variant — only counts >= $5k trades.
    Returns (direction, signal_strength)."""
    flow = compute_whale_flow(condition_id, min_usd=SMART_MIN_USD)
    return flow["direction"], abs(flow["signal"])


# ─────────────────────────────────────────────────────────────────────────────
# CLI smoke test
# ─────────────────────────────────────────────────────────────────────────────
def _main():
    import argparse, json
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--condition-id", required=True, help="Polymarket conditionId")
    ap.add_argument("--lookback", type=int, default=LOOKBACK_SEC)
    ap.add_argument("--min-usd", type=float, default=WHALE_MIN_USD)
    args = ap.parse_args()
    result = compute_whale_flow(args.condition_id,
                                 lookback_sec=args.lookback,
                                 min_usd=args.min_usd)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    _main()
