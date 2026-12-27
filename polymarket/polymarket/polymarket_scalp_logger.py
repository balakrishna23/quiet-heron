"""
polymarket_scalp_logger.py — Dense intra-window price logger for scalp dataset.

Polls every INTERVAL seconds: for each live market, records
  (ts, asset, tf, condition_id, up_token_mid, underlying_close, window_open, secs_left)
to a JSONL so we can later backtest the scalp fair-price model empirically.

Without dense data we cannot validate whether tokens actually converge to the
fair estimate — that is the empirical question that determines if scalp has edge.

CLI:
    python3 -m agents.polymarket.polymarket_scalp_logger --daemon --interval 20
    python3 -m agents.polymarket.polymarket_scalp_logger --once
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

try:
    from . import polymarket_feed as feed
    from .polymarket_constants import ASSET_TO_BINANCE, TIMEFRAMES, SCALP_ASSETS
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_feed as feed
    from agents.polymarket.polymarket_constants import ASSET_TO_BINANCE, TIMEFRAMES, SCALP_ASSETS

log = logging.getLogger("scalp_logger")
SCALP_DATA = Path(__file__).parent / "data" / "scalp_prices.jsonl"


def log_once() -> int:
    try:
        from . import polymarket_market_scanner as scanner
    except ImportError:
        from agents.polymarket import polymarket_market_scanner as scanner
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    markets = scanner.all_scalp_markets() or []
    now = int(time.time())
    n = 0
    for m in markets:
        tokens = m.get("tokens") or []
        if not tokens:
            continue
        asset, tf = m["asset"], m["tf"]
        sym = ASSET_TO_BINANCE.get(asset)
        book = feed.fetch_polymarket_book(tokens[0])
        if not book:
            continue
        bid = book["bids"][0][0] if book.get("bids") else None
        ask = book["asks"][0][0] if book.get("asks") else None
        mid = ((bid + ask) / 2) if (bid and ask) else (bid or ask)
        if mid is None:
            continue
        kl = feed.fetch_binance_klines(sym, tf, limit=2) if sym else None
        cur_px = float(kl[-1]["close"]) if kl else None
        end_ts = m.get("end_ts") or 0
        win = 900 if tf == "15m" else 3600
        db.add_price({
            "ts": now, "asset": asset, "tf": tf,
            "condition_id": m.get("condition_id"),
            "up_mid": round(mid, 4), "bid": bid, "ask": ask,
            "underlying": cur_px, "end_ts": end_ts,
            "start_ts": end_ts - win, "secs_left": end_ts - now,
        })
        n += 1
    return n


def daemon(interval: int = 20):
    log.info("scalp logger daemon — interval %ds → %s", interval, SCALP_DATA)
    while True:
        try:
            n = log_once()
            if n:
                log.info("logged %d market prices", n)
        except Exception as e:
            log.warning("log error: %s", e)
        time.sleep(interval)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--interval", type=int, default=20)
    args = ap.parse_args()
    if args.daemon:
        daemon(interval=args.interval)
    elif args.once:
        print(f"logged {log_once()} prices")
    else:
        print("Specify --daemon or --once")


if __name__ == "__main__":
    main()
