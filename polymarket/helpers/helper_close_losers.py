#!/usr/bin/env python3
"""One-shot: close the worst losing positions to free up capital."""
import os, requests, json, time
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import MarketOrderArgs, OrderType
HOST = "https://clob.polymarket.com"
CHAIN_ID = 137
PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "")
FUNDER = os.environ.get("POLYMARKET_FUNDER", "0x715Bb0c1cB384FE1fBc504aDa526691c4881d937")

# Close positions with P&L worse than this threshold
CLOSE_THRESHOLD = -0.10  # close anything losing more than 10%

def main():
    if not PRIVATE_KEY:
        print("ERROR: POLYMARKET_PRIVATE_KEY not set")
        return

    client = ClobClient(HOST, key=PRIVATE_KEY, chain_id=CHAIN_ID,
                        signature_type=2, funder=FUNDER)
    creds = client.create_or_derive_api_creds()
    client.set_api_creds(creds)
    print(f"Auth OK: {creds.api_key[:14]}...")

    # Fetch positions
    r = requests.get("https://data-api.polymarket.com/positions",
                     params={"user": FUNDER, "sizeThreshold": "0.01"},
                     headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
    positions = r.json()
    print(f"\nFound {len(positions)} positions:")

    closed = 0
    freed = 0.0
    for pos in positions:
        title = pos.get("title", "?")[:55]
        outcome = pos.get("outcome", "?")
        size = float(pos.get("size", 0) or 0)
        avg_price = float(pos.get("avgPrice", 0) or 0)
        cur_price = float(pos.get("curPrice", 0) or 0)
        token_id = pos.get("asset", "")

        if size < 0.01 or avg_price <= 0:
            continue

        pnl = (cur_price - avg_price) / avg_price if avg_price > 0 else 0
        notional = size * avg_price
        print(f"  {outcome} {title}  size={size:.2f} entry={avg_price:.4f} now={cur_price:.4f} P&L={pnl:+.1%} notional=${notional:.2f}")

        if pnl <= CLOSE_THRESHOLD and token_id:
            print(f"    → CLOSING (P&L {pnl:+.1%} <= {CLOSE_THRESHOLD:+.0%})")
            try:
                args = MarketOrderArgs(token_id=token_id, amount=size,
                                       side="SELL", order_type=OrderType.FOK)
                signed = client.create_market_order(args)
                resp = client.post_order(signed, OrderType.FOK)
                if resp and resp.get("success"):
                    print(f"    ✅ Sold! {resp}")
                    closed += 1
                    freed += size * cur_price
                else:
                    print(f"    ❌ Failed: {resp}")
            except Exception as e:
                print(f"    ❌ Error: {e}")
            time.sleep(0.5)

    print(f"\nDone: closed {closed} positions, freed ~${freed:.2f}")

if __name__ == "__main__":
    main()