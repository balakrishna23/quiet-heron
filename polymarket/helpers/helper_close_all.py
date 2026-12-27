#!/usr/bin/env python3
"""One-shot: close ALL open perp positions on Drift, then exit."""

import os, sys, asyncio, json

from solders.keypair import Keypair
from solana.rpc.async_api import AsyncClient
from driftpy.drift_client import DriftClient
from driftpy.drift_user import DriftUser
from driftpy.account_subscription_config import AccountSubscriptionConfig
from driftpy.types import PositionDirection, OrderType, OrderParams, MarketType
from driftpy.constants.numeric_constants import BASE_PRECISION

def b58decode(s):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    decoded = 0; multi = 1
    for char in reversed(s):
        decoded += multi * alphabet.index(char); multi *= 58
    hex_str = hex(decoded)[2:]
    if len(hex_str) % 2: hex_str = '0' + hex_str
    return bytes.fromhex(hex_str)

def load_keypair(raw):
    raw = raw.strip()
    if raw.startswith("["): return Keypair.from_bytes(bytes(json.loads(raw)))
    return Keypair.from_bytes(b58decode(raw))

async def main():
    pk = os.environ.get("SOLANA_PRIVATE_KEY", "")
    if not pk:
        sys.exit("SOLANA_PRIVATE_KEY not set")

    rpc = os.environ.get("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com")
    keypair = load_keypair(pk)
    conn = AsyncClient(rpc)

    # Subscribe to all markets we might have positions on
    dc = DriftClient(
        conn, keypair, "mainnet",
        account_subscription=AccountSubscriptionConfig("cached"),
        perp_market_indexes=[0, 1, 2, 4, 7, 8, 9, 13, 15, 21, 22],
        spot_market_indexes=[0],
    )
    await dc.subscribe()
    print("Connected to Drift ✅")

    user = dc.get_user()
    positions = user.get_active_perp_positions()

    if not positions:
        print("No open positions — nothing to close.")
        return

    for pos in positions:
        base = pos.base_asset_amount
        if base == 0:
            continue
        is_long = base > 0
        close_dir = PositionDirection.Short() if is_long else PositionDirection.Long()
        size = abs(base)
        side_str = "LONG" if is_long else "SHORT"

        print(f"Closing market_index={pos.market_index}  {side_str}  size={size}")
        try:
            order = OrderParams(
                order_type=OrderType.Market(),
                market_type=MarketType.Perp(),
                direction=close_dir,
                base_asset_amount=size,
                market_index=pos.market_index,
                reduce_only=True,
            )
            sig = await dc.place_perp_order(order)
            print(f"  ✅ Closed: {str(sig)[:30]}...")
        except Exception as e:
            print(f"  ❌ Failed: {e}")
        await asyncio.sleep(2)

    print("\nAll positions closed.")

asyncio.run(main())
