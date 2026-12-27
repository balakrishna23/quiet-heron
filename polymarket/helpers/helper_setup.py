#!/usr/bin/env python3
"""
Drift Account Setup
===================
1. Initialize Drift user account (if not exists) — costs ~0.03 SOL
2. Deposit USDC collateral into Drift
3. Show balances

Run once before starting drift_perp_bot.py
"""

import os, sys, json, asyncio
from solders.keypair import Keypair

# ─── Minimal Base58 Decoder (for Solana keys) ──────────────────────────────────
def b58decode(s):
    """Decode base58 string to bytes (minimal implementation for Solana keys)"""
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    decoded = 0
    multi = 1
    for char in reversed(s):
        decoded += multi * alphabet.index(char)
        multi *= 58
    hex_str = hex(decoded)[2:]
    if len(hex_str) % 2:
        hex_str = '0' + hex_str
    return bytes.fromhex(hex_str)
from solders.pubkey import Pubkey as SoldersPubkey
from solana.rpc.async_api import AsyncClient
from solana.rpc.types import TokenAccountOpts

from driftpy.drift_client import DriftClient
from driftpy.account_subscription_config import AccountSubscriptionConfig
from driftpy.constants.numeric_constants import QUOTE_PRECISION

PRIVATE_KEY = os.environ.get("SOLANA_PRIVATE_KEY", "")
RPC_URL     = os.environ.get("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com")

USDC_MINT        = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDC_SPOT_INDEX  = 0   # USDC is spot market index 0 on Drift
DEPOSIT_USDC     = 6.0  # deposit $6 (keep $0.83 liquid)

def load_keypair(raw):
    raw = raw.strip()
    if raw.startswith("["): return Keypair.from_bytes(bytes(json.loads(raw)))
    return Keypair.from_bytes(b58decode(raw))

async def get_usdc_balance(connection, pubkey):
    try:
        pk   = SoldersPubkey.from_string(str(pubkey))
        opts = TokenAccountOpts(mint=SoldersPubkey.from_string(USDC_MINT))
        resp = await connection.get_token_accounts_by_owner_json_parsed(pk, opts)
        for acct in (resp.value or []):
            try:
                parsed = acct.account.data.parsed
                info   = parsed["info"] if isinstance(parsed, dict) else parsed.info
                ui     = info["tokenAmount"]["uiAmountString"] if isinstance(info, dict) else info.token_amount.ui_amount_string
                return float(ui or 0)
            except Exception:
                continue
    except Exception as e:
        print(f"USDC balance error: {e}")
    return 0.0

async def get_sol_balance(connection, pubkey):
    pk = SoldersPubkey.from_string(str(pubkey))
    r  = await connection.get_balance(pk)
    return r.value / 1e9

async def main():
    if not PRIVATE_KEY:
        sys.exit("SOLANA_PRIVATE_KEY not set")

    keypair    = load_keypair(PRIVATE_KEY)
    connection = AsyncClient(RPC_URL)
    pubkey     = keypair.pubkey()

    print("=" * 60)
    print("  Drift Account Setup")
    print(f"  Wallet: {pubkey}")
    print("=" * 60)

    # Show wallet balances
    sol_bal  = await get_sol_balance(connection, pubkey)
    usdc_bal = await get_usdc_balance(connection, pubkey)
    print(f"\n  Wallet:  SOL={sol_bal:.4f}  USDC=${usdc_bal:.2f}")

    if usdc_bal < 1.0:
        print("  ⚠️  Less than $1 USDC in wallet — nothing to deposit")

    # Init Drift client — limit to only our 3 markets to avoid RPC flood
    # SOL-PERP=0, WIF-PERP=21, JUP-PERP=22 | USDC spot=0
    drift_client = DriftClient(
        connection,
        keypair,
        "mainnet",
        account_subscription=AccountSubscriptionConfig("cached"),
        perp_market_indexes=[0, 21, 22],
        spot_market_indexes=[0],
    )
    await drift_client.subscribe()
    print("\n  Drift client connected ✅")

    # Check if user account exists
    user_exists = False
    try:
        user = drift_client.get_user()
        free = user.get_free_collateral() / QUOTE_PRECISION
        print(f"  Drift account EXISTS  →  free collateral: ${free:.2f}")
        user_exists = True
    except Exception as e:
        print(f"  Drift account not found: {e}")
        user_exists = False

    # Initialize user if needed
    if not user_exists:
        print("\n  Initializing Drift user account (~0.03 SOL)...")
        try:
            sig = await drift_client.initialize_user()
            print(f"  ✅ User initialized: {sig}")
            # Wait and re-subscribe to pick up the new account
            print("  Waiting for account confirmation...")
            await asyncio.sleep(10)
            await drift_client.account_subscriber.update_cache()
            await asyncio.sleep(3)
        except Exception as e:
            print(f"  ❌ Failed to initialize user: {e}")
            return

    # Deposit USDC
    deposit_amt = min(DEPOSIT_USDC, usdc_bal - 0.50)  # keep $0.50 liquid
    if deposit_amt > 0.5:
        print(f"\n  Depositing ${deposit_amt:.2f} USDC to Drift...")
        try:
            # Get user USDC token account
            pk   = SoldersPubkey.from_string(str(pubkey))
            opts = TokenAccountOpts(mint=SoldersPubkey.from_string(USDC_MINT))
            resp = await connection.get_token_accounts_by_owner_json_parsed(pk, opts)
            if not resp.value:
                print("  ❌ No USDC token account found")
                return
            usdc_token_account = SoldersPubkey.from_string(str(resp.value[0].pubkey))

            # Amount in USDC precision (6 decimals)
            amount_raw = int(deposit_amt * 1_000_000)

            sig = await drift_client.deposit(
                amount_raw,
                USDC_SPOT_INDEX,
                usdc_token_account,
            )
            print(f"  ✅ Deposited ${deposit_amt:.2f} USDC: {sig}")
            await asyncio.sleep(5)

        except Exception as e:
            print(f"  ❌ Deposit failed: {e}")
            return
    else:
        print(f"  Skipping deposit (wallet USDC: ${usdc_bal:.2f})")

    # Final state
    try:
        await asyncio.sleep(3)
        user = drift_client.get_user()
        free = user.get_free_collateral() / QUOTE_PRECISION
        print(f"\n  ✅ Drift free collateral: ${free:.2f}")
        print("  Ready to trade! Start drift_perp_bot.py")
    except Exception as e:
        print(f"  Balance check error: {e}")

    await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
