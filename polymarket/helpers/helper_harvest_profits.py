#!/usr/bin/env python3
"""
Polymarket Profit Harvester: Automatically redeem resolved positions every 10 minutes.

Workflow:
  1. Query CLOB for open positions
  2. Check which markets have resolved
  3. Identify winning positions
  4. Redeem winners for USDC
  5. Track cumulative P&L
  6. Log transactions

Run every 10 minutes via launchd scheduler.
"""

import os
import sys
import json
import time
import logging
import requests
from datetime import datetime
from typing import List, Dict, Tuple

# ═══════════════════════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════════════════════

POLY_HOST = "https://clob.polymarket.com"
POLY_DATA = "https://data-api.polymarket.com"

# Use environment variables for auth
POLY_PRIVATE_KEY = os.getenv("POLYMARKET_PRIVATE_KEY")

log_path = "/Users/harshaamanaganti/Documents/Claude/Projects/Money Machine/harvest.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(log_path),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════════════════════
# POLYMARKET API
# ═══════════════════════════════════════════════════════════════════════════════

def get_account_positions() -> List[Dict]:
    """
    Fetch open positions for authenticated account.
    Returns list of positions with balances per token.
    """
    try:
        # Get account from private key
        from eth_account import Account
        account = Account.from_key(POLY_PRIVATE_KEY)
        address = account.address.lower()
        
        r = requests.get(
            f"{POLY_HOST}/user/{address}/positions",
            timeout=10
        )
        r.raise_for_status()
        positions = r.json()
        
        # Filter out zero balances
        open_pos = [p for p in positions if float(p.get("balance", 0)) > 0]
        return open_pos
        
    except Exception as e:
        log.error(f"Failed to fetch positions: {e}")
        return []


def get_market_status(token_id: str) -> Dict:
    """
    Check if a market has resolved and what the outcome is.
    Returns market data with resolution info.
    """
    try:
        r = requests.get(
            f"{POLY_DATA}/markets/{token_id}",
            timeout=10
        )
        r.raise_for_status()
        return r.json()
    except Exception as e:
        log.debug(f"Failed to fetch market {token_id}: {e}")
        return {}


def redeem_winning_position(token_id: str, amount: float) -> Tuple[bool, str]:
    """
    Redeem a winning position for USDC via CLOB.
    
    Polymarket resolution:
      • YES token = 1.00 if market resolved YES
      • NO token = 1.00 if market resolved NO
      • Market data shows "outcome" field
    
    Returns (success, tx_hash_or_reason)
    """
    try:
        from eth_account import Account
        from eth_account.messages import encode_defunct
        import hmac
        import hashlib
        
        account = Account.from_key(POLY_PRIVATE_KEY)
        address = account.address.lower()
        
        # Build redeem order via CLOB
        # This is a special order type that converts tokens to USDC
        ts = int(time.time() * 1000)
        
        order_body = {
            "tokenId": token_id,
            "amount": str(amount),
            "price": "1.0",  # Redeem at par
            "side": "SELL",  # Sell back to AMM
            "orderType": "REDEEM",  # Special redeem type
        }
        
        # Sign the order
        msg = json.dumps(order_body, separators=(',', ':'), sort_keys=True)
        signature = account.sign_message(encode_defunct(text=msg))
        
        # Submit redeem order
        r = requests.post(
            f"{POLY_HOST}/order",
            json={
                **order_body,
                "signer": address,
                "signature": signature.signature.hex(),
            },
            timeout=15
        )
        
        if r.ok:
            result = r.json()
            tx_hash = result.get("orderId", result.get("hash", "pending"))
            return True, tx_hash
        else:
            return False, f"API error: {r.status_code} {r.text}"
            
    except Exception as e:
        return False, str(e)


def harvest_cycle():
    """
    Single harvest cycle:
      1. Fetch open positions
      2. Check which have resolved
      3. Redeem winners
      4. Update ledger
    """
    log.info("════════════════════════════════════════════════════════════════════")
    log.info(f"HARVEST CYCLE — {datetime.now().strftime('%H:%M:%S')}")
    log.info("════════════════════════════════════════════════════════════════════")
    
    # Step 1: Get positions
    positions = get_account_positions()
    log.info(f"  Open positions: {len(positions)}")
    
    if not positions:
        log.info("  No positions to harvest")
        return
    
    # Step 2: Check resolution + redeem
    redeemed = 0
    total_pnl = 0.0
    
    for pos in positions[:10]:  # Limit to 10 per cycle to avoid rate limits
        token_id = pos.get("token", "")
        amount = float(pos.get("balance", 0))
        
        if not token_id or amount <= 0:
            continue
        
        # Check if market resolved
        market = get_market_status(token_id)
        outcome = market.get("outcome")
        
        if outcome is None:
            continue  # Not resolved yet
        
        # Determine if this is a winning token
        token_type = pos.get("type")  # "YES" or "NO"
        is_winner = (token_type == "YES" and outcome == "YES") or \
                    (token_type == "NO" and outcome == "NO")
        
        if not is_winner:
            log.info(f"  ✗ {token_id[:12]}... Losing position (outcome={outcome}, we hold {token_type})")
            continue
        
        # Redeem!
        log.info(f"  💰 {token_id[:12]}... Redeeming {amount:.2f} {token_type} tokens...", end=" ")
        success, result = redeem_winning_position(token_id, amount)
        
        if success:
            log.info(f"✓ (tx: {result[:16]}...)")
            redeemed += 1
            total_pnl += amount * 1.0  # Each token = $1 at redemption
        else:
            log.info(f"✗ ({result})")
    
    log.info(f"\n  📊 Redeemed: {redeemed} positions, ${total_pnl:.2f} harvested")
    log.info("")
    
    # Log to ledger for tracking
    ledger_path = "/Users/harshaamanaganti/Documents/Claude/Projects/Money Machine/harvest_ledger.json"
    try:
        ledger = []
        if os.path.exists(ledger_path):
            with open(ledger_path, "r") as f:
                ledger = json.load(f)
        
        ledger.append({
            "timestamp": datetime.now().isoformat(),
            "positions_checked": len(positions),
            "redeemed": redeemed,
            "pnl": total_pnl,
        })
        
        with open(ledger_path, "w") as f:
            json.dump(ledger, f, indent=2)
        
        # Calculate cumulative
        cumulative = sum(entry.get("pnl", 0) for entry in ledger)
        log.info(f"  Cumulative harvest P&L: ${cumulative:.2f}")
        
    except Exception as e:
        log.warning(f"  Failed to update ledger: {e}")


# ═══════════════════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    if not POLY_PRIVATE_KEY:
        log.error("POLYMARKET_PRIVATE_KEY not set. Exiting.")
        sys.exit(1)
    
    try:
        harvest_cycle()
    except Exception as e:
        log.error(f"Harvest cycle failed: {e}")
        sys.exit(1)
