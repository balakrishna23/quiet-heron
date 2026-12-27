---
name: harvest-polymarket-profits
description: Harvest resolved Polymarket positions every 10 minutes
---

Run the Polymarket profit harvester to automatically redeem resolved winning positions.

**What to do:**
1. Execute the harvest script at `/Users/harshaamanaganti/Documents/Claude/Projects/Polymarket Trader/harvest_profits.py`
2. The script will:
   - Query CLOB for open positions in your account
   - Check which markets have resolved
   - Identify winning positions (YES token on YES outcome, or NO token on NO outcome)
   - Redeem winners for USDC at par value (1.0)
   - Log transactions and track cumulative P&L
3. Output goes to `harvest.log` and results are appended to `harvest_ledger.json`

**Requirements:**
- Environment variable `POLYMARKET_PRIVATE_KEY` must be set with your account's private key
- Script requires `eth_account` library for signing
- Runs locally via python3

**Expected output:**
- Harvest log showing positions checked, redeemed count, and P&L per cycle
- Ledger file tracking cumulative harvest P&L over time
- Each cycle runs independently (no state preserved between runs)

**Success criteria:**
- Script completes without errors
- Harvest.log shows positions being evaluated
- Cumulative P&L increases with each redeemed winning position