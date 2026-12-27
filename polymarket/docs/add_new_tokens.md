# How to Add New Tokens to Your Trading Bots

## Quick Reference

Add a token with 3 simple steps: symbol → mint address → parameters. Takes 2 minutes.

---

## Jupiter Bot (Spot DEX)

### Step 1: Find the token's Solana mint address
```bash
# Search on Solana Explorer or:
curl -s "https://api.dexscreener.com/latest/dex/tokens/SYMBOL" | jq '.pairs[0].baseToken'
# Look for: "address" field — that's your mint
```

### Step 2: Edit jupiter_bot.py (lines 69-77)

**Current tokens:**
```python
TOKENS = {
    "SOL":  ("SOLUSDT",  "So11111111111111111111111111111111111111112",  9),
    "BONK": ("BONKUSDT", "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263", 5),
    "WIF":  ("WIFUSDT",  "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm", 6),
    "JUP":  ("JUPUSDT",  "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",  6),
    "RAY":  ("RAYUSDT",  "4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R",  6),
    "PYTH": ("PYTHUSDT", "HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3",  6),
}
```

**Add a new token (example: ORCA):**
```python
TOKENS = {
    # ... existing tokens ...
    "ORCA": ("ORCAUSDT", "orcaEKTdK7LKz57chYcUdGQpwFK8vQWGtyKHs5G5gSc", 6),  # Add this line
}
```

**Format:** `"SYMBOL": ("BINANCE_PAIR", "SOLANA_MINT", DECIMALS)`

| Field | Example | Source |
|-------|---------|--------|
| SYMBOL | ORCA | Your token ticker |
| BINANCE_PAIR | ORCAUSDT | Search Binance for `PAIR + USDT` |
| SOLANA_MINT | orcaEKTdK7L... | Solana Explorer or DexScreener |
| DECIMALS | 6 | Look up on Token site or Explorer |

### Step 3: Restart Jupiter bot

```bash
pkill -f "jupiter_bot.py"
sleep 2
python3 jupiter_bot.py &
```

**Verify:**
- Bot logs should show the new token in the initial output
- Signal scan will include it within 60 seconds

---

## Drift Bot (Perpetuals)

### Step 1: Identify the perp market index

Drift has specific market indices:
```
SOL-PERP  = index 0
WIF-PERP  = index 21
JUP-PERP  = index 22
```

To find another token's index on Drift, check: https://stats.drift.trade/markets

Or query programmatically:
```bash
# If you have driftpy installed
python3 -c "
from driftpy.drift_client import DriftClient
import asyncio
async def check():
    client = DriftClient(...)
    markets = client.get_perp_markets()
    for idx, m in enumerate(markets):
        if 'TOKEN' in str(m):
            print(f'{m} -> index {idx}')
asyncio.run(check())
"
```

### Step 2: Edit drift_perp_bot.py (lines 46-50)

**Current markets:**
```python
LEVERAGE = 2
NOTIONAL_PER_TRADE = 5.0
MAX_POSITIONS = 5

market_indices = {0: "SOL", 21: "WIF", 22: "JUP"}
fallback_market_indices = {0: "SOL-PERP", 21: "WIF-PERP", 22: "JUP-PERP"}
```

**Add a new market (example: MAGIC-PERP at index 13):**
```python
market_indices = {0: "SOL", 21: "WIF", 22: "JUP", 13: "MAGIC"}
fallback_market_indices = {0: "SOL-PERP", 21: "WIF-PERP", 22: "JUP-PERP", 13: "MAGIC-PERP"}
```

**⚠️ Important:**
- Only add if Drift supports the market (not all tokens have perps on Drift)
- Keep MAX_POSITIONS ≤ 5 (more positions = more capital needed)
- Each trade requires NOTIONAL_PER_TRADE * LEVERAGE * (price/price) in collateral

### Step 3: Ensure Drift account is funded

Your Drift free collateral must cover max positions:
```
Free Collateral ≥ MAX_POSITIONS * NOTIONAL_PER_TRADE * LEVERAGE
For 5 positions @ $5 notional × 2x: need $50 USDC on Drift
```

If not enough collateral, deposit more:
```bash
python3 drift_setup.py
```

### Step 4: Restart Drift bot

```bash
pkill -f "drift_perp_bot.py"
sleep 2
python3 drift_perp_bot.py &
```

**Verify:**
- Bot logs should show subscription to new market
- Scans will include it within 10 minutes

---

## Meme Coins (High Volatility)

Meme coins often have:
- ✅ Excellent PRIME scanner triggers (high volatility)
- ❌ Low liquidity (wide spreads)
- ❌ Low volume (hard to fill large orders)

**Strategy:**
- Add to Jupiter bot only (not Drift perps yet)
- Reduce position size: `TRADE_USDC = 2.0` (not $5)
- Tighter exits: `TAKE_PROFIT = 0.07` (7% instead of 15%)
- Looser stops: `STOP_LOSS_PCT = 0.05` (5% instead of 3%)

**Example: Adding BOME (Book of Meme)**

1. Get mint: `bomeEVVZqJXsXWqzEGcV7mf9css3DkFN5WzYmEo5sKd`
2. Find Binance pair: `BOMEUSDT`
3. Add to TOKENS: `"BOME": ("BOMEUSDT", "bomeEVVZqJXsXWqzEGcV7mf9css3DkFN5WzYmEo5sKd", 6)`
4. Adjust risk params for illiquidity

---

## Best Practices

### DO:
✅ Test new tokens on paper (watch logs) for 1-2 hours before trading real capital
✅ Start with 1 new token, verify fills are clean, then add more
✅ Check liquidity on Jupiter before adding (go to swap UI, see slippage)
✅ Review bot logs hourly for first day to catch issues

### DON'T:
❌ Add >10 tokens at once (harder to monitor, RPC gets overloaded)
❌ Add illiquid tokens to Drift perps (can't close position quickly)
❌ Ignore slippage warnings (means liquidity is thin, use smaller sizes)
❌ Trade new tokens without understanding volatility first

---

## Token Scoring from Spreadsheet

Use `Solana_Token_Opportunities.xlsx` to prioritize:

| Score | Action |
|-------|--------|
| ≥ 8.5 | **ADD NOW** — Add to Jupiter immediately |
| 7.0-8.5 | **ADD** — Good candidate, test first |
| 6.0-7.0 | **WATCH** — Monitor, add if volatility increases |
| < 6.0 | **SKIP** — Low opportunity |

Run the data fetcher monthly:
```bash
python3 fetch_token_data.py
```

---

## Troubleshooting

### Bot won't find new token

**Issue:** Binance pair doesn't exist for the token
**Fix:** Edit bot to use different reference (like RAY uses RAYUSDT, not SOL)

### No signal fires for new token

**Issue:** Token price action doesn't trigger PRIME scanner
**Fix:** Check if volatility is too low (score < 7)

### Fills fail with slippage error

**Issue:** Not enough liquidity on Jupiter
**Fix:** Reduce TRADE_USDC by 50% for that token, or skip it

### Drift order rejected

**Issue:** Market index doesn't exist or account lacks collateral
**Fix:**
1. Verify market index on drift.trade
2. Run `drift_setup.py` to add collateral
3. Check free collateral with: `python3 -c "from drift_perp_bot import *; print(get_drift_usdc_balance())"`

---

## Summary

**Jupiter**: Add to TOKENS dict → restart
**Drift**: Add to market_indices dict → restart
**Test**: Watch logs for 1-2 hours
**Expand**: Only add high-scoring tokens from opportunity spreadsheet

Ready to add a token? Pick one with score ≥ 7.5 from the spreadsheet and follow the 3 steps above. 🚀
