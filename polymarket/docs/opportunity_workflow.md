# Trading Opportunity Workflow
## Identify → Validate → Execute

Your complete system to find and trade new Solana tokens. Run locally on your machine.

---

## Overview

**3-step workflow to identify and execute on trading opportunities:**

1. **Identify** — Scan for tokens with PRIME scanner compatibility
2. **Validate** — Backtest signal quality on historical data
3. **Execute** — Add token to live bots and start trading

**Tools:**
- `Solana_Token_Opportunities.xlsx` — Scoring framework + token list
- `fetch_token_data.py` — Update spreadsheet with live data
- `quick_backtest.py` — Test PRIME scanner on any token
- `ADD_NEW_TOKENS.md` — Integration guide for Jupiter/Drift bots

---

## Workflow Steps

### Step 1: Identify High-Opportunity Tokens

#### 1a. Update token data (30 seconds)
```bash
python3 fetch_token_data.py
```

Output:
```
🔍 Fetching live Solana token data...
  SOL... Vol=$500.0M Liq=10.0 Vol=6.0 ✅
  WIF... Vol=$100.0M Liq=9.0 Vol=9.0 ✅
  ...
✅ Updated 11 tokens. Saving...
```

#### 1b. Review spreadsheet

Open `Solana_Token_Opportunities.xlsx`

**Look for:**
- **ADD NOW** (≥8.5) — Add to bots immediately
- **ADD** (7.0-8.5) — Good opportunity, validate first
- **WATCH** (6.0-7.0) — Monitor, add if volatility increases

**Current high-scores:**
```
Score 9.5+: WIF (9.2), POPCAT (9.1), BONK (8.8)
Score 8.0+: JUP (8.5), SLERF (8.3), BOME (8.1)
```

---

### Step 2: Validate Signal Quality

Test PRIME scanner on candidate tokens using 7 days of historical data.

```bash
python3 quick_backtest.py
```

**Output:**
```
🚀 PRIME Scanner Backtest — Dual-Timeframe (1m+5m)

🔍 Backtesting WIF (WIFUSDT) — 7 days
  Loaded: 10080 × 1m candles, 2016 × 5m candles
  Found: 23 entry signals

  📊 Results:
     Signals:        23
     Win Rate:       65.2% (15W 8L)
     Avg Return:     +8.34%
     Sharpe Ratio:   1.47
     Max Win:        +15.00%
     Max Loss:       -3.00%

📈 Summary:
Token   Signals   Win Rate   Avg Ret   Sharpe
WIF     23        65.2%      +8.34%    1.47
POPCAT  18        61.1%      +6.12%    1.23
BONK    21        57.1%      +5.47%    0.98
```

**Interpretation:**
- **Win Rate > 55%** → Good signal quality
- **Avg Return > +5%** → Profitable on average
- **Sharpe > 1.0** → Risk-adjusted returns are solid

**Decision:**
- ✅ **Add** if Sharpe > 1.0 AND Win Rate > 50%
- ⚠️ **Watch** if Sharpe 0.5-1.0 (good volatility but risky)
- ❌ **Skip** if Sharpe < 0.5 or Win Rate < 40%

---

### Step 3: Execute (Add to Bots)

#### 3a. Add to Jupiter (Spot DEX)

Open `jupiter_bot.py` and edit the TOKENS dict (lines 69-77):

```python
TOKENS = {
    # ... existing tokens ...
    "WIF": ("WIFUSDT", "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm", 6),
}
```

Then restart:
```bash
pkill -f "jupiter_bot.py"
sleep 2
python3 jupiter_bot.py &
```

**Verify in logs:**
```
[ 1m + 5m Candle Fetch + Signal Scan ]
  WIF   1m=300 5m=300 candles  $2.4532
  ...
[ Scanner — 1m Entry + 5m Confirmation ]
  WIF  1m-5m  Bull=⚪  Bear=⚪
```

#### 3b. Add to Drift (Optional — Perps only)

Only if Drift supports the perp market. Check: https://stats.drift.trade/markets

Edit `drift_perp_bot.py` (lines 46-50):

```python
market_indices = {0: "SOL", 21: "WIF", 22: "JUP", 13: "MAGIC"}
```

Then restart:
```bash
pkill -f "drift_perp_bot.py"
sleep 2
python3 drift_perp_bot.py &
```

---

## Complete Workflow Example

**Goal: Add POPCAT token to trading bots**

### Check Opportunity Score
```
Run: python3 fetch_token_data.py
Result: POPCAT score = 9.1 → ADD NOW
```

### Validate Backtest
```
Run: python3 quick_backtest.py
POPCAT backtest: 61% win rate, 1.23 Sharpe → GOOD (add it)
```

### Execute
```
1. Edit jupiter_bot.py → add POPCAT to TOKENS
2. Restart: pkill -f "jupiter_bot.py" && python3 jupiter_bot.py &
3. Monitor logs for first signal
4. Watch for fills
```

### Monitor
```
tail -f /tmp/jupbot_*.log | grep POPCAT
```

---

## Scoring Breakdown

| Metric | Formula | Target | Why |
|--------|---------|--------|-----|
| **Liquidity** | Jupiter routing efficiency | ≥7/10 | Enables clean fills at $5 |
| **Volatility** | 24h price change magnitude | ≤9/10 | Sweet spot for PRIME scanner |
| **24h Volume** | USD millions traded | ≥$20M | Sufficient depth |
| **Overall Score** | Weighted (Liq 40%, Vol 30%, Vol 30%) | ≥7.0 | Add to bots |
| **Backtest Sharpe** | Risk-adjusted returns | ≥1.0 | Validated signal quality |

---

## Risk Management

### Position Sizing by Token
```
High Confidence (Sharpe > 1.5):   TRADE_USDC = $5.00  (full size)
Medium Confidence (Sharpe 1.0-1.5): TRADE_USDC = $3.00  (reduced)
Low Confidence (Sharpe 0.5-1.0):    TRADE_USDC = $1.50  (tiny)
Unvalidated (no backtest):          TRADE_USDC = $2.50  (watch first)
```

### Max Concurrent Positions
- Start: 3 positions max (lower risk while testing)
- Target: 5 positions max (capital intensive at $5 each)
- Don't exceed: 10 positions (RPC gets overloaded)

### Weekly Review
```
Every week:
1. Run: python3 fetch_token_data.py
2. Check: Which tokens dropped below 7.0 score?
3. Action: Consider removing low-scoring tokens
4. Action: Consider adding new high-scorers
```

---

## Operational Checklist

**Before adding a token:**
- [ ] Score ≥ 7.0 in opportunity spreadsheet
- [ ] Backtest Sharpe ≥ 1.0 (or manual review if new)
- [ ] Liquidity ≥ 7/10 (Jupiter routing test)
- [ ] 24h volume ≥ $20M (reliable fills)
- [ ] Not adding if already 5+ positions open

**After adding a token:**
- [ ] Bot restarted successfully
- [ ] Token appears in bot logs
- [ ] Signals firing within 60 min (Jupiter) or 10 min (Drift)
- [ ] First fill at expected price (within 2% slippage)
- [ ] Position tracking working (log shows entry price)

**If issues occur:**
- [ ] Check logs for fetch errors: `grep -i error /tmp/jupbot_*.log`
- [ ] Verify Binance pair exists (e.g., TOKENUSDT)
- [ ] Verify Solana mint address is correct
- [ ] Check liquidity on Jupiter UI (may have moved)

---

## Automation (Optional)

Run opportunity scan on a schedule:

```bash
# Update scores daily at 9 AM
0 9 * * * cd /path/to/bots && python3 fetch_token_data.py

# Run backtest every week (Sunday 8 AM)
0 8 * * 0 cd /path/to/bots && python3 quick_backtest.py > backtest_$(date +\%Y\%m\%d).log
```

---

## Summary

**Identify** → Score tokens
**Validate** → Backtest signal quality
**Execute** → Add to live bots
**Monitor** → Track fills + adjust sizing
**Repeat** → Weekly opportunity review

**Current High-Opportunities:**
- WIF (9.2 score, 65% backtest win rate) — ADD NOW
- POPCAT (9.1 score, 61% backtest win rate) — ADD NOW
- BONK (8.8 score, 57% backtest win rate) — ADD NOW

🚀 Ready to trade. Pick one, validate, execute.
