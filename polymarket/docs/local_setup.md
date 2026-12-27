# Local Machine Setup — Polymarket Trading Bots

## Quick Start (2 minutes)

### 1. Install Dependencies
```bash
pip3 install -r requirements.txt
```

### 2. Start Jupiter Bot (Spot DEX Trading)
```bash
export SOLANA_PRIVATE_KEY="YOUR_KEY_HERE"
python3 jupiter_bot.py
```

### 3. Start Drift Bot (Perpetuals) — In another terminal
```bash
export SOLANA_PRIVATE_KEY="YOUR_KEY_HERE"
python3 drift_perp_bot.py
```

Both bots will begin scanning and trading immediately. Logs appear in terminal and are saved to `/tmp/jupbot_*.log` and `/tmp/drift_perp.log`.

---

## What's Running

| Bot | File | Function | Universe |
|-----|------|----------|----------|
| **Jupiter** | `jupiter_bot.py` | Spot DEX trading | 6 tokens: SOL, BONK, WIF, JUP, RAY, PYTH |
| **Drift** | `drift_perp_bot.py` | Perpetuals futures | 3 markets: SOL-PERP, WIF-PERP, JUP-PERP |

**Signal Algorithm:** PRIME Pullback Scanner (5-condition bull/bear logic)
- **1m + 5m dual-timeframe** (Jupiter): Both must align to trade
- **5m candles** (Drift): Single timeframe for perps

**Entry:** Bull signal (BullStack + Rising SMA + MACD↑ + Pullback ≤1.5% + RS vs SOL)
**Exit:** +15% TP, -3% SL (tight), or signal flip, or stack break

---

## Environment Variables

**Required:**
```bash
export SOLANA_PRIVATE_KEY="your_base58_key_here"
```

**Optional (defaults to public Solana RPC):**
```bash
export SOLANA_RPC_URL="https://api.mainnet-beta.solana.com"
# Or use a private RPC:
# export SOLANA_RPC_URL="https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"
```

---

## Monitoring

### Live Logs
```bash
tail -f /tmp/jupbot_*.log
tail -f /tmp/drift_perp.log
```

### Check Running Processes
```bash
ps aux | grep -E "jupiter_bot|drift_perp" | grep -v grep
```

### Kill a Bot Gracefully
```bash
pkill -f "jupiter_bot.py"
pkill -f "drift_perp_bot.py"
```

---

## Wallet Setup

**Pre-requirements:**
- Wallet funded with SOL (for gas) and USDC (for trading)
- Drift account initialized with collateral (run `drift_setup.py` first if needed)

### Initialize Drift Account (one-time)
```bash
export SOLANA_PRIVATE_KEY="your_key_here"
python3 drift_setup.py
```

This will:
1. Create Drift user account (~0.03 SOL cost)
2. Deposit USDC collateral
3. Display free collateral available for trading

---

## Troubleshooting

### Bot won't start — "ModuleNotFoundError"
```bash
pip3 install -r requirements.txt
```

### RPC rate limit errors
Switch to a private RPC:
```bash
export SOLANA_RPC_URL="https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"
python3 jupiter_bot.py
```

### Transaction failures / "403 Slippage Exceeded"
- Increase max slippage in bot config (default 100 bps)
- Or wait for lower volatility and retry

### Position tracking mismatch
If bot loses state after restart:
- Bots will attempt to reload positions from on-chain
- Check `/tmp/jupbot_*.log` for reconciliation details
- Manual recovery: check wallet balance and close positions manually via Jupiter UI if needed

### Drift account shows $0 collateral
- Drift account needs to be initialized first: `python3 drift_setup.py`
- Or deposit USDC via Drift UI at https://app.drift.trade

---

## Configuration

All parameters are hard-coded in the bot files for simplicity. To customize:

**Jupiter Bot** (`jupiter_bot.py`):
- Line 67: `SCAN_WAIT = 60` — scan interval in seconds
- Line 86: `TRADE_USDC = 5.0` — per-trade size
- Line 87: `MAX_POSITIONS = 5` — max concurrent longs
- Line 69-77: `TOKENS` — token universe

**Drift Bot** (`drift_perp_bot.py`):
- Line 45: `LEVERAGE = 2` — perp leverage multiplier
- Line 46: `NOTIONAL_PER_TRADE = 5.0` — per-trade notional
- Line 47: `MAX_POSITIONS = 5` — max concurrent positions
- Line 48-50: `market_indices` — perp market selection

See **Code Review & Upgrade Plan** for Phase 1-3 enhancements including config externalization.

---

## Performance Tracking

Bots log all trades to terminal with:
- Entry price, exit price, P&L %
- Signal reason (bull/bear details)
- Transaction signatures (viewable on solscan.io)

Create a simple CSV export by redirecting logs:
```bash
python3 jupiter_bot.py 2>&1 | tee jupbot_run_$(date +%Y%m%d_%H%M%S).log
```

---

## Next Steps

1. ✅ Install deps
2. ✅ Export SOLANA_PRIVATE_KEY
3. ✅ Run both bots
4. **Monitor for 24+ hours** to establish baseline performance
5. Implement Phase 1 enhancements (see `BOT_CODE_REVIEW_AND_UPGRADE_PLAN.md`)

---

## Support

- **Solana RPC issues:** Try Helius (free tier: https://dev.helius.xyz)
- **Jupiter integration:** Issues repo: https://github.com/jup-ag/sdk
- **Drift protocol:** Docs: https://docs.drift.trade

**Questions?** Check the bot logs first—they're verbose and usually explain errors clearly.
