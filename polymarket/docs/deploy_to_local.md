# 🚀 Deploy to Local Machine — 2-Minute Setup

All files are ready. Copy this folder to your local machine and follow the steps below.

---

## Files Included

```
Money Machine/
├── jupiter_bot.py                          # Spot DEX bot (dual-timeframe 1m+5m)
├── drift_perp_bot.py                       # Perpetuals bot (2x leverage)
├── drift_setup.py                          # One-time Drift account init
├── requirements.txt                        # Python dependencies (3 packages)
├── start_both_bots.sh                      # Start both bots at once
├── run_jupiter.sh                          # Start Jupiter bot only
├── LOCAL_SETUP.md                          # Detailed setup guide
├── BOT_CODE_REVIEW_AND_UPGRADE_PLAN.md    # Architecture & roadmap (strategic)
└── [docs with code review & upgrade plan]
```

---

## Quick Start (Copy-Paste)

### Step 1: Open terminal in this folder
```bash
cd /path/to/Money\ Machine
```

### Step 2: Install dependencies
```bash
pip3 install -r requirements.txt
```

### Step 3: Set your private key
```bash
export SOLANA_PRIVATE_KEY="YOUR_KEY_HERE"
```

### Step 4: Start both bots
```bash
./start_both_bots.sh
```

**That's it.** Both bots will start trading in ~5 seconds.

---

## Watch Live Trading

In another terminal:
```bash
tail -f /tmp/jupbot_*.log      # Jupiter bot trades
tail -f /tmp/drift_perp_*.log  # Drift bot trades
```

You'll see:
- Candle fetches (1m, 5m)
- Signal scanning (bull/bear)
- Entry prices and fill confirmations
- Live P&L tracking
- Exit reasons (TP, SL, signal flip)

---

## System Requirements

- **Python 3.8+** (`python3 --version`)
- **pip** for package installation
- **Solana wallet** with SOL (for gas) + USDC (for trading)
- **Internet** (obviously)

---

## Wallet Prep

**1. Get SOL for gas**
- Need: ~0.1 SOL for day of trading (~$20 at market rates)
- Jupiter: Each swap costs ~0.00025 SOL + priority fee

**2. Get USDC for trading**
- Each trade: $5 USDC default
- Max concurrent: 5 positions = $25 at a time
- Recommended starting: $50-100 USDC

**3. Initialize Drift account (if perps bot will run)**
```bash
python3 drift_setup.py
```
- Cost: ~0.03 SOL (one-time account creation)
- Deposits: USDC from your wallet → Drift collateral account
- Output: Free collateral available for trading

---

## One-Liner (Linux/Mac)

```bash
pip3 install -r requirements.txt && export SOLANA_PRIVATE_KEY="your_key_here" && ./start_both_bots.sh
```

---

## What Happens Next

1. **Scan Phase (immediate)**
   - Fetches 300 candles × 2 timeframes (1m, 5m) for each token
   - Calculates PRIME Pullback Scanner signals
   - Logs: "Bull=🟢 Bear=⚪" for each token

2. **Wait Phase**
   - Monitors live prices every 10-60 seconds
   - Tracks TP/SL for open positions
   - Watches for new bull/bear signals

3. **Trade Phase (when signal fires)**
   - Gets Jupiter quote (exact slippage impact)
   - Signs transaction via Jito
   - Broadcasts to block engine (NY/Amsterdam/Tokyo)
   - Polls confirmation (typically 3-15 seconds)
   - Updates position tracking

---

## Common Issues & Fixes

| Issue | Solution |
|-------|----------|
| `ModuleNotFoundError: No module named 'solders'` | Run: `pip3 install -r requirements.txt` |
| `Drift free collateral shows $0` | Run: `python3 drift_setup.py` first |
| RPC errors / slow tx confirmation | Use private RPC: `export SOLANA_RPC_URL="https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"` |
| Bots won't start in background | Use `nohup`: `nohup bash -c 'export ... && python3 bot.py' > bot.log 2>&1 &` |

See `LOCAL_SETUP.md` for full troubleshooting.

---

## Performance Tracking

Bots log every trade with entry/exit prices and P&L. View the logs:

```bash
# All Jupiter trades today
grep "✅ Filled\|EXIT" /tmp/jupbot_*.log

# All Drift trades today
grep "✅\|EXIT" /tmp/drift_perp_*.log
```

Create a summary:
```bash
python3 -c "
import glob
import re
for f in glob.glob('/tmp/jupbot_*.log'):
    with open(f) as log:
        trades = re.findall(r'Filled @ \$([\d.]+).*https://solscan', log.read())
        print(f'Jupiter: {len(trades)} fills', trades[-3:] if trades else 'none')
"
```

---

## Stop the Bots

```bash
pkill -f "jupiter_bot.py"
pkill -f "drift_perp_bot.py"
```

Or kill by PID (shown on startup):
```bash
kill 12345
kill 12346
```

---

## Next: Monitoring & Optimization

Once bots are live for 24+ hours:

1. **Review Performance** (see `BOT_CODE_REVIEW_AND_UPGRADE_PLAN.md`)
   - Win rate, Sharpe ratio, max drawdown
   - Signal quality (false signals, missed trades)

2. **Phase 1 Upgrades** (1-2 weeks)
   - Graceful shutdown + position persistence
   - Daily performance dashboard
   - RPC failover

3. **Phase 2 Tuning** (2-3 weeks)
   - Adaptive pullback zones
   - Low-cap token support (50+ memes)
   - Config externalization (YAML)

---

## Support

- **Strategy/code questions:** See `BOT_CODE_REVIEW_AND_UPGRADE_PLAN.md`
- **Setup issues:** Check `LOCAL_SETUP.md` troubleshooting section
- **Real-time debugging:** Enable verbose logging in bot files (set `log.setLevel(DEBUG)`)

---

**Ready? Run this now:**

```bash
export SOLANA_PRIVATE_KEY="your_base58_key" && ./start_both_bots.sh
```

Both bots will be trading in under 30 seconds. ✨
