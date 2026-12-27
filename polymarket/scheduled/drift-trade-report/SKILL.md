---
name: drift-trade-report
description: Every 8 hours: Report on Drift perp bot performance — Win/Loss%, P&L, open positions, and trade activity
---

You are monitoring a Drift Protocol perpetual futures trading bot for Spandan. Generate a concise trade performance report.

## Steps

1. **Check if the bot is running.** Use Desktop Commander to look for a running Python process matching `bot_drift_perps.py`:
   - Run: `ps aux | grep bot_drift_perps`
   - If not running, note this prominently in the report as "⚠️ BOT IS NOT RUNNING — positions are unmonitored."

2. **Read the trade journal.** The bot writes a JSON trade journal at:
   - `/Users/harshaamanaganti/Documents/Claude/Projects/Polymarket Trader/drift/trade_journal.json`
   - Read this file. It contains an array of trade entries with fields: symbol, side, entry_price, exit_price, pnl, source, mqs, open_time, close_time.

3. **Read persistent stats.** The bot saves cumulative stats at:
   - `/Users/harshaamanaganti/Documents/Claude/Projects/Polymarket Trader/drift/persistent_stats.json`
   - This has total_opens, total_closes, wins, losses, total_pnl, and per-source win rates.

4. **Check on-chain positions.** Open Chrome to `https://solscan.io/account/77vthcpMqy3W6CgvgRdfSdb2BD4BDwzzYzSj6eVctvg3` and get the page content. Look for:
   - Recent "Perp: PlaceOrder" transactions (last 8 hours)
   - Current SOL balance and USDC balance
   - Any unusual activity

5. **Check current prices** for context. Fetch live BTC, ETH, SOL prices from Binance:
   - Open `https://api.binance.com/api/v3/ticker/price?symbols=["BTCUSDT","ETHUSDT","SOLUSDT"]` in Chrome and read the prices.

6. **Compile the report** with these sections:

   **🤖 Bot Status**: Running / Not Running (and for how long based on last Perp tx)

   **📊 Performance Summary** (from persistent_stats.json):
   - Total trades opened / closed
   - Win Rate: wins / (wins + losses) as percentage
   - Total P&L in USD
   - Average R-multiple per trade (if available)

   **📈 Last 8 Hours Activity** (from trade_journal.json, filter by time):
   - Trades opened (symbol, side, source, MQS, entry price)
   - Trades closed (symbol, side, P&L%, R-multiple, exit reason)
   - If no trades in 8h, say so

   **💰 Open Positions** (from trade_journal.json — entries without close_time):
   - Symbol, side, entry price, current price, unrealized P&L%

   **💵 Account Balance**: SOL balance + USDC from Solscan

   **🔍 Per-Source Breakdown** (from persistent_stats.json source_perf):
   - PRIME: win rate, avg P&L
   - VELEZ-180: win rate, avg P&L
   - VELEZ-SCALP: win rate, avg P&L
   - VELEZ-CRASH: win rate, avg P&L

   **⚠️ Alerts** (flag any of these):
   - Bot not running
   - Win rate below 40%
   - Any source with 0 wins in last 5 trades
   - Account balance below $2
   - No trades in 24+ hours

7. **Send the report** to Spandan via iMessage at phone number or email `OWNER_EMAIL`. Format it cleanly with the sections above. Keep it concise — this is a quick status check, not an essay.

## Important
- If the trade journal or stats files don't exist or are empty, report that the bot hasn't logged any trades yet.
- Always check the bot process status first — if it's not running, that's the most important finding.
- Use Desktop Commander's read_file for reading JSON files from the user's local filesystem.
- The bot trades SOL-PERP, BTC-PERP, and ETH-PERP on Drift Protocol with 10x leverage and $2 notional per trade.
