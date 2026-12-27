---
name: updown-agent-runner
description: UpDown Agent Runner - Execute the Polymarket Up/Down trading bot on a 5-minute cycle
---

Execute the Polymarket Up/Down trading bot cycle.

Change to the project directory and run the bot:

```bash
cd "/Users/spandan/Paisal Machine"
python3 agents/agent_updown.py
```

The bot will:
1. Authenticate with Polymarket CLOB
2. Fetch BTC/ETH/SOL candles from Binance
3. Calibrate strategies if needed (every 2 hours)
4. Run all 10+ gates and place trades if conditions pass
5. Resolve pending outcomes and settle positions
6. Log all activity to logs/btc5m.log and logs/btc_trade_journal.md
7. Save state to logs/btc5m_state.json

The process typically completes within 60 seconds. If the bot is already running from a previous cycle, it will exit cleanly and allow the next cycle to run.

Logs are rotating (2MB max) so disk space is managed automatically.

If you need to monitor or manage the bot between cycles, use the updown-agent skill to:
- Check status: "how's the updown bot doing?"
- Debug issues: "why hasn't it traded in 2 hours?"
- Tune parameters: "adjust risk settings for SOL"