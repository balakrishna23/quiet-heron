---
name: copytrade-agent-runner
description: Wallet mirroring bot: scans top Polymarket/Solana traders and copies their trades
---

Check if the copy-trade bot is running. If not, start it with:
cd "/Users/harshaamanaganti/Paisal Machine"
nohup python3 agents/agent_copy_trade.py > /dev/null 2>&1 &

If it's already running, do nothing. Output the bot's status and recent trade summary from logs/copytrade.log (last 10 copied trades with timestamps and outcomes).