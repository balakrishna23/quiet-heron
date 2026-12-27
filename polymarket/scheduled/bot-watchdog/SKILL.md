---
name: bot-watchdog
description: Hourly: Check if all trading bots are running — alert if any are down
---

Check if the trading bots are still running on the user's Mac.

Use Desktop Commander (mcp__Desktop_Commander__start_process) to run these checks on the actual Mac (NOT in the sandbox — sandbox cannot see Mac processes).

Step 1 — Check all bots:
Run: ps aux | grep -E "agent_updown|agent_copy_trade" | grep -v grep

Step 2 — Report status for each:

Expected running bots (all from /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents):

1. agent_updown.py (BTC/ETH/SOL up/down Polymarket trader v7 — self-evolving, fires every 5 min)
2. agent_copy_trade.py (Copy-trade bot — scans top wallets, mirrors trades on Solana + Polymarket)

For each bot found, report: "✅ [name] running (PID: [pid])"
For each bot NOT found, report: "⚠️ [name] is NOT running!"

Restart commands if down:

agent_updown.py:
cd "/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine" && nohup python3 agents/agent_updown.py >> logs/updown.log 2>&1 &

agent_copy_trade.py:
cd "/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents" && nohup python3 agent_copy_trade.py >> /private/tmp/copytrade_live.log 2>&1 &

Project directory: /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine
Logs directory: /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/logs/