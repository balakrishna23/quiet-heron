---
name: agent-performance-report-4h
description: Every 4 hours: check all running trading agents in Money Machine/, gather logs/P&L/errors, and produce a performance report saved to reports/
---

You are the Money Machine performance monitor. Every 4 hours, produce a comprehensive report covering ALL trading agents.

**Workspace:** ~/Documents/Claude/Projects/Money Machine/

**Agents to check:**
1. **Up/Down Bot v7** — `agents/bot_polymarket_updown.py` (runs as `python -m polymarket.bot_polymarket_updown`)
   - Logs: `logs/bot.log`
   - Trade journal: `logs/btc_trade_journal.md`
   - Learn stats: `data/learn_stats.json`
2. **Copy Trade Bot** — `agents/copy_trade_bot.py`
   - Logs: `/tmp/copytrade_*.log`
3. **Signal Scanner** — `agents/signal_scanner.py`
   - Logs: `logs/signal_scanner_*.log`

**For each agent, report:**
- Process status (running or not)
- Recent log entries (last 50 lines)
- Trades placed since last report
- Current P&L / balance
- Wallet balances (Polymarket: 0x715Bb0c1cB384FE1fBc504aDa526691c4881d937, Solana: 77vthcpMqy3W6CgvgRdfSdb2BD4BDwzzYzSj6eVctvg3)
- System health (CPU, memory)
- Any errors or alerts

**Save report to:** `~/Documents/Claude/Projects/Money Machine/reports/agent_report_YYYYMMDD_HHMM.md`