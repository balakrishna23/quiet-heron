#!/bin/bash
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"

# Source secrets (POLYMARKET_PRIVATE_KEY, POLYMARKET_FUNDER)
if [ -f "$HOME/.config/paisal/agents.env" ]; then
    set -a
    source "$HOME/.config/paisal/agents.env"
    set +a
fi

cd "/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine"

# NOTE (2026-04-10 cleanup):
# agent_updown.py, agent_5m_arb.py, agent_signal_scanner.py were archived to
# agents/_trash_20260410/. Only agent_copy_trade.py is in active use.
# wilson_discover.py, dashboard.py, dashboard_server.py run via their own
# launchd plists (com.paisal.*), not from this script.
python3 agents/agent_copy_trade.py >>logs/copytrade.log 2>&1 &

# Wait indefinitely so launchd keeps the service running
wait
