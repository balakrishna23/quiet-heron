# Polymarket Trader (`polymarket-trader`)

Unified trading platform for **Polymarket** prediction markets, containing both automated Up/Down binary options trading and target wallet copytrading.

## Architecture & Sub-Modules

### 1. Up/Down Binary Prediction Engine
- **Trading Agent**: `agent_updown.py`, `polymarket/`
- **Edge & Feature Lab**: `feature_lab.py`, `edge_engine.py`, `diagnose_gates.py`

### 2. CopyTrade & Leaderboard Mirror Engine
- **Wallet Mirror Bot**: `agent_copy_trade.py`, `copytrade/`
- **Wilson Leaderboard Scorer**: `score_wallets.py`, `agent_wilson_discover.py`, `agent_wilson_discover_chain_ingest.py`
- **On-Chain Transactions**: `events.db`, `chain_trades.jsonl`, `cid_to_tokens.json`

### 3. Service Daemons & Telemetry
- **Launchd Services**: `launchd/` (`com.paisal.*.plist`, `launch_updown.sh`, `launch_all_agents.sh`)
- **Dashboards**: `dashboard.py`, `dashboard_server.py`, `web/` (`wallet_dashboard.html`, `agent_performance_report.html`)

---

## Embedded Scheduled Tasks (`scheduled/`)

This project manages all 15 Polymarket scheduled tasks:

| Scheduled Task | Purpose |
| :--- | :--- |
| **`agent-performance-report-4h`** | 4-hour performance summary report generator. |
| **`bot-watchdog`** | Monitor watchdog for background bot execution health. |
| **`copy-agent-tuning`** | Tuning agent for copytrade parameters & trust thresholds. |
| **`copytrade-agent-runner`** | Service runner for copytrading engine. |
| **`drift-trade-report`** | Position drift calculation & portfolio status report. |
| **`harvest-polymarket-profits`** | Auto-harvests winning Polymarket tokens. |
| **`paisal-agent-monitor`** | Agent health monitor and heartbeat check. |
| **`paisal-copy-trade-optimizer`** | Hourly strategy optimizer and config tuner. |
| **`paisal-copytrade-status`** | Status checker reporting wallet rankings and trade fills. |
| **`paisal-machine-monitor`** | System hardware load and runtime monitor. |
| **`paisal-monitor`** | Autonomous anomaly detection and infra issue auto-fixer. |
| **`paisal-rank-wallets`** | Rebuilds wallet leaderboard from live activity feed. |
| **`polymarket-8h-report`** | 8-hour performance report across active trading agents. |
| **`restart-polymarket-smart`** | Smart restarter for Polymarket API websocket feed. |
| **`updown-agent-runner`** | 5-minute execution cycle runner for UpDown prediction bot. |
