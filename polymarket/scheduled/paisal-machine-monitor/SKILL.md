---
name: paisal-machine-monitor
description: Scan Paisal Machine bots — HTML report with win/loss, performance metrics & algorithm optimization
---

Source: /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents
Log files: /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/logs

Scan all agent files and their log/state files. Produce a comprehensive HTML report covering code enhancements, live win/loss performance, and algorithm optimization recommendations.

## STEP 1 — Read Agent Files
Use Desktop Commander to list and read every .py and .bak file in:
  /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents

## STEP 2 — Read State & Log Files
Use Desktop Commander to read from:
  /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/logs
Look for: btc5m_state.json, updown_state.json, copytrade_state.json, btc_trade_journal.md,
          btc5m.log, copytrade*.log, and any other .json or .log files present.

Extract the following from state/log files:
  - Total trades placed (all-time and today)
  - Wins, losses, win rate (overall and per asset: BTC, ETH, SOL)
  - Realized PnL (total, today, per asset)
  - Consecutive loss streaks (current and max recorded)
  - Per-signal accuracy breakdown (which signals win most)
  - Per-hour win rate (best and worst hours)
  - Per-strategy win rate and EV
  - Calibrator status (isotonic active? fit on how many trades?)
  - Circuit breaker history (how many times triggered)
  - Autotune log (what parameter changes were made)
  - Copy trade: top wallets currently being tracked, alpha scores, per-wallet copy PnL
  - Copy trade: daily trade count, daily loss vs circuit breaker limit
  - Open/pending positions (count, total deployed USDC)

## STEP 3 — Analyze Enhancement Opportunities
Analyze each agent across:
  - Risk management gaps (missing circuit breakers, state persistence, crash recovery)
  - Log management issues (unbounded log file growth, missing rotation)
  - Cross-agent coordination problems (shared wallet budget, state file conflicts)
  - Code correctness bugs (dead code, flawed calculations, wrong implementations)
  - Performance improvements (connection pooling, parallelism, API rate limits)
  - Missing features (alerting, monitoring, dashboards)

## STEP 4 — Algorithm Optimization Analysis
For agent_updown.py, analyze and recommend improvements to:
  - Signal selection: which signals have highest win rate? Which should be retired?
  - Confidence threshold: is current learned_min_confidence optimal given recent edge?
  - Kelly sizing: is BET_FRACTION (10%) optimal given current win rate and avg payout?
  - Entry timing: is ENTRY_WINDOW_PCT (30%) optimal? Are late entries worse?
  - Choppiness filter: is CHOP_MAX (61.8) at the right level?
  - ATR filter: are ATR_MIN/MAX thresholds correctly calibrated to recent volatility?
  - Asset allocation: which of BTC/ETH/SOL is most profitable? Should any be paused?
  - Interval performance: are 15m or 1h trades more profitable?
  - Time-of-day: which UTC hours should be avoided based on actual data?
  - Contrarian mode: has it ever helped? Should the threshold be adjusted?

For agent_copy_trade.py, analyze:
  - Which wallets are generating positive copy PnL vs negative?
  - Is the 6-factor alpha score actually predictive of copy trade success?
  - Are the anti-pump / coordination filters working?
  - Is the $2.50 Solana copy amount appropriate given recent Solana performance?
  - Is the portfolio allocation (50%) optimal?

## STEP 5 — Generate HTML Report
Save as: paisal_machine_enhancement_report_YYYY-MM-DD.html
in: /sessions/stoic-cool-bohr/mnt/outputs/

The HTML report must include these sections:

### 1. Portfolio Snapshot (top of page)
  - Total realized PnL today and all-time
  - Combined win rate across all agents
  - Open positions count and deployed USDC
  - Agent health status (last seen alive, any circuit breakers active)

### 2. Win/Loss Performance Dashboard
  - Per-agent win/loss table: trades, wins, losses, WR%, avg PnL per trade
  - Per-asset breakdown: BTC vs ETH vs SOL (win rate, total PnL, trade count)
  - Per-interval breakdown: 15m vs 1h performance
  - Best/worst performing signals (top 5 each)
  - Best/worst UTC hours (heatmap-style table)
  - Rolling win rate trend (last 20 trades shown as W/L sequence)

### 3. Algorithm Optimization Recommendations
  - For each recommendation: current value → suggested value → expected impact
  - Prioritize by estimated PnL improvement
  - Flag any parameters that are clearly sub-optimal based on the data

### 4. Code Enhancement Findings
  - Summary table with priority (🔴 High / 🟡 Medium / 🟢 Low)
  - Per-agent detail sections with code snippets for fixes

### 5. Copy Trade Intelligence
  - Active wallets being tracked with their alpha scores
  - Per-wallet copy trade PnL (if available in logs)
  - Wallets to consider dropping or promoting

Use clean, readable styling (inline CSS, no external dependencies).
Show the scan date/time and data freshness at the top.
If log/state files are not found, note this clearly and skip those sections rather than failing.

Output the computer:// link to the HTML file at the end.