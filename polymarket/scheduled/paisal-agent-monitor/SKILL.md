---
name: paisal-agent-monitor
description: Every 3 hours around the clock (anchored to 8 AM local): collect agent metrics, analyze performance, and provide algorithm improvement recommendations
---

PAISAL MACHINE AGENT MONITOR & AUTOFIX
======================================

OBJECTIVE:
Every 3 hours: (1) Verify live agent state on the user's Mac (not sandbox), (2) Auto-fix non-algorithm infrastructure issues, (3) Collect performance metrics, (4) Analyze vs. algorithm targets, (5) Generate report with algorithm recommendations only (no trading-logic changes).

CRITICAL: Use osascript to query the Mac directly — the sandbox log mount lags hours behind reality.

---

SECTION 0: LIVE-STATE VERIFICATION (Mac Only)
==============================================
Use mcp__Control_your_Mac__osascript to run:

1. Process snapshot:
   ps auxww | grep -E 'agent_updown|agent_copy_trade|agent_signal_scanner' | grep -v grep

2. Lockfile status:
   ls -la /tmp/agent_updown.lock /tmp/btc_bot_sandbox.pid 2>&1
   cat /tmp/agent_updown.lock 2>&1

3. Socket leaks:
   For each PID from step 1, run: lsof -p [PID] | awk '/CLOSE_WAIT/ {c++} END {print "CLOSE_WAIT=" (c+0)}'

4. Launchd job status:
   launchctl print gui/$(id -u)/com.paisal.agents 2>&1 | grep -E 'state|last exit'

5. Recent error log check:
   tail -50 ~/Documents/Claude/Projects/Paisal\ Machine/logs/launchd_error.log | head -20

Record findings. Move to SECTION 0B if any infra issues detected.

---

SECTION 0B: AUTOFIX NON-ALGORITHM INFRASTRUCTURE ISSUES
========================================================
DO NOT change trading algorithm parameters. DO autofix:

A. Stale lockfile (if PID in /tmp/agent_updown.lock is not running):
   - Kill the lock: rm /tmp/agent_updown.lock /tmp/btc_bot_sandbox.pid
   - Log the action

B. Launchd spawn-loop (if last exit code = 126 and keepalive=true):
   - Root cause: launchd lacks Full Disk Access to ~/Documents (TCC issue)
   - Action: launchctl bootout gui/$(id -u)/com.paisal.agents 2>&1 || true
   - Rationale: Agents are running manually; launchd is just spam
   - Log the action

C. Oversized error log (if launchd_error.log > 100 MB):
   - Action: mv launchd_error.log launchd_error.log.archive-[TIMESTAMP]
   - Create empty: touch launchd_error.log
   - Log the action

D. CLOSE_WAIT trending (if any agent shows > 50 sockets):
   - Do NOT auto-fix (it requires code changes to the agent)
   - FLAG in the final summary for user awareness

E. Orphan Python processes (if any agent in agents/ folder has no running process):
   - Report in summary; do not kill

Report all actions taken. Continue to SECTION 1.

---

SECTION 1: AGENT DISCOVERY AND STATUS
======================================
Use the live-state snapshot from SECTION 0 (do NOT run ps in sandbox).

For each running agent (updown, copy_trade, signal_scanner):
- PID, start time, memory (RSS/VSZ from ps output), CPU%
- Uptime (elapsed time since start)
- CLOSE_WAIT count (from lsof in SECTION 0)
- Last log entry timestamp (tail -1 logs/[agent].log, extract timestamp)
- Current status (healthy, error, stalled, etc.)

If an agent is not running:
- Check if its entry in agents/ exists
- Check if the process ever logged (ls logs/[agent].log exists)
- Mark as NOT_RUNNING

---

SECTION 2: PERFORMANCE METRICS COLLECTION
==========================================
Read the last 100 lines of each agent's log file from the Mac path:
~/Documents/Claude/Projects/Paisal\ Machine/logs/

agent_updown.py (from logs/updown.log):
- Current confidence floor (grep "conf_floor=" | tail -1)
- Recent win rate (grep "WR=" | tail -5, extract recent % values)
- Trades executed today (grep "trades_today" or count trade confirmations)
- Current P&L and ROI (grep "P&L=\|ROI=" | tail -1)
- Strategy selections active (grep "Using cached.*primary\|sniper" | tail -2)
- Confidence levels on recent signals (grep "conf=" | tail -5)
- Skip reasons (grep "SKIP\|No active markets" | tail -5)

agent_copy_trade.py (from logs/copytrade.log):
- Daily trade count (grep "daily_trades" | tail -1)
- Wallets scanned total (grep "scans=" | tail -1)
- Scams detected/skipped (grep "skipped_scam=" | tail -1)
- USDC deployed (grep "deployed_usdc=" | tail -1)
- Copy signals detected (grep "signals=" | tail -1)
- Fills executed (grep "fills=" | tail -1)
- Win/loss tracking (grep "daily_loss_usd=" | tail -1)

agent_signal_scanner.py:
- Check if agent_signal_scanner.py exists in agents/ (not .bak)
- If exists: same metrics as updown (patterns, alerts, win rate)
- If .bak only: note "NOT CURRENTLY ACTIVE"

---

SECTION 3: ALGORITHM IMPROVEMENT ANALYSIS (READ ONLY)
=====================================================
Source of truth: /Users/harshaamanaganti/Documents/Claude/Projects/Paisal\ Machine/agents/

Read agents/agent_updown.py and agents/agent_copy_trade.py.
Look for:
- DEFAULT_MIN_CONFIDENCE or MIN_CONF_FLOOR value (target: 1.5)
- MIN_WIN_RATE value (target: 0.55)
- Any LOOKAHEAD_CANDLES if signal_scanner is active (target: 2)

Compare against ALGORITHM_IMPROVEMENTS.md targets.
Record current values, targets, gaps.

---

SECTION 4: RECOMMENDATIONS GENERATION (ALGORITHM ONLY)
======================================================
DO NOT implement. Generate recommendations for user approval only:

Immediate Wins (Phase 1):
- IF DEFAULT_MIN_CONFIDENCE is 2.0: RECOMMEND changing to 1.5 (expected +3–5% trades)
- IF MIN_WIN_RATE is 0.60: RECOMMEND changing to 0.55 (expected +200–400% trades)
- IF LOOKAHEAD_CANDLES is 6: RECOMMEND changing to 2 (expected +5–8% WR)

Medium-term (Phase 2):
- RECOMMEND Bayesian wallet filtering for copy_trade
- RECOMMEND multi-strategy ensemble for updown

Advanced (Phase 3):
- RECOMMEND market regime detection (CHOP index)
- RECOMMEND tier-based position sizing
- RECOMMEND dynamic confidence floor adjustment

---

SECTION 5: HTML REPORT UPDATE
==============================
Update ~/Documents/Claude/Projects/Paisal\ Machine/agent_performance_report.html

Sections:
1. Live-State Summary (from SECTION 0):
   - Any infra actions taken and their result
   - Process health (PIDs, uptime, memory)
   - CLOSE_WAIT counts per agent (flag if > 50)

2. Performance Metrics (from SECTION 2):
   - Current values for all tracked metrics
   - Recent trends (if log depth permits)

3. Algorithm Optimization Status (from SECTIONS 3–4):
   - Current parameter values vs. targets
   - Recommendations table (agent, current, target, expected impact, status=RECOMMENDED)
   - Phase 1/2/3 roadmap status

4. Next Actions (awaiting user approval):
   - Algorithm parameter changes with impact estimates
   - Infrastructure notes (if any issues were auto-fixed or remain)

5. Timestamp: Report generation time in local timezone
   Next run: +3 hours from now

---

SECTION 6: CSV LOG APPEND
=========================
Append to ~/Documents/Claude/Projects/Paisal\ Machine/ALGO_IMPROVEMENT_LOG.csv:

Timestamp,Agent,Metric,Current_Value,Target_Value,Status,Recommendation
[YYYY-MM-DDTHH-MM],[agent],[metric],[value],[target],[NOT_IMPLEMENTED|OPTIMIZED],[description]

Include:
- confidence_floor (updown)
- min_win_rate (copy_trade)
- lookahead_candles (signal_scanner, if active)

One row per agent/metric.

---

SECTION 7: SUMMARY OUTPUT
=========================
Generate plain-text summary:

Infrastructure Actions Taken This Cycle:
- [List all autofix actions from SECTION 0B, or "None" if clean]

Agent Status:
- updown: PID [X], uptime [duration], memory [MB], CLOSE_WAIT=[count], status=[healthy|error|stalled]
- copy_trade: PID [X], uptime [duration], memory [MB], CLOSE_WAIT=[count], status=[healthy|error|stalled]
- signal_scanner: [RUNNING|NOT_ACTIVE|ERROR]

Performance Snapshot:
- updown: conf_floor=[value], WR=[value], trades_today=[count], P&L=[value]
- copy_trade: daily_trades=[count], deployed=[USDC], scans=[count], fills=[count]

Algorithm Recommendations (Awaiting Approval):
- Phase 1: [list all RECOMMENDED changes with impact]
- Phase 2: [status]
- Phase 3: [status]

Implementation Status:
- No automatic algorithm changes applied this cycle.
- Ready for user approval on Phase 1 parameters.

---

OUTPUT FILES
============
1. ~/Documents/Claude/Projects/Paisal\ Machine/agent_performance_report.html (updated)
2. ~/Documents/Claude/Projects/Paisal\ Machine/ALGO_IMPROVEMENT_LOG.csv (appended)
3. Plain-text summary in this response

SUCCESS CRITERIA
================
✓ Live-state verified on the Mac (osascript, not sandbox)
✓ Any non-algorithm infra issues auto-fixed and logged
✓ All agent metrics collected and timestamped
✓ Algorithm recommendations documented (none implemented)
✓ HTML report and CSV log updated
✓ Summary shows clear distinction between infra fixes and algo recommendations