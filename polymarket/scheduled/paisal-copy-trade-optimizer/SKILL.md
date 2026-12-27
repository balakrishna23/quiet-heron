---
name: paisal-copy-trade-optimizer
description: Hourly optimizer + quant refactoring agent for Paisal copy-trade bot — tunes config, patches code, fixes bugs, updates dashboard with wallet pipeline, leaderboard, and quant analysis
---

Run the Paisal optimizer cycle and send a dashboard update notification.

**Main optimizer flow:**
1. Run Wilson score leaderboard ranking (6-hour rolling window, positions 1-25 by score)
2. Scan top 15 wallets for new trades (every 5 minutes), execute copy trades with conflict detection
3. Apply position caps and stop-loss rules
4. Update copytrade.log with all attempts, fills, conflicts, and P&L
5. Generate latest_cycle.md report with: trade metrics, wallet rankings, quant analysis, P&L summary
6. Regenerate dashboard.html with visual charts and live metrics

**After dashboard is generated, send notification:**
7. Read /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/logs/optimizer/latest_cycle.md
8. Extract: copy attempts count, fills count, conflicts count, top 3 wallet names/scores, P&L summary
9. Create notification draft email to OWNER_EMAIL with format:
   - Subject: "Paisal Cycle Update"
   - Body: Latest metrics summary including cycle timestamp, key stats, and top performers
10. Log completion message

Continue running this cycle every hour, 24/7.