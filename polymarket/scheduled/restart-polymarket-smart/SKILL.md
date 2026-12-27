---
name: restart-polymarket-smart
description: Restart bot_polymarket_smart.py after 48-hour pause
---

Restart the Polymarket Smart bot after its 48-hour pause.

Steps:
1. Verify the bot process is not already running: `ps aux | grep bot_polymarket_smart | grep -v grep`
2. If running, skip this task (it was already restarted manually)
3. If not running, start the bot:
   - Directory: `/Users/harshaamanaganti/Documents/Claude/Projects/Polymarket Trader/polymarket`
   - Command: `nohup python3 bot_polymarket_smart.py > /tmp/bot_polymarket_smart.log 2>&1 &`
   - Wait 5 seconds for startup
   - Verify it's running with: `ps aux | grep bot_polymarket_smart | grep -v grep`
4. Report success or any errors encountered

Expected result: bot_polymarket_smart.py running in background with a nohup log at /tmp/bot_polymarket_smart.log