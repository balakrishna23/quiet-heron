---
name: paisal-rank-wallets
description: Every 3h: build our own Polymarket leaderboard from live trade feed + wallet history — rank by win rate × depth across 6 time windows
---

Run rank_wallets.py to rebuild the Paisal wallet leaderboard from scratch.

## What this script does

We do NOT use Polymarket's built-in leaderboard (it ranks by PnL, which rewards big bets not accuracy).
We build our own ranking based on:

**Discovery (two sources, combined):**
- Live trade feed: `data-api.polymarket.com/trades` — up to 3,500 recent trades (API hard-caps at offset=3000). Gives us wallets active right now.
- `wallet_history.json` — wallets accumulated by the copy-trade agent over days/weeks. Ensures consistently active wallets aren't missed just because they didn't appear in the last 3,500 trades.
- No Polymarket leaderboard API calls — we discover wallets organically.

**History (per wallet, parallel):**
- `data-api.polymarket.com/activity?type=REDEEM` — confirmed wins. Each REDEEM = a market that resolved YES for the wallet. Deduplicated by conditionId.
- `data-api.polymarket.com/activity?type=TRADE` — markets entered. Only BUY-side, deduplicated by conditionId (first BUY per market = one entry).
- Both APIs cap at offset=3000 (3,500 events max each).

**Scoring (time-aligned win rate × depth):**
- `score = WR × log(1+resolved) / log(101)` — a wallet needs BOTH high WR and many resolved trades.
- Win rate is computed using conditionId set intersection: `matched_wins = wins_cids ∩ entered_cids` — ensures wins and entries come from the same observable universe of markets. Prevents inflation from historical REDEEMs on markets entered before our TRADE data window.
- Scored all-time AND per 6 windows: 3h, 8h, 13h, 3d, 8d, 13d.

**Output:**
- `wallet_ranking.json` — top 15 wallets per window with r_alltime, wr_alltime, total_wins, total_entered fields.
- The copy-trade agent reads this file every scan and auto-injects top 5 wallets from 3h/8h/13h windows (if file is <6h old).

---

## Files

| File | Path |
|------|------|
| Script | /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/rank_wallets.py |
| Log | /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/rank_wallets.log |
| Output | /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/wallet_ranking.json |
| History | /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/wallet_history.json |
| Python | /opt/homebrew/bin/python3 |

---

## Steps

Use osascript (`mcp__Control_your_Mac__osascript`) for ALL shell commands. The script runs on the Mac, not the sandbox.

**1. Kill any existing run:**
```
pkill -f rank_wallets.py 2>/dev/null; echo done
```

**2. Clear old log:**
```
echo '' > "/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/rank_wallets.log"
```

**3. Start with unbuffered output:**
```
/opt/homebrew/bin/python3 -u \
  "/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/rank_wallets.py" \
  > "/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/rank_wallets.log" \
  2>&1 &
```

**4. Confirm process started:**
```
ps aux | grep rank_wallets | grep -v grep
```

**5. Poll until complete (poll every 30s, max 10 min):**
Check `tail -3 <log>` for "Done at". If not seen after 10 min, report the last 30 lines as an error.

**6. Once "Done at" appears, verify output:**
```
ls -la "/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/wallet_ranking.json"
```

**7. Read and summarise the results:**
```
/opt/homebrew/bin/python3 -c "
import json
from datetime import datetime, timezone

with open('/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/wallet_ranking.json') as f:
    d = json.load(f)

gen = d.get('generated_at','')
if gen:
    dt = datetime.fromisoformat(gen.replace('Z','+00:00'))
    age = (datetime.now(timezone.utc) - dt).total_seconds() / 60
    print(f'Generated: {dt.strftime(\"%H:%M:%S UTC\")}  ({age:.0f} min ago)')

print(f'Discovered: {d[\"total_discovered\"]}  Evaluated: {d[\"total_evaluated\"]}')
print()
for window in ['3h','8h','13h','3d','8d','13d']:
    top = d.get('rankings',{}).get(window,[])
    if not top:
        print(f'  {window.upper()}: no results')
        continue
    w = top[0]
    print(f'  {window.upper():>4}  #1: {w[\"username\"][:18]:<18} R={w[\"r_alltime\"]:.4f}  WR={w[\"wr_alltime\"]}%  {w[\"total_wins\"]}/{w[\"total_entered\"]} wins')
    # Show top 5 as a compact list
    names = [f\"{x[\'username\'][:12]}({x[\'wr_alltime\']}%WR)\" for x in top[:5]]
    print(f'          Top5: {\"  \".join(names)}')
"
```

---

## Report format

After the run completes, output:

**📊 Wallet Leaderboard Refresh — [timestamp]**

- Wallets discovered: N (live feed) + M (history cache) = total
- Wallets evaluated: N (parallel REDEEM+TRADE fetch, 12 threads)
- Run time: ~X min

**Top wallets per window:**
(table: window | #1 wallet | R score | WR% | wins/entered)

**Notable findings:**
- Any wallet appearing in 3+ windows (consistently strong)
- Any wallet with R > 0.8 (elite tier)
- Any new wallet not previously seen in history
- BabaJohn rank across windows (we copy-trade this wallet at $1.00/trade)
- vidarx rank across windows (pinned, $1.50/trade)

**⚠️ Issues:**
- If any window has 0 results
- If score() returns > 1.0 for any wallet (WR > 100% = intersection bug)
- If total_evaluated < 200 (too few wallets, discovery may have failed)
- If rank_wallets.py crashed (report last 20 lines of log)
