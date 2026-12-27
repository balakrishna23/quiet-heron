---
name: paisal-copytrade-status
description: Every 30 min: Paisal copy-trade status — wallet rankings (HF bots excluded), trade fills, portfolio. Ranked wallets injected from 3d/8d/13d windows only. MIN_POLY_PRICE=0.15, MIN_MARKET_SECS_LEFT=120s.
---

Generate a concise status report for the Paisal copy-trade bot. Execute each step in order using osascript for all shell commands.

---

## Step 1 — Read the log (last 300 lines)

Read the file at: /Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/logs/copytrade.log
Focus on the most recent entries — fills, signals, wallet injections, expiry skips, errors.

---

## Step 2 — Score wallets from wallet_history.json

Run this via osascript shell:

```
/opt/homebrew/bin/python3 -c "
import json, math
with open('/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/wallet_history.json') as f:
    h = json.load(f)

def reliability(e):
    wins  = e.get('cum_wins', 0)
    res   = e.get('cum_resolved', 0)
    wr    = wins / max(res, 1)
    depth = math.log(1 + res) / math.log(1 + 100)
    recency = 1.1 if e.get('scan_count', 1) >= 2 else 1.0
    samples = e.get('health_samples', [0.5])
    avg_h   = sum(samples[-5:]) / max(len(samples[-5:]), 1)
    nudge   = 0.9 + 0.2 * avg_h   # health is a ±10% nudge only
    return min(wr * depth * recency * nudge, 1.0)

entries = [(e, reliability(e)) for e in h.values() if e.get('cum_resolved', 0) >= 3]
entries.sort(key=lambda x: x[1], reverse=True)
print('TOP 15 WALLETS (history-based, closed trades only):')
for e, r in entries[:15]:
    wins  = e.get('cum_wins', 0)
    res   = e.get('cum_resolved', 0)
    wr    = round(wins / max(res, 1) * 100)
    scans = e.get('scan_count', 0)
    pnl   = e.get('pos_pnl_last', 0)
    name  = e.get('username', '?')[:22]
    print(f'  {name:<22} R={r:.3f}  WR={wr}% ({wins}w/{res}r)  scans={scans}  PnL={pnl:+,.0f}')
print()
print(f'Total wallets in history: {len(h)}')
print(f'With 5+ resolved: {sum(1 for e in h.values() if e.get(\"cum_resolved\",0) >= 5)}')
print(f'With 20+ resolved: {sum(1 for e in h.values() if e.get(\"cum_resolved\",0) >= 20)}')
"
```

---

## Step 3 — Read wallet_ranking.json (from rank_wallets.py)

Run this via osascript shell:

```
/opt/homebrew/bin/python3 -c "
import json, os
from datetime import datetime, timezone

path = '/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/wallet_ranking.json'
if not os.path.exists(path):
    print('wallet_ranking.json: NOT FOUND — rank_wallets.py has not run yet')
else:
    with open(path) as f:
        d = json.load(f)
    gen = d.get('generated_at','')
    age_h = 0
    if gen:
        dt  = datetime.fromisoformat(gen.replace('Z','+00:00'))
        age_h = (datetime.now(timezone.utc) - dt).total_seconds() / 3600
    print(f'wallet_ranking.json: generated {age_h:.1f}h ago  ({d[\"total_discovered\"]} discovered, {d[\"total_evaluated\"]} evaluated)')
    if age_h > 6:
        print('  ⚠️  STALE — rankings older than 6h, copy-trade agent skipping injection')
    for window in ['3h','8h','13h','3d']:
        top = d.get('rankings',{}).get(window,[])[:5]
        if not top: continue
        print(f'  TOP {window.upper()}: ', end='')
        print('  |  '.join(f\"{w[\'username\'][:14]} R={w[\'r_alltime\']:.3f} WR={w[\'wr_alltime\']}%\" for w in top))
"
```

---

## Step 4 — Check key config values in agent_copy_trade.py

Run this via osascript shell:

```
grep -E 'MIN_POLY_PRICE|MAX_POLY_PRICE|MIN_MARKET_SECS_LEFT|SCAN_INTERVAL|PINNED_WALLETS|BabaJohn|vidarx|TOP_N_WALLETS|MAX_DAILY_LOSS' \
  '/Users/harshaamanaganti/Documents/Claude/Projects/Paisal Machine/agents/agent_copy_trade.py' | head -20
```

---

## Step 5 — Check bot process

Run: `pgrep -af agent_copy_trade`
Confirm it is running. If not, report DOWN and check if launchd is managing it:
`launchctl list | grep polymarket`

---

## Step 6 — Compose the report

Output a clean, concise status report:

**🤖 Bot Status**
Running/DOWN, PID, scan interval, last scan time (from log), wallet list size from most recent "Final wallet list (N total)" log line.

**⚙️ Active Config**
- Price floor: MIN_POLY_PRICE (should be 0.10)
- Expiry guard: MIN_MARKET_SECS_LEFT (should be 120s)
- Max daily loss circuit breaker: MAX_DAILY_LOSS_USDC

**📌 Pinned Wallets**
- vidarx: always tracked, $1.50/trade. Any trade signals fired this period?
- BabaJohn: tracked at $1.00/trade, 99% WR (5-min/15-min crypto markets). Any copies? Any "market expires in Xs" skips?

**📈 Ranked Wallet Injection**
Age of wallet_ranking.json. How many ranked wallets injected this period (from "📈 Ranked wallets injected" log lines). Top 3 from the 3h window.

**🏆 Top 10 from History**
From wallet_history.json. R score, WR%, wins/resolved, scan count. Flag any with R > 0.5 not currently in the tracked list.

**💰 Trade Activity**
- Fills: count of "✅ Filled!" lines in recent log
- Copies attempted: "→ COPY POLY" lines
- Expiry skips: "market expires in" lines (should see these for BabaJohn old trades)
- Skipped (other reasons): "🛡️ Skip" lines — what reasons?

**⚠️ Alerts**
- wallet_ranking.json older than 6h → rankings stale, injection disabled
- Any errors (log.error lines) in last 30 min
- Circuit breaker triggered (MAX_DAILY_LOSS_USDC hit)
- Bot process not found
- BabaJohn not in wallet list

Keep it tight — numbers over words.