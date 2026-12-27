#!/usr/bin/env python3
"""Spot-check 5 recent resolved markets for Imorpheus vs internal classification."""
import json, time, subprocess
from collections import defaultdict

ADDR = '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'
END_TS   = int(time.time())
START_TS = END_TS - 86400

# 1. Fetch trades
all_trades = []
for off in (0, 500):
    url = f'https://data-api.polymarket.com/trades?user={ADDR}&limit=500&offset={off}&takerOnly=false'
    raw = subprocess.run(['curl','-s','-m','20','-H','User-Agent: Mozilla/5.0', url], capture_output=True, text=True).stdout
    try: batch = json.loads(raw)
    except: break
    if not isinstance(batch, list): break
    batch = [t for t in batch if isinstance(t, dict)]
    all_trades.extend(batch)
    if len(batch) < 500: break
in_window = [t for t in all_trades if int(t.get('timestamp', 0)) >= START_TS]

# 2. Group by cid
by_cid = defaultdict(list)
for t in in_window:
    cid = t.get('conditionId','')
    if cid: by_cid[cid].append(t)

# 3. Internal data
resolved = json.load(open('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/resolved_markets.json'))

# 4. Pick 5 most recent cids where Imorpheus traded
cids_sorted = sorted(by_cid.items(), key=lambda kv: max(int(t['timestamp']) for t in kv[1]), reverse=True)

print(f"{'#':<3} {'MARKET':<55} {'BOUGHT':<10} {'WINNER':<10} {'RESULT'}")
print('=' * 110)
wins = losses = unresolved = 0
for i, (cid, trades) in enumerate(cids_sorted[:10], 1):
    title = trades[0].get('title','')[:50]
    # Determine which outcome Imorpheus bought
    buy_by_tok = defaultdict(lambda: [0.0, 0.0])  # tok → [shares, usd_cost]
    for t in trades:
        if t.get('side') == 'BUY':
            tok = str(t.get('asset',''))
            sz  = float(t.get('size', 0))
            pr  = float(t.get('price', 0))
            buy_by_tok[tok][0] += sz
            buy_by_tok[tok][1] += sz * pr
    # Dominant token = most shares bought
    if not buy_by_tok: continue
    dom_tok = max(buy_by_tok.items(), key=lambda x: x[1][0])[0]
    # Imorpheus's chosen outcome from first trade on dom_tok
    chosen_outcome = next((t.get('outcome','') for t in trades if str(t.get('asset'))==dom_tok), '')

    res = resolved.get(cid) or resolved.get(cid.lower())
    if not res:
        print(f"{i:<3} {title:<55} {chosen_outcome:<10} {'?':<10} UNRESOLVED (not in internal store)")
        unresolved += 1
        continue
    win_tok = res.get('winning_token','')
    if dom_tok == win_tok:
        result = '✅ WIN'
        wins += 1
    else:
        result = '❌ LOSS'
        losses += 1
    # Short token for display
    win_short  = win_tok[-8:] if win_tok else '?'
    chose_short = dom_tok[-8:]
    print(f"{i:<3} {title:<55} {chosen_outcome+' ('+chose_short+')':<20} {win_short:<10} {result}")

print()
print(f"Spot-check 10 most recent: {wins} wins / {losses} losses / {unresolved} unresolved")
print(f"→ API-derived WR on this sample: {wins/(wins+losses)*100:.1f}%" if (wins+losses)>0 else '')
print()
print("Internal leaderboard says Imorpheus = 38 W / 1 L (97.4% WR across 24h resolved positions)")
print("If these samples show much LOWER WR → internal is over-crediting wins (or missing losses)")
print("If these samples match (mostly wins) → internal is correctly reflecting skill")
