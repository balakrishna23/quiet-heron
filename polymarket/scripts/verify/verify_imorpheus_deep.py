#!/usr/bin/env python3
"""Deep spot-check: take recent trades for Imorpheus, check on-chain resolutions,
count wins/losses, compare against internal leaderboard numbers."""
import json, time, subprocess
from collections import defaultdict

ADDR = '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'
END_TS   = int(time.time())
START_TS = END_TS - 86400

# 1. Fetch all trades from Polymarket data-api
all_trades = []
offset = 0
while True:
    url = f'https://data-api.polymarket.com/trades?user={ADDR}&limit=500&offset={offset}&takerOnly=false'
    raw = subprocess.run(['curl', '-s', '-m', '20', '-H', 'User-Agent: Mozilla/5.0', url],
                         capture_output=True, text=True).stdout
    try: batch = json.loads(raw)
    except: break
    if not isinstance(batch, list) or not batch: break
    batch = [t for t in batch if isinstance(t, dict)]
    all_trades.extend(batch)
    if len(batch) < 500: break
    offset += 500
    if offset > 20000: break

# 2. Filter to 24h window
in_window = [t for t in all_trades if int(t.get('timestamp', 0)) >= START_TS]
print(f'API: {len(in_window)} trades in 24h across {len(set(t["conditionId"] for t in in_window))} markets')

# 3. Group by conditionId — the wallet's position per market
by_cid = defaultdict(list)
for t in in_window:
    cid = t.get('conditionId', '')
    if cid: by_cid[cid].append(t)

# 4. Load internal resolved_markets to check which of these markets resolved
resolved = json.load(open('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/resolved_markets.json'))
print(f'Internal resolved_markets store has {len(resolved)} entries total')

# 5. For each cid traded, check if resolved on-chain
wins_api = 0
losses_api = 0
unresolved = 0
mismatches = []
for cid, trades in by_cid.items():
    res = resolved.get(cid) or resolved.get(cid.lower())
    if not res:
        unresolved += 1
        continue
    winning_token = res.get('winning_token', '')
    if not winning_token:
        unresolved += 1
        continue
    # Sum shares held per token (BUY adds, SELL subtracts)
    shares_by_tok = defaultdict(float)
    cost_by_tok   = defaultdict(float)
    for t in trades:
        tok = str(t.get('asset', ''))
        sz  = float(t.get('size', 0))
        pr  = float(t.get('price', 0))
        sign = 1 if t.get('side') == 'BUY' else -1
        shares_by_tok[tok] += sign * sz
        cost_by_tok[tok]   += sign * sz * pr
    # Check: did this wallet hold the winning token at resolution?
    won_shares = shares_by_tok.get(winning_token, 0)
    if won_shares > 0.01:
        wins_api += 1
    elif any(s > 0.01 for tok, s in shares_by_tok.items() if tok != winning_token):
        losses_api += 1
    else:
        # Fully closed before resolution — neither win nor loss
        unresolved += 1

total_api = wins_api + losses_api
print(f'\nAPI-derived 24h results for Imorpheus:')
print(f'  wins   = {wins_api}')
print(f'  losses = {losses_api}')
print(f'  total_resolved = {total_api}')
print(f'  unresolved (still open or fully exited pre-resolution) = {unresolved}')

# 6. Compare with internal
leader = json.load(open('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/wilson_leader.json'))
w = next(x for x in leader['ranked_by_wilson'] if x['addr'].lower() == ADDR.lower())
print(f'\nINTERNAL:')
print(f'  wins   = {w["wins"]}')
print(f'  losses = {w["losses"]}')
print(f'  total  = {w["total"]}')
print(f'  wr     = {w["win_rate"]:.2%}')

# Show deltas
wd = wins_api - w['wins']
ld = losses_api - w['losses']
print(f'\nΔ wins   = {wd:+d}')
print(f'Δ losses = {ld:+d}')
if abs(wd) <= 2 and abs(ld) <= 2:
    print('✅ Within tolerance (±2 due to scoring-cycle staleness + in-flight resolutions)')
else:
    print('⚠️  Significant divergence — investigate')
