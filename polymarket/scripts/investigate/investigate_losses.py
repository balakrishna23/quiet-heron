#!/usr/bin/env python3
"""Investigate why Imorpheus's losses don't show up in internal leaderboard.

Theory: some filter is excluding losing positions.
Candidates:
  1. sd_resolved_cids filter — cid missing from resolved_markets or missing winning_token/first_seen
  2. Key casing mismatch
  3. Position never closes because resolution never applied
"""
import json, time, subprocess
from collections import defaultdict

ADDR = '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'
END_TS   = int(time.time())
START_TS = END_TS - 86400
SD_MAX_RESOLVE_SECS = 3600

# 1. Load internal state
resolved = json.load(open('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/resolved_markets.json'))
cid_metadata = {}
try:
    with open('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/cid_metadata.json') as f:
        cid_metadata = json.load(f)
except: pass

# Normalize keys to lowercase (internal uses .lower() for cid_metadata)
resolved_lc = {k.lower(): v for k, v in resolved.items()}

# 2. Rebuild sd_resolved_cids the way the engine does
sd_resolved_cids = set()
no_winner = 0
slow_resolve = 0
for cid, r in resolved.items():
    wt = r.get('winning_token', '')
    if not wt:
        no_winner += 1
        continue
    fs = r.get('first_seen', 0)
    ra = r.get('resolved_at', 0)
    if fs and ra:
        if (ra - fs) <= SD_MAX_RESOLVE_SECS:
            sd_resolved_cids.add(cid)
        else:
            slow_resolve += 1
    else:
        sd_resolved_cids.add(cid)
print(f'sd_resolved_cids built: {len(sd_resolved_cids):,}')
print(f'  excluded no_winner: {no_winner}, slow_resolve: {slow_resolve}')

# 3. Fetch Imorpheus's trades
all_trades = []
for off in (0, 500):
    url = f'https://data-api.polymarket.com/trades?user={ADDR}&limit=500&offset={off}&takerOnly=false'
    raw = subprocess.run(['curl','-s','-m','20','-H','User-Agent: Mozilla/5.0',url], capture_output=True, text=True).stdout
    try: batch = json.loads(raw)
    except: break
    if not isinstance(batch, list): break
    all_trades.extend([t for t in batch if isinstance(t, dict)])
    if len(batch) < 500: break

in_window = [t for t in all_trades if int(t.get('timestamp',0)) >= START_TS]
by_cid = defaultdict(list)
for t in in_window:
    cid = t.get('conditionId','')
    if cid: by_cid[cid].append(t)

# 4. For each cid Imorpheus traded, diagnose
in_sd        = 0
missing_from_sd = 0
resolved_but_no_winner = 0
not_in_resolved      = 0
slow_in_resolved     = 0
for cid, trades in by_cid.items():
    # Try both cases
    r = resolved.get(cid) or resolved_lc.get(cid.lower())
    if not r:
        not_in_resolved += 1
        continue
    wt = r.get('winning_token', '')
    if not wt:
        resolved_but_no_winner += 1
        continue
    fs = r.get('first_seen', 0)
    ra = r.get('resolved_at', 0)
    if fs and ra and (ra - fs) > SD_MAX_RESOLVE_SECS:
        slow_in_resolved += 1
        continue
    if cid in sd_resolved_cids or cid.lower() in {c.lower() for c in sd_resolved_cids}:
        in_sd += 1
    else:
        missing_from_sd += 1

total = len(by_cid)
print()
print(f'Imorpheus traded {total} unique cids in 24h. Breakdown:')
print(f'  ✅ in sd_resolved_cids:            {in_sd}')
print(f'  ❌ cid missing from resolved.json: {not_in_resolved}')
print(f'  ❌ resolved but no winning_token:  {resolved_but_no_winner}')
print(f'  ❌ resolved but too slow (>1h):    {slow_in_resolved}')
print(f'  ❌ case-mismatch / other:          {missing_from_sd}')
print()
print(f'Expected internal "total" (wins+losses) ≈ {in_sd} closed positions')
print(f'Actual internal total from wilson_leader: 39')

# 5. Per-cid deep dive on 5 losing markets to see what's happening
print()
print('=== DEEP DIVE: 5 samples where Imorpheus lost ===')
# Find cids where dom_tok != winning_token per spot-check
losing_samples = []
for cid, trades in by_cid.items():
    r = resolved.get(cid) or resolved_lc.get(cid.lower())
    if not r: continue
    wt = r.get('winning_token', '')
    if not wt: continue
    # Which token did Imorpheus buy?
    buy_by_tok = defaultdict(float)
    for t in trades:
        if t.get('side') == 'BUY':
            buy_by_tok[str(t.get('asset',''))] += float(t.get('size',0))
    if not buy_by_tok: continue
    dom_tok = max(buy_by_tok.items(), key=lambda x: x[1])[0]
    if dom_tok != wt:
        losing_samples.append((cid, trades, dom_tok, wt, r))
    if len(losing_samples) >= 5:
        break

for cid, trades, dom, wt, r in losing_samples:
    title = trades[0].get('title','')[:45]
    fs = r.get('first_seen', 0)
    ra = r.get('resolved_at', 0)
    delta = ra - fs if fs and ra else 0
    in_sd_set = cid in sd_resolved_cids
    print(f'  {title}')
    print(f'    cid={cid[:18]}... first_seen={fs} resolved_at={ra} delta={delta}s')
    print(f'    winning_token={wt[-10:] if wt else "NONE"}  dom_bought={dom[-10:]}')
    print(f'    in sd_resolved_cids: {in_sd_set}')
    if cid in cid_metadata:
        meta = cid_metadata[cid]
        print(f'    cid_metadata: neg_risk={meta.get("is_neg_risk","?")}')
    elif cid.lower() in cid_metadata:
        meta = cid_metadata[cid.lower()]
        print(f'    cid_metadata: neg_risk={meta.get("is_neg_risk","?")}')
    else:
        print(f'    cid_metadata: MISSING')
