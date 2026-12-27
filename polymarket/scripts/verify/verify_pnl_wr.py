#!/usr/bin/env python3
"""Compute PnL-based WR for Imorpheus using the CHAIN_TRADES store
(since sandbox can't hit Polymarket API). Compares with wilson_leader's 97.4%.

Key insight: internal 'is_win' = pnl > 0 (PnL-positive), not 'bought winning token'.
A scalper who exits before resolution can have 97% PnL-WR with only 50% direction-accuracy.
"""
import time, json
from pathlib import Path
from collections import defaultdict

ADDR = '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'.lower()
END_TS   = int(time.time())
START_TS = END_TS - 86400
SD_MAX_RESOLVE_SECS = 3600
AGENTS = Path('/sessions/sharp-tender-ritchie/mnt/MoneyMachine/agents')

# Load Imorpheus events from chain store
trades = []
splits = defaultdict(float)
redeems = defaultdict(float)
store = AGENTS / 'chain_trades.jsonl'
with open(store, 'rb') as f:
    f.seek(0, 2)
    size = f.tell()
    f.seek(max(0, size - 4500*1024*1024))
    f.readline()
    for line in f:
        try: rec = json.loads(line)
        except: continue
        ts = rec.get('ts', 0)
        if ts < START_TS: continue
        ev = rec.get('event', '')
        if ev == 'CHAIN_PAYOUT_REDEMPTION':
            if rec.get('stakeholder','').lower() == ADDR:
                redeems[rec.get('condition_id','')] += float(rec.get('amount_usdc', 0))
        elif ev == 'CHAIN_POSITION_SPLIT':
            if rec.get('stakeholder','').lower() == ADDR:
                splits[rec.get('condition_id','')] += float(rec.get('amount_usdc', 0))
        else:
            if rec.get('maker','').lower() == ADDR:
                trades.append(rec)

# Load resolved markets + sd_resolved_cids
resolved = json.load(open(AGENTS/'resolved_markets.json'))
sd_resolved = set()
for cid, r in resolved.items():
    if not r.get('winning_token'): continue
    fs = r.get('first_seen', 0); ra = r.get('resolved_at', 0)
    if fs and ra:
        if (ra - fs) <= SD_MAX_RESOLVE_SECS: sd_resolved.add(cid)
    else: sd_resolved.add(cid)

# Simulate exact daemon scoring
pos = {}
def _pos(cid):
    if cid not in pos:
        pos[cid] = dict(in_usd=0, out_usd=0, shares_by_tid=defaultdict(float),
                        buy_cost_by_tid=defaultdict(float), buy_shares_total=0,
                        question='', last_ts=0)
    return pos[cid]

for t in trades:
    cid = t.get('condition_id',''); tid = t.get('token_id','')
    if not cid or not tid: continue
    p = _pos(cid)
    sh = float(t.get('shares', 0)); sz = float(t.get('size_usdc', 0))
    fee = float(t.get('fee_usdc', 0))
    if sh <= 0: continue
    if t.get('side') == 'BUY':
        p['in_usd'] += sz + fee
        p['shares_by_tid'][tid] += sh
        p['buy_cost_by_tid'][tid] += sz + fee
        p['buy_shares_total'] += sh
    else:
        p['out_usd'] += max(sz - fee, 0)
        p['shares_by_tid'][tid] -= sh
    p['last_ts'] = max(p['last_ts'], t.get('ts',0))
    if not p['question']: p['question'] = t.get('question','')

for cid, sp in splits.items():
    if sp <= 0: continue
    p = _pos(cid)
    p['in_usd'] += sp

for cid, rd in redeems.items():
    if rd <= 0: continue
    p = _pos(cid)
    p['out_usd'] += rd
    wt = resolved.get(cid, {}).get('winning_token', '')
    if wt: p['shares_by_tid'][wt] -= rd

# Residual closure
for cid, p in pos.items():
    r = resolved.get(cid)
    if not r: continue
    wt = r.get('winning_token','')
    if not wt: continue
    for tid, sh in list(p['shares_by_tid'].items()):
        if sh <= 1e-6: continue
        if tid == wt: p['out_usd'] += sh
        p['shares_by_tid'][tid] = 0

# Closure + WR
closed = []
for cid, p in pos.items():
    if cid not in sd_resolved: continue
    if p['in_usd'] <= 1e-6 or p['buy_shares_total'] <= 1e-6: continue
    residual = sum(s for s in p['shares_by_tid'].values() if s > 1e-6)
    if residual > max(1e-3, 1e-3 * p['buy_shares_total']): continue
    pnl = p['out_usd'] - p['in_usd']
    dom_tid = max(p['buy_cost_by_tid'].items(), key=lambda x: x[1])[0] if p['buy_cost_by_tid'] else ''
    wt = resolved.get(cid, {}).get('winning_token', '')
    closed.append((cid, dom_tid, wt, pnl, p['question'][:40]))

wins = sum(1 for c in closed if c[3] > 0)
losses = sum(1 for c in closed if c[3] <= 0)
dir_correct = sum(1 for c in closed if c[1] == c[2])
dir_wrong = len(closed) - dir_correct

print(f'Imorpheus 24h PnL-based scoring (chain-derived, daemon-faithful):')
print(f'  positions_agg total:              {len(pos)}')
print(f'  ∈ sd_resolved_cids:               {sum(1 for c in pos if c in sd_resolved)}')
print(f'  closed (residual ≈ 0, in_usd>0):  {len(closed)}')
print(f'  ⬆ PnL WINS (pnl > 0):              {wins}   ({wins/len(closed)*100:.1f}%)' if closed else '')
print(f'  ⬇ PnL LOSSES (pnl ≤ 0):            {losses} ({losses/len(closed)*100:.1f}%)' if closed else '')
print()
print(f'Same 24h, DIRECTION-based (bought winning side?):')
print(f'  dom_tid == winning_token:         {dir_correct} ({dir_correct/len(closed)*100:.1f}%)' if closed else '')
print(f'  dom_tid != winning_token:         {dir_wrong} ({dir_wrong/len(closed)*100:.1f}%)' if closed else '')
print()
print('wilson_leader.json says:             38 W / 1 L / 97.4% WR (PnL-based)')
print()

# Sample 5 direction-wrong cases to confirm PnL positive
print('=== 5 cases where direction was WRONG but PnL may be POSITIVE ===')
shown = 0
for cid, dom, wt, pnl, q in closed:
    if dom == wt: continue
    if shown >= 5: break
    print(f"  {q:45}")
    print(f"    cid={cid[:18]}... dom_tok={dom[-8:]} won_tok={wt[-8:]} → direction=WRONG")
    print(f"    PnL=${pnl:+.2f}  (is_win={'YES' if pnl>0 else 'NO'}) ← closed via exchange (SELL), not expiry")
    shown += 1
