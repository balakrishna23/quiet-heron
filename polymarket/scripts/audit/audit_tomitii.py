#!/usr/bin/env python3
"""Reality-check Tomitii's +$3,013 24h PnL against raw chain USDC flows.
If actual wallet equity is ~$300, either:
  (a) He withdrew $2,700+ to another wallet (test: CTF USDC outflows)
  (b) Our positions_agg PnL is inflated (test: per-position PnL breakdown
      flags positions where our scoring diverges from the chain)

We don't need API — purely on-chain USDC in/out via our event log."""
import time, json
from pathlib import Path
from collections import defaultdict

ADDR = '0x63ccc57b15b498ee7a4555bbc65beb38b30fcecd'.lower()
END_TS   = int(time.time())
START_TS = END_TS - 86400
SD_MAX_RESOLVE_SECS = 3600
AGENTS = Path('/sessions/sharp-tender-ritchie/mnt/MoneyMachine/agents')

# Collect Tomitii's chain activity
trades = []
splits  = defaultdict(float)
redeems = defaultdict(float)
merges  = defaultdict(float)

store = AGENTS / 'chain_trades.jsonl'
print(f"Scanning {store.stat().st_size/1024**3:.1f}GB...")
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
        elif ev == 'CHAIN_POSITIONS_MERGE':
            if rec.get('stakeholder','').lower() == ADDR:
                merges[rec.get('condition_id','')] += float(rec.get('amount_usdc', 0))
        else:
            if rec.get('maker','').lower() == ADDR:
                trades.append(rec)

# Raw USDC flows
buy_usdc  = sum(float(t.get('size_usdc',0)) + float(t.get('fee_usdc',0))
                for t in trades if t.get('side')=='BUY')
sell_usdc = sum(max(float(t.get('size_usdc',0)) - float(t.get('fee_usdc',0)), 0)
                for t in trades if t.get('side')=='SELL')
split_usdc  = sum(splits.values())
redeem_usdc = sum(redeems.values())
merge_usdc  = sum(merges.values())

print(f"\n=== Tomitii raw 24h USDC flows (chain ground truth) ===")
print(f"  BUY (USDC paid):       -${buy_usdc:>10,.2f}   ({sum(1 for t in trades if t.get('side')=='BUY')} fills)")
print(f"  SELL (USDC received):  +${sell_usdc:>10,.2f}   ({sum(1 for t in trades if t.get('side')=='SELL')} fills)")
print(f"  SPLIT (USDC locked):   -${split_usdc:>10,.2f}   ({len(splits)} cids)")
print(f"  REDEEM (USDC unlocked):+${redeem_usdc:>10,.2f}   ({len(redeems)} cids)")
print(f"  MERGE (USDC unlocked): +${merge_usdc:>10,.2f}   ({len(merges)} cids)")
print(f"  ────────────────────────────────")
net_flow = sell_usdc + redeem_usdc + merge_usdc - buy_usdc - split_usdc
print(f"  NET USDC flow:          ${net_flow:+,.2f}   ← actual cash out minus cash in")

# But some BUYs become open positions (still held), and some SELLs are of splits.
# A better measure is CLOSED-only PnL. Sum positions_agg PnL for sd_resolved cids.
resolved = json.load(open(AGENTS/'resolved_markets.json'))
sd_resolved = set()
for cid, r in resolved.items():
    if not r.get('winning_token'): continue
    fs = r.get('first_seen', 0); ra = r.get('resolved_at', 0)
    if fs and ra:
        if (ra - fs) <= SD_MAX_RESOLVE_SECS: sd_resolved.add(cid)
    else: sd_resolved.add(cid)

pos = {}
def _pos(cid):
    if cid not in pos:
        pos[cid] = dict(in_usd=0, out_usd=0, shares_by_tid=defaultdict(float),
                        buy_cost_by_tid=defaultdict(float),
                        buy_shares_by_tid=defaultdict(float),
                        buy_shares_total=0, q='', last_ts=0,
                        n_buys=0, n_sells=0)
    return pos[cid]

for t in trades:
    cid = t.get('condition_id',''); tid = t.get('token_id','')
    if not cid or not tid: continue
    sh = float(t.get('shares',0)); sz = float(t.get('size_usdc',0)); fee = float(t.get('fee_usdc',0))
    if sh <= 0: continue
    p = _pos(cid)
    if t.get('side')=='BUY':
        p['in_usd'] += sz+fee
        p['shares_by_tid'][tid] += sh
        p['buy_cost_by_tid'][tid] += sz+fee
        p['buy_shares_by_tid'][tid] += sh
        p['buy_shares_total'] += sh
        p['n_buys'] += 1
    else:
        p['out_usd'] += max(sz-fee,0)
        p['shares_by_tid'][tid] -= sh
        p['n_sells'] += 1
    if not p['q']: p['q'] = t.get('question','')[:40]
    p['last_ts'] = max(p['last_ts'], t.get('ts',0))

for cid, sp in splits.items():
    if sp > 0: _pos(cid)['in_usd'] += sp
for cid, rd in redeems.items():
    if rd > 0:
        p = _pos(cid)
        p['out_usd'] += rd
        wt = resolved.get(cid, {}).get('winning_token','')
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

closed_pnl = 0.0
open_pnl_at_cost = 0.0  # residual long-side shares, valued at entry cost
wins = losses = 0
top_winners = []
open_positions = []
for cid, p in pos.items():
    if p['buy_shares_total'] <= 1e-6: continue
    residual = sum(s for s in p['shares_by_tid'].values() if s > 1e-6)
    is_closed = (cid in sd_resolved) and (residual <= max(1e-3, 1e-3*p['buy_shares_total']))
    pnl = p['out_usd'] - p['in_usd']
    if is_closed:
        closed_pnl += pnl
        if pnl > 0:
            wins += 1
            top_winners.append((pnl, cid, p['q']))
        else:
            losses += 1
    else:
        open_positions.append((pnl, residual, cid, p['q']))

print(f"\n=== Positions breakdown ===")
print(f"  closed positions:  {wins+losses}  ({wins}W / {losses}L)")
print(f"  closed PnL sum:    ${closed_pnl:+,.2f}   ← wilson_leader reports +$3,013.33")
print(f"  open positions:    {len(open_positions)}")
print(f"  → If net USDC flow ({net_flow:+,.2f}) is near $0 but closed_pnl is +${closed_pnl:,.2f},")
print(f"    the 'profit' is locked in OPEN POSITIONS we think are closed, or scoring is double-counting.")

# Top 10 "wins" to inspect
top_winners.sort(reverse=True)
print(f"\n=== TOP 10 winning positions (by PnL) — sanity-check ===")
for pnl, cid, q in top_winners[:10]:
    p = pos[cid]
    wt = resolved.get(cid, {}).get('winning_token', '')
    dom_tid = max(p['buy_cost_by_tid'].items(), key=lambda x:x[1])[0] if p['buy_cost_by_tid'] else ''
    dom_cost = p['buy_cost_by_tid'].get(dom_tid, 0)
    dom_shs  = p['buy_shares_by_tid'].get(dom_tid, 0)
    avg_entry = dom_cost/dom_shs if dom_shs > 0 else 0
    print(f"  PnL=${pnl:+8.2f}  {q}")
    print(f"    in_usd=${p['in_usd']:>8.2f}  out_usd=${p['out_usd']:>8.2f}  "
          f"buys={p['n_buys']}  sells={p['n_sells']}")
    print(f"    dom_tok=...{dom_tid[-8:]}  dom_avg_entry={avg_entry:.4f}  "
          f"dom_shares_bought={dom_shs:.1f}  winner={'SAME' if dom_tid==wt else 'OPPOSITE'}")
