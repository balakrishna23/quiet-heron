#!/usr/bin/env python3
"""Compare BEFORE (pre-kickstart) vs AFTER wilson_leader.json."""
import json, os, time
from pathlib import Path

home = os.path.expanduser('~')
before_path = '/tmp/wilson_leader_BEFORE.json'
after_path  = f'{home}/Documents/Claude/Projects/MoneyMachine/agents/wilson_leader.json'

b = json.load(open(before_path))
a = json.load(open(after_path))

ba = b.get('generated_at', 0); aa = a.get('generated_at', 0)
print(f"BEFORE ts: {ba}")
print(f"AFTER  ts: {aa}")
print()
print(f"{'RANK':<5}  {'ADDR':<12}  {'PNL':>10}  {'WILSON':>7}  {'CIDS':>5}  {'WR%':>5}")
print('--- BEFORE top-5 ---')
for i, w in enumerate(b.get('ranked_by_wilson', [])[:5]):
    addr = w.get('addr', '')[:10]
    pnl  = w.get('closed_pnl', 0)
    wil  = w.get('wilson', 0)
    n    = w.get('num_cids', w.get('num_trades', 0))
    wr   = w.get('win_rate', 0) * 100 if w.get('win_rate', 0) <= 1 else w.get('win_rate', 0)
    print(f'{i+1:<5}  {addr:<12}  {pnl:>+10.2f}  {wil:>7.3f}  {n:>5}  {wr:>4.1f}%')
print('--- AFTER  top-5 ---')
for i, w in enumerate(a.get('ranked_by_wilson', [])[:5]):
    addr = w.get('addr', '')[:10]
    pnl  = w.get('closed_pnl', 0)
    wil  = w.get('wilson', 0)
    n    = w.get('num_cids', w.get('num_trades', 0))
    wr   = w.get('win_rate', 0) * 100 if w.get('win_rate', 0) <= 1 else w.get('win_rate', 0)
    print(f'{i+1:<5}  {addr:<12}  {pnl:>+10.2f}  {wil:>7.3f}  {n:>5}  {wr:>4.1f}%')

# Same-addr before/after deltas
ba_map = {w['addr'].lower(): w for w in b.get('ranked_by_wilson', [])}
aa_map = {w['addr'].lower(): w for w in a.get('ranked_by_wilson', [])}
print()
print('--- Per-wallet delta for the old top-5 ---')
for w in b.get('ranked_by_wilson', [])[:5]:
    addr = w['addr'].lower()
    ap   = aa_map.get(addr)
    b_pnl = w.get('closed_pnl', 0)
    if ap is None:
        print(f'  {addr[:10]}  pnl_before=${b_pnl:+.2f}  -> DROPPED from leaderboard')
    else:
        a_pnl = ap.get('closed_pnl', 0)
        b_rank = next((i+1 for i, x in enumerate(b.get('ranked_by_wilson', [])) if x['addr'].lower() == addr), '?')
        a_rank = next((i+1 for i, x in enumerate(a.get('ranked_by_wilson', [])) if x['addr'].lower() == addr), '?')
        print(f'  {addr[:10]}  rank {b_rank} -> {a_rank}   pnl ${b_pnl:+.2f} -> ${a_pnl:+.2f}   (Δ ${a_pnl-b_pnl:+.2f})')

stats = a.get('stats', {})
print()
print(f'phantom_share_skips (AFTER): {stats.get("phantom_share_skips", "<not present>")}')
print(f'total wallets scored:        {len(a.get("ranked_by_wilson", []))}')
