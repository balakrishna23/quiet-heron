#!/usr/bin/env python3
"""
Check coverage: for top-15 leaderboard wallets, compare total trades
in our trade_store vs SD-scored trades. High total + low SD = likely MM.
"""
import json
from pathlib import Path

HOME = Path.home()
LEADER = HOME / 'Documents/Claude/Projects/MoneyMachine/agents/wilson_leader.json'
TRADES = HOME / 'Documents/Claude/Projects/MoneyMachine/agents/chain_trades.jsonl'

d = json.loads(LEADER.read_text())
ranked = d.get('ranked_by_wilson', [])

# Count total trades per wallet from trade store
import time
cutoff = time.time() - 24 * 3600

target_addrs = {w['addr'].lower() for w in ranked[:15]}

wallet_trades = {}
try:
    import orjson
    loader = orjson.loads
except ImportError:
    loader = json.loads

with open(TRADES, 'rb') as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        try:
            rec = loader(line)
            ts = rec.get('ts', 0)
            if ts < cutoff:
                continue
            maker = rec.get('maker', b'') if isinstance(rec.get('maker'), bytes) else rec.get('maker', '')
            if isinstance(maker, bytes):
                maker = maker.decode()
            maker = maker.lower()
            if not maker or maker not in target_addrs:
                continue
            if maker not in wallet_trades:
                wallet_trades[maker] = {'total': 0, 'has_cid': 0, 'no_cid': 0, 'buy': 0, 'sell': 0}
            wallet_trades[maker]['total'] += 1
            if rec.get('condition_id'):
                wallet_trades[maker]['has_cid'] += 1
            else:
                wallet_trades[maker]['no_cid'] += 1
            side = rec.get('side', b'') if isinstance(rec.get('side'), bytes) else rec.get('side', '')
            if isinstance(side, bytes):
                side = side.decode()
            if side == 'BUY':
                wallet_trades[maker]['buy'] += 1
            else:
                wallet_trades[maker]['sell'] += 1
        except:
            continue

print(f"{'RK':>3} {'ADDR':12} {'NAME':20} {'SD':>4} {'TOTAL':>7} {'HAS_CID':>8} {'NO_CID':>7} {'BUY':>6} {'SELL':>6} {'COVERAGE':>9}")
print("-" * 110)

for i, w in enumerate(ranked[:15], 1):
    addr = w['addr'].lower()
    name = (w.get('username') or w.get('name', addr[:10]))[:20]
    sd = w.get('sd_trades', 0)
    t = wallet_trades.get(addr, {})
    total = t.get('total', 0)
    has_cid = t.get('has_cid', 0)
    no_cid = t.get('no_cid', 0)
    buy = t.get('buy', 0)
    sell = t.get('sell', 0)
    cov = f"{sd}/{total}" if total else "n/a"
    print(f"{i:3} {addr[:12]:12} {name:20} {sd:4} {total:7} {has_cid:8} {no_cid:7} {buy:6} {sell:6} {cov:>9}")
