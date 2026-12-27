#!/usr/bin/env python3
"""
Quick audit: for top 5 leaderboard wallets that ARE indexed on data-api,
pull their LAST 24h closed positions and compare WR/ROI with our chain scoring.
This isolates whether divergence is window mismatch vs actual scoring bug.
"""
import json, subprocess, sys, time, statistics
from pathlib import Path
from urllib.parse import urlencode

HOME = Path.home()
LEADER = HOME / 'Documents/Claude/Projects/MoneyMachine/agents/wilson_leader.json'
DATA_API = 'https://data-api.polymarket.com'

def curl_json(url, params):
    full = f"{url}?{urlencode(params)}"
    try:
        out = subprocess.check_output(['curl', '-sS', '--max-time', '15', full], stderr=subprocess.DEVNULL)
        return json.loads(out)
    except: return None

d = json.loads(LEADER.read_text())
ranked = d.get('ranked_by_wilson', [])

# Wallets confirmed indexed on data-api from previous audit
indexed_addrs = []
for w in ranked[:15]:
    addr = w['addr']
    t = curl_json(f"{DATA_API}/traded", {'user': addr})
    if isinstance(t, dict) and int(t.get('traded', 0)) > 0:
        indexed_addrs.append((addr, w))
        sys.stdout.write(f"  {addr[:10]} indexed ({t['traded']} traded)\n")
    if len(indexed_addrs) >= 5:
        break

print(f"\nAuditing {len(indexed_addrs)} indexed wallets — 24h window match\n")

cutoff_24h = int(time.time() - 24 * 3600)

for addr, our in indexed_addrs:
    name = our.get('username') or our.get('name', addr[:10])
    print(f"=== {addr[:10]} ({name}) ===")
    print(f"  OUR CHAIN: {our['wins']}W/{our['losses']}L  WR={our.get('win_rate',0):.2f}  ROI={our.get('avg_roi_pct',0):+.1f}%  PnL=${our.get('total_pnl',0):+.2f}")

    # Get ALL closed positions, then filter to last 24h by timestamp
    all_closed = []
    for off in range(0, 200, 50):
        res = curl_json(f"{DATA_API}/closed-positions",
                        {'user': addr, 'limit': 50, 'offset': off,
                         'sortBy': 'TIMESTAMP', 'sortDirection': 'DESC'})
        if not isinstance(res, list) or not res:
            break
        all_closed.extend(res)
        # Stop if we've gone past 24h
        oldest = min(int(r.get('timestamp', 0) or 0) for r in res)
        if oldest < cutoff_24h:
            break

    # Filter to 24h
    recent = [p for p in all_closed if int(p.get('timestamp', 0) or 0) >= cutoff_24h]
    lifetime = all_closed

    for label, positions in [("API 24h", recent), ("API lifetime", lifetime)]:
        rois = []
        wins = losses = 0
        pnl = 0.0
        for p in positions:
            bought = float(p.get('totalBought') or 0)
            rpnl = float(p.get('realizedPnl') or 0)
            pnl += rpnl
            if rpnl > 0: wins += 1
            else: losses += 1
            if bought > 0:
                rois.append(rpnl / bought)
        total = wins + losses
        wr = wins / total if total else 0
        avg_roi = statistics.mean(rois) * 100 if rois else 0
        print(f"  {label:>14}: {wins}W/{losses}L  WR={wr:.2f}  ROI={avg_roi:+.1f}%  PnL=${pnl:+.2f}  (n={total})")

    # Also check: how many of their recent 24h trades are SHORT DURATION (5-min markets)?
    sd_count = sum(1 for p in recent
                   if any(kw in (p.get('title') or '').lower()
                          for kw in ['5m', '5-min', ':00am', ':05am', ':10am', ':15am', ':20am',
                                     ':25am', ':30am', ':35am', ':40am', ':45am', ':50am', ':55am',
                                     ':00pm', ':05pm', ':10pm', ':15pm', ':20pm', ':25pm',
                                     ':30pm', ':35pm', ':40pm', ':45pm', ':50pm', ':55pm',
                                     'up or down']))
    print(f"  SD (5-min) in 24h: ~{sd_count}/{len(recent)}")
    print()

print("If OUR CHAIN matches API 24h → scoring is accurate, just window effect.")
print("If OUR CHAIN diverges from API 24h → scoring bug in chain processing.")
