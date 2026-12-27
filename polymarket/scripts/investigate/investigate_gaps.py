#!/usr/bin/env python3
"""Find gaps in Imorpheus chain coverage — where did we miss events?"""
import time, json
from pathlib import Path
from collections import Counter, defaultdict

ADDR = '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'.lower()
END_TS   = int(time.time())
START_TS = END_TS - 86400

AGENTS = Path('/sessions/sharp-tender-ritchie/mnt/MoneyMachine/agents')
store = AGENTS / 'chain_trades.jsonl'

# Collect all timestamps of Imorpheus-related events
tss = []           # (ts, event, cid_or_empty)
no_cid_count = 0
with_cid_count = 0
cids_empty = Counter()   # tids with no cid (failed meta lookup)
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
        if ev in ('CHAIN_POSITION_SPLIT', 'CHAIN_PAYOUT_REDEMPTION', 'CHAIN_POSITIONS_MERGE'):
            if rec.get('stakeholder','').lower() == ADDR:
                tss.append((ts, ev, rec.get('condition_id','')))
        else:
            if rec.get('maker','').lower() == ADDR:
                cid = rec.get('condition_id','')
                tss.append((ts, rec.get('side','?'), cid))
                if not cid:
                    no_cid_count += 1
                    cids_empty[rec.get('token_id','')[:15]] += 1
                else:
                    with_cid_count += 1

tss.sort()
print(f"Imorpheus events in 24h: {len(tss)}")
print(f"  with cid:    {with_cid_count}")
print(f"  empty cid:   {no_cid_count}  (token meta lookup failed)")
print(f"  empty-cid tokens (top 10 tid prefixes):")
for tid, n in cids_empty.most_common(10):
    print(f"    {tid}... ({n} trades)")

print("\n=== Timeline (hourly buckets) ===")
hourly = Counter()
for ts, ev, cid in tss:
    hr = int((ts - START_TS) / 3600)
    hourly[hr] += 1
for h in range(24):
    n = hourly.get(h, 0)
    bar = '█' * min(n, 50)
    age_hours_ago = 24 - h
    print(f"  {age_hours_ago:2}h ago: {n:3} {bar}{'  ⚠️ GAP' if n == 0 else ''}")

# Check restart markers
print("\n=== Latest 10 Imorpheus events ===")
for ts, ev, cid in tss[-10:]:
    age_s = int(END_TS - ts)
    age_str = f"{age_s//60}m{age_s%60}s" if age_s < 3600 else f"{age_s//3600}h{(age_s%3600)//60}m"
    print(f"  {time.strftime('%H:%M:%S', time.localtime(ts))} ({age_str} ago)  {ev:25} cid={cid[:18] if cid else '(EMPTY)'}...")
