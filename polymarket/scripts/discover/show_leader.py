#!/usr/bin/env python3
import json
from pathlib import Path

d = json.loads((Path.home() / 'Documents/Claude/Projects/MoneyMachine/agents/wilson_leader.json').read_text())
print(f'Generated: {d["generated_at"]}')
print(f'Total ranked: {len(d.get("ranked_by_wilson", []))}')
print()
for i, w in enumerate(d['ranked_by_wilson'][:15], 1):
    addr = w['addr']
    name = w.get('username') or w.get('name', addr[:10])
    print(f'{i:2}. {addr[:10]} {name:20s} W/L={w["wins"]}/{w["losses"]}  WR={w.get("win_rate",0):.2f}  ROI={w.get("avg_roi_pct",0):+.1f}%  PnL=${w.get("total_pnl",0):+.2f}  sd={w.get("sd_trades",0)}  mkts={w.get("unique_markets",0)}  wilson={w.get("sd_score",0):.3f}')
