#!/usr/bin/env python3
"""Diagnostic: check positions endpoint for a wallet with different sizeThreshold values."""
import subprocess, json, sys

addr = sys.argv[1] if len(sys.argv) > 1 else "0xee65685de42f8de9a03b4c53ee77d56a20d2cfc9"

for st in (0, 1):
    url = f"https://data-api.polymarket.com/positions?user={addr}&sizeThreshold={st}&limit=500"
    out = subprocess.run(["curl", "-s", url], capture_output=True, text=True).stdout
    try:
        d = json.loads(out)
    except Exception as e:
        print(f"[sizeThreshold={st}] FAILED: {e}")
        continue
    n = len(d)
    tot_init = sum(float(p.get("initialValue", 0) or 0) for p in d)
    tot_cur  = sum(float(p.get("currentValue", 0) or 0) for p in d)
    tot_pnl  = sum(float(p.get("cashPnl", 0) or 0) for p in d)
    hf = [p for p in d if ("Bitcoin Up or Down" in (p.get("title") or "") or "Ethereum Up or Down" in (p.get("title") or ""))]
    print(f"[sizeThreshold={st}] n={n}  hf={len(hf)}  init={tot_init:+,.2f}  cur={tot_cur:+,.2f}  cashPnl={tot_pnl:+,.2f}")
    ghosts = [p for p in d if float(p.get("currentValue", 0) or 0) <= 0.01 and float(p.get("cashPnl", 0) or 0) < -0.01]
    if ghosts:
        print(f"  ghost_bags={len(ghosts)}")
        for p in sorted(ghosts, key=lambda x: float(x.get("cashPnl", 0) or 0))[:5]:
            sz = float(p.get("size", 0) or 0)
            title = (p.get("title") or "?")[:50]
            print(f"    sz={sz:9.2f} init={float(p.get('initialValue',0) or 0):+8.2f} cur={float(p.get('currentValue',0) or 0):+8.2f} pnl={float(p.get('cashPnl',0) or 0):+8.2f} {title}")
    top_losers = sorted(d, key=lambda x: float(x.get("cashPnl", 0) or 0))[:3]
    print(f"  top 3 losers:")
    for p in top_losers:
        sz = float(p.get("size", 0) or 0)
        title = (p.get("title") or "?")[:50]
        print(f"    sz={sz:9.2f} init={float(p.get('initialValue',0) or 0):+8.2f} cur={float(p.get('currentValue',0) or 0):+8.2f} pnl={float(p.get('cashPnl',0) or 0):+8.2f} {title}")
    print()
