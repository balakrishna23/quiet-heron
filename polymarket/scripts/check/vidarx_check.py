import requests, json
from datetime import datetime

S = requests.Session()
S.headers.update({"User-Agent": "Mozilla/5.0"})
DATA = "https://data-api.polymarket.com"

addr = "0x2d8b401d2f0e6937afebf18e19e11ca568a5260a"

# ALL-TIME leaderboard
r_all = S.get(DATA + "/v1/leaderboard", params={"timePeriod": "ALL", "orderBy": "PNL", "limit": 100}, timeout=15)
for e in r_all.json():
    if "vidarx" in (e.get("userName","") or "").lower():
        pnl = float(e.get("pnl",0) or 0)
        vol = float(e.get("vol",0) or 0)
        print(f"ALL-TIME: PnL=${pnl:,.0f}  Vol=${vol:,.0f}  Eff={pnl/vol*100:.1f}%")

# Full activity
print("\n=== PULLING FULL HISTORY ===")
all_acts = []
for offset in range(0, 5000, 500):
    r = S.get(DATA + "/activity", params={
        "user": addr, "limit": 500, "offset": offset,
        "sortBy": "TIMESTAMP", "sortDirection": "ASC"
    }, timeout=20)
    if not r.ok:
        break
    batch = r.json()
    all_acts.extend(batch)
    if len(batch) < 500:
        break

print(f"Total records: {len(all_acts)}")

def ts2dt(ts):
    return datetime.fromtimestamp(ts if ts > 1e9 else ts/1000).strftime("%Y-%m-%d %H:%M")

if all_acts:
    print(f"First trade: {ts2dt(all_acts[0].get('timestamp',0))}")
    print(f"Last trade:  {ts2dt(all_acts[-1].get('timestamp',0))}")

total_spent = sum(float(a.get("usdcSize",0) or 0) for a in all_acts if a.get("side")=="BUY")
total_recv  = sum(float(a.get("usdcSize",0) or 0) for a in all_acts if a.get("side")!="BUY")
print(f"Total spent:    ${total_spent:,.2f}")
print(f"Total received: ${total_recv:,.2f}")
print(f"Net (activity): ${total_recv - total_spent:,.2f}")

# Per-market P&L
mkts = {}
for a in all_acts:
    cid   = a.get("conditionId","")
    side  = a.get("side","")
    usd   = float(a.get("usdcSize",0) or 0)
    title = (a.get("title","") or "")[:60]
    if cid not in mkts:
        mkts[cid] = {"title": title, "spent": 0, "recv": 0}
    if side == "BUY":
        mkts[cid]["spent"] += usd
    else:
        mkts[cid]["recv"]  += usd

profits = sorted(
    [(v["title"], round(v["recv"]-v["spent"],2), round(v["spent"],2))
     for v in mkts.values()],
    key=lambda x: x[1], reverse=True
)

print("\nTOP 10 BIGGEST WINS:")
for title, profit, spent in profits[:10]:
    print(f"  +${profit:>10,.0f}  spent=${spent:>8,.0f}  | {title}")

print("\nTOP 10 BIGGEST LOSSES:")
for title, profit, spent in profits[-10:]:
    print(f"   ${profit:>10,.0f}  spent=${spent:>8,.0f}  | {title}")

print("\nFIRST 15 TRADES (chronological):")
for a in all_acts[:15]:
    side  = a.get("side","")
    usd   = float(a.get("usdcSize",0) or 0)
    title = (a.get("title","") or "")[:50]
    print(f"  {ts2dt(a.get('timestamp',0))}  {side:4s}  ${usd:>8.2f}  {title}")
