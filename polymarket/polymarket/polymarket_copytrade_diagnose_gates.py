"""Diagnostic: show why scored wallets aren't passing gates."""
import json, sys

f = open("wilson_leader.json")
d = json.load(f)

# The scored list isn't written to the file; we need to modify wilson_chain_discover
# temporarily to emit it. Instead, let's check the log for clues and look at
# what write_leader_file sees by importing the module.

import os
import sys as _sys; _sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)));
from polymarket_copytrade_paths import DATA as _DG_DATA; os.chdir(str(_DG_DATA))

# Inject a hook into write_leader_file to print scored wallets
import importlib.util, types

spec = importlib.util.spec_from_file_location("wcd", "wilson_chain_discover.py")
# Can't easily import without starting the daemon. Instead, read chain_trades directly.

import time, math
from collections import defaultdict

SCORING_WINDOW_HOURS = 12
WILSON_MIN_RESOLVED  = 8
WILSON_GATE_FLOOR    = 0.40
EV_ROI_GATE          = 0.02

cutoff = time.time() - SCORING_WINDOW_HOURS * 3600
now    = time.time()

# Load trades in window
wallet_trades = defaultdict(list)
with open("chain_trades.jsonl") as f:
    for line in f:
        try:
            t = json.loads(line.strip())
            if t.get("ts", 0) >= cutoff:
                wallet_trades[t["maker"]].append(t)
        except:
            pass

print(f"Wallets with trades in window: {len(wallet_trades)}")

# Load resolved markets
resolved_path = "resolved_markets.json"
resolved_markets = {}
if os.path.exists(resolved_path):
    try:
        resolved_markets = json.load(open(resolved_path))
        print(f"Resolved markets loaded: {len(resolved_markets)}")
    except:
        pass
else:
    print("No resolved_markets.json found — daemon stores this in memory only")

# Analyze gate failures across all wallets with enough trades
gate_fail = defaultdict(int)
sample_wallets = []

for addr, trades in wallet_trades.items():
    # Group by position (cid+tid)
    positions = defaultdict(lambda: {"buy_shares": 0.0, "buy_cost": 0.0, "sell_shares": 0.0, "sell_proceeds": 0.0})
    for t in trades:
        cid = t.get("condition_id", "")
        tid = t.get("token_id", "")
        key = f"{cid}:{tid}"
        side = t.get("side", "BUY")
        if side == "BUY":
            positions[key]["buy_shares"] += t.get("shares", 0)
            positions[key]["buy_cost"]   += t.get("size_usdc", 0)
        else:
            positions[key]["sell_shares"]   += t.get("shares", 0)
            positions[key]["sell_proceeds"] += t.get("size_usdc", 0)

    # Count resolved positions
    wins = losses = 0
    pct_returns = []
    for key, pos in positions.items():
        cid = key.split(":")[0]
        tid = key.split(":")[1] if ":" in key else ""
        if cid not in resolved_markets:
            continue
        resolution    = resolved_markets[cid]
        winning_token = resolution.get("winning_token", "")
        if not winning_token:
            continue
        net_sh = max(pos["buy_shares"] - pos["sell_shares"], 0.0)
        payout = 1.0 if tid == winning_token else 0.0
        pnl    = pos["sell_proceeds"] + net_sh * payout - pos["buy_cost"]
        if pos["buy_cost"] > 0:
            pct_returns.append(pnl / pos["buy_cost"])
        if payout == 1.0:
            wins += 1
        else:
            losses += 1

    total = wins + losses
    if total < WILSON_MIN_RESOLVED:
        gate_fail["min_resolved"] += 1
        continue

    # Wilson score
    z = 1.96
    p_hat = wins / total
    ws = (p_hat + z*z/(2*total) - z*math.sqrt((p_hat*(1-p_hat)+z*z/(4*total))/total)) / (1+z*z/total)

    avg_roi = sum(pct_returns) / len(pct_returns) if pct_returns else 0
    avg_entry = sum(t.get("price",0) for t in trades if t.get("side","BUY")=="BUY") / max(sum(1 for t in trades if t.get("side","BUY")=="BUY"), 1)

    # EV gate
    avg_stake = sum(t.get("size_usdc",0) for t in trades) / max(len(trades), 1)
    ev_per_trade = ws * avg_stake - (1 - ws) * avg_stake  # simplified

    # Disqualification checks
    disq_reason = ""
    if avg_entry > 0.93:
        disq_reason = f"avg_entry={avg_entry:.2f}"
    elif avg_roi <= 0:
        disq_reason = f"neg_roi={avg_roi*100:.1f}%"
    elif ws == 1.0 and total >= 25:
        disq_reason = "perfect_wr"

    if disq_reason:
        gate_fail[f"disq:{disq_reason[:20]}"] += 1
        continue

    if ws < WILSON_GATE_FLOOR:
        gate_fail[f"wilson<{WILSON_GATE_FLOOR}(got {ws:.2f})"] += 1
        sample_wallets.append({"addr": addr[:14], "ws": ws, "W": wins, "L": losses, "roi": avg_roi, "reason": f"wilson={ws:.3f}"})
        continue

    gate_fail["EV_gate"] += 1
    sample_wallets.append({"addr": addr[:14], "ws": ws, "W": wins, "L": losses, "roi": avg_roi, "reason": "ev_gate"})

print("\nGate failure breakdown:")
for reason, count in sorted(gate_fail.items(), key=lambda x: -x[1]):
    print(f"  {reason}: {count}")

print(f"\nSample wallets blocked at Wilson/EV gates:")
for w in sorted(sample_wallets, key=lambda x: -x["ws"])[:15]:
    print(f"  {w['addr']}  wilson={w['ws']:.3f}  W{w['W']}/L{w['L']}  roi={w['roi']*100:+.1f}%  → {w['reason']}")
