#!/usr/bin/env python3
"""Check Paisal wallet USDC balance on Polygon via public RPC."""
import subprocess, json, sys, os

# Paisal funder address (read from env file if available)
FUNDER = os.environ.get("POLYMARKET_FUNDER", "")
if not FUNDER:
    env_path = os.path.expanduser("~/.config/paisal/agents.env")
    if os.path.exists(env_path):
        for line in open(env_path):
            if line.startswith("POLYMARKET_FUNDER="):
                FUNDER = line.split("=", 1)[1].strip().strip('"').strip("'")
                break

if not FUNDER:
    print("POLYMARKET_FUNDER not set")
    sys.exit(1)

USDC_CONTRACT = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
RPC = "https://polygon-rpc.com"

# eth_call: balanceOf(FUNDER)
data = "0x70a08231" + FUNDER[2:].lower().rjust(64, "0")
payload = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "eth_call",
    "params": [{"to": USDC_CONTRACT, "data": data}, "latest"],
}
out = subprocess.run(
    ["curl", "-s", "-X", "POST", "-H", "Content-Type: application/json",
     "-d", json.dumps(payload), RPC],
    capture_output=True, text=True,
).stdout
try:
    r = json.loads(out)
    bal_hex = r["result"]
    bal = int(bal_hex, 16) / 1e6
    print(f"Funder: {FUNDER}")
    print(f"USDC (Polygon USDC.e): ${bal:.4f}")
except Exception as e:
    print(f"Failed: {e}\n{out}")

# Also get /value endpoint (total portfolio value)
val_url = f"https://data-api.polymarket.com/value?user={FUNDER}"
vout = subprocess.run(["curl", "-s", val_url], capture_output=True, text=True).stdout
try:
    v = json.loads(vout)
    if isinstance(v, list) and v:
        print(f"Polymarket /value: ${float(v[0].get('value', 0)):.4f}")
    else:
        print(f"/value: {v}")
except Exception as e:
    print(f"/value failed: {e}\n{vout}")
