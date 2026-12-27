"""
perp_setup_agent.py — One-time setup of an HL agent (API) wallet.

SECURITY: never run the live agent with your main Phantom key. An agent wallet
is a separate key that can place/cancel orders but CANNOT withdraw funds — so a
leak of the agent key can't drain the account. This script calls HL
``approve_agent`` from your main key once, prints the agent key, and you then
set HL_PRIVATE_KEY = agent key + HL_ACCOUNT_ADDRESS = your main address.

Flow:
  1. export MAIN_PRIVATE_KEY=0x...      (your Phantom ETH key — used ONCE here)
  2. python3 -m agents.polymarket.perp_setup_agent --approve
  3. copy the printed AGENT key, then:
       launchctl setenv HL_PRIVATE_KEY <agent_key>
       launchctl setenv HL_ACCOUNT_ADDRESS <your_main_address>
  4. unset MAIN_PRIVATE_KEY  (main key never touches the running agent)

Verify an existing setup:
    python3 -m agents.polymarket.perp_setup_agent --check
"""

from __future__ import annotations

import argparse
import os

MAINNET_URL = "https://api.hyperliquid.xyz"


def approve():
    from eth_account import Account
    from hyperliquid.exchange import Exchange

    main_pk = os.environ.get("MAIN_PRIVATE_KEY")
    if not main_pk:
        print("ERROR: set MAIN_PRIVATE_KEY (your Phantom ETH key) first.")
        return
    main = Account.from_key(main_pk)
    exch = Exchange(main, base_url=MAINNET_URL)
    # approve_agent generates a fresh agent wallet + registers it on-chain
    result, agent_key = exch.approve_agent()
    print("approve_agent result:", result)
    if result.get("status") == "ok":
        agent_addr = Account.from_key(agent_key).address
        print("\n=== AGENT WALLET CREATED (withdraw-disabled) ===")
        print("AGENT_PRIVATE_KEY:", agent_key)
        print("AGENT_ADDRESS:    ", agent_addr)
        print("MAIN_ADDRESS:     ", main.address)
        print("\nNext:")
        print(f"  launchctl setenv HL_PRIVATE_KEY {agent_key}")
        print(f"  launchctl setenv HL_ACCOUNT_ADDRESS {main.address}")
        print("  unset MAIN_PRIVATE_KEY")
    else:
        print("approve failed — check main key has funds + is on mainnet.")


def check():
    """Verify the configured signing setup can read the account + sign."""
    from eth_account import Account
    pk = os.environ.get("HL_PRIVATE_KEY")
    if not pk:
        print("HL_PRIVATE_KEY not set."); return
    signer = Account.from_key(pk)
    account = os.environ.get("HL_ACCOUNT_ADDRESS") or signer.address
    print("signer address :", signer.address)
    print("account address:", account)
    if account.lower() != signer.address.lower():
        print("→ agent-wallet mode (signer ≠ account): GOOD (withdraw-disabled).")
    else:
        print("→ WARNING: signer == account. This is your MAIN key — a leak can "
              "withdraw funds. Prefer an agent wallet (--approve).")
    # read account state
    try:
        import urllib.request, json
        req = urllib.request.Request(
            MAINNET_URL + "/info",
            data=json.dumps({"type": "clearinghouseState", "user": account,
                             "dex": "xyz"}).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=8) as r:
            d = json.loads(r.read())
        ms = d.get("marginSummary", {})
        print("account value  :", ms.get("accountValue"))
        print("withdrawable   :", d.get("withdrawable"))
        print("open positions :", len(d.get("assetPositions", [])))
    except Exception as e:
        print("account read failed:", e)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--approve", action="store_true", help="create agent wallet")
    ap.add_argument("--check", action="store_true", help="verify current setup")
    args = ap.parse_args()
    if args.approve:
        approve()
    elif args.check:
        check()
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
