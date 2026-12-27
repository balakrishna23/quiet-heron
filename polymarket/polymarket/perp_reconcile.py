"""
perp_reconcile.py — Crash recovery + position reconciliation.

Two jobs:

1. CRASH RECOVERY (both modes) — validate the locally-persisted open-positions
   JSON on startup and every cycle. Drop structurally-corrupt entries (missing
   keys / NaN) so a half-written file can't crash the loop or mis-manage a
   position. Local JSON already survives restarts (launchd KeepAlive); this
   makes that survival *safe*.

2. RECONCILIATION (live mode) — the exchange is the source of truth, never the
   local file. Each cycle compare local open positions against HL
   ``clearinghouseState`` (dex=xyz):
     - GHOST  (local has, HL doesn't): closed/liquidated outside the agent →
       drop locally, record a synthetic close.
     - ORPHAN (HL has, local doesn't): unknown exposure on the account →
       HALT entries + alert. Never trade around positions we don't model.
     - DRIFT  (size mismatch beyond tol): adopt the exchange size.
   Also returns the exchange-reported account value so live equity is read
   from HL, not accumulated locally (which would drift on fees/funding).

Paper mode: reconciliation is a no-op beyond the integrity check.
"""

from __future__ import annotations

import logging
import math
import os

try:
    from . import perp_hl_client as hl
    from . import perp_constants as C
except ImportError:
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_hl_client as hl
    from agents.polymarket import perp_constants as C

log = logging.getLogger("perp_reconcile")

_REQUIRED_KEYS = ("ticker", "coin", "side", "entry", "size", "notional",
                  "stop_px", "target_px", "stop_dist", "open_ts")
SIZE_DRIFT_TOL = 0.02      # 2% size mismatch tolerated before adopting HL


# ─────────────────────────────────────────────────────────────────────────────
# 1. Integrity check (both modes)
# ─────────────────────────────────────────────────────────────────────────────
def validate_local(open_pos: list) -> tuple[list, list]:
    """Return (clean_positions, dropped) — drop entries missing required keys
    or carrying NaN/None in numeric fields."""
    clean, dropped = [], []
    for p in open_pos:
        if not isinstance(p, dict):
            dropped.append(p); continue
        if any(k not in p for k in _REQUIRED_KEYS):
            dropped.append(p); continue
        bad = False
        for k in ("entry", "size", "notional", "stop_px", "target_px", "stop_dist"):
            v = p.get(k)
            if v is None or (isinstance(v, float) and math.isnan(v)):
                bad = True; break
        if bad:
            dropped.append(p); continue
        clean.append(p)
    if dropped:
        log.warning("integrity: dropped %d corrupt position(s)", len(dropped))
    return clean, dropped


# ─────────────────────────────────────────────────────────────────────────────
# 2. Live exchange truth
# ─────────────────────────────────────────────────────────────────────────────
def fetch_account() -> dict | None:
    """Read live account state from HL (xyz dex). Requires HL_ACCOUNT_ADDRESS
    or HL_PRIVATE_KEY (to derive address). Returns:
        {equity, withdrawable, positions: {coin: {szi, entry, upnl}}}
    or None if unavailable."""
    account = os.environ.get("HL_ACCOUNT_ADDRESS")
    if not account:
        pk = os.environ.get("HL_PRIVATE_KEY")
        if not pk:
            return None
        try:
            from eth_account import Account
            account = Account.from_key(pk).address
        except Exception as e:
            log.warning("cannot derive address: %s", e)
            return None
    d = hl._post({"type": "clearinghouseState", "user": account, "dex": C.PERP_DEX})
    if not d or "marginSummary" not in d:
        return None
    ms = d.get("marginSummary", {})
    positions = {}
    for ap in d.get("assetPositions", []):
        pos = ap.get("position", {})
        coin = pos.get("coin")
        if not coin:
            continue
        try:
            szi = float(pos.get("szi", 0))
        except (ValueError, TypeError):
            continue
        if szi == 0:
            continue
        positions[coin] = {
            "szi": szi,
            "entry": float(pos.get("entryPx", 0) or 0),
            "upnl": float(pos.get("unrealizedPnl", 0) or 0),
        }
    try:
        equity = float(ms.get("accountValue", 0))
        withdrawable = float(d.get("withdrawable", 0) or 0)
    except (ValueError, TypeError):
        equity = withdrawable = 0.0
    return {"equity": equity, "withdrawable": withdrawable, "positions": positions}


# ─────────────────────────────────────────────────────────────────────────────
# Top-level reconcile
# ─────────────────────────────────────────────────────────────────────────────
def reconcile(open_pos: list, mode: str) -> dict:
    """Returns {positions, halt, must_record_closes, exchange_equity, drift}.

    positions          — reconciled local position list to persist
    halt               — True if an orphan was found (unknown exchange exposure)
    must_record_closes — list of ghost positions to record as synthetic closes
    exchange_equity    — live account value (None in paper)
    drift              — human-readable list of reconciliation actions
    """
    positions, _dropped = validate_local(open_pos)
    out = {"positions": positions, "halt": False,
           "must_record_closes": [], "exchange_equity": None, "drift": []}

    if mode != "live":
        return out

    acct = fetch_account()
    if acct is None:
        # live mode but no account read — fail safe: halt entries, keep positions
        out["halt"] = True
        out["drift"].append("no_exchange_state")
        log.warning("live reconcile: exchange state unavailable — halting entries")
        return out

    out["exchange_equity"] = acct["equity"]
    hl_pos = acct["positions"]                 # {coin: {szi, entry, upnl}}
    local_by_coin = {p["coin"]: p for p in positions}

    survivors = []
    # GHOST + DRIFT pass over local positions
    for p in positions:
        coin = p["coin"]
        if coin not in hl_pos:
            out["must_record_closes"].append(p)
            out["drift"].append(f"ghost:{p['ticker']} (closed on exchange)")
            continue
        hl_sz = abs(hl_pos[coin]["szi"])
        if p["size"] > 0 and abs(hl_sz - p["size"]) / p["size"] > SIZE_DRIFT_TOL:
            out["drift"].append(
                f"drift:{p['ticker']} local={p['size']:.4f} hl={hl_sz:.4f} → adopt hl")
            p = {**p, "size": hl_sz, "notional": hl_sz * p["entry"]}
        survivors.append(p)

    # ORPHAN pass — exchange positions we don't model
    for coin in hl_pos:
        if coin not in local_by_coin:
            out["halt"] = True
            out["drift"].append(f"orphan:{coin} on exchange, not modelled → HALT")

    out["positions"] = survivors
    if out["drift"]:
        log.warning("reconcile: %s", "; ".join(out["drift"]))
    return out


if __name__ == "__main__":
    import json
    logging.basicConfig(level=logging.INFO)
    acct = fetch_account()
    print(json.dumps(acct, indent=2) if acct else "no live account (set HL_ACCOUNT_ADDRESS/HL_PRIVATE_KEY)")
