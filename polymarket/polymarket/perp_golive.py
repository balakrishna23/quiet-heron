"""
perp_golive.py — Pre-live preflight gate.

A full-auto agent must NOT flip to live trading until every safety + edge
precondition is met. preflight() returns a GO / NO-GO verdict with per-check
detail. The control plane calls it before honouring set_mode("live") — live
mode is refused unless preflight passes (or is force-overridden explicitly).

Checks:
  1. EDGE        — perp_research results exist and contain ≥1 PASS config
  2. SIGNING     — HL_PRIVATE_KEY set AND (preferably) signer ≠ account (agent wallet)
  3. FUNDED      — exchange account value ≥ MIN_FUND_USD
  4. BREAKERS    — risk limits sane (drawdown + daily-loss configured > 0)
  5. WATCHDOG    — dead-man launchd service present
  6. PAPER       — paper track record: ≥ MIN_PAPER_TRADES closed, WR not negative-edge
  7. SIZE        — start size ≥ HL min order (10.25 USDC) and ≤ small-account cap

CLI:
    python3 -m agents.polymarket.perp_golive            # print preflight
"""

from __future__ import annotations

import json
import os
from pathlib import Path

try:
    from . import perp_constants as C
    from . import perp_reconcile as reconcile
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_constants as C
    from agents.polymarket import perp_reconcile as reconcile

DATA = Path(__file__).parent / "data"
RESEARCH = DATA / "perp_research_results.json"
TRADES = DATA / C.TRADES_FILE

MIN_FUND_USD = 20.0
MIN_PAPER_TRADES = 20
WATCHDOG_PLIST = os.path.expanduser(
    "~/Library/LaunchAgents/com.paisal.perp-watchdog.plist")


def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


def _check_edge() -> tuple[bool, str]:
    r = _db().kv_get("perp_research_results")
    if not r:
        return False, "no research results — run perp_research"
    n_pass = r.get("n_pass", 0)
    if n_pass < 1:
        return False, "no PASS config in OOS research"
    top = next((x for x in r.get("results", []) if x["verdict"] == "PASS"), None)
    o = (top or {}).get("oos", {})
    return True, (f"{n_pass} PASS configs; top OOS wr={o.get('wr')} "
                  f"avg={o.get('avg_bps')}bps exp={o.get('expectancy_R')}R")


def _check_signing() -> tuple[bool, str]:
    pk = os.environ.get("HL_PRIVATE_KEY")
    if not pk:
        return False, "HL_PRIVATE_KEY not set"
    try:
        from eth_account import Account
        signer = Account.from_key(pk).address
    except Exception as e:
        return False, f"bad key: {e}"
    account = os.environ.get("HL_ACCOUNT_ADDRESS") or signer
    if account.lower() == signer.lower():
        return True, "signer==account (MAIN key — agent wallet recommended)"
    return True, "agent wallet (signer≠account, withdraw-disabled) ✓"


def _check_funded() -> tuple[bool, str]:
    acct = reconcile.fetch_account()
    if acct is None:
        return False, "cannot read account (no key/address)"
    eq = acct["equity"]
    if eq < MIN_FUND_USD:
        return False, f"account value ${eq:.2f} < ${MIN_FUND_USD}"
    return True, f"funded ${eq:.2f}, withdrawable ${acct['withdrawable']:.2f}"


def _check_breakers() -> tuple[bool, str]:
    try:
        from . import perp_risk as risk
    except ImportError:
        from agents.polymarket import perp_risk as risk
    if risk.MAX_DRAWDOWN_PCT <= 0 or risk.DAILY_LOSS_PCT <= 0:
        return False, "risk limits not configured"
    return True, (f"dd={risk.MAX_DRAWDOWN_PCT:.0%} dayloss={risk.DAILY_LOSS_PCT:.0%} "
                  f"consec={risk.CONSEC_LOSS_LIMIT} gross={risk.GROSS_EXPOSURE_MULT}x")


def _check_watchdog() -> tuple[bool, str]:
    if not os.path.exists(WATCHDOG_PLIST):
        return False, "dead-man watchdog plist missing"
    return True, "dead-man watchdog installed"


def _check_paper() -> tuple[bool, str]:
    n = wins = 0
    pnl = 0.0
    for t in _db().log_read("perp_trades"):
        if t.get("mode") != "paper":
            continue
        n += 1
        wins += t.get("won", 0)
        pnl += t.get("pnl", 0.0)
    if n < MIN_PAPER_TRADES:
        return False, f"only {n}/{MIN_PAPER_TRADES} paper trades — need more forward validation"
    wr = wins / n
    if pnl <= 0:
        return False, f"paper edge not positive ({n} trades, wr={wr:.2f}, pnl=${pnl:.2f})"
    return True, f"{n} paper trades, wr={wr:.2f}, pnl=${pnl:.2f}"


def _check_size() -> tuple[bool, str]:
    if C.MIN_NOTIONAL_USD < 10.25:
        return False, f"min notional {C.MIN_NOTIONAL_USD} < HL min 10.25"
    return True, (f"risk/trade={C.RISK_PER_TRADE:.0%} lev≤{C.MAX_LEVERAGE} "
                  f"max_open={C.MAX_OPEN} min_order=${C.MIN_NOTIONAL_USD}")


CHECKS = [
    ("edge", _check_edge),
    ("signing", _check_signing),
    ("funded", _check_funded),
    ("breakers", _check_breakers),
    ("watchdog", _check_watchdog),
    ("paper", _check_paper),
    ("size", _check_size),
]


def preflight() -> dict:
    results = {}
    go = True
    for name, fn in CHECKS:
        try:
            ok, detail = fn()
        except Exception as e:
            ok, detail = False, f"check error: {e}"
        results[name] = {"ok": ok, "detail": detail}
        if not ok:
            go = False
    return {"go": go, "checks": results,
            "blocking": [k for k, v in results.items() if not v["ok"]]}


if __name__ == "__main__":
    p = preflight()
    print(f"\n{'='*60}\nGO-LIVE PREFLIGHT: {'✅ GO' if p['go'] else '❌ NO-GO'}\n{'='*60}")
    for name, r in p["checks"].items():
        mark = "✅" if r["ok"] else "❌"
        print(f"  {mark} {name:10s} {r['detail']}")
    if not p["go"]:
        print(f"\nBLOCKING: {', '.join(p['blocking'])}")
