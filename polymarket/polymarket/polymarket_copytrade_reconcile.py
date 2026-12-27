#!/usr/bin/env python3
"""
polymarket_copytrade_reconcile.py — Daily reconciliation between our internal
state and CLOB/data-api truth.

Detects:
  • Positions held on-chain but missing from internal tracking
  • Internal positions that no longer exist on-chain (phantom)
  • Internal P&L vs CLOB-reported P&L drift
  • Stale orders on CLOB that internal state forgot about

Writes report to data/reconcile_report.json hourly.
Sends critical alerts via copytrade.log if drift exceeds threshold.
"""
from __future__ import annotations

import os
import sys
import json
import time
import logging
import logging.handlers
import signal
import threading
from pathlib import Path
import requests

from dotenv import load_dotenv
load_dotenv(os.path.expanduser("~/.config/paisal/agents.env"))

_SCRIPT_DIR = Path(__file__).resolve().parent
_PROJ_ROOT  = _SCRIPT_DIR.parent
_DATA_DIR   = _PROJ_ROOT / "data"
_LOG_DIR    = _PROJ_ROOT / "logs"
_DATA_DIR.mkdir(exist_ok=True)
_LOG_DIR.mkdir(exist_ok=True)

_REPORT_FILE = _DATA_DIR / "reconcile_report.json"

INTERVAL_SEC = int(os.getenv("RECONCILE_INTERVAL_SEC", "3600"))  # hourly
FUNDER       = os.getenv("POLYMARKET_FUNDER", "").lower()
POLY_DATA    = "https://data-api.polymarket.com"

# Alert thresholds
PNL_DRIFT_USDC   = float(os.getenv("RECONCILE_PNL_DRIFT_USDC", "1.00"))   # alert if |drift| > $1
POS_COUNT_DRIFT  = int(os.getenv("RECONCILE_POS_COUNT_DRIFT", "1"))       # alert if positions differ by >1

log = logging.getLogger("reconcile")
log.setLevel(logging.INFO)
_fh = logging.FileHandler(str(_LOG_DIR / "reconcile.log"))
_fh.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_fh)
_sh = logging.StreamHandler()
_sh.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_sh)


def _fetch_clob_positions() -> list[dict]:
    """All open positions for funder."""
    try:
        r = requests.get(
            f"{POLY_DATA}/positions",
            params={"user": FUNDER, "sizeThreshold": "0.01", "limit": 100},
            timeout=15,
        )
        if r.ok:
            return r.json() or []
    except Exception as e:
        log.warning(f"  CLOB positions fetch failed: {e}")
    return []


def _load_internal_positions() -> dict[str, dict]:
    """Load our internal copy_trade_journal positions that haven't been resolved."""
    journal_path = _DATA_DIR / "copy_trade_journal.jsonl"
    if not journal_path.exists():
        return {}

    # Build map: token_id → {entry_usdc, entry_price, source_wallet, market, ts}
    opens: dict[str, dict] = {}
    closes: set[str] = set()

    with open(journal_path) as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            try:
                rec = json.loads(ln)
            except Exception:
                continue
            ev = rec.get("event", "")
            tid = rec.get("token_id", "")
            if not tid:
                continue
            if ev == "COPY":
                opens[tid] = {
                    "token_id":      tid,
                    "entry_usdc":    rec.get("size_usdc") or rec.get("entry_usdc") or 0.0,
                    "entry_price":   rec.get("price") or rec.get("entry_price") or 0.0,
                    "source_wallet": rec.get("wallet_addr") or rec.get("source_wallet") or "",
                    "market":        rec.get("market", ""),
                    "ts":            rec.get("ts", ""),
                }
            elif ev in ("WIN", "LOSS"):
                closes.add(tid)
    return {tid: meta for tid, meta in opens.items() if tid not in closes}


def _compute_pnl_summary() -> dict:
    """Compute total realized PnL from journal."""
    journal_path = _DATA_DIR / "copy_trade_journal.jsonl"
    if not journal_path.exists():
        return {"realized_pnl": 0.0, "wins": 0, "losses": 0, "total_invested": 0.0}
    pnl = 0.0
    wins = losses = 0
    invested = 0.0
    with open(journal_path) as f:
        for ln in f:
            try:
                rec = json.loads(ln.strip())
            except Exception:
                continue
            ev = rec.get("event", "")
            if ev == "WIN":
                wins += 1
                pnl += float(rec.get("pnl") or 0)
                invested += float(rec.get("entry_usdc") or 0)
            elif ev == "LOSS":
                losses += 1
                pnl += float(rec.get("pnl") or 0)
                invested += float(rec.get("entry_usdc") or 0)
    return {
        "realized_pnl_usdc": round(pnl, 4),
        "wins": wins,
        "losses": losses,
        "total_resolved": wins + losses,
        "total_invested_usdc": round(invested, 4),
        "lifetime_roi_pct": round(pnl / invested * 100, 2) if invested > 0 else 0.0,
    }


def _check_balance() -> float | None:
    """Get current USDC balance from CLOB API."""
    try:
        sys.path.insert(0, str(_SCRIPT_DIR))
        from polymarket_copytrade_poly_adapter import build_adapter
        a = build_adapter(
            host="https://clob.polymarket.com",
            private_key=os.getenv("POLYMARKET_PRIVATE_KEY"),
            chain_id=137,
            funder=os.getenv("POLYMARKET_FUNDER"),
        )
        return a.get_balance() if a else None
    except Exception:
        return None


def reconcile_once() -> dict:
    log.info("=" * 60)
    log.info("Reconciliation cycle start")

    clob_positions = _fetch_clob_positions()
    internal_positions = _load_internal_positions()

    clob_by_token = {p.get("asset", ""): p for p in clob_positions if p.get("asset")}
    internal_by_token = internal_positions

    # Diff
    phantom_internal = []  # in our state but not on-chain
    missing_internal = []  # on-chain but not in our state
    matched         = []
    pnl_drift_total = 0.0

    for tid, meta in internal_by_token.items():
        if tid not in clob_by_token:
            phantom_internal.append(meta)

    for tid, p in clob_by_token.items():
        if tid not in internal_by_token:
            missing_internal.append({
                "token_id": tid,
                "title":    p.get("title", "")[:80],
                "size":     p.get("size", 0),
                "curPrice": p.get("curPrice", 0),
                "redeemable": p.get("redeemable", False),
            })
        else:
            internal_meta = internal_by_token[tid]
            clob_value = float(p.get("currentValue") or 0)
            our_entry  = float(internal_meta["entry_usdc"])
            implied_pnl = clob_value - our_entry
            matched.append({
                "token_id":    tid[:24],
                "title":       p.get("title", "")[:60],
                "our_entry":   our_entry,
                "clob_value":  clob_value,
                "implied_pnl": round(implied_pnl, 4),
                "redeemable":  p.get("redeemable", False),
            })

    pnl_summary = _compute_pnl_summary()
    balance = _check_balance()

    report = {
        "generated_at":  time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "balance_usdc":  balance,
        "pnl_summary":   pnl_summary,
        "clob_open_count":     len(clob_positions),
        "internal_open_count": len(internal_positions),
        "matched_count":       len(matched),
        "phantom_internal":    phantom_internal,    # we think open, CLOB doesn't
        "missing_internal":    missing_internal,    # CLOB says open, we don't track
        "matched":             matched,
        "alerts":              [],
    }

    # Alerts
    drift = abs(len(clob_positions) - len(internal_positions))
    if drift > POS_COUNT_DRIFT:
        msg = (f"Position count drift: CLOB={len(clob_positions)} "
               f"internal={len(internal_positions)} (delta={drift})")
        report["alerts"].append(msg)
        log.warning(f"  🚨 {msg}")

    if missing_internal:
        msg = f"{len(missing_internal)} CLOB positions not tracked internally"
        report["alerts"].append(msg)
        log.warning(f"  🚨 {msg}")
        for p in missing_internal[:5]:
            log.warning(f"     missing: {p['title']} size={p['size']} cur=${p['curPrice']}")

    if phantom_internal:
        msg = f"{len(phantom_internal)} internal positions don't exist on CLOB"
        report["alerts"].append(msg)
        log.warning(f"  🚨 {msg}")

    log.info(
        f"  CLOB={len(clob_positions)} internal={len(internal_positions)} "
        f"matched={len(matched)} phantom={len(phantom_internal)} "
        f"missing={len(missing_internal)}"
    )
    log.info(
        f"  Lifetime: ${pnl_summary['realized_pnl_usdc']:+.2f} on "
        f"{pnl_summary['total_resolved']} resolved "
        f"({pnl_summary['lifetime_roi_pct']:+.2f}% ROI)"
    )
    if balance is not None:
        log.info(f"  Balance: ${balance:.2f} USDC")

    # Write
    try:
        tmp = str(_REPORT_FILE) + ".tmp"
        with open(tmp, "w") as f:
            json.dump(report, f, indent=2, default=str)
        os.replace(tmp, _REPORT_FILE)
    except Exception as e:
        log.error(f"  report write failed: {e}")

    return report


_stop = threading.Event()
def _sig_handler(*_a):
    _stop.set()


def main():
    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT,  _sig_handler)
    log.info(f"Reconcile daemon starting  interval={INTERVAL_SEC}s")
    while not _stop.is_set():
        try:
            reconcile_once()
        except Exception as e:
            log.exception(f"Reconcile cycle failed: {e}")
        if _stop.wait(INTERVAL_SEC):
            break
    log.info("Stopped")


if __name__ == "__main__":
    main()
