#!/usr/bin/env python3
"""
polymarket_copytrade_ab_shadow.py — A/B parallel paper strategy comparison + counterfactual reject classifier.

Runs alongside main agent. Subscribes to every signal (from events.db) and:
  A) Simulates 3 parallel paper strategies in shadow:
     - LIVE: actual live params (matches main agent)
     - TIGHTER: stricter gates (MIN_POLY_PRICE×1.5, MAX_TRADE_PCT×0.5)
     - LOOSER: relaxed gates (more entries, smaller size)
  B) For every signal_rejected, asks: "if we HAD copied it, what's the outcome?"
     → Replays via market_implied outcome OR resolved_markets when settled.
     → Trains a "rejected-signal regret" classifier.

Output: data/ab_shadow_report.json — comparison of 3 strategies + reject regret stats.

Recursive: every cycle re-evaluates which strategy performed best and writes
a "winner" tag the main agent can use to bias parameter selection.
"""
from __future__ import annotations
import os
import json
import time
import sqlite3
import signal
import threading
import logging
from pathlib import Path
from collections import defaultdict, Counter
from datetime import datetime

_SCRIPT = Path(__file__).resolve().parent
_DATA = _SCRIPT.parent / "data"
_LOG  = _SCRIPT.parent / "logs"
_DATA.mkdir(exist_ok=True)

INTERVAL_SEC = int(os.getenv("AB_SHADOW_INTERVAL_SEC", "600"))   # 10min
SHADOW_START_BAL = float(os.getenv("AB_SHADOW_START_BAL", "100.0"))

_EVENTS_DB = _DATA / "events.db"
_TRADES_DB = _DATA / "trades.db"
_RESOLVED_PATH = _DATA / "resolved_markets.json"
_OUTPUT = _DATA / "ab_shadow_report.json"
_CURSOR = _DATA / "ab_shadow_cursor.txt"

# Scalper-mirror lane config
SCALPER_LATENCY_S    = float(os.getenv("SCALPER_SHADOW_LATENCY_S", "15"))   # our exit-detect lag
SCALPER_SLIPPAGE_PCT = float(os.getenv("SCALPER_SHADOW_SLIPPAGE", "0.01"))  # 1% per leg (entry+exit cross-spread)

log = logging.getLogger("ab_shadow")
log.setLevel(logging.INFO)
_h = logging.FileHandler(str(_LOG / "ab_shadow.log"))
_h.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_h)
log.addHandler(logging.StreamHandler())


# ── Strategy definitions ──────────────────────────────────────────────────────

STRATEGIES = {
    "LIVE": {
        "min_entry": 0.20, "max_entry": 0.55, "size_pct": 0.05,
        "max_resolve_h": 24, "min_resolve_min": 1.5,
    },
    "TIGHTER": {
        "min_entry": 0.30, "max_entry": 0.55, "size_pct": 0.025,
        "max_resolve_h": 24, "min_resolve_min": 5,
    },
    "LOOSER": {
        "min_entry": 0.10, "max_entry": 0.80, "size_pct": 0.04,
        "max_resolve_h": 48, "min_resolve_min": 1,
    },
}


def _passes_strategy(s: dict, entry: float, resolve_secs: float) -> bool:
    """Would this strategy have taken the signal?"""
    if entry < s["min_entry"] or entry > s["max_entry"]:
        return False
    if resolve_secs / 3600.0 > s["max_resolve_h"]:
        return False
    if resolve_secs / 60.0 < s["min_resolve_min"]:
        return False
    return True


def _whale_exit_price(conn, wallet: str, token_id: str, after_ts: float) -> tuple | None:
    """Find the source wallet's first SELL of token_id after after_ts (+ our latency).
    Returns (sell_price, hold_seconds) or None if they never sold (held to resolution).
    Used by SCALPER_MIRROR lane to simulate exiting when the whale exits."""
    if conn is None or not wallet or not token_id:
        return None
    try:
        cutoff = after_ts + SCALPER_LATENCY_S   # we can only act after our detect lag
        row = conn.execute(
            "SELECT ts, price FROM trades "
            "WHERE wallet=? AND token_id=? AND side='SELL' AND ts>=? "
            "ORDER BY ts ASC LIMIT 1",
            (wallet.lower(), token_id, cutoff),
        ).fetchone()
        if not row:
            return None
        sell_ts, sell_price = float(row[0]), float(row[1] or 0)
        if sell_price <= 0:
            return None
        return (sell_price, sell_ts - after_ts)
    except Exception:
        return None


# ── Cycle ─────────────────────────────────────────────────────────────────────

def _load_cursor() -> float:
    try:
        return float(_CURSOR.read_text().strip())
    except Exception:
        return time.time() - 86400


def _save_cursor(ts: float) -> None:
    try:
        _CURSOR.write_text(str(ts))
    except Exception:
        pass


def run_cycle() -> dict:
    log.info("=" * 60)
    log.info("A/B shadow cycle start")
    t0 = time.time()

    if not _EVENTS_DB.exists():
        return {"status": "no_events"}

    # Load all signals + rejections from events.db since last cursor
    cursor_ts = _load_cursor()
    try:
        conn = sqlite3.connect(f"file:{_EVENTS_DB}?mode=ro", uri=True, timeout=5)
        c = conn.cursor()
        c.execute("""
            SELECT type, ts, payload_json FROM events
            WHERE ts >= ? AND type IN ('copy_placed', 'signal_rejected', 'signal_generated')
            ORDER BY ts ASC
        """, (cursor_ts,))
        events = c.fetchall()
        conn.close()
    except Exception as e:
        log.warning(f"  events.db read failed: {e}")
        return {"status": "read_err"}
    log.info(f"  events loaded: {len(events)}")
    if not events:
        return {"status": "no_new_events"}

    # Load resolved markets for outcome lookup
    try:
        resolved = json.load(open(_RESOLVED_PATH)) if _RESOLVED_PATH.exists() else {}
    except Exception:
        resolved = {}

    # trades.db reader for scalper-mirror exit lookup
    _tdb = None
    if _TRADES_DB.exists():
        try:
            _tdb = sqlite3.connect(f"file:{_TRADES_DB}?mode=ro", uri=True, timeout=5)
        except Exception:
            _tdb = None

    # ── Simulate each strategy on every signal ─────────────────────────────
    results: dict[str, dict] = {name: {
        "balance": SHADOW_START_BAL, "n_signals": 0, "n_taken": 0,
        "n_resolved": 0, "wins": 0, "losses": 0, "pnl": 0.0,
        "open_positions": {},  # tid -> {price, size}
    } for name in STRATEGIES}

    # SCALPER_MIRROR: copy any signal, exit at whale's own SELL price (mirror),
    # latency + slippage haircut. If whale held to resolution, use outcome.
    # Measures: does exit-mirroring beat hold-to-resolution? (graduate scalpers if yes)
    scalper = {
        "balance": SHADOW_START_BAL, "n_taken": 0, "n_resolved": 0,
        "wins": 0, "losses": 0, "pnl": 0.0,
        "mirror_exits": 0, "held_to_resolution": 0,
    }

    counterfactual = {"rejected_n": 0, "would_have_won": 0, "would_have_lost": 0,
                       "missed_pnl": 0.0, "saved_pnl": 0.0}

    max_ts = cursor_ts
    for etype, ts, pj in events:
        try:
            p = json.loads(pj)
        except Exception:
            continue
        max_ts = max(max_ts, ts)

        cid = p.get("condition_id") or p.get("cid") or ""
        token_id = str(p.get("token_id") or "")
        entry = float(p.get("price") or p.get("entry_price") or 0)
        if not cid or not token_id or entry <= 0:
            continue

        market_end = float(p.get("market_end_ts") or 0)
        resolve_secs = max(0.0, market_end - ts) if market_end else 999999.0

        # Determine outcome
        rm = resolved.get(cid, {})
        winning_token = str(rm.get("winning_token") or "")
        if not winning_token:
            continue  # not resolved yet — skip for counterfactual

        won = (token_id == winning_token)

        if etype in ("copy_placed", "signal_generated"):
            for name, strat in STRATEGIES.items():
                if not _passes_strategy(strat, entry, resolve_secs):
                    continue
                size_usdc = results[name]["balance"] * strat["size_pct"]
                if size_usdc < 1.0:
                    continue
                shares = size_usdc / entry
                pnl = (shares * 1.0 - size_usdc) if won else (-size_usdc)
                results[name]["n_signals"] += 1
                results[name]["n_taken"] += 1
                results[name]["n_resolved"] += 1
                results[name]["pnl"] += pnl
                results[name]["balance"] += pnl
                if won: results[name]["wins"] += 1
                else: results[name]["losses"] += 1

            # ── SCALPER_MIRROR lane: exit at whale's sell, not resolution ──────
            _wallet = (p.get("wallet") or p.get("source_wallet") or "").lower()
            if _wallet and entry > 0:
                size_usdc = scalper["balance"] * 0.03
                if size_usdc >= 1.0:
                    shares = size_usdc / entry
                    exit_info = _whale_exit_price(_tdb, _wallet, token_id, ts)
                    if exit_info:
                        # Mirror the whale's exit at their sell price, minus our
                        # slippage (both legs cross spread) — captures their flip.
                        sell_price, _hold = exit_info
                        eff_sell = sell_price * (1.0 - SCALPER_SLIPPAGE_PCT)
                        eff_entry = entry * (1.0 + SCALPER_SLIPPAGE_PCT)
                        pnl = shares * (eff_sell - eff_entry)
                        scalper["mirror_exits"] += 1
                    else:
                        # Whale held to resolution — use binary outcome
                        pnl = (shares * 1.0 - size_usdc) if won else (-size_usdc)
                        scalper["held_to_resolution"] += 1
                    scalper["n_taken"] += 1
                    scalper["n_resolved"] += 1
                    scalper["pnl"] += pnl
                    scalper["balance"] += pnl
                    if pnl > 0: scalper["wins"] += 1
                    else:       scalper["losses"] += 1
        elif etype == "signal_rejected":
            counterfactual["rejected_n"] += 1
            # What if we had taken it at default sizing?
            theoretical_size = 5.0
            theoretical_pnl = (theoretical_size / entry * 1.0 - theoretical_size) if won else -theoretical_size
            if won:
                counterfactual["would_have_won"] += 1
                counterfactual["missed_pnl"] += theoretical_pnl
            else:
                counterfactual["would_have_lost"] += 1
                counterfactual["saved_pnl"] += abs(theoretical_pnl)

    if _tdb is not None:
        try: _tdb.close()
        except Exception: pass

    _save_cursor(max_ts)

    # ── Pick winner ─────────────────────────────────────────────────────────
    winner = max(results.items(), key=lambda kv: kv[1]["pnl"])[0]
    log.info(f"  Strategy results (this cycle):")
    for name, r in results.items():
        wr = r["wins"] / max(r["wins"]+r["losses"], 1) * 100
        log.info(f"    {name:8s}  pnl=${r['pnl']:+.2f}  bal=${r['balance']:.2f}  n={r['n_resolved']:3d}  wr={wr:.0f}%")
    _sc_wr = scalper["wins"] / max(scalper["wins"]+scalper["losses"], 1) * 100
    log.info(f"    {'SCALP_MIR':8s}  pnl=${scalper['pnl']:+.2f}  bal=${scalper['balance']:.2f}  "
             f"n={scalper['n_resolved']:3d}  wr={_sc_wr:.0f}%  "
             f"(mirror_exits={scalper['mirror_exits']} held={scalper['held_to_resolution']})")
    log.info(f"  🏆 Winner: {winner}")
    log.info(f"  Counterfactual: rejected={counterfactual['rejected_n']}  "
             f"would_have_won={counterfactual['would_have_won']}  "
             f"missed=${counterfactual['missed_pnl']:.2f}  saved=${counterfactual['saved_pnl']:.2f}")

    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "cycle_seconds": round(time.time()-t0, 2),
        "winner": winner,
        "strategies": {name: {
            **{k: v for k, v in r.items() if k != "open_positions"},
            "wr": r["wins"]/max(r["wins"]+r["losses"],1),
        } for name, r in results.items()},
        "scalper_mirror": {
            **scalper,
            "wr": scalper["wins"]/max(scalper["wins"]+scalper["losses"],1),
            "beats_live": scalper["pnl"] > results["LIVE"]["pnl"],
            "verdict": (
                "GRADUATE — scalper-mirror beats hold-to-resolution"
                if scalper["pnl"] > results["LIVE"]["pnl"] and scalper["n_resolved"] >= 20
                else "INSUFFICIENT_DATA" if scalper["n_resolved"] < 20
                else "KEEP_FILTERED — mirror does not beat hold"
            ),
        },
        "counterfactual": counterfactual,
        "net_reject_decision": (
            "good"  if counterfactual["saved_pnl"] > counterfactual["missed_pnl"]
            else "bad" if counterfactual["missed_pnl"] > counterfactual["saved_pnl"] * 1.5
            else "neutral"
        ),
    }
    tmp = str(_OUTPUT) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(report, f, indent=2, default=str)
    os.replace(tmp, _OUTPUT)

    log.info(f"  cycle done in {time.time()-t0:.1f}s — winner={winner}, reject_decision={report['net_reject_decision']}")
    return report


# ── Daemon ────────────────────────────────────────────────────────────────────

_stop = threading.Event()
def _sig(*_a):
    _stop.set()


def main():
    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT,  _sig)
    log.info(f"A/B shadow starting  interval={INTERVAL_SEC}s")
    while not _stop.is_set():
        try:
            run_cycle()
        except Exception as e:
            log.exception(f"cycle failed: {e}")
        if _stop.wait(INTERVAL_SEC):
            break
    log.info("stopped")


if __name__ == "__main__":
    main()
