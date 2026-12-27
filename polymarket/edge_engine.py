#!/usr/bin/env python3
"""
edge_engine.py — Honest edge measurement for all active strategies.

For each strategy, on a configurable cadence:
  1. Pull closed trades (event='sell') — real round-trips only, not open positions.
  2. Compute: WR, PnL/trade, Wilson lower-bound CI (90%), binomial p-value vs H0:WR=0.5.
  3. Classify edge status: monitoring / edge / degraded / standdown.
  4. Auto-standdown: if standdown AND n>=MIN_TRADES → write edge_halted kv flag
     that GatekeeperAgent reads to block new entries.
  5. Publish health events on status transitions.
  6. Write edge snapshot to kv for /api/edge.

Shuffle control (binomial p-value):
  H0: each trade is a coin flip (WR=0.5).
  p-value = P(X >= wins | n, p=0.5). Reject H0 if p < ALPHA=0.10.
  If we can't reject H0, edge is NOT statistically real.

Standdown triggers (conservative — need BOTH):
  - WR lower CI (90%) < HALT_THRESH  (below random with margin)
  - pnl_per_trade < 0                (losing money after costs)
  - n >= MIN_TRADES                  (enough data)

Recovery (need ALL):
  - WR lower CI >= RECOVER_THRESH    (clearly positive with confidence)
  - pnl_per_trade > 0
  - binomial p < ALPHA               (statistically significant)
  - n >= MIN_TRADES

Run: python3 -m agents.edge_engine
     python3 -m agents.edge_engine --once
     python3 -m agents.edge_engine --report
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import time

log = logging.getLogger("edge_engine")

# ── Thresholds ──────────────────────────────────────────────────────────────
MIN_TRADES    = 10        # minimum closed round-trips before any edge call
LOOKBACK_N    = 50        # max recent trades to evaluate (rolling window)
LOOKBACK_DAYS = 14        # also cap by recency (days)
HALT_THRESH   = 0.44      # Wilson lower < this = standdown (below random margin)
RECOVER_THRESH = 0.52     # Wilson lower >= this = edge confirmed
ALPHA         = 0.10      # p-value threshold for binomial test
POLL_INTERVAL = int(os.getenv("EDGE_POLL_INTERVAL", "1800"))  # 30 min

# Test symbols excluded from edge measurement (from conftest pollution pre-2026-06-23)
_TEST_SYMS = {"AAA", "BBB", "CCC", "ZZZ", "A", "B", "C"}


# ── Statistics ───────────────────────────────────────────────────────────────
def wilson_lower(wins: int, n: int, z: float = 1.645) -> float:
    """90% one-sided Wilson lower confidence bound on WR."""
    if n == 0:
        return 0.0
    p = wins / n
    denom = 1 + z * z / n
    centre = p + z * z / (2 * n)
    spread = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (centre - spread) / denom


def binom_pvalue(wins: int, n: int) -> float:
    """P(X >= wins | n, p=0.5) — one-sided shuffle-control p-value.
    Uses normal approximation with continuity correction (accurate for n>=10)."""
    if n == 0:
        return 1.0
    mu = n * 0.5
    sigma = math.sqrt(n * 0.25)
    z = (wins - 0.5 - mu) / sigma  # continuity correction
    # P(Z >= z) = 0.5 * erfc(z/sqrt(2))
    return 0.5 * math.erfc(z / math.sqrt(2))


def classify(wins: int, n: int, pnl_per_trade: float) -> str:
    """Edge status: monitoring | edge | degraded | standdown."""
    if n < MIN_TRADES:
        return "monitoring"
    wl = wilson_lower(wins, n)
    p = binom_pvalue(wins, n)
    if wl >= RECOVER_THRESH and pnl_per_trade > 0 and p < ALPHA:
        return "edge"
    if wl < HALT_THRESH and pnl_per_trade < 0:
        return "standdown"
    return "degraded"


# ── Data sources ─────────────────────────────────────────────────────────────
def _rh_closed_trades(strat: str, mode: str) -> list[dict]:
    """Recent closed (sell) trades for an RH strategy, excluding test symbols."""
    try:
        from agents.robinhood import robinhood_agent_store as S
        all_t = S.recent_trades(strategy=strat, mode=mode, since_ts=0) or []
        cutoff = time.time() - LOOKBACK_DAYS * 86400
        sells = [
            t for t in all_t
            if t.get("event") == "sell"
            and t.get("symbol") not in _TEST_SYMS
            and (t.get("ts") or 0) >= cutoff
        ]
        return sells[-LOOKBACK_N:]
    except Exception as e:
        log.debug("rh trades %s/%s: %s", strat, mode, e)
        return []


def _copymirror_closed_trades() -> list[dict]:
    """Recent closed copymirror trades from binarytrade.db."""
    try:
        from agents.binarytrade import polymarket_scalp_db as db
        all_t = db.log_read("copymirror_trades") or []
        cutoff = time.time() - LOOKBACK_DAYS * 86400
        return [t for t in all_t if (t.get("exit_ts") or 0) >= cutoff][-LOOKBACK_N:]
    except Exception as e:
        log.debug("copymirror trades: %s", e)
        return []


# ── Metrics ──────────────────────────────────────────────────────────────────
def _compute(trades: list[dict], wr_key: str = "won", pnl_key: str = "pnl") -> dict:
    n = len(trades)
    if n == 0:
        return {"n": 0, "wr": None, "wr_lower": None, "pnl_per_trade": None,
                "shuffle_p": None, "status": "monitoring", "total_pnl": None}
    wins = sum(1 for t in trades if t.get(wr_key))
    total_pnl = sum(t.get(pnl_key) or 0.0 for t in trades)
    wr = wins / n
    wl = wilson_lower(wins, n)
    p = binom_pvalue(wins, n)
    ppt = total_pnl / n
    status = classify(wins, n, ppt)
    return {
        "n": n, "wr": round(wr, 3), "wr_lower": round(wl, 3),
        "pnl_per_trade": round(ppt, 4), "total_pnl": round(total_pnl, 4),
        "shuffle_p": round(p, 4), "status": status,
    }


# ── kv I/O (persists state across restarts) ─────────────────────────────────
def _read_prev_state() -> dict:
    try:
        from agents.robinhood import robinhood_agent_store as S
        raw = S.kv_get("edge_state")
        return json.loads(raw) if isinstance(raw, str) else (raw or {})
    except Exception:
        return {}


def _write_state(state: dict) -> None:
    try:
        from agents.robinhood import robinhood_agent_store as S
        S.kv_set("edge_state", json.dumps(state))
    except Exception as e:
        log.warning("write edge_state: %s", e)


def _halted_strategies(state: dict) -> list[str]:
    return [k for k, v in state.items() if isinstance(v, dict) and v.get("status") == "standdown"]


def _write_halt_list(halted: list[str]) -> None:
    try:
        from agents.robinhood import robinhood_agent_store as S
        S.kv_set("edge_halted", json.dumps(halted))
    except Exception as e:
        log.warning("write edge_halted: %s", e)


def read_halt_list() -> list[str]:
    """Called by GatekeeperAgent to check which strategies are edge-halted."""
    try:
        from agents.robinhood import robinhood_agent_store as S
        raw = S.kv_get("edge_halted")
        v = json.loads(raw) if isinstance(raw, str) else (raw or [])
        return v if isinstance(v, list) else []
    except Exception:
        return []  # fail-open: never block on engine unavailability


# ── Main measurement cycle ───────────────────────────────────────────────────
def measure_once() -> dict:
    prev = _read_prev_state()
    snapshot: dict[str, dict] = {}
    now = time.time()

    # RH strategies — measure the mode that is armed (MA runs a paper sandbox: forward-
    # measure before it earns live, so the edge engine refereees rh:ma:paper).
    rh_targets = [
        ("pead", "live"), ("pead", "paper"),
        ("mr", "live"),   ("mr", "paper"),
        ("ma", "live"),   ("ma", "paper"),
    ]
    for strat, mode in rh_targets:
        key = f"rh:{strat}:{mode}"
        trades = _rh_closed_trades(strat, mode)
        m = _compute(trades)
        m["updated_ts"] = now
        m["source"] = "robinhood"
        m["strat"] = strat
        m["mode"] = mode

        # Detect transition
        prev_status = (prev.get(key) or {}).get("status")
        if prev_status and prev_status != m["status"]:
            _publish_edge_event(key, prev_status, m["status"], m)

        snapshot[key] = m

    # Copymirror
    ct_trades = _copymirror_closed_trades()
    cm = _compute(ct_trades, wr_key="won", pnl_key="pnl")
    cm["updated_ts"] = now
    cm["source"] = "copymirror"
    cm["strat"] = "copymirror"
    cm["mode"] = "paper"
    # Augment with the historically-validated +12% baseline
    cm["validated_baseline"] = {"wr": 0.61, "roi_pct": 12.0, "n_baseline": 174}
    prev_cm_status = (prev.get("copymirror") or {}).get("status")
    if prev_cm_status and prev_cm_status != cm["status"]:
        _publish_edge_event("copymirror", prev_cm_status, cm["status"], cm)
    snapshot["copymirror"] = cm

    # Write
    _write_state(snapshot)
    halted = _halted_strategies(snapshot)
    _write_halt_list(halted)
    if halted:
        log.warning("EDGE STANDDOWN — halted strategies: %s", halted)
    return snapshot


def _publish_edge_event(key: str, prev_status: str, new_status: str, m: dict) -> None:
    try:
        from agents import event_bus as EB
        going_bad = new_status in ("standdown", "degraded")
        EB.publish(
            "health",
            agent="edge_engine",
            symbol=key,
            title=f"EDGE {new_status.upper()} — {key}",
            detail=(f"WR={m.get('wr',0)*100:.0f}% CI_lower={m.get('wr_lower',0)*100:.0f}%"
                    f" p={m.get('shuffle_p','?')} n={m.get('n',0)} pnl/t={m.get('pnl_per_trade',0):+.4f}"),
            level="critical" if new_status == "standdown" else ("warn" if going_bad else "info"),
        )
    except Exception as e:
        log.debug("publish edge event: %s", e)


# ── Report ───────────────────────────────────────────────────────────────────
def report() -> None:
    snap = measure_once()
    for key, m in snap.items():
        status = m.get("status", "?")
        n = m.get("n", 0)
        wr = m.get("wr")
        wl = m.get("wr_lower")
        ppt = m.get("pnl_per_trade")
        p = m.get("shuffle_p")
        icon = {"edge": "✅", "degraded": "⚠️", "standdown": "🛑", "monitoring": "👁"}.get(status, "?")
        print(f"{icon} {key:<30} status={status:<12} n={n:<4} "
              f"WR={f'{wr*100:.0f}%' if wr is not None else '—':<6} "
              f"CI_lo={f'{wl*100:.0f}%' if wl is not None else '—':<6} "
              f"p={f'{p:.3f}' if p is not None else '—':<7} "
              f"pnl/t={f'{ppt:+.4f}' if ppt is not None else '—'}")
    halted = _halted_strategies(snap)
    if halted:
        print(f"\n⛔ HALTED: {halted}")
    else:
        print("\n✓ No strategies on standdown")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--report", action="store_true")
    args = ap.parse_args()

    if args.report:
        report()
        return

    log.info("edge-engine starting, poll=%ds", POLL_INTERVAL)
    measure_once()

    if args.once:
        return

    while True:
        time.sleep(POLL_INTERVAL)
        try:
            snap = measure_once()
            statuses = {k: v.get("status") for k, v in snap.items()}
            log.info("edge cycle: %s", statuses)
        except Exception as e:
            log.error("cycle error: %s", e)


if __name__ == "__main__":
    main()
