"""
polymarket_unified_risk.py — ONE risk budget across both strategy books.

The system runs two paper strategies that must work together, not fight for
capital independently:
  - scalp book  : momentum entries (kv "open" + scalp_trades log)
  - copy  book  : wallet mirrors   (kv "copymirror_open" + copymirror_trades log)

This module is the single authority on combined exposure / PnL / halt. Both
executors (scalp_trader, copymirror) AND the MAS RiskAgent gate on it, so a
drawdown in EITHER book throttles BOTH — shared budget, no double-spending the
risk allowance.

Leaf module: imports only scalp_db (no circular deps with mas/executors).
"""

from __future__ import annotations

import time

try:
    from . import polymarket_scalp_db as db
except ImportError:
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_scalp_db as db

# ── global budget (whole system) ─────────────────────────────────────────────
START_BANKROLL    = 500.0
DAILY_LOSS_LIMIT  = 25.0    # halt ALL new entries if combined today PnL <= -this
MAX_DRAWDOWN      = 100.0   # kill switch on combined total PnL
MAX_EXPOSURE      = 120.0   # combined open notional cap (scalp + copy)

# ── per-team budgets (each strategy team's own envelope under the global cap) ──
# A team breaching its own envelope halts ONLY that team; the global limits above
# halt everyone. Sub-budgets sum < global on purpose (headroom for the leader).
TEAM_BUDGETS = {
    "scalp": {"exposure": 60.0, "daily_loss": 15.0, "drawdown": 60.0},
    "copy":  {"exposure": 70.0, "daily_loss": 15.0, "drawdown": 60.0},
}


def _book_pnl(stream: str, since_ts: float, *, is_trades_table: bool) -> float:
    rows = db.trades() if is_trades_table else db.log_read(stream)
    return sum(r.get("pnl", 0.0) for r in rows
               if (r.get("exit_ts") or r.get("closed_ts") or 0) >= since_ts)


def _book(kv_open: str, stream: str, *, is_trades_table: bool, day: float) -> dict:
    opens = db.get_state(kv_open, []) or []
    expo = sum(o.get("size_usd", 0) for o in opens)
    return {
        "open": len(opens),
        "exposure": round(expo, 2),
        "today_pnl": round(_book_pnl(stream, day, is_trades_table=is_trades_table), 2),
        "total_pnl": round(_book_pnl(stream, 0.0, is_trades_table=is_trades_table), 2),
    }


def _team_halt(book: dict, team: str) -> str | None:
    """A team's OWN envelope breach (independent of global)."""
    b = TEAM_BUDGETS.get(team)
    if not b:
        return None
    if book["total_pnl"] <= -b["drawdown"]:
        return f"{team}_drawdown(${book['total_pnl']}<=-{b['drawdown']})"
    if book["today_pnl"] <= -b["daily_loss"]:
        return f"{team}_daily_loss(${book['today_pnl']}<=-{b['daily_loss']})"
    if book["exposure"] >= b["exposure"]:
        return f"{team}_exposure(${book['exposure']}>=${b['exposure']})"
    return None


def state() -> dict:
    """Risk snapshot: global halt + per-team halts. `halted` (global) stops
    everyone; `team_halted[team]` stops just that team. Executors gate on
    `halted(team)` = global OR own-team breach."""
    now = time.time()
    day = now - (now % 86400)

    scalp = _book("open", "scalp_trades", is_trades_table=True, day=day)
    copy  = _book("copymirror_open", "copymirror_trades", is_trades_table=False, day=day)

    today = round(scalp["today_pnl"] + copy["today_pnl"], 2)
    total = round(scalp["total_pnl"] + copy["total_pnl"], 2)
    expo  = round(scalp["exposure"] + copy["exposure"], 2)

    halted = None
    if total <= -MAX_DRAWDOWN:
        halted = f"max_drawdown(${total}<=-{MAX_DRAWDOWN})"
    elif today <= -DAILY_LOSS_LIMIT:
        halted = f"daily_loss(${today}<=-{DAILY_LOSS_LIMIT})"
    elif expo >= MAX_EXPOSURE:
        halted = f"exposure_cap(${expo}>=${MAX_EXPOSURE})"

    team_halted = {"scalp": _team_halt(scalp, "scalp"),
                   "copy": _team_halt(copy, "copy")}

    return {
        "ts": int(now),
        "halted": halted,
        "team_halted": team_halted,
        "exposure": expo,
        "today_pnl": today,
        "total_pnl": total,
        "equity": round(START_BANKROLL + total, 2),
        "open": scalp["open"] + copy["open"],
        "scalp": {**scalp, "budget": TEAM_BUDGETS["scalp"], "halted": team_halted["scalp"]},
        "copy": {**copy, "budget": TEAM_BUDGETS["copy"], "halted": team_halted["copy"]},
    }


def halted(team: str | None = None) -> str | None:
    """Fast gate for executors: returns a halt reason or None.
    team=None → global halt only. team='scalp'|'copy' → global OR that team's own
    envelope. Reads the RiskAgent-published snapshot if fresh, else computes live."""
    snap = db.get_state("mas_risk")
    if not (snap and (time.time() - (snap.get("ts") or 0)) < 30):
        snap = state()
    g = snap.get("halted")
    if g or not team:
        return g
    return (snap.get("team_halted") or {}).get(team)


if __name__ == "__main__":
    import json
    print(json.dumps(state(), indent=2))
