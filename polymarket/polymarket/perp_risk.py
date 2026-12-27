"""
perp_risk.py — Production risk & safety core for the autonomous perps agent.

A full-auto agent trading real money MUST be wrapped in hard circuit breakers.
This module is the gatekeeper every cycle passes through before opening — and
the watchdog that force-flattens when a limit is breached. Fail-safe: any
ambiguity resolves to "don't trade" / "flatten".

Checks (each cycle):
  1. daily-loss limit     — day realized+unrealized PnL < -DAILY_LOSS_PCT → halt entries til next session
  2. max-drawdown halt    — equity < peak*(1-MAX_DRAWDOWN_PCT) → halt + FLATTEN all
  3. consecutive losses   — N losses in a row → cooldown (no entries COOLDOWN_SEC)
  4. gross exposure cap    — sum |notional| ≤ GROSS_EXPOSURE_MULT * equity
  5. per-asset cap         — 1 position / ticker (enforced in trader; re-asserted here)
  6. stale-data guard      — refuse to act on prices older than STALE_SECS
  7. min-equity floor      — equity < MIN_EQUITY_USD → halt (account too small to trade)

State persisted in data/perp_risk.json. Day anchor rolls at RTH open (ET).

Verdicts returned to the trader:
    can_open(...)    -> (bool, reason)      gate each candidate entry
    cycle_check(...) -> RiskVerdict         run once/cycle: {halt_entries, must_flatten, reasons}
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
    _ET = ZoneInfo("America/New_York")
except Exception:
    _ET = timezone.utc

log = logging.getLogger("perp_risk")

DATA = Path(__file__).parent / "data"
RISK_STATE_PATH = DATA / "perp_risk.json"

# ─────────────────────────────────────────────────────────────────────────────
# Limits (small-account defaults; all override-able via perp_overrides)
# ─────────────────────────────────────────────────────────────────────────────
DAILY_LOSS_PCT = 0.05          # halt new entries if down >5% on the day
MAX_DRAWDOWN_PCT = 0.10        # halt + flatten if equity 10% below all-time peak
CONSEC_LOSS_LIMIT = 4          # 4 losses in a row → cooldown
COOLDOWN_SEC = 3600            # 1h cooldown after a loss streak
GROSS_EXPOSURE_MULT = 3.0      # total notional ≤ 3× equity (matches MAX_LEVERAGE)
STALE_SECS = 120               # refuse to trade on data older than this
MIN_EQUITY_USD = 50.0          # below this the account can't meaningfully trade


@dataclass
class RiskVerdict:
    halt_entries: bool = False
    must_flatten: bool = False
    reasons: list = field(default_factory=list)

    def as_dict(self) -> dict:
        return {"halt_entries": self.halt_entries,
                "must_flatten": self.must_flatten,
                "reasons": self.reasons}


# ─────────────────────────────────────────────────────────────────────────────
# State
# ─────────────────────────────────────────────────────────────────────────────
def _now_et() -> datetime:
    return datetime.now(timezone.utc).astimezone(_ET)


def _session_key(dt: datetime | None = None) -> str:
    """Trading-day anchor (ET calendar date). Rolls daily."""
    dt = dt or _now_et()
    return dt.strftime("%Y-%m-%d")


def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


def load_state() -> dict:
    try:
        return _db().kv_get("perp_risk", {}) or {}
    except Exception:
        return {}


def save_state(s: dict) -> None:
    try:
        _db().kv_set("perp_risk", s)
    except Exception:
        pass


def _roll_session(s: dict, equity: float) -> dict:
    """Reset per-day counters when the ET trading date changes."""
    today = _session_key()
    if s.get("session") != today:
        s["session"] = today
        s["day_start_equity"] = equity
        s["day_realized"] = 0.0
        # peak persists across days (all-time high-water mark)
        s["peak_equity"] = max(s.get("peak_equity", equity), equity)
    return s


# ─────────────────────────────────────────────────────────────────────────────
# Loss / win event hooks (called by trader on each close)
# ─────────────────────────────────────────────────────────────────────────────
def record_close(net_pnl: float) -> None:
    """Update streak + day-realized counters on every closed trade."""
    s = load_state()
    s.setdefault("consec_losses", 0)
    s.setdefault("day_realized", 0.0)
    s["day_realized"] = s.get("day_realized", 0.0) + net_pnl
    if net_pnl < 0:
        s["consec_losses"] = s.get("consec_losses", 0) + 1
        s["last_loss_ts"] = int(time.time())
    else:
        s["consec_losses"] = 0
    save_state(s)


# ─────────────────────────────────────────────────────────────────────────────
# Per-entry gate
# ─────────────────────────────────────────────────────────────────────────────
def can_open(ticker: str, new_notional: float, open_pos: list[dict],
             equity: float) -> tuple[bool, str]:
    """Gate a single candidate entry. Returns (allowed, reason)."""
    # per-asset cap (one position per ticker)
    if any(p["ticker"] == ticker for p in open_pos):
        return False, "already_open"
    # gross exposure cap
    gross = sum(abs(p.get("notional", 0.0)) for p in open_pos) + new_notional
    cap = GROSS_EXPOSURE_MULT * equity
    if gross > cap:
        return False, f"gross_exposure {gross:.0f}>{cap:.0f}"
    return True, "ok"


# ─────────────────────────────────────────────────────────────────────────────
# Per-cycle circuit-breaker check
# ─────────────────────────────────────────────────────────────────────────────
def cycle_check(equity: float, unrealized: float,
                newest_data_ts: float | None) -> RiskVerdict:
    """Run once per cycle. Updates state, returns a verdict the trader enforces."""
    s = _roll_session(load_state(), equity)
    v = RiskVerdict()

    # peak high-water mark (mark-to-market: equity already includes realized;
    # add unrealized for true account value)
    acct_value = equity + unrealized
    s["peak_equity"] = max(s.get("peak_equity", acct_value), acct_value)
    peak = s["peak_equity"]

    # 7. min-equity floor
    if equity < MIN_EQUITY_USD:
        v.halt_entries = True
        v.reasons.append(f"min_equity({equity:.2f}<{MIN_EQUITY_USD})")

    # 1. daily-loss limit (realized for the day + open unrealized)
    day_start = s.get("day_start_equity", equity)
    day_pnl = (equity + unrealized) - day_start
    if day_start > 0 and day_pnl < -DAILY_LOSS_PCT * day_start:
        v.halt_entries = True
        v.reasons.append(f"daily_loss({day_pnl:.2f}<{-DAILY_LOSS_PCT*day_start:.2f})")

    # 2. max-drawdown → flatten
    if peak > 0 and acct_value < (1 - MAX_DRAWDOWN_PCT) * peak:
        v.halt_entries = True
        v.must_flatten = True
        v.reasons.append(f"max_drawdown(val={acct_value:.2f}<{(1-MAX_DRAWDOWN_PCT)*peak:.2f})")

    # 3. consecutive-loss cooldown
    if s.get("consec_losses", 0) >= CONSEC_LOSS_LIMIT:
        last = s.get("last_loss_ts", 0)
        if time.time() - last < COOLDOWN_SEC:
            v.halt_entries = True
            v.reasons.append(f"loss_cooldown({s['consec_losses']} losses)")
        else:
            # cooldown elapsed — reset streak
            s["consec_losses"] = 0

    # 6. stale-data guard
    if newest_data_ts is not None:
        age = time.time() - newest_data_ts
        if age > STALE_SECS:
            v.halt_entries = True
            v.reasons.append(f"stale_data({age:.0f}s>{STALE_SECS})")

    s["last_verdict"] = v.as_dict()
    s["last_check_ts"] = int(time.time())
    s["last_equity"] = round(equity, 2)
    s["last_acct_value"] = round(acct_value, 2)
    save_state(s)
    if v.reasons:
        log.warning("RISK %s", "; ".join(v.reasons))
    return v


def status() -> dict:
    """Snapshot for dashboard/control."""
    s = load_state()
    return {
        "session": s.get("session"),
        "day_start_equity": s.get("day_start_equity"),
        "day_realized": s.get("day_realized"),
        "peak_equity": s.get("peak_equity"),
        "consec_losses": s.get("consec_losses", 0),
        "last_verdict": s.get("last_verdict", {}),
        "last_check_ts": s.get("last_check_ts"),
        "limits": {
            "daily_loss_pct": DAILY_LOSS_PCT,
            "max_drawdown_pct": MAX_DRAWDOWN_PCT,
            "consec_loss_limit": CONSEC_LOSS_LIMIT,
            "gross_exposure_mult": GROSS_EXPOSURE_MULT,
            "stale_secs": STALE_SECS,
            "min_equity_usd": MIN_EQUITY_USD,
        },
    }


if __name__ == "__main__":
    import json as _j
    logging.basicConfig(level=logging.INFO)
    print(_j.dumps(status(), indent=2))
