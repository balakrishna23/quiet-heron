"""
perp_ops.py — Autonomy operations: heartbeat, dead-man watchdog, alerts, reports.

A full-auto agent must be observable and self-protecting:

  HEARTBEAT      — every cycle the trader stamps data/perp_heartbeat.json with
                   {ts, equity, open, mode, risk}. Liveness is provable.

  DEAD-MAN SWITCH (--watchdog) — a SEPARATE process (launchd cron, ~5 min) that
                   reads the heartbeat. If it's stale beyond DEADMAN_STALE_SEC
                   AND positions are open, the main loop is presumed hung/dead
                   and the watchdog FLATTENS everything + alerts. This is the
                   safety net the trading daemon itself can't provide (a dead
                   process can't close its own positions).

  ALERTS         — append-only data/perp_alerts.jsonl on drawdown breach, fills,
                   errors, halts. Surfaced on the dashboard + consumable by the
                   existing chat-status cron. Each alert deduped by key+window.

  DAILY REPORT   — summarise the session's trades/PnL for the status report.

CLI:
    python3 -m agents.polymarket.perp_ops --watchdog     # run the dead-man check once
    python3 -m agents.polymarket.perp_ops --health       # print liveness
    python3 -m agents.polymarket.perp_ops --report       # daily PnL summary
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

try:
    from . import perp_constants as C
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_constants as C

log = logging.getLogger("perp_ops")

DATA = Path(__file__).parent / "data"
HEARTBEAT_PATH = DATA / "perp_heartbeat.json"
ALERTS_PATH = DATA / "perp_alerts.jsonl"
TRADES_PATH = DATA / C.TRADES_FILE

DEADMAN_STALE_SEC = 300       # heartbeat older than 5 min ⇒ loop presumed dead
ALERT_DEDUP_SEC = 1800        # suppress identical alert within 30 min


# ─────────────────────────────────────────────────────────────────────────────
# Heartbeat
# ─────────────────────────────────────────────────────────────────────────────
def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


def heartbeat(status: dict) -> None:
    """Stamp liveness. Called by the trader every cycle."""
    rec = {"ts": int(time.time()), **status}
    _db().kv_set("perp_heartbeat", rec)


def health() -> dict:
    hb = _db().kv_get("perp_heartbeat")
    if not hb:
        return {"alive": False, "reason": "no_heartbeat"}
    age = time.time() - hb.get("ts", 0)
    return {"alive": age < DEADMAN_STALE_SEC, "age_sec": round(age, 1),
            "stale_threshold": DEADMAN_STALE_SEC, **hb}


# ─────────────────────────────────────────────────────────────────────────────
# Alerts
# ─────────────────────────────────────────────────────────────────────────────
def _recent_alert_keys(window: int = ALERT_DEDUP_SEC) -> set:
    cutoff = time.time() - window
    keys = set()
    try:
        for a in _db().log_read("perp_alerts")[-200:]:
            if a.get("ts", 0) >= cutoff:
                keys.add(a.get("key"))
    except Exception:
        pass
    return keys


def alert(key: str, level: str, msg: str, data: dict | None = None) -> bool:
    """Append a deduped alert. Returns True if written, False if suppressed."""
    if key in _recent_alert_keys():
        return False
    rec = {"ts": int(time.time()), "key": key, "level": level, "msg": msg}
    if data:
        rec["data"] = data
    _db().log_add("perp_alerts", rec)
    log.warning("ALERT [%s] %s — %s", level, key, msg)
    return True


def recent_alerts(n: int = 20) -> list:
    try:
        return _db().log_read("perp_alerts")[-n:]
    except Exception:
        return []


# ─────────────────────────────────────────────────────────────────────────────
# Dead-man watchdog (separate process)
# ─────────────────────────────────────────────────────────────────────────────
def watchdog() -> dict:
    """If the trading loop is stale AND positions are open, flatten them.
    Run from launchd cron every few minutes."""
    h = health()
    open_path = DATA / C.OPEN_FILE
    try:
        open_pos = json.loads(open_path.read_text()) if open_path.exists() else []
    except Exception:
        open_pos = []

    if h.get("alive"):
        return {"action": "none", "reason": "loop_alive", "age_sec": h.get("age_sec")}

    if not open_pos:
        # loop dead but flat — alert only, nothing to protect
        alert("deadman_idle", "warn",
              f"trading loop stale {h.get('age_sec')}s but no open positions")
        return {"action": "alert_only", "reason": "dead_but_flat"}

    # loop dead WITH open positions → emergency flatten
    alert("deadman_flatten", "critical",
          f"loop stale {h.get('age_sec')}s with {len(open_pos)} open — FLATTENING",
          {"positions": [p.get("ticker") for p in open_pos]})
    try:
        from . import perp_trader as trader
    except ImportError:
        from agents.polymarket import perp_trader as trader
    result = trader.flatten()
    return {"action": "flattened", "result": result, "age_sec": h.get("age_sec")}


# ─────────────────────────────────────────────────────────────────────────────
# Daily report
# ─────────────────────────────────────────────────────────────────────────────
def daily_report() -> dict:
    """Summarise today's closed trades (ET session)."""
    if not TRADES_PATH.exists():
        return {"trades_today": 0}
    import datetime
    try:
        from zoneinfo import ZoneInfo
        et = ZoneInfo("America/New_York")
    except Exception:
        et = datetime.timezone.utc
    today = datetime.datetime.now(et).date()
    n = wins = 0
    pnl = 0.0
    by_reason: dict = {}
    with open(TRADES_PATH) as f:
        for line in f:
            try:
                r = json.loads(line)
            except Exception:
                continue
            ct = r.get("close_ts")
            if not ct:
                continue
            d = datetime.datetime.fromtimestamp(ct, et).date()
            if d != today:
                continue
            n += 1
            wins += r.get("won", 0)
            pnl += r.get("pnl", 0.0)
            rr = r.get("exit_reason", "?")
            by_reason[rr] = by_reason.get(rr, 0) + 1
    return {
        "date": str(today), "trades_today": n, "wins": wins,
        "wr": round(wins / n, 4) if n else None,
        "pnl_today": round(pnl, 2),
        "by_exit": by_reason,
    }


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def main():
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--watchdog", action="store_true")
    ap.add_argument("--health", action="store_true")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--alerts", action="store_true")
    args = ap.parse_args()
    if args.watchdog:
        print(json.dumps(watchdog(), indent=2))
    elif args.health:
        print(json.dumps(health(), indent=2))
    elif args.report:
        print(json.dumps(daily_report(), indent=2))
    elif args.alerts:
        print(json.dumps(recent_alerts(), indent=2))
    else:
        print("specify --watchdog | --health | --report | --alerts")


if __name__ == "__main__":
    main()
