"""
polymarket_scalp_watchdog.py — 24/7 health watchdog for the scalp engine.

launchd KeepAlive restarts DEAD processes, but not WEDGED ones — a logger stuck
in a retry loop (e.g. the 18h DNS-block blackout) stays "alive" yet produces no
data. This watchdog detects DATA STALENESS and force-restarts the daemon.

Checks every run:
  1. logger heartbeat — newest tick in scalp_prices.jsonl within STALE_SEC
  2. trader process alive
  3. Polymarket reachable (DoH bypass working)
Force-restarts (launchctl kickstart) any stale/dead daemon. Writes a heartbeat
+ status to data/scalp_health.json for the dashboard.

Run every ~5min via launchd (com.paisal.binary-scalp-watchdog, StartInterval 300).

CLI:
    python3 -m agents.polymarket.polymarket_scalp_watchdog
"""

from __future__ import annotations

import json
import logging
import subprocess
import time
from pathlib import Path

log = logging.getLogger("scalp_watchdog")

DATA = Path(__file__).parent / "data"
PRICES = DATA / "scalp_prices.jsonl"
HEALTH = DATA / "scalp_health.json"
STALE_SEC = 180                    # logger must produce a tick within this
LOGGER_LABEL = "com.paisal.binary-scalp-logger"
TRADER_LABEL = "com.paisal.binary-scalp-trader"


def _last_tick_age() -> float | None:
    """Seconds since the newest logged tick (from the DB, central source)."""
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    try:
        return db.newest_price_age()
    except Exception:
        return None


def _proc_alive(label: str) -> bool:
    try:
        out = subprocess.run(["launchctl", "list"], capture_output=True,
                             text=True, timeout=10).stdout
        for line in out.splitlines():
            if label in line:
                pid = line.split("\t")[0].strip()
                return pid not in ("-", "")
    except Exception:
        pass
    return False


def _kickstart(label: str) -> None:
    try:
        uid = subprocess.run(["id", "-u"], capture_output=True,
                             text=True).stdout.strip()
        subprocess.run(["launchctl", "kickstart", "-k",
                        f"gui/{uid}/{label}"], timeout=15)
        log.warning("kickstarted %s", label)
    except Exception as e:
        log.warning("kickstart %s failed: %s", label, e)


def _pm_ok() -> bool:
    try:
        from . import polymarket_dns
    except ImportError:
        from agents.polymarket import polymarket_dns
    return polymarket_dns.install()


MAS_LABEL = "com.paisal.binary-mas"


def check() -> dict:
    # MAS is the sole driver now (logger/trader/copy run as MAS agents, not
    # standalone daemons). Guard the MAS: if data stale or MAS dead, kick it.
    # Do NOT kickstart logger/trader labels — they are unloaded; reviving them
    # would re-introduce double-execution.
    age = _last_tick_age()
    mas_alive = _proc_alive(MAS_LABEL)
    pm_ok = _pm_ok()
    actions = []

    if not mas_alive:
        _kickstart(MAS_LABEL)
        actions.append("restart_mas")
    elif age is None or age > STALE_SEC:
        # MAS up but data stale → DataAgent wedged; kick the whole MAS
        _kickstart(MAS_LABEL)
        actions.append(f"restart_mas(stale_age={None if age is None else round(age)})")

    status = {
        "ts": int(time.time()),
        "last_tick_age": None if age is None else round(age),
        "mas_alive": mas_alive,
        "pm_reachable": pm_ok,
        "healthy": bool(age is not None and age <= STALE_SEC
                        and mas_alive and pm_ok),
        "actions": actions,
    }
    try:
        from . import polymarket_scalp_db as db
        db.set_state("health", status)
    except Exception:
        pass
    log.info("health: %s", status)
    return status


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    print(json.dumps(check(), indent=2))


if __name__ == "__main__":
    main()
