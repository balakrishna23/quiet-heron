"""
perp_control.py — Control plane for the stock-perps agent.

Exposed via dashboard_v3 HTTP endpoints (POST under ``/api/perp/*``) so the bot
can be operated from a phone over the cloudflare tunnel. All write actions are
token-gated by env var ``PERP_CONTROL_TOKEN`` (header ``X-Auth-Token``); if the
token is unset, the control plane refuses every write — fail-closed by design.

Actions:
    status()              -> current snapshot (open positions, equity, mode)
    start_daemon()        -> launchctl kickstart com.paisal.perp-trader
    stop_daemon()         -> launchctl bootout
    set_mode(mode)        -> override "mode" -> paper|live (takes effect next cycle)
    set_halt(bool)        -> override "halt_entries" (kill-switch for new entries)
    set_param(key, val)   -> safe-listed override; see perp_overrides.SAFE_KEYS
    clear_overrides(key?) -> drop one override or all
    flatten()             -> close every open position at current mid
"""

from __future__ import annotations

import logging
import os
import subprocess

try:
    from . import perp_overrides as overrides
    from . import perp_trader as trader
except ImportError:
    from agents.polymarket import perp_overrides as overrides
    from agents.polymarket import perp_trader as trader

log = logging.getLogger("perp_control")

PLIST_LABEL = "com.paisal.perp-trader"
PLIST_PATH = os.path.expanduser(f"~/Library/LaunchAgents/{PLIST_LABEL}.plist")


# ─────────────────────────────────────────────────────────────────────────────
# Auth — fail-closed if token unset
# ─────────────────────────────────────────────────────────────────────────────
def check_token(header_value: str | None) -> bool:
    expected = os.environ.get("PERP_CONTROL_TOKEN")
    if not expected:
        return False
    return bool(header_value) and header_value == expected


# ─────────────────────────────────────────────────────────────────────────────
# Daemon lifecycle (launchctl)
# ─────────────────────────────────────────────────────────────────────────────
def _uid() -> str:
    return str(os.getuid())


def _run(args: list[str]) -> tuple[int, str]:
    try:
        p = subprocess.run(args, capture_output=True, text=True, timeout=10)
        return p.returncode, (p.stdout or "") + (p.stderr or "")
    except Exception as e:
        return -1, str(e)


def daemon_state() -> dict:
    rc, out = _run(["launchctl", "print", f"gui/{_uid()}/{PLIST_LABEL}"])
    loaded = rc == 0
    running = loaded and ("state = running" in out)
    return {"loaded": loaded, "running": running}


def start_daemon() -> dict:
    if not os.path.exists(PLIST_PATH):
        return {"ok": False, "msg": f"plist missing: {PLIST_PATH}"}
    rc1, o1 = _run(["launchctl", "bootstrap", f"gui/{_uid()}", PLIST_PATH])
    rc2, o2 = _run(["launchctl", "kickstart", "-k", f"gui/{_uid()}/{PLIST_LABEL}"])
    ok = rc2 == 0 or "already loaded" in o1 or "Already loaded" in o1
    return {"ok": ok, "bootstrap": o1.strip(), "kickstart": o2.strip(),
            "state": daemon_state()}


def stop_daemon() -> dict:
    rc, out = _run(["launchctl", "bootout", f"gui/{_uid()}/{PLIST_LABEL}"])
    return {"ok": rc == 0, "msg": out.strip(), "state": daemon_state()}


# ─────────────────────────────────────────────────────────────────────────────
# Param control
# ─────────────────────────────────────────────────────────────────────────────
def set_mode(mode: str, force: bool = False) -> dict:
    if mode not in ("paper", "live"):
        return {"ok": False, "msg": "mode must be 'paper' or 'live'"}
    if mode == "live":
        if not os.environ.get("HL_PRIVATE_KEY"):
            return {"ok": False, "msg": "HL_PRIVATE_KEY not set — refusing live mode"}
        # PREFLIGHT GATE — refuse live unless every safety/edge check passes
        try:
            from . import perp_golive as golive
        except ImportError:
            from agents.polymarket import perp_golive as golive
        pf = golive.preflight()
        if not pf["go"] and not force:
            return {"ok": False, "msg": "preflight NO-GO: " + ", ".join(pf["blocking"]),
                    "preflight": pf}
    ok, msg = overrides.set_param("mode", mode)
    return {"ok": ok, "msg": msg}


def set_halt(flag: bool) -> dict:
    ok, msg = overrides.set_param("halt_entries", flag)
    return {"ok": ok, "msg": msg}


def set_param(key: str, val) -> dict:
    ok, msg = overrides.set_param(key, val)
    return {"ok": ok, "msg": msg}


def clear_overrides(key: str | None = None) -> dict:
    overrides.clear(key)
    return {"ok": True, "overrides": overrides.load()}


# ─────────────────────────────────────────────────────────────────────────────
# Actions
# ─────────────────────────────────────────────────────────────────────────────
def flatten() -> dict:
    r = trader.flatten()
    r["ok"] = True
    return r


def status() -> dict:
    s = trader.status()
    s["daemon"] = daemon_state()
    s["live_key_present"] = bool(os.environ.get("HL_PRIVATE_KEY"))
    s["control_token_set"] = bool(os.environ.get("PERP_CONTROL_TOKEN"))
    try:
        from . import perp_risk as risk
        from . import perp_ops as ops
    except ImportError:
        from agents.polymarket import perp_risk as risk
        from agents.polymarket import perp_ops as ops
    s["risk"] = risk.status()
    s["health"] = ops.health()
    s["daily"] = ops.daily_report()
    s["alerts"] = ops.recent_alerts(10)
    return s


# ─────────────────────────────────────────────────────────────────────────────
# Single dispatch entry — used by dashboard_v3 do_POST
# ─────────────────────────────────────────────────────────────────────────────
def dispatch(action: str, payload: dict) -> dict:
    """Route an action name to the matching function. Returns dict."""
    if action == "status":
        return status()
    if action == "start":
        return start_daemon()
    if action == "stop":
        return stop_daemon()
    if action == "flatten":
        return flatten()
    if action == "mode":
        return set_mode(payload.get("mode", "paper"), force=bool(payload.get("force")))
    if action == "preflight":
        try:
            from . import perp_golive as golive
        except ImportError:
            from agents.polymarket import perp_golive as golive
        return golive.preflight()
    if action == "halt":
        return set_halt(bool(payload.get("on", True)))
    if action == "param":
        return set_param(payload.get("key", ""), payload.get("val"))
    if action == "clear":
        return clear_overrides(payload.get("key"))
    return {"ok": False, "msg": f"unknown action '{action}'"}
