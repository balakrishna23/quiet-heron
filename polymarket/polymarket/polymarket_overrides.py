"""
polymarket_overrides.py — Runtime override loader for auto-applied changes.

Reads data/runtime_overrides.json (written by polymarket_auto_apply) and
mutates strategy.* / risk.* module constants live. Also exposes gates for
bad_hour and bad_asset_tf that strategy.decide() can consult.

Call apply_overrides() at start of each main loop cycle.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

log = logging.getLogger("overrides")

OVERRIDES_PATH = Path(__file__).parent / "data" / "runtime_overrides.json"

# Cache so we only log changes when they happen
_LAST_APPLIED: dict = {}


def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


_DEFAULT_OVR = {"params": {}, "bad_hours": [], "bad_asset_tf": [],
                "dropped_features": []}


def load_overrides() -> dict:
    try:
        return _db().kv_get("runtime_overrides", None) or dict(_DEFAULT_OVR)
    except Exception:
        return dict(_DEFAULT_OVR)


def save_overrides(o: dict) -> None:
    try:
        _db().kv_set("runtime_overrides", o)
    except Exception:
        pass


def apply_overrides() -> dict:
    """Mutate strategy/risk module constants based on overrides file.
    Returns applied dict so caller can log."""
    global _LAST_APPLIED
    from . import polymarket_strategy as strat
    from . import polymarket_risk as risk

    o = load_overrides()
    params = o.get("params", {})

    changed = {}
    for key, val in params.items():
        if hasattr(strat, key):
            old = getattr(strat, key)
            if old != val:
                setattr(strat, key, val)
                changed[key] = {"old": old, "new": val, "module": "strategy"}
        elif hasattr(risk, key):
            old = getattr(risk, key)
            if old != val:
                setattr(risk, key, val)
                changed[key] = {"old": old, "new": val, "module": "risk"}

    if changed and changed != _LAST_APPLIED:
        log.info("override applied: %s", changed)
        _LAST_APPLIED = changed

    return {
        "params_applied": changed,
        "bad_hours": o.get("bad_hours", []),
        "bad_asset_tf": o.get("bad_asset_tf", []),
        "dropped_features": o.get("dropped_features", []),
    }


def gate_bad_hour(asset: str, hour_utc: int) -> tuple[bool, str]:
    """True = pass. Checks override bad_hours list.
    Entry shape: {"hour": int, "asset": str|None}.
    asset=None means all assets at that hour."""
    o = load_overrides()
    for entry in o.get("bad_hours", []):
        if int(entry["hour"]) != int(hour_utc):
            continue
        a = entry.get("asset")
        if a is None or str(a).upper() == str(asset).upper():
            return False, f"bad_hour({asset},{hour_utc}h)"
    return True, ""


def gate_bad_asset_tf(asset: str, tf: str) -> tuple[bool, str]:
    """True = pass. Checks override bad_asset_tf list."""
    o = load_overrides()
    for entry in o.get("bad_asset_tf", []):
        if (str(entry["asset"]).upper() == str(asset).upper()
                and str(entry["tf"]).lower() == str(tf).lower()):
            return False, f"bad_asset_tf({asset}/{tf})"
    return True, ""


def dropped_features() -> list[str]:
    """List of feature names to zero out in features.to_model_vector."""
    o = load_overrides()
    return list(o.get("dropped_features", []))
