"""
perp_overrides.py — Runtime overrides for the stock-perps agent.

Mirrors polymarket_overrides.py but scoped to perp modules. Lets the control
plane (dashboard POST endpoints) mutate strategy / risk / mode params live
without restarting the daemon. Overrides live in data/perp_overrides.json and
are re-applied each cycle.

Safe-list only — anything not in SAFE_KEYS is rejected by set_param().
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

log = logging.getLogger("perp_overrides")

OVERRIDES_PATH = Path(__file__).parent / "data" / "perp_overrides.json"

# Per-module safe-list. Key = "module.PARAM". Module resolved at apply time.
SAFE_KEYS: dict[str, str] = {
    # constants module — risk / sizing / exec
    "constants.RISK_PER_TRADE": "float",
    "constants.MAX_LEVERAGE": "int",
    "constants.MAX_OPEN": "int",
    "constants.R_MULTIPLE": "float",
    "constants.MAX_HOLD_SEC": "int",
    "constants.MAX_ENTRY_SPREAD_BPS": "float",
    "constants.TRAIL_ARM_R": "float",
    "constants.TRAIL_GIVEBACK": "float",
    "constants.RTH_ONLY": "bool",
    # strategy module — signal gates
    "strategy.MOM_THRESH": "float",
    "strategy.IMB_THRESH": "float",
    "strategy.VOL_FLOOR_BPS": "float",
    "strategy.VOL_CEIL_BPS": "float",
    "strategy.STOP_VOL_MULT": "float",
    "strategy.LOOKBACK": "int",
    # trader module — runtime
    "trader.MIN_CONF": "float",
    "trader.FLATTEN_AT_CLOSE": "bool",
    "trader.ENGINE": "str",                  # "momentum" | "fbb" | "rs"
    "trader.FBB_INTERVAL": "str",            # "1m"|"5m"|"15m"|"1h"
    # fbb module flags
    "fbb.NO_CYCLE_EXIT": "bool",
    "fbb.LONGS_ONLY": "bool",
    "fbb.STOP_MULT": "float",
    # rs scanner tunables
    "rs.RS_MIN": "float",
    "rs.ADX_THRESHOLD": "float",
    "rs.COOLDOWN_BARS": "int",
    "rs.STOP_ATR_MULT": "float",
    "rs.PROFIT_R": "float",
    "rs.BE_TRIGGER_R": "float",
    "rs.MATRAIL_TRIGGER_R": "float",
    "rs.REGIME_EXIT_BARS": "int",
    "rs.MAX_BARS_HELD": "int",
    "rs.SPY_PROXY": "str",
    "rs.QQQ_PROXY": "str",
    # risk circuit breakers
    "risk.DAILY_LOSS_PCT": "float",
    "risk.MAX_DRAWDOWN_PCT": "float",
    "risk.CONSEC_LOSS_LIMIT": "int",
    "risk.COOLDOWN_SEC": "int",
    "risk.GROSS_EXPOSURE_MULT": "float",
    "risk.STALE_SECS": "int",
    "risk.MIN_EQUITY_USD": "float",
    # mode (handled specially in trader: paper|live)
    "mode": "str",
    # kill switch — when true, manage existing positions but open no new ones
    "halt_entries": "bool",
}


def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


def load() -> dict:
    try:
        return _db().kv_get("perp_overrides", {}) or {}
    except Exception:
        return {}


def save(ovr: dict) -> None:
    try:
        _db().kv_set("perp_overrides", ovr)
    except Exception:
        pass


def _coerce(val, typ: str):
    if typ == "float":
        return float(val)
    if typ == "int":
        return int(val)
    if typ == "bool":
        if isinstance(val, str):
            return val.lower() in ("1", "true", "yes", "on")
        return bool(val)
    return str(val)


def set_param(key: str, val) -> tuple[bool, str]:
    """Set a single safe-listed override. Returns (ok, msg)."""
    if key not in SAFE_KEYS:
        return False, f"key '{key}' not in safe-list"
    try:
        coerced = _coerce(val, SAFE_KEYS[key])
    except (ValueError, TypeError) as e:
        return False, f"coerce failed: {e}"
    ovr = load()
    ovr[key] = coerced
    save(ovr)
    return True, f"{key}={coerced}"


def clear(key: str | None = None) -> None:
    if key is None:
        save({})
        return
    ovr = load()
    ovr.pop(key, None)
    save(ovr)


def apply() -> dict:
    """Apply overrides to live perp modules. Returns the applied dict.

    Imports the targets lazily so this module stays cheap to import."""
    ovr = load()
    if not ovr:
        return {}
    try:
        from . import perp_constants as constants
        from . import perp_strategy as strategy
        from . import perp_trader as trader
        from . import perp_fbb as fbb
        from . import perp_rs as rs
        from . import perp_risk as risk
    except ImportError:
        from agents.polymarket import perp_constants as constants
        from agents.polymarket import perp_strategy as strategy
        from agents.polymarket import perp_trader as trader
        from agents.polymarket import perp_fbb as fbb
        from agents.polymarket import perp_rs as rs
        from agents.polymarket import perp_risk as risk
    mods = {"constants": constants, "strategy": strategy,
            "trader": trader, "fbb": fbb, "rs": rs, "risk": risk}
    applied = {}
    for k, v in ovr.items():
        if k in ("mode", "halt_entries"):
            applied[k] = v
            continue
        if "." not in k:
            continue
        mod_name, attr = k.split(".", 1)
        mod = mods.get(mod_name)
        if mod is None or not hasattr(mod, attr):
            continue
        try:
            setattr(mod, attr, v)
            applied[k] = v
        except Exception as e:
            log.warning("apply %s failed: %s", k, e)
    return applied
