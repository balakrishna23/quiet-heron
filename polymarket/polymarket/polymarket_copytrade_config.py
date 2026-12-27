"""Centralized typed configuration for the copy-trade system.

Uses pydantic-settings to load from:
  1. ~/.config/paisal/agents.env (sourced by launcher scripts)
  2. Process environment (overrides .env)

Every tunable knob lives here. Scattered `os.getenv(...)` calls throughout
the daemons can migrate to this module over time — for now the module
is additive (daemons can opt in when touched) and validates types at
import.

Usage:
    from polymarket_copytrade_config import SCORER, COPY, CB, OBS, GRAD

    if avg_roi_pct < SCORER.grinder_avg_lo:
        ...

All .env keys are the UPPER_SNAKE versions of the field names.
"""
from __future__ import annotations

import os
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

_ENV_FILE = Path.home() / ".config" / "paisal" / "agents.env"

# Shared config — all settings classes read the same .env file. Extra keys
# are ignored so the .env can carry keys for future knobs without breaking.
_CFG = SettingsConfigDict(
    env_file=str(_ENV_FILE) if _ENV_FILE.exists() else None,
    env_file_encoding="utf-8",
    extra="ignore",
    case_sensitive=False,
)


class ScorerSettings(BaseSettings):
    """Wilson scorer — gate thresholds and window knobs."""
    model_config = _CFG

    wilson_min_resolved: int = Field(default=10, alias="WILSON_MIN_RESOLVED")
    active_window_hours: int = Field(default=6, alias="ACTIVE_WINDOW_HOURS")
    active_min_trades: int = Field(default=8, alias="ACTIVE_MIN_TRADES")
    mm_buy_ratio_min_sample: int = Field(default=20, alias="MM_BUY_RATIO_MIN_SAMPLE")

    # Grinder band: wallets with avg_roi in [lo, hi) must pass consistency
    # co-gates (median≥2%, profit_rate≥55%, weighted_avg≥0%).
    grinder_avg_lo: float = Field(default=5.0, alias="GRINDER_AVG_LO")
    grinder_avg_hi: float = Field(default=10.0, alias="GRINDER_AVG_HI")

    # Secondary gate floors (raise to tighten)
    median_roi_min: float = Field(default=0.0, alias="MEDIAN_ROI_MIN")
    edge_decay_min: float = Field(default=0.0, alias="EDGE_DECAY_MIN")

    # GBT wallet strength model
    wallet_strength_min: float = Field(default=0.357, alias="WALLET_STRENGTH_MIN")
    wallet_strength_enabled: bool = Field(default=True, alias="WALLET_STRENGTH_ENABLED")


class GraduateSettings(BaseSettings):
    """Graduate pool promotion/demotion thresholds."""
    model_config = _CFG

    promote_min_resolved: int = Field(default=10, alias="GRAD_PROMOTE_MIN_RESOLVED")
    promote_min_roi_pct: float = Field(default=5.0, alias="GRAD_PROMOTE_MIN_ROI_PCT")
    promote_min_pnl_usd: float = Field(default=5.0, alias="GRAD_PROMOTE_MIN_PNL_USD")
    demote_window: int = Field(default=10, alias="GRAD_DEMOTE_WINDOW")
    demote_roi_pct: float = Field(default=0.0, alias="GRAD_DEMOTE_ROI_PCT")
    max_count: int = Field(default=20, alias="GRAD_MAX")


class ObservationSettings(BaseSettings):
    """Peak-discovery-bias mitigation."""
    model_config = _CFG

    # Block the first N chain signals from a newly-discovered wallet. 0 disables.
    cooldown_trades: int = Field(default=5, alias="OBS_COOLDOWN_TRADES")


class CircuitBreakerSettings(BaseSettings):
    """Per-host HTTP circuit breaker with exponential backoff on consecutive trips."""
    model_config = _CFG

    threshold: int = Field(default=5, alias="CB_THRESHOLD")
    cooldown: int = Field(default=60, alias="CB_COOLDOWN")
    backoff_mult: float = Field(default=2.0, alias="CB_BACKOFF_MULT")
    max_cooldown: int = Field(default=600, alias="CB_MAX_COOLDOWN")
    trip_reset: int = Field(default=300, alias="CB_TRIP_RESET")


class CopyTradeSettings(BaseSettings):
    """Copy executor — Polymarket credentials and stake sizing."""
    model_config = _CFG

    # Secrets loaded lazily; accessors fail loudly if missing at use-time.
    polymarket_private_key: str = Field(default="", alias="POLYMARKET_PRIVATE_KEY")
    polymarket_funder: str = Field(default="", alias="POLYMARKET_FUNDER")


# Module-level singletons — importable directly.
SCORER = ScorerSettings()
GRAD = GraduateSettings()
OBS = ObservationSettings()
CB = CircuitBreakerSettings()
COPY = CopyTradeSettings()


def dump_effective() -> dict:
    """Return a debug-friendly dump of every resolved setting. Secrets redacted."""
    out = {
        "scorer": SCORER.model_dump(),
        "graduate": GRAD.model_dump(),
        "observation": OBS.model_dump(),
        "circuit_breaker": CB.model_dump(),
        "copy": {
            "polymarket_private_key": "***redacted***" if COPY.polymarket_private_key else "",
            "polymarket_funder": COPY.polymarket_funder,
        },
    }
    out["_env_file"] = str(_ENV_FILE) if _ENV_FILE.exists() else "(not found)"
    return out


if __name__ == "__main__":
    # CLI: `python3 config.py` prints the effective config.
    import json as _json
    print(_json.dumps(dump_effective(), indent=2, default=str))
