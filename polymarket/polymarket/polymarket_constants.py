"""
constants.py — Shared constants used across modules.

Single source of truth for asset/timeframe/host constants.
Previously duplicated in main.py, historical_backfill.py, feed.py, execution.py.
"""

from __future__ import annotations

# ─────────────────────────────────────────────────────────────────────────────
# Assets
# ─────────────────────────────────────────────────────────────────────────────
ASSET_TO_BINANCE: dict[str, str] = {
    "BTC": "BTCUSDT",
    "ETH": "ETHUSDT",
    "SOL": "SOLUSDT",
    "XRP": "XRPUSDT",
    "DOGE": "DOGEUSDT",
    "BNB": "BNBUSDT",
}

# Main prediction bot universe — pinned to the 3 it was trained/calibrated on.
ASSETS: list[str] = ["BTC", "ETH", "SOL"]

# Scalp engine universe — ALL live Polymarket updown crypto assets. MR is
# price-only so it generalizes across crypto updown (same oscillation dynamics
# the meta-model learned). NOT extended to non-updown markets (elections/sports)
# where mean-reversion doesn't hold.
SCALP_ASSETS: list[str] = ["BTC", "ETH", "SOL", "XRP", "DOGE", "BNB"]


# ─────────────────────────────────────────────────────────────────────────────
# Timeframes
# ─────────────────────────────────────────────────────────────────────────────
TIMEFRAMES: list[str] = ["15m", "1h"]

TF_SECONDS: dict[str, int] = {
    "15m": 900,
    "1h": 3600,
    "1d": 86400,
}

# HTF mapping: TF → next-higher TF for confluence checks
HTF_FOR_TF: dict[str, str] = {
    "15m": "1h",
    "1h": "4h",
}


def tf_seconds(tf: str) -> int:
    """Return seconds in a TF window. Default 900 (15m)."""
    return TF_SECONDS.get(tf, 900)


def htf_for(tf: str) -> str:
    """Return higher TF for confluence (e.g. 15m→1h)."""
    return HTF_FOR_TF.get(tf, "1h")


# ─────────────────────────────────────────────────────────────────────────────
# API hosts
# ─────────────────────────────────────────────────────────────────────────────
BINANCE_HOST = "https://fapi.binance.com"
GAMMA_HOST = "https://gamma-api.polymarket.com"
CLOB_HOST = "https://clob.polymarket.com"
DATA_API_HOST = "https://data-api.polymarket.com"


# ─────────────────────────────────────────────────────────────────────────────
# Versions
# ─────────────────────────────────────────────────────────────────────────────
CONFIG_VERSION = "v2.0.0"
