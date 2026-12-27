"""
perp_constants.py — Config for the Phantom stock-perps agent.

Phantom Terminal "perps" settle on Hyperliquid. Equity perps are HIP-3 markets
deployed by the **XYZ** builder, living in the Hyperliquid perp dex named
``xyz``. Assets are namespaced ``xyz:AAPL``, ``xyz:TSLA``, … and oracle-mirror
the underlying US/intl equity price (real dollar quotes, e.g. AAPL ~ $312).

We trade the single-name STOCK subset. The xyz dex also lists commodities,
FX, indices and ETFs — those are excluded via NON_STOCK below. The live stock
universe is auto-discovered from the dex meta (see perp_hl_client.robinhood_agent_stock_universe)
so new listings appear without a code change; this file only holds the
classification denylist + risk/exec config.
"""

from __future__ import annotations

# ─────────────────────────────────────────────────────────────────────────────
# Hyperliquid HIP-3 dex
# ─────────────────────────────────────────────────────────────────────────────
PERP_DEX = "xyz"            # XYZ-deployed equity/asset perp dex on Hyperliquid
COIN_PREFIX = "xyz:"        # asset id prefix within the dex

# Symbols in the xyz dex that are NOT single-name equities — excluded from the
# "all stock perps" universe. (Bases, no prefix.)
NON_STOCK: set[str] = {
    # indices
    "XYZ100", "SP500", "JP225", "KR200", "NIFTY", "IBOV", "DXY", "VIX", "VOL",
    # commodities
    "GOLD", "SILVER", "CL", "COPPER", "NATGAS", "BRENTOIL", "PLATINUM",
    "PALLADIUM", "ALUMINIUM", "CORN", "WHEAT", "TTF", "URANIUM",
    # FX
    "JPY", "EUR", "GBP", "KRW",
    # ETFs / sector funds
    "XLE", "EWY", "EWJ", "EWZ", "EWT", "URNM",
    # non-equity / synthetic
    "PURRDAT", "MINIMAX", "DRAM", "H100",
}

# ─────────────────────────────────────────────────────────────────────────────
# Sizing / leverage (paper)
# ─────────────────────────────────────────────────────────────────────────────
START_EQUITY_USD = 1000.0   # paper account starting equity
RISK_PER_TRADE = 0.01       # fraction of equity risked to the stop (1%)
MAX_LEVERAGE = 3            # cap effective leverage (xyz allows 10–20x — don't)
MIN_NOTIONAL_USD = 10.25    # Phantom/HL min order size
MAX_OPEN = 4                # concurrent positions cap
TAKER_FEE = 0.00045         # HL taker ~4.5bps; Phantom Terminal = market orders

# ─────────────────────────────────────────────────────────────────────────────
# Equity market hours (ET). Oracle mirrors the underlying; off RTH the feed is
# thin/gappy. Strategy only opens new positions during regular trading hours;
# open positions are still managed 24/7 (gap risk is real — keep stops).
# ─────────────────────────────────────────────────────────────────────────────
RTH_ONLY = True
RTH_OPEN_MIN = 9 * 60 + 30   # 09:30 ET
RTH_CLOSE_MIN = 16 * 60      # 16:00 ET

# ─────────────────────────────────────────────────────────────────────────────
# Exit rules (price-based, R-multiple). Stop distance set by strategy from
# recent volatility; target = R_MULTIPLE × stop distance.
# ─────────────────────────────────────────────────────────────────────────────
R_MULTIPLE = 1.5
MAX_HOLD_SEC = 1800         # time-stop: flatten after 30m
TRAIL_ARM_R = 1.0           # arm trailing stop once +1R
TRAIL_GIVEBACK = 0.5        # trail 0.5R behind high-water mark
MAX_ENTRY_SPREAD_BPS = 15   # skip if spread > 15bps (illiquid/gappy)

# ─────────────────────────────────────────────────────────────────────────────
# Files (under data/)
# ─────────────────────────────────────────────────────────────────────────────
TRADES_FILE = "perp_trades.jsonl"
OPEN_FILE = "perp_open.json"
STATE_FILE = "perp_state.json"
PRICES_FILE = "perp_prices.jsonl"   # price/feature logger output
