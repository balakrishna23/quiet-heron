"""
helper_config.py — Shared constants, logging, HTTP session, and lightweight utilities.

All other helpers import from this module. It has no local dependencies.
"""

import os, re, time, math, json, logging, sys, requests
from logging.handlers import RotatingFileHandler
from datetime import datetime, timezone, timedelta
from statistics import mean
from pathlib import Path

# ── Shared HTTP session with connection pooling ───────────────────────────────
# Reuses TCP connections across all Binance + Polymarket calls — avoids the
# ~100ms TLS handshake overhead on every request when using requests.get().
_SESSION = requests.Session()
_SESSION.headers.update({"User-Agent": "Mozilla/5.0"})
_adapter = requests.adapters.HTTPAdapter(
    pool_connections=6, pool_maxsize=10, pool_block=True,
    max_retries=requests.adapters.Retry(total=2, backoff_factor=0.3,
                                        status_forcelist=[500, 502, 503, 504]))
_SESSION.mount("https://", _adapter)
_SESSION.mount("http://",  _adapter)

# ─── STATIC CONFIG ────────────────────────────────────────────────────────────
HOST        = "https://clob.polymarket.com"
GAMMA_HOST  = "https://gamma-api.polymarket.com"
CHAIN_ID    = 137

PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "")
FUNDER      = os.environ.get("POLYMARKET_FUNDER", "")
SIG_TYPE    = 2
SCRIPT_DIR  = Path(__file__).parent.parent  # project root

# ── Assets ────────────────────────────────────────────────────────────────────
ASSETS = [
    {"name": "BTC", "binance": "BTCUSDT", "slug_prefix": "btc-updown"},
    {"name": "ETH", "binance": "ETHUSDT", "slug_prefix": "eth-updown"},
    {"name": "SOL", "binance": "SOLUSDT", "slug_prefix": "sol-updown"},
]

# ── Bankroll ──────────────────────────────────────────────────────────────────
BANKROLL      = 6.00
BET_FRACTION  = 0.05
BET_MIN       = 1.00
MAX_TRADES_PER_DAY   = 20
MAX_TRADES_PER_ASSET = 3
MAX_OPEN_POSITIONS   = 5
CONFLUENCE_MULT      = 1.5

TAKE_PROFIT      = 0.30
STOP_LOSS        = 0.40
STOP_LOSS_FLOOR  = 0.25
MID_WINDOW_LOCK  = 0.78
MAX_ENTRY_ASK    = 0.55

# ── Default learned parameters ────────────────────────────────────────────────
DEFAULT_MIN_CONFIDENCE  = 2
DEFAULT_MAX_SPREAD      = 0.03
MIN_CONF_FLOOR          = 5
MIN_CONF_CEILING        = 7
SINGLE_SIG_MAX_SPREAD   = 0.02
MIN_SECS_REMAINING      = 60
ENTRY_WINDOW_PCT        = 0.30

# ── Volatility filter ─────────────────────────────────────────────────────────
ATR_MAX_PCT   = 0.18
ATR_MIN_PCT   = 0.008
ATR_PERIOD    = 14

# ── Choppiness Index ──────────────────────────────────────────────────────────
CHOP_PERIOD   = 14
CHOP_MAX      = 61.8
CHOP_HARD_MAX = 75.0
CHOP_ROUTER_THRESHOLD = 55.0
MID_LOWER     = 45.0

def _pick_regime(chop_val: float) -> str:
    """Live regime classification used to pick which specialist to consult."""
    if chop_val >= CHOP_ROUTER_THRESHOLD:
        return "chop"
    if chop_val < MID_LOWER:
        return "trend"
    return "mid"

# Signals that profit in range-bound / mean-reverting conditions.
MEAN_REVERSION_SIGNALS = frozenset({
    "bb_revert", "stoch_obos", "rsi_bounce", "rsi_div", "macd_div",
    "harami", "doji", "hammer", "tweezer", "star",
    "keltner", "sr_bounce", "oi_exhaust",
    "bb_squeeze_fade", "range_fade", "vwap_fade", "doji_cluster",
    "spot_lead",
})

MIN_TRADE_EDGE = 0.04

# ── Self-improvement ──────────────────────────────────────────────────────────
OUTCOME_CHECK_CYCLES   = 4
ROLLING_WINDOW         = 20
WIN_RATE_TARGET        = 0.75
WIN_RATE_LOWER_BOUND   = 0.60
WIN_RATE_UPPER_BOUND   = 0.82
MAX_CONSECUTIVE_SKIPS  = 999
LOSS_COOLDOWN_CYCLES   = 12
STRATEGY_BLACKLIST_AFTER = 3
CONTRARIAN_AFTER         = 999
CONTRARIAN_EXPIRY_CYCLES = 24
MAX_CONSECUTIVE_LOSSES   = 3

# ── Candle fetch ──────────────────────────────────────────────────────────────
BINANCE_KLINE         = "https://api.binance.com/api/v3/klines"
BINANCE_FUTURES_KLINE = "https://fapi.binance.com/fapi/v1/klines"
CANDLE_INTERVAL_1M    = "1m"
CANDLE_INTERVAL_15M   = "15m"
CANDLE_INTERVAL_1H    = "1h"
CANDLE_LIMIT          = 250

# ── Funding / OI ─────────────────────────────────────────────────────────────
BINANCE_FUNDING      = "https://fapi.binance.com/fapi/v1/fundingRate"
BINANCE_OI           = "https://fapi.binance.com/fapi/v1/openInterest"
FUNDING_BULLISH_THR  = -0.0005
FUNDING_BEARISH_THR  = 0.001

# ── File paths ────────────────────────────────────────────────────────────────
STATE_FILE   = str(SCRIPT_DIR / "logs" / "btc5m_state.json")
LOG_FILE     = str(SCRIPT_DIR / "logs" / "btc5m.log")
JOURNAL_FILE = SCRIPT_DIR / "logs" / "btc_trade_journal.md"

# ── Logging ───────────────────────────────────────────────────────────────────
_log_handler = RotatingFileHandler(LOG_FILE, maxBytes=2 * 1024 * 1024, backupCount=3)
_log_handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s %(message)s",
    handlers=[logging.StreamHandler(sys.stdout), _log_handler],
)
log = logging.getLogger("btc5m")


# ── Trade Journal ─────────────────────────────────────────────────────────────

def journal_entry(action: str, details: str):
    try:
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"| {ts} | {action} | {details} |\n"
        if not JOURNAL_FILE.exists():
            header = "# BTC Up/Down Trade Journal\n\n"
            header += "| Timestamp | Action | Details |\n|---|---|---|\n"
            JOURNAL_FILE.write_text(header + line)
        else:
            with open(JOURNAL_FILE, "a") as f:
                f.write(line)
    except Exception as e:
        log.debug(f"journal_entry: {e}")
