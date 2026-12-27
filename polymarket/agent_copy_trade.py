#!/usr/bin/env python3
"""
Copy-Trade Bot — Scan & Mirror Top Wallets (Polymarket)
================================================================
Architecture
  • Wilson leader     – wilson_chain_discover.py (separate daemon) subscribes to
                        Polygon blocks; scores wallets; writes wilson_leader.json.
  • ChainWatcher      – embedded daemon thread; subscribes to Polygon newHeads and
                        pushes real-time copy signals for tracked wallets (~1-3s lag).
  • Watchlist refresh – reloads wilson_leader.json on mtime change; populates top
                        tracked wallets (TOP_N_WALLETS) with Wilson ≥ 0.40.
  • Signal execution  – top 10 Wilson-ranked leaders fire copy trades each cycle.
  • Safety guards     – cashPnL gate; market-maker filter; upside check.
  • Execution         – Polymarket CLOB limit orders at whale's entry price.
"""

import os, sys, json, time, logging, requests, base64, re, math, random, subprocess, queue, ssl
import copy
import threading
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.expanduser("~/.config/paisal/agents.env"))
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed, wait as fut_wait
from collections import defaultdict, OrderedDict

import websocket
from cachetools import TTLCache
from web3 import Web3

# ── Event log (Phase 1: observability only) ──────────────────────────────────
# Mirrors signal/copy decisions to a SQLite WAL log for replay/analysis.
# Failure here MUST NEVER affect live trading — degrades to no-op on any error.
try:
    from agent_event_log import emit as _evlog_emit_raw  # noqa: E402
except Exception as _evlog_imp_err:  # noqa: BLE001
    import sys as _sys
    print(f"[copy_trade] WARN: agent_event_log unavailable ({_evlog_imp_err}); "
          f"all event_log emits will no-op", file=_sys.stderr, flush=True)
    def _evlog_emit_raw(*_a, **_kw):  # type: ignore[no-redef]
        """No-op fallback when event log unavailable."""
        return None

# R16 Surgery 2: replace silent `except: pass` at every call site with a single
# helper that logs the exception context (kind, wallet, error) to stderr. We
# still swallow the exception — live trading must never be affected by an event
# log write failure — but we STOP losing the signal entirely. Throttled to one
# line per (kind, error-class) per minute so a persistent sqlite error doesn't
# flood logs.
import time as _time_el
_EVLOG_ERR_THROTTLE: dict[tuple[str, str], float] = {}
def _evlog_emit(kind: str, **payload) -> None:
    """Event-log emit that logs (but still swallows) write failures."""
    try:
        _evlog_emit_raw(kind, **payload)
    except Exception as _e:  # noqa: BLE001
        import sys as _sys
        _key = (kind, type(_e).__name__)
        _now = _time_el.time()
        _last = _EVLOG_ERR_THROTTLE.get(_key, 0.0)
        if _now - _last >= 60.0:
            _EVLOG_ERR_THROTTLE[_key] = _now
            _wallet = payload.get("wallet", "?")
            print(f"[copy_trade] evlog emit failed ({kind}, wallet={_wallet}): "
                  f"{type(_e).__name__}: {_e}", file=_sys.stderr, flush=True)

# ── Thompson bandit (Phase 2: shadow mode) ────────────────────────────────────
# Computes the size the bandit WOULD have used, emits bandit_shadow event.
# Does NOT alter the actual order size in Phase 2.
# Failure MUST NEVER affect live trading — degrades to a neutral 1.0x multiplier.
try:
    from agent_bandit import shadow_size as _bandit_shadow  # noqa: E402
except Exception as _bandit_imp_err:  # noqa: BLE001
    import sys as _sys
    print(f"[copy_trade] WARN: agent_bandit unavailable ({_bandit_imp_err}); "
          f"bandit shadow will return neutral 1.0x", file=_sys.stderr, flush=True)
    def _bandit_shadow(_wallet, base_usdc):  # type: ignore[no-redef]
        """No-op fallback when bandit unavailable."""
        return 1.0, float(base_usdc), {"_disabled": True}

# R16 Surgery 2: bandit health counters (emitted periodically via bandit_health
# event — see _maybe_emit_bandit_health). Tracks call volume + sampled mult
# distribution so we can see from the dashboard whether the bandit is actually
# being consulted and what it's saying.
_BANDIT_SAMPLES_SINCE_START = 0
_BANDIT_MULT_SUM = 0.0
_BANDIT_LAST_CALL_TS: float = 0.0
_BANDIT_HEALTH_LAST_EMIT_TS: float = 0.0
_BANDIT_HEALTH_INTERVAL_SEC = 300.0  # 5 min

def _maybe_emit_bandit_health() -> None:
    """Emit bandit_health every _BANDIT_HEALTH_INTERVAL_SEC. No-op if bandit idle."""
    global _BANDIT_HEALTH_LAST_EMIT_TS
    _now = _time_el.time()
    if _now - _BANDIT_HEALTH_LAST_EMIT_TS < _BANDIT_HEALTH_INTERVAL_SEC:
        return
    _BANDIT_HEALTH_LAST_EMIT_TS = _now
    _mean_mult = (_BANDIT_MULT_SUM / _BANDIT_SAMPLES_SINCE_START
                  if _BANDIT_SAMPLES_SINCE_START > 0 else None)
    _evlog_emit(
        "bandit_health",
        samples_since_start=_BANDIT_SAMPLES_SINCE_START,
        mean_mult=_mean_mult,
        last_call_ts=_BANDIT_LAST_CALL_TS or None,
        emit_ts=_now,
    )

# ── Shared HTTP session with connection pooling (prevents CLOSE_WAIT leaks) ───
def _make_adapter():
    """Create a fresh HTTP adapter. pool_block=False so requests never hang when pool is full."""
    return requests.adapters.HTTPAdapter(
        pool_connections=4, pool_maxsize=8, pool_block=False,
        max_retries=requests.adapters.Retry(total=2, backoff_factor=0.3,
                                            status_forcelist=[500, 502, 503, 504]))

_SESSION = requests.Session()
_SESSION.headers.update({"User-Agent": "Mozilla/5.0"})
_SESSION.mount("https://", _make_adapter())
_SESSION.mount("http://",  _make_adapter())

def _purge_stale_connections():
    """Fully close + remount the shared session to flush OS-level CLOSE_WAIT sockets.
    Calling _SESSION.close() releases all underlying TCP connections at the OS level,
    which clears CLOSE_WAIT state that poolmanager.clear() alone cannot fix."""
    try:
        _SESSION.close()                    # closes all TCP connections at OS level
    except Exception:
        pass
    try:
        _SESSION.mount("https://", _make_adapter())   # fresh adapter = clean pool
        _SESSION.mount("http://",  _make_adapter())
    except Exception:
        pass


# ── Error journal — separate file for dashboard visibility ─────────────────────
_ERROR_LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "error_log.jsonl")
_LOG_ROTATION_MAX_BYTES = 50 * 1024 * 1024  # 50 MB rotation threshold
_LOG_ROTATION_BACKUPS   = 3                  # keep 3 backups (.1, .2, .3)

def _rotate_if_needed(filepath: str) -> None:
    """Rotate a JSONL file if it exceeds _LOG_ROTATION_MAX_BYTES (50 MB).
    Keeps _LOG_ROTATION_BACKUPS backups (.1, .2, .3)."""
    try:
        if not os.path.exists(filepath):
            return
        if os.path.getsize(filepath) < _LOG_ROTATION_MAX_BYTES:
            return
        # Shift existing backups: .3 → delete, .2 → .3, .1 → .2
        for i in range(_LOG_ROTATION_BACKUPS, 0, -1):
            src = f"{filepath}.{i}" if i > 1 else filepath if i == 1 else None
            if i == _LOG_ROTATION_BACKUPS:
                old = f"{filepath}.{i}"
                if os.path.exists(old):
                    os.remove(old)
            if i > 1:
                prev = f"{filepath}.{i-1}"
                cur  = f"{filepath}.{i}"
                if os.path.exists(prev):
                    os.rename(prev, cur)
        # Rotate current → .1
        os.rename(filepath, f"{filepath}.1")
    except Exception:
        pass  # rotation failure is non-fatal

def _log_error(category: str, message: str, details: str = ""):
    """Append a structured error to error_log.jsonl for dashboard consumption."""
    try:
        _rotate_if_needed(_ERROR_LOG_FILE)
        entry = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "category": category,
            "message": message[:200],
            "details": details[:500],
        }
        with open(_ERROR_LOG_FILE, "a") as f:
            f.write(json.dumps(entry) + "\n")
    except Exception:
        pass

# ── Circuit breaker — per-host failure tracking ───────────────────────────────
# If a host fails N times in a short window, skip calls to it for a cooldown period.
_circuit_state = {}   # host → {"failures": int, "open_until": float}
_CB_THRESHOLD  = 5    # failures before tripping
_CB_COOLDOWN   = 120  # seconds to skip calls after tripping

def _circuit_check(url: str) -> bool:
    """Return True if the circuit is CLOSED (OK to call). False if OPEN (skip)."""
    from urllib.parse import urlparse
    host = urlparse(url).hostname or ""
    state = _circuit_state.get(host)
    if not state:
        return True
    if state["failures"] >= _CB_THRESHOLD:
        if time.time() < state["open_until"]:
            return False  # circuit open — skip
        # cooldown expired — half-open, allow one attempt
        state["failures"] = _CB_THRESHOLD - 1
    return True

def _circuit_record(url: str, success: bool):
    """Record success/failure for circuit breaker."""
    from urllib.parse import urlparse
    host = urlparse(url).hostname or ""
    if success:
        _circuit_state.pop(host, None)
        return
    state = _circuit_state.setdefault(host, {"failures": 0, "open_until": 0})
    state["failures"] += 1
    if state["failures"] >= _CB_THRESHOLD:
        state["open_until"] = time.time() + _CB_COOLDOWN
        _log_error("CIRCUIT_OPEN", f"Circuit breaker tripped for {host}",
                   f"After {state['failures']} failures, skipping for {_CB_COOLDOWN}s")
        log.warning(f"  ⚡ Circuit breaker OPEN for {host} — skipping for {_CB_COOLDOWN}s")

# ── Centralized HTTP retry wrapper (exponential backoff + jitter) ──────────────
def safe_get(url: str, params=None, timeout=20, max_retries=3, tag="") -> requests.Response | None:
    """GET with exponential backoff, jitter, and circuit breaker. Returns Response or None."""
    if not _circuit_check(url):
        log.debug(f"  [circuit-open {tag}] skipping GET {url[:60]}")
        return None
    for attempt in range(max_retries):
        try:
            resp = _SESSION.get(url, params=params, timeout=timeout)
            if resp.ok or resp.status_code < 500:
                _circuit_record(url, True)
                return resp
            if attempt < max_retries - 1:
                wait = (2 ** attempt) + random.uniform(0, 0.1 * (2 ** attempt))
                log.debug(f"  [retry {tag}] 5xx {resp.status_code} — waiting {wait:.2f}s")
                time.sleep(wait)
        except (requests.ConnectionError, requests.Timeout) as e:
            if attempt < max_retries - 1:
                wait = (2 ** attempt) + random.uniform(0, 0.1 * (2 ** attempt))
                log.debug(f"  [retry {tag}] {type(e).__name__} — waiting {wait:.2f}s")
                time.sleep(wait)
            else:
                _circuit_record(url, False)
                _log_error("HTTP_FAIL", f"GET {tag or url[:60]} failed after {max_retries} retries",
                           f"{type(e).__name__}: {e}")
                log.warning(f"  [fail {tag}] {type(e).__name__} after {max_retries} attempts")
        except Exception as e:
            _circuit_record(url, False)
            _log_error("HTTP_ERROR", f"GET {tag or url[:60]} unexpected error", f"{type(e).__name__}: {e}")
            log.warning(f"  [fail {tag}] {type(e).__name__}: {e}")
            return None
    _circuit_record(url, False)
    return None


def safe_post(url: str, json=None, data=None, timeout=15, max_retries=3, tag="") -> requests.Response | None:
    """POST with exponential backoff, jitter, and circuit breaker. Returns Response or None."""
    if not _circuit_check(url):
        log.debug(f"  [circuit-open {tag}] skipping POST {url[:60]}")
        return None
    for attempt in range(max_retries):
        try:
            resp = _SESSION.post(url, json=json, data=data, timeout=timeout)
            if resp.ok or resp.status_code < 500:
                _circuit_record(url, True)
                return resp
            if attempt < max_retries - 1:
                wait = (2 ** attempt) + random.uniform(0, 0.1 * (2 ** attempt))
                log.debug(f"  [retry {tag}] 5xx {resp.status_code} — waiting {wait:.2f}s")
                time.sleep(wait)
        except (requests.ConnectionError, requests.Timeout) as e:
            if attempt < max_retries - 1:
                wait = (2 ** attempt) + random.uniform(0, 0.1 * (2 ** attempt))
                log.debug(f"  [retry {tag}] {type(e).__name__} — waiting {wait:.2f}s")
                time.sleep(wait)
            else:
                _circuit_record(url, False)
                _log_error("HTTP_FAIL", f"POST {tag or url[:60]} failed after {max_retries} retries",
                           f"{type(e).__name__}: {e}")
                log.warning(f"  [fail {tag}] {type(e).__name__} after {max_retries} attempts")
        except Exception as e:
            _circuit_record(url, False)
            _log_error("HTTP_ERROR", f"POST {tag or url[:60]} unexpected error", f"{type(e).__name__}: {e}")
            log.warning(f"  [fail {tag}] {type(e).__name__}: {e}")
            return None
    _circuit_record(url, False)
    return None

# ─── CONFIG ────────────────────────────────────────────────────────────────────
POLYMARKET_PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "")
POLYMARKET_FUNDER     = os.environ.get("POLYMARKET_FUNDER", "")

# Polymarket
POLY_HOST       = "https://clob.polymarket.com"
POLY_GAMMA      = "https://gamma-api.polymarket.com"
POLY_DATA       = "https://data-api.polymarket.com"
POLY_CHAIN_ID   = 137
POLY_SIG_TYPE   = 2


# ── Strategy params ────────────────────────────────────────────────────────────
# Scanner
TOP_N_WALLETS        = 5      # track top 5 wallets — Wilson scan owns broader pool evaluation
MIN_WIN_RATE         = 0.60   # 60% trade-count win rate floor for inclusion
MIN_WILSON_SCORE     = float(os.getenv("MIN_WILSON_SCORE", "0.40"))
                               # Lowered 2026-04-12 from 0.55 → 0.40 per user.
                               # Aligns with WILSON_GATE_FLOOR in wilson_chain_discover.py.
                               # Positive avg_roi_pct filter (in discover daemon) is now the
                               # primary quality gatekeeper — Wilson 0.40 floor keeps confidence
                               # interval meaningful (≥20 resolved trades required).
WILSON_DECAY_HALF_LIFE_HOURS = 2.0  # time-decay half-life: score × 0.5^(age/half_life); wallet dormant 2h → score halved
MIN_EXPECTANCY       = 0.02   # min expected profit per trade = WR - avg_entry_price; filters profitable-WR-but-bad-entry wallets
INCUMBENT_BONUS      = 0.03   # Wilson score bonus for incumbents — minimal stickiness, merit wins
# SCAN_INTERVAL removed — watchlist now reloads on wilson_leader.json mtime change (no polling)

# Monitor
POLL_INTERVAL        = 1      # check for new trades every 1s
MAX_TRADE_AGE_S      = 30     # only copy trades less than 30s old

# Execution — Polymarket
POLY_DEFAULT_SIZE    = 1.20   # $1.20 fallback trade size (actual sizing uses 10% of portfolio)
POLY_SIZE_PCT        = float(os.getenv("POLY_SIZE_PCT", "0.10"))  # size each trade as % of portfolio value
_portfolio_value: float = 0.0  # updated by main loop; drives % sizing

# Sizing cap: Polymarket enforces a $1 minimum on MARKETABLE (taker) orders
# and a 5-share minimum on NON-MARKETABLE (resting/maker) orders. With a tiny
# ($6-$12) wallet we cannot afford 5-share orders at normal prices — one
# 5-share trade @ $0.80 = $4.00, which is 50%+ of capital. Floor at $1.20
# ($0.20 above Poly's exchange minimum) to ensure orders always clear the $1
# floor even after copy_mult scaling and floating-point rounding.
POLY_MARKETABLE_MIN_USD = 1.00         # Polymarket exchange hard minimum (do not lower)
POLY_BET_FLOOR          = 1.20         # Our floor: $1.20 per bet (2026-04-15)
POLY_TRADE_MIN_CLEAR_MULT = 1.10       # legacy multiplier (superseded by POLY_BET_FLOOR)
# POLY_MAX_COPY_USD removed — no hard cap; sizing uses % of portfolio, capped by portfolio budget check

# Limit-discount mode: when we already hold more than COPY_LIMIT_OPEN_THRESHOLD
# currently-held, non-expired positions, new copy BUYs switch from the default
# GTC-at-source-price flow to a GTD limit at (source_price × (1 − COPY_LIMIT_DISCOUNT)).
# Rationale: once we're already loaded up, become pricier on new entries — only
# add exposure if the market comes to us at a 20% discount to the whale's fill.
# Order stays open until the market expires (good-till-market-expiry).
# The CLOB enforces GTD expiry server-side, so no client-side cancel sweep is needed.
COPY_LIMIT_OPEN_THRESHOLD = 2        # > this many open non-expired positions → limit mode
COPY_LIMIT_DISCOUNT       = float(os.getenv("COPY_LIMIT_DISCOUNT", "0.20"))  # % below source wallet's fill price
COPY_LIMIT_TTL_SEC        = 300      # legacy fallback TTL (only if market end unknown)
MIN_POLY_PRICE       = 0.35   # skip minority-side bets — only follow when market agrees (≥35¢)

# ── Simulation / dry-run mode ────────────────────────────────────────────────
# When True, the agent goes through the full signal pipeline (detect → hold →
# confirm → "execute") but does NOT place real orders. Instead it logs SIM_BUY
# entries to the simulation journal and tracks them to resolution. This lets us
# validate signal quality and momentum gate tuning without risking capital.
DRY_RUN = os.getenv("DRY_RUN", "1") != "0"  # PAPER by default; real orders only when DRY_RUN=0
from pathlib import Path as _PathCT  # early import — needed by _SIM_JOURNAL below
_SIM_JOURNAL = str(_PathCT(__file__).resolve().parent / "sim_trades.jsonl")
WILSON_TOP_N_LEADERS = TOP_N_WALLETS  # same as watchlist size — watch 10, copy 10
# Tiny wallet cap (audit 2026-04-11): the elite whales we track trade mostly
# in the 0.80–0.90 band, so anything below that essentially turns the agent
# off. 0.85 keeps us eligible for most whale signals while still excluding
# the >0.90 "near resolution" plays where upside is <10% and variance is
# asymmetric enough to wipe the wallet in one loss. Data analysis 2026-04-11:
# 0.80-0.90 band: 84.6% WR, +$0.99 PnL — our BEST performing band.
# >0.90 band: 73.3% WR, -$1.76 PnL (need 90%+ to break even, not getting it).
# Raised from 0.85 to 0.90 to capture the full 0.80-0.90 sweet spot.
MAX_POLY_PRICE       = 0.99   # effectively removed — only block 1.00 (already resolved)
POLY_MAX_SPREAD      = 0.30   # skip illiquid markets with spread > 30¢
SLIPPAGE_TOLERANCE   = float(os.getenv("SLIPPAGE_TOLERANCE", "0.02"))  # 2¢ above best ask when market moved
# MIN_EXTRACTABLE_PROFIT removed — was blocking HF copy trades at high entry prices
# REDEEM_INTERVAL = 600 removed — harvest_resolved_positions (60s) is the sole
# redemption path; the separate 600s redeem_resolved_positions loop was retired.

# Wilson Score leader selection
WILSON_MIN_RESOLVED  = 25     # min resolved positions before a wallet can lead
                               # wilson_chain_discover.py uses 8 (its own rolling window);
                               # copy agent applies a second gate here for extra safety.
WILSON_MAX_OUTCOMES  = 500    # max recent_outcomes entries kept per wallet in history

# Safety & Risk Management
MAX_OPEN_POSITIONS   = int(os.getenv("MAX_OPEN_POSITIONS", "10"))  # global cap: never hold more than N positions
PROTECT_MIN_FILLS    = 3      # need at least 3 fills before protection kicks in
PROTECT_MIN_PNL      = 0.0    # net P&L must be > 0 to qualify for protection
_LOCK_TTL            = 900    # 15-min fallback for market lock expiry
# NOTE: UTC hour gate was removed 2026-04-11 per user direction:
# "if our algorithm is strong we will make money and kick out the losing wallets
# and get winning wallets" — time-of-day filtering is a crutch; instead, tighten
# wallet selection (soft/hard copy blocks) so the algorithm self-corrects by
# removing losers and promoting winners.

# Rotating log — 2 MB max, 3 backups, under project logs/
from logging.handlers import RotatingFileHandler
from pathlib import Path as _PathCT
_LOG_DIR = _PathCT(__file__).resolve().parent.parent / "logs"
_LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = str(_LOG_DIR / "copytrade.log")
_copytrade_log_handler = RotatingFileHandler(
    LOG_FILE, maxBytes=2 * 1024 * 1024, backupCount=3
)
_copytrade_log_handler.setFormatter(
    logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s")
)
# ──────────────────────────────────────────────────────────────────────────────

# Force unbuffered stdout so log output appears in real-time
# reconfigure alone isn't enough when stdout is redirected to a file
os.environ["PYTHONUNBUFFERED"] = "1"
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(line_buffering=True)


class _FlushHandler(logging.StreamHandler):
    """StreamHandler that flushes after every emit — prevents buffered output loss."""
    def emit(self, record):
        super().emit(record)
        self.flush()


_stdout_handler = _FlushHandler(sys.stdout)
_stdout_handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s %(message)s",
    handlers=[_stdout_handler, _copytrade_log_handler],
)
log = logging.getLogger("copytrade")

# Hard-exit if key is missing — prevents silent no-fill loop.
if not POLYMARKET_PRIVATE_KEY:
    log.error(
        "POLYMARKET_PRIVATE_KEY is not set — copy-trade cannot execute any orders. "
        "Ensure the .env file at project root is sourced by the launch script "
        "and that POLYMARKET_PRIVATE_KEY is exported before agent_copy_trade.py starts."
    )
    sys.exit(2)


# ═══════════════════════════════════════════════════════════════════════════════
#  CHAIN WATCHER — Real-time Polymarket trade detection via Polygon eth_subscribe
#  Subscribes to newHeads (~2s block time), fetches OrderFilled logs per block,
#  pushes buy/sell signals for tracked whale addresses into the copy queue.
# ═══════════════════════════════════════════════════════════════════════════════

_CW_WS_PRIMARY   = "wss://polygon.drpc.org"
_CW_WS_FALLBACK  = "wss://polygon-bor-rpc.publicnode.com"
_CW_HTTP_PRIMARY  = "https://polygon.drpc.org"
_CW_HTTP_FALLBACK = "https://1rpc.io/matic"
_CW_HTTP_RPCS = [
    "https://polygon-bor-rpc.publicnode.com",
    "https://polygon.gateway.tenderly.co/public",
    "https://gateway.tenderly.co/public/polygon",
    "https://polygon-pokt.nodies.app",
    "https://polygon.drpc.org",
    "https://1rpc.io/matic",
]

_CW_EXCHANGE_STANDARD = Web3.to_checksum_address("0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E")
_CW_EXCHANGE_NEG_RISK = Web3.to_checksum_address("0xC5d563A36AE78145C45a50134d48A1215220f80a")
_CW_EXCHANGE_ADDRESSES = [_CW_EXCHANGE_STANDARD, _CW_EXCHANGE_NEG_RISK]

_CW_ORDER_FILLED_ABI = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True,  "name": "orderHash",         "type": "bytes32"},
        {"indexed": True,  "name": "maker",             "type": "address"},
        {"indexed": True,  "name": "taker",             "type": "address"},
        {"indexed": False, "name": "makerAssetId",      "type": "uint256"},
        {"indexed": False, "name": "takerAssetId",      "type": "uint256"},
        {"indexed": False, "name": "makerAmountFilled", "type": "uint256"},
        {"indexed": False, "name": "takerAmountFilled", "type": "uint256"},
        {"indexed": False, "name": "fee",               "type": "uint256"},
    ],
    "name": "OrderFilled",
    "type": "event",
}]
_CW_ORDER_FILLED_TOPIC = Web3.to_hex(Web3.keccak(
    text="OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)"
))

_CW_GAMMA_API          = "https://gamma-api.polymarket.com"
_CW_METADATA_CACHE_TTL = 300   # 5 min
_CW_STARTUP_LOOKBACK   = 3     # blocks to reprocess on startup
_CW_MAX_CATCHUP_BLOCKS = 300   # ~10 min of blocks; skip if further behind
_CW_TRADE_SILENCE_BLOCKS = 5  # if newHeads advances 5 blocks (~10s) with no
                               # trade events, the OrderFilled sub has silently
                               # died — trigger HTTP getLogs recovery


class ChainWatcher(threading.Thread):
    """
    Daemon thread — subscribes to Polygon newHeads, fetches OrderFilled logs
    for each block, and pushes trade signals for tracked whale addresses into
    out_queue.  Latency: ~1-3s from whale's block confirmation to copy queue.
    """

    def __init__(self, whale_addresses: list[str], out_queue: queue.Queue, whale_meta: dict):
        super().__init__(daemon=True, name="ChainWatcher")
        self._whale_set  = {a.lower() for a in whale_addresses}
        self._out_queue  = out_queue
        self._whale_meta = whale_meta
        self._stop_evt   = threading.Event()

        self._w3_http      = Web3(Web3.HTTPProvider(_CW_HTTP_PRIMARY, request_kwargs={"timeout": 10}))
        self._http_url     = _CW_HTTP_RPCS[0]
        self._http_idx     = 0   # round-robin index into _CW_HTTP_RPCS
        self._contract_std = self._w3_http.eth.contract(address=_CW_EXCHANGE_STANDARD, abi=_CW_ORDER_FILLED_ABI)
        self._contract_neg = self._w3_http.eth.contract(address=_CW_EXCHANGE_NEG_RISK,  abi=_CW_ORDER_FILLED_ABI)

        self._last_block: int | None = None
        self._last_trade_block: int  = 0   # last block with a live WS trade event
        self._meta_cache: TTLCache   = TTLCache(maxsize=5_000, ttl=_CW_METADATA_CACHE_TTL)
        self._seen_tx: OrderedDict   = OrderedDict()  # LRU dedup, cap 10k
        self._ws_url     = _CW_WS_PRIMARY
        self._http_sess  = requests.Session()
        self._http_sess.headers.update({"Content-Type": "application/json"})

        log.info(f"  ⛓️  ChainWatcher init — tracking {len(self._whale_set)} wallets")

    def update_whales(self, whale_addresses: list[str]) -> None:
        self._whale_set = {a.lower() for a in whale_addresses}
        log.info(f"  ⛓️  whale_set updated: {len(self._whale_set)} addrs")

    def stop(self) -> None:
        self._stop_evt.set()

    def run(self) -> None:
        _backoff = 2
        _ws_urls = [_CW_WS_PRIMARY, _CW_WS_FALLBACK]
        _url_idx = 0
        while not self._stop_evt.is_set():
            self._ws_url = _ws_urls[_url_idx % len(_ws_urls)]
            try:
                self._ws_loop()
                _backoff = 2
                _url_idx = 0  # reset to primary on clean exit
            except Exception as e:
                log.warning(f"  ⛓️  WS loop crashed: {e} — reconnecting in {_backoff}s")
                _url_idx += 1  # rotate to next endpoint on failure
                _backoff = min(_backoff * 2, 60)
            if not self._stop_evt.is_set():
                self._stop_evt.wait(_backoff)

    def _ws_loop(self) -> None:
        log.info(f"  ⛓️  Connecting WS: {self._ws_url}")
        ws = websocket.create_connection(
            self._ws_url, timeout=10, sslopt={"cert_reqs": ssl.CERT_NONE}
        )
        try:
            sub_map = {}  # sub_id → handler_type

            # ── Sub 1: OrderFilled events (push, no HTTP polling) ────────
            ws.send(json.dumps({
                "jsonrpc": "2.0", "id": 1,
                "method": "eth_subscribe",
                "params": ["logs", {
                    "address": _CW_EXCHANGE_ADDRESSES,
                    "topics":  [_CW_ORDER_FILLED_TOPIC],
                }],
            }))
            resp = json.loads(ws.recv())
            if "error" in resp:
                raise RuntimeError(f"eth_subscribe(logs/trades) error: {resp['error']}")
            trade_sub_id = resp["result"]
            sub_map[trade_sub_id] = "trade"
            log.info(f"  ⛓️  Subscribed to OrderFilled logs (sub={trade_sub_id[:16]}…) — zero HTTP polling")

            # ── Sub 2: newHeads (heartbeat + block tracking, no HTTP) ────
            ws.send(json.dumps({
                "jsonrpc": "2.0", "id": 2,
                "method": "eth_subscribe", "params": ["newHeads"],
            }))
            resp = json.loads(ws.recv())
            if "error" in resp:
                raise RuntimeError(f"eth_subscribe(newHeads) error: {resp['error']}")
            heads_sub_id = resp["result"]
            sub_map[heads_sub_id] = "newheads"
            log.info(f"  ⛓️  Subscribed to newHeads heartbeat (sub={heads_sub_id[:16]}…)")

            # ── Gap-fill if reconnecting ─────────────────────────────────
            if self._last_block is not None:
                try:
                    current = self._get_current_block()
                    gap = current - self._last_block
                    if gap > 1:
                        log.info(f"  ⛓️  Gap detected: {gap} blocks — backfilling via HTTP getLogs")
                        self._fill_gap(self._last_block + 1, current)
                except Exception as e:
                    log.warning(f"  ⛓️  Gap-fill failed: {e}")
            elif self._last_block is None:
                try:
                    self._last_block = self._get_current_block() - _CW_STARTUP_LOOKBACK
                    log.info(f"  ⛓️  Starting from block {self._last_block}")
                except Exception as e:
                    log.warning(f"  ⛓️  _get_current_block failed ({e})")

            # Seed the silence-detection cursor so the guard fires correctly
            # from the very first block, even if no trade events ever arrive.
            if self._last_block is not None and self._last_trade_block == 0:
                self._last_trade_block = self._last_block

            ws.settimeout(15.0)

            while not self._stop_evt.is_set():
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    log.warning("  ⛓️  WS timeout — no event in 15s, reconnecting")
                    break

                msg = json.loads(raw)
                if msg.get("method") != "eth_subscription":
                    continue

                sub_id = msg["params"]["subscription"]
                handler_type = sub_map.get(sub_id)
                if not handler_type:
                    continue

                result = msg["params"]["result"]

                if handler_type == "newheads":
                    block_num = int(result.get("number", "0x0"), 16)
                    if self._last_block is None or block_num > self._last_block:
                        self._last_block = block_num
                    # Silent-drop guard: newHeads keeps ticking but the
                    # OrderFilled subscription has died — no trade events for
                    # _CW_TRADE_SILENCE_BLOCKS consecutive blocks.  HTTP-getLogs
                    # the missed range to recover signals without a full reconnect.
                    if (self._last_trade_block > 0
                            and block_num > self._last_trade_block + _CW_TRADE_SILENCE_BLOCKS):
                        _silence_from = self._last_trade_block + 1
                        log.warning(
                            f"  ⛓️  Trade-silence: no OrderFilled events for "
                            f"{block_num - self._last_trade_block} blocks "
                            f"({self._last_trade_block}→{block_num}) — HTTP recovery"
                        )
                        try:
                            self._fill_gap(_silence_from, block_num)
                        except Exception as _sil_e:
                            log.warning(f"  ⛓️  Silence recovery failed: {_sil_e}")
                        # Advance cursor even on failure so we don't re-scan
                        # the same stale window on the next block.
                        self._last_trade_block = block_num
                    continue

                if handler_type == "trade":
                    block_hex = result.get("blockNumber", "0x0")
                    block_num = int(block_hex, 16) if isinstance(block_hex, str) else block_hex
                    if self._last_block is None or block_num > self._last_block:
                        self._last_block = block_num
                    if block_num > self._last_trade_block:
                        self._last_trade_block = block_num
                    self._handle_log(result)

        finally:
            try:
                ws.close()
            except Exception:
                pass

    def _fill_gap(self, from_block: int, to_block: int) -> None:
        """HTTP fallback: fill missed blocks after WS reconnect."""
        if to_block - from_block > _CW_MAX_CATCHUP_BLOCKS:
            log.warning(f"  ⛓️  Gap too large ({to_block - from_block} blocks) — capping to {_CW_MAX_CATCHUP_BLOCKS}")
            from_block = to_block - _CW_MAX_CATCHUP_BLOCKS

        try:
            logs = self._get_logs(from_block, to_block)
        except Exception as e:
            log.warning(f"  ⛓️  Gap-fill getLogs error {from_block}-{to_block}: {e}")
            self._try_rotate_http()
            return

        self._last_block = to_block
        if logs:
            log.info(f"  ⛓️  Gap-fill {from_block}-{to_block}: {len(logs)} OrderFilled events")
            for raw_log in logs:
                self._handle_log(raw_log)

    def _get_current_block(self) -> int:
        r = self._http_sess.post(
            self._http_url,
            json={"jsonrpc": "2.0", "method": "eth_blockNumber", "params": [], "id": 1},
            timeout=8,
        )
        return int(r.json()["result"], 16)

    def _get_logs(self, from_block: int, to_block: int) -> list:
        r = self._http_sess.post(
            self._http_url,
            json={
                "jsonrpc": "2.0", "id": 2, "method": "eth_getLogs",
                "params": [{
                    "fromBlock": hex(from_block),
                    "toBlock":   hex(to_block),
                    "address":   _CW_EXCHANGE_ADDRESSES,
                    "topics":    [_CW_ORDER_FILLED_TOPIC],
                }],
            },
            timeout=8,
        )
        resp = r.json()
        if "error" in resp:
            raise RuntimeError(resp["error"])
        return resp.get("result", [])

    def _try_rotate_http(self) -> None:
        self._http_idx = (self._http_idx + 1) % len(_CW_HTTP_RPCS)
        self._http_url = _CW_HTTP_RPCS[self._http_idx]
        log.warning(f"  ⛓️  HTTP rotating to {self._http_url} (#{self._http_idx}/{len(_CW_HTTP_RPCS)})")

    def _handle_log(self, raw_log: dict) -> None:
        try:
            addr     = raw_log["address"].lower()
            contract = self._contract_std if addr == _CW_EXCHANGE_STANDARD.lower() else self._contract_neg
            evt      = contract.events.OrderFilled().process_log(raw_log)
            args     = evt["args"]
            maker    = args["maker"].lower()
            taker    = args["taker"].lower()

            maker_asset = args["makerAssetId"]
            taker_asset = args["takerAssetId"]
            maker_fill  = args["makerAmountFilled"]
            taker_fill  = args["takerAmountFilled"]
            _raw_tx     = raw_log["transactionHash"]
            tx_hash     = _raw_tx.hex() if hasattr(_raw_tx, "hex") else str(_raw_tx)

            action = None
            if maker in self._whale_set:
                whale = maker
                if maker_asset == 0:
                    action    = "BUY"
                    token_id  = str(taker_asset)
                    price     = maker_fill / taker_fill if taker_fill else 0.0
                    size_usdc = maker_fill / 1e6
                elif taker_asset == 0:
                    action    = "SELL"
                    token_id  = str(maker_asset)
                    price     = taker_fill / maker_fill if maker_fill else 0.0
                    size_usdc = taker_fill / 1e6
            elif taker in self._whale_set:
                whale = taker
                if taker_asset == 0:
                    action    = "BUY"
                    token_id  = str(maker_asset)
                    price     = taker_fill / maker_fill if maker_fill else 0.0
                    size_usdc = taker_fill / 1e6
                elif maker_asset == 0:
                    action    = "SELL"
                    token_id  = str(taker_asset)
                    price     = maker_fill / taker_fill if taker_fill else 0.0
                    size_usdc = maker_fill / 1e6

            if action is None:
                return

            if tx_hash in self._seen_tx:
                return
            self._seen_tx[tx_hash] = None
            if len(self._seen_tx) > 10_000:
                for _ in range(1_000):
                    self._seen_tx.popitem(last=False)

            if not (0.01 < price < 0.99):
                return

            meta         = self._get_market_meta(token_id)
            question     = meta.get("question", f"token:{token_id[:16]}…")
            condition_id = meta.get("condition_id", "")
            whale_info   = self._whale_meta.get(whale, {})

            signal = {
                "chain":         "polymarket",
                "type":          "TRADE",
                "token_id":      token_id,
                "condition_id":  condition_id,
                "outcome":       "YES",
                "direction":     "YES",
                "price":         round(price, 4),
                "question":      question,
                "source_wallet": whale,
                "source_wr":     whale_info.get("avg_roi_pct", whale_info.get("hf_score", 0)),
                "source_wilson": whale_info.get("leaderboard_score", whale_info.get("paisal_score", whale_info.get("hf_score", 0))),
                "size":          round(size_usdc / price, 2) if price else 0,
                "timestamp":     int(time.time()),
                "action":        action,
                "source_name":   whale_info.get("username", whale[:12]),
                "tier":          "proven",
                "wallet":        whale_info.get("username", ""),
                "_source":       "chain",
            }

            log.info(
                f"  ⛓️  Chain signal: {whale[:12]} {action} {question[:45]!r} "
                f"@ {price:.3f}  ${size_usdc:.2f}  tx={tx_hash[:12]}"
            )
            self._out_queue.put(signal)

        except Exception as e:
            log.debug(f"  ⛓️  log decode error: {type(e).__name__}: {e}")

    def _get_market_meta(self, token_id: str) -> dict:
        cached = self._meta_cache.get(token_id)
        if cached:
            return cached
        try:
            r = safe_get(
                f"{_CW_GAMMA_API}/markets",
                params={"clob_token_ids": token_id},
                timeout=3, tag="cw-meta",
            )
            if r and r.ok:
                data = r.json()
                if isinstance(data, list) and data:
                    mkt    = data[0]
                    result = {
                        "question":     mkt.get("question", ""),
                        "condition_id": mkt.get("conditionId", ""),
                    }
                    self._meta_cache[token_id] = result
                    return result
        except Exception as e:
            log.debug(f"  ⛓️  metadata fetch failed: {e}")
        fallback = {"question": f"token:{token_id[:20]}…", "condition_id": ""}
        self._meta_cache[token_id] = fallback
        return fallback


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 1: TOP WALLET SCANNERS
# ═══════════════════════════════════════════════════════════════════════════════

# ─── Polymarket Leaderboard Scanner (FREE, no auth) ──────────────────────────


# ═══════════════════════════════════════════════════════════════════════════════
#  WALLET HISTORY — Persistent cross-scan performance tracking
#  Saved to agents/wallet_history.json, survives restarts.
#  Core idea: a wallet with 60%+ WR across many observed trades is far more
#  reliable than one with 90% WR on 3 trades. Wilson score penalises small samples.
# ═══════════════════════════════════════════════════════════════════════════════

_HISTORY_FILE       = str(_PathCT(__file__).resolve().parent / "wallet_history.json")
_RANKING_FILE       = str(_PathCT(__file__).resolve().parent / "wallet_ranking.json")
_JOURNAL_FILE       = str(_PathCT(__file__).resolve().parent / "copy_trade_journal.jsonl")
_COPY_SCORE_FILE    = str(_PathCT(__file__).resolve().parent / "copy_score.json")
_WILSON_LEADER_FILE = str(_PathCT(__file__).resolve().parent / "wilson_leader.json")
_COPY_GRADUATES_FILE = str(_PathCT(__file__).resolve().parent / "copy_graduates.json")
_WALLET_PERF_FILE   = str(_PathCT(__file__).resolve().parent / "wallet_performance.json")
_DAILY_LOSS_FILE         = str(_PathCT(__file__).resolve().parent / "daily_loss.json")
_CB_SKIPPED_FILE         = str(_PathCT(__file__).resolve().parent / "cb_skipped.json")
_DISCOVER_FEEDBACK_FILE  = str(_PathCT(__file__).resolve().parent / "discover_feedback.jsonl")
_FUNDER_RESOLUTIONS_FILE = str(_PathCT(__file__).resolve().parent / "funder_resolutions.jsonl")
_FUNDER_RES_OFFSET_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "funder_res_offset.json")


def _load_funder_res_offset() -> int:
    try:
        with open(_FUNDER_RES_OFFSET_FILE) as _fro_f:
            return int(json.load(_fro_f).get("offset", 0))
    except Exception:
        return 0


def _save_funder_res_offset(offset: int) -> None:
    try:
        _fro_tmp = _FUNDER_RES_OFFSET_FILE + ".tmp"
        with open(_fro_tmp, "w") as _fro_f:
            json.dump({"offset": offset}, _fro_f)
        os.replace(_fro_tmp, _FUNDER_RES_OFFSET_FILE)
    except Exception:
        pass


_funder_res_offset = _load_funder_res_offset()  # persisted across restarts


def _load_daily_loss(today_iso: str) -> float:
    """Load persisted daily loss for today, returning 0.0 for any other date.

    Bug fix 2026-04-11: circuit breaker was reset on every agent restart because
    stats['daily_loss_usd'] was in-memory only. After a crash the agent forgot
    it was already at -$5.65 today and resumed trading. Now persisted to disk.
    """
    try:
        if os.path.exists(_DAILY_LOSS_FILE):
            with open(_DAILY_LOSS_FILE) as f:
                data = json.load(f)
            if isinstance(data, dict) and data.get("date") == today_iso:
                return float(data.get("loss_usd", 0.0) or 0.0)
    except Exception:
        pass
    return 0.0


def _save_daily_loss(today_iso: str, loss_usd: float) -> None:
    try:
        tmp = _DAILY_LOSS_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"date": today_iso, "loss_usd": round(float(loss_usd), 4)}, f)
        os.replace(tmp, _DAILY_LOSS_FILE)
    except Exception:
        pass


def _load_cb_skipped(max_age: float = 3600.0) -> dict:
    """Load persisted CB-3 skip entries, pruning anything older than max_age.

    Option A (2026-04-15): CB-3 state used to live only in-memory on the copy
    agent, so wilson_chain_discover couldn't see which wallets were blocked and
    kept ranking them near the top. We now persist {addr: set_ts} to disk so the
    discover layer can zero out leaderboard_score for blocked wallets.
    """
    try:
        if not os.path.exists(_CB_SKIPPED_FILE):
            return {}
        with open(_CB_SKIPPED_FILE) as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return {}
        now = time.time()
        return {
            addr: float(ts)
            for addr, ts in data.items()
            if isinstance(ts, (int, float)) and (now - float(ts)) < max_age
        }
    except Exception:
        return {}


def _save_cb_skipped(cb_skipped: dict) -> None:
    """Atomically persist CB-3 skip map to disk."""
    try:
        tmp = _CB_SKIPPED_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump({addr: float(ts) for addr, ts in cb_skipped.items()}, f)
        os.replace(tmp, _CB_SKIPPED_FILE)
    except Exception:
        pass
# Stale wallet addresses (stale=True in wilson_leader.json) — populated by
# _load_wilson_leader(); checked in _cycle_wilson() to zero out their score.
_stale_wallet_addrs: set = set()

# Full per-wallet metadata from wilson_leader.json, keyed by lowercase address.
# Populated by _load_wilson_leader() alongside the scores dict.
# Used by _wallet_cap() so the cap reflects the source wallet's own track record,
# not our copy execution luck.
# Structure: addr → { "hf_score": float, "hf_trades": int }
_wilson_leader_meta: dict = {}


def _get_token_mid(token_id: str) -> float | None:
    """Fetch current mid-price for a token from the CLOB orderbook."""
    try:
        r = safe_get(f"{POLY_HOST}/book", params={"token_id": token_id},
                     timeout=8, tag="book-mid")
        if not r:
            return None
        book = r.json()
        bids = book.get("bids", [])
        asks = book.get("asks", [])
        if bids and asks:
            return (float(bids[0]["price"]) + float(asks[0]["price"])) / 2
        elif bids:
            return float(bids[0]["price"])
        elif asks:
            return float(asks[0]["price"])
    except Exception:
        pass
    return None


# ── Journal index: O(1) fill lookup ──────────────────────────────────────────
# Built once at startup by _build_journal_index(), kept in sync by _append_journal().
# Replaces the old O(n) reversed-scan on every harvest call.
_journal_index: dict = {}  # token_id → fill record (COPY events only)


def _build_journal_index() -> None:
    """Scan journal once at startup to build token_id → fill dict.
    Also marks entries as _resolved=True if a WIN or LOSS already exists for them,
    so startup loss sweep can skip already-journaled outcomes.
    """
    global _journal_index
    _journal_index = {}
    _resolved_tids: set = set()
    try:
        with open(_JOURNAL_FILE) as _jf:
            for _line in _jf:
                try:
                    _d = json.loads(_line)
                    _ev  = _d.get("event", "")
                    _tid = _d.get("token_id", "")
                    if _ev == "COPY" and _tid:
                        _journal_index[_tid] = {
                            "entry_price":  float(_d.get("price", 0) or 0),
                            "entry_usdc":   float(_d.get("size_usdc", 0) or 0),
                            "shares":       float(_d.get("shares", 0) or 0),
                            "market":       str(_d.get("market", "") or "")[:80],
                            "direction":    str(_d.get("direction", "") or ""),
                            "fill_ts":      str(_d.get("ts", "") or ""),
                            "condition_id": str(_d.get("condition_id", "") or ""),
                            "_resolved":    False,
                        }
                    elif _ev in ("WIN", "LOSS") and _tid:
                        _resolved_tids.add(_tid)
                except Exception:
                    continue
    except (FileNotFoundError, IOError):
        pass
    # Mark resolved entries
    for _tid in _resolved_tids:
        if _tid in _journal_index:
            _journal_index[_tid]["_resolved"] = True
    log.debug(f"  Journal index built: {len(_journal_index)} COPY entries, {len(_resolved_tids)} resolved")


def _lookup_fill_from_journal(token_id: str) -> dict:
    """O(1) lookup from in-memory journal index (built at startup, updated on each fill)."""
    if not token_id:
        return {}
    return _journal_index.get(token_id, {})


def _load_wallet_history() -> dict:
    """Load persisted wallet history from disk."""
    try:
        if os.path.exists(_HISTORY_FILE):
            with open(_HISTORY_FILE, "r") as f:
                return json.load(f)
    except Exception:
        pass
    return {}


def _save_wallet_history(history: dict) -> None:
    """Persist wallet history to disk atomically."""
    try:
        tmp = _HISTORY_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(history, f, indent=2)
        os.replace(tmp, _HISTORY_FILE)
    except Exception as e:
        log.warning(f"  Failed to save wallet history: {e}")


def _load_wallet_performance() -> dict:
    """Load persisted wallet_performance from disk (fills, net_pnl, consecutive_losses)."""
    try:
        with open(_WALLET_PERF_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def _save_wallet_performance(perf: dict) -> None:
    """Persist wallet_performance to disk atomically after every fill and harvest."""
    try:
        tmp = _WALLET_PERF_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(perf, f, indent=2)
        os.replace(tmp, _WALLET_PERF_FILE)
    except Exception as e:
        log.warning(f"  Failed to save wallet_performance: {e}")


def _append_journal(record: dict) -> None:
    """Append a structured JSONL record to the copy-trade journal.
    Also keeps the in-memory journal index in sync for O(1) harvest lookups.
    """
    try:
        _rotate_if_needed(_JOURNAL_FILE)
        record.setdefault("ts", datetime.now(timezone.utc).isoformat())
        with open(_JOURNAL_FILE, "a") as f:
            f.write(json.dumps(record) + "\n")
            f.flush()
            os.fsync(f.fileno())  # ensure record hits disk before returning
        # Keep index in sync — only COPY events are looked up at harvest time
        if record.get("event") == "COPY" and record.get("token_id"):
            _journal_index[record["token_id"]] = {
                "entry_price":  float(record.get("price", 0) or 0),
                "entry_usdc":   float(record.get("size_usdc", 0) or 0),
                "shares":       float(record.get("shares", 0) or 0),
                "market":       str(record.get("market", "") or "")[:80],
                "direction":    str(record.get("direction", "") or ""),
                "fill_ts":      str(record.get("ts", "") or ""),
                "condition_id": str(record.get("condition_id", "") or ""),
                "_resolved":    False,
            }
        # Mark resolved when WIN/LOSS is recorded — keeps dedup consistent
        # between same-session checks (via _journal_index) and startup rebuild.
        elif record.get("event") in ("WIN", "LOSS") and record.get("token_id"):
            _tid = record["token_id"]
            if _tid in _journal_index:
                _journal_index[_tid]["_resolved"] = True
    except Exception as e:
        log.warning(f"  Failed to write journal entry: {e}")



def _write_discover_feedback(source_wallet: str, condition_id: str,
                              token_id: str, price: float, shares: float,
                              size_usdc: float, result: str) -> None:
    """Write a WIN/LOSS outcome to discover_feedback.jsonl so the discover daemon
    can backfill wallet scores when its own WebSocket missed the on-chain trade.
    Only writes for resolution-based outcomes (not SL exits).
    """
    if not source_wallet or not condition_id or not token_id:
        return
    if result not in ("WIN", "LOSS"):
        return
    try:
        _rotate_if_needed(_DISCOVER_FEEDBACK_FILE)  # prevent unbounded growth
        entry = {
            "source_wallet": source_wallet,
            "condition_id":  condition_id,
            "token_id":      token_id,   # the token the source wallet bought
            "price":         round(price, 4),
            "shares":        round(shares, 4),
            "size_usdc":     round(size_usdc, 4),
            "result":        result,
            "ts":            time.time(),
        }
        with open(_DISCOVER_FEEDBACK_FILE, "a") as _fb:
            _fb.write(json.dumps(entry) + "\n")
    except Exception as _e:
        log.debug(f"  discover_feedback write error: {_e}")


# == COPY SCORE: Wilson score on OUR copy outcomes per source wallet ==
COPY_SCORE_MIN_RESOLVED = 5     # copies needed before blending into ranking
COPY_SCORE_MAX_WEIGHT   = 0.50  # max 50% weight given to copy score

def _load_copy_scores() -> dict:
    """Load per-source-wallet copy outcome scores from disk."""
    try:
        if os.path.exists(_COPY_SCORE_FILE):
            with open(_COPY_SCORE_FILE) as f:
                data = json.load(f)
            return data.get("scores", {})
    except Exception:
        pass
    return {}

def _save_copy_scores(scores: dict) -> None:
    """Atomically persist copy scores to disk."""
    try:
        tmp = _COPY_SCORE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"generated_at": datetime.now(timezone.utc).isoformat(),
                       "scores": scores}, f, indent=2)
        os.replace(tmp, _COPY_SCORE_FILE)
    except Exception as e:
        log.warning(f"  Failed to save copy scores: {e}")

def _copy_wilson_score(copy_entry: dict) -> float:
    """Wilson score on OUR copy outcomes (lifetime, not windowed).
    Uses all recorded copy outcomes from wilson_leader.json (chain-sourced)."""
    wins  = copy_entry.get("copy_wins", 0)
    total = copy_entry.get("copy_resolved", 0)
    return _wilson_score(wins, total)

def _record_copy_outcome(
        addr: str, name: str, won: bool, pnl: float,
        copy_scores: dict,
        token_id: str = "", market: str = "", direction: str = "",
        entry_price: float = 0.0, entry_usdc: float = 0.0,
        exit_value: float = 0.0) -> None:
    """Record a resolved copy outcome and recompute copy Wilson for that wallet."""
    if not addr:
        return
    key = addr.lower()
    # Phase 1 event-log mirror — emit BEFORE any state mutation so the event
    # captures the raw outcome regardless of downstream bookkeeping success.
    # R16: _evlog_emit handles its own exception logging, so no outer try/except.
    _evlog_emit(
        "copy_resolved",
        wallet=key,
        condition_id="",
        won=bool(won),
        pnl=round(float(pnl), 4),
        entry_usdc=round(float(entry_usdc), 4),
        entry_price=round(float(entry_price), 4),
        exit_value=round(float(exit_value), 4),
        roi=round(float(pnl) / float(entry_usdc), 4) if entry_usdc > 0 else 0.0,
        token_id=token_id[:24] if token_id else "",
        market=market[:60] if market else "",
        direction=direction,
        name=name or "",
    )
    if key not in copy_scores:
        copy_scores[key] = {
            "addr": addr, "name": name,
            "copy_wins": 0, "copy_losses": 0, "copy_resolved": 0,
            "copy_pnl": 0.0, "copy_wilson": 0.0,
            "total_invested": 0.0, "total_returned": 0.0,
            "recent_copy_outcomes": [],
        }
    e = copy_scores[key]
    if name and not name.startswith("0x"):
        e["name"] = name
    e["copy_wins"]      += int(won)
    e["copy_losses"]    += int(not won)
    e["copy_resolved"]  += 1
    e["copy_pnl"]        = round(e["copy_pnl"] + pnl, 4)
    # Aggregate cost/return tracking
    if entry_usdc > 0:
        e["total_invested"] = round(e.get("total_invested", 0.0) + entry_usdc, 4)
    if exit_value > 0 or won:
        e["total_returned"] = round(e.get("total_returned", 0.0) + exit_value, 4)
    # Per-outcome record
    roi = round(pnl / entry_usdc, 4) if entry_usdc > 0 else 0.0
    outcome_rec = {
        "ts":          datetime.now(timezone.utc).isoformat(),
        "win":         int(won),
        "pnl":         round(pnl, 4),
        "roi":         roi,
        "entry_price": round(entry_price, 4),
        "entry_usdc":  round(entry_usdc, 4),
        "exit_value":  round(exit_value, 4),
        "market":      market[:60] if market else "",
        "direction":   direction,
        "token_id":    token_id[:24] if token_id else "",
    }
    e["recent_copy_outcomes"].append(outcome_rec)
    if len(e["recent_copy_outcomes"]) > WILSON_MAX_OUTCOMES:
        e["recent_copy_outcomes"] = e["recent_copy_outcomes"][-WILSON_MAX_OUTCOMES:]
    e["copy_wilson"]  = _copy_wilson_score(e)
    e["last_updated"] = datetime.now(timezone.utc).isoformat()
    # Derived aggregates
    total_inv = e.get("total_invested", 0.0)
    total_ret = e.get("total_returned", 0.0)
    e["avg_roi_pct"] = round((total_ret - total_inv) / total_inv * 100, 2) if total_inv > 0 else 0.0

    # ── 2-consecutive-loss cooldown ──────────────────────────────────────────
    # Track streak independently of copy_losses (which is lifetime).
    # Cooldown expires purely by time — no win can lift it early.
    # The streak resets on a win so the NEXT pair of losses starts fresh.
    COOLDOWN_SEC        = 7200   # 2 hours
    COOLDOWN_LOSS_COUNT = 2      # consecutive losses before cooldown
    if won:
        e["consec_loss_streak"] = 0   # reset streak (but do NOT clear cooldown_until)
    else:
        e["consec_loss_streak"] = e.get("consec_loss_streak", 0) + 1
        if e["consec_loss_streak"] >= COOLDOWN_LOSS_COUNT:
            e["cooldown_until"] = time.time() + COOLDOWN_SEC
            _until_str = datetime.fromtimestamp(e["cooldown_until"], tz=timezone.utc).strftime("%H:%M UTC")
            log.warning(
                f"  ⏱ COOLDOWN: {e['name'][:22]} — "
                f"{e['consec_loss_streak']} consecutive losses — "
                f"removed from leaderboard until {_until_str}"
            )
    # ────────────────────────────────────────────────────────────────────────

    label = "WIN " if won else "LOSS"
    log.info(
        f"  [CopyScore] {e['name'][:22]}  "
        f"{e['copy_wins']}W/{e['copy_losses']}L  "
        f"copy_wilson={e['copy_wilson']:.3f}  pnl=${e['copy_pnl']:+.2f}  "
        f"roi_avg={e.get('avg_roi_pct',0):+.1f}%  "
        f"[{label} entry=${entry_usdc:.2f}@{entry_price:.3f} exit=${exit_value:.2f}]"
    )
    # Persist immediately so crashes between outcomes and end-of-harvest save
    # cannot drop loss records. Without this, the journal rebuild at startup
    # only rehydrates wallet_performance.consecutive_losses — copy_scores stays
    # stale, leaving soft_copy_block blind to recent losses.
    # (Observed 2026-04-11: durrrrrrrr journal had 5W/5L but copy_score had 5W/0L.)
    try:
        _save_copy_scores(copy_scores)
    except Exception as _sce:
        log.debug(f"  copy_scores persist failed: {_sce}")


# ── Journal replay: single-pass projection for crash recovery ────────────────
# Replaces three independent file scans at startup (_build_journal_index,
# consecutive_losses rebuild, copy_scores rebuild) with one forward walk that
# builds a JournalProjection. Four pure reducers apply the projection to the
# in-memory structures (_journal_index, position_source, wallet_performance,
# copy_scores). Reducers are idempotent — applying twice is a no-op.
#
# Fixes three drift bugs previously documented in the code:
#   (1) durrrrrrrr 5W/5L (journal) vs 5W/0L (copy_score.json) on 2026-04-11 —
#       caused by copy_scores and consecutive_losses scanning the same file
#       independently and reaching different conclusions.
#   (2) position_source rebuild reading wallet_addr from _journal_index, which
#       _build_journal_index never populated with that field — latent no-op.
#       The projection captures wallet_addr at scan time, so the reducer works.
#   (3) consec_loss_streak rebuild depending on _jw_outcomes being built by
#       the copy_scores try-block — hidden coupling that broke silently if the
#       first try fired before _jw_outcomes was populated.

from dataclasses import dataclass as _replay_dataclass, field as _replay_field


@_replay_dataclass
class JournalProjection:
    """Snapshot of the copy-trade journal produced by a single forward walk.

    All five startup rebuild paths read from this object, guaranteeing they
    cannot disagree about what the journal says.

    Attributes:
        fills: token_id → COPY fill record (entry_price, entry_usdc, shares,
            market, direction, fill_ts, condition_id, wallet_addr, _resolved).
            Shape matches the module-level ``_journal_index``, plus the
            ``wallet_addr`` field that was missing in the old index.
        resolved_tokens: token_ids with a WIN or LOSS settlement.
        outcomes_by_wallet: wallet_addr → list of outcome dicts, sorted
            ascending by timestamp. Each outcome: {ts, win, pnl, roi,
            entry_price, entry_usdc, exit_value, market, direction, token_id}.
        wallet_totals: wallet_addr → aggregate stats
            {wins, losses, pnl, invested, returned, name}.
    """
    fills:              dict = _replay_field(default_factory=dict)
    resolved_tokens:    set  = _replay_field(default_factory=set)
    outcomes_by_wallet: dict = _replay_field(default_factory=dict)
    wallet_totals:      dict = _replay_field(default_factory=dict)


def replay_journal(journal_path: str = _JOURNAL_FILE) -> JournalProjection:
    """Single-pass replay of the copy-trade journal.

    Walks the JSONL journal once and produces a JournalProjection. Replaces
    the three separate file scans previously performed at startup by
    _build_journal_index(), the consecutive_losses block, and the copy_scores
    block.

    Args:
        journal_path: Path to the JSONL journal. Missing/empty → empty
            projection (safe to apply — all reducers become no-ops).

    Returns:
        JournalProjection. Consumers must treat it as immutable.

    Raises:
        Never. IOError, FileNotFoundError, and json.JSONDecodeError are logged
        and skipped, matching the tolerance semantics of the blocks replaced.
    """
    from collections import defaultdict as _replay_dd

    _wallet_totals = _replay_dd(lambda: {
        "wins": 0, "losses": 0,
        "pnl": 0.0, "invested": 0.0, "returned": 0.0,
        "name": "",
    })
    _outcomes = _replay_dd(list)
    _seen     = _replay_dd(set)   # (addr → {token_id}) dedup for WIN/LOSS

    proj = JournalProjection()

    try:
        _jf = open(journal_path)
    except (FileNotFoundError, IOError):
        log.debug("  replay_journal: journal missing — empty projection")
        return proj

    try:
        for line in _jf:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue

            ev  = rec.get("event", "")
            tid = rec.get("token_id", "") or ""

            if ev == "COPY" and tid:
                proj.fills[tid] = {
                    "entry_price":  float(rec.get("price", 0) or 0),
                    "entry_usdc":   float(rec.get("size_usdc", 0) or 0),
                    "shares":       float(rec.get("shares", 0) or 0),
                    "market":       str(rec.get("market", "") or "")[:80],
                    "direction":    str(rec.get("direction", "") or ""),
                    "fill_ts":      str(rec.get("ts", "") or ""),
                    "condition_id": str(rec.get("condition_id", "") or ""),
                    "wallet_addr":  (rec.get("wallet_addr")
                                     or rec.get("source_wallet") or "").lower(),
                    "_resolved":    False,
                }
                continue

            if ev in ("WIN", "LOSS"):
                if tid:
                    proj.resolved_tokens.add(tid)
                addr = (rec.get("source_wallet")
                        or rec.get("wallet_addr") or "").lower()
                if not addr:
                    continue
                # Dedup (wallet, token_id) — the closed-pos loss sweep and the
                # worthless-position path can re-record the same settlement.
                if tid:
                    if tid in _seen[addr]:
                        continue
                    _seen[addr].add(tid)

                won = (ev == "WIN")
                pnl = float(rec.get("pnl", 0) or 0)
                eu  = float(rec.get("entry_usdc", 0) or 0)
                xv  = float(rec.get("exit_value", 0) or 0)
                ep  = float(rec.get("entry_price", 0) or 0)
                mk  = (rec.get("market", "") or "")[:60]
                di  = rec.get("direction", "") or ""
                ts  = rec.get("ts") or rec.get("timestamp") or ""

                t = _wallet_totals[addr]
                if won:
                    t["wins"] += 1
                else:
                    t["losses"] += 1
                t["pnl"] += pnl
                if eu > 0:
                    t["invested"] += eu
                if xv > 0 or won:
                    t["returned"] += xv
                nm = rec.get("source_name") or ""
                if nm and not nm.startswith("0x"):
                    t["name"] = nm

                roi = round(pnl / eu, 4) if eu > 0 else 0.0
                _outcomes[addr].append({
                    "ts": ts, "win": int(won),
                    "pnl": round(pnl, 4), "roi": roi,
                    "entry_price": round(ep, 4),
                    "entry_usdc":  round(eu, 4),
                    "exit_value":  round(xv, 4),
                    "market":      mk, "direction": di,
                    "token_id":    tid[:24] if tid else "",
                })
    finally:
        _jf.close()

    # Mark resolved fills — matches _build_journal_index() semantics.
    for tid in proj.resolved_tokens:
        if tid in proj.fills:
            proj.fills[tid]["_resolved"] = True

    # Sort ascending so trailing-streak computation is order-correct.
    for addr in _outcomes:
        _outcomes[addr].sort(key=lambda x: x.get("ts", ""))

    proj.outcomes_by_wallet = dict(_outcomes)
    proj.wallet_totals      = dict(_wallet_totals)

    log.info(
        f"  🔄 Journal replayed: {len(proj.fills)} fills "
        f"({len(proj.resolved_tokens)} resolved), "
        f"{len(proj.wallet_totals)} wallets with outcomes"
    )
    return proj


def _apply_projection_to_journal_index(proj: JournalProjection) -> None:
    """Replace the module-level ``_journal_index`` with projection fills.

    Args:
        proj: JournalProjection from replay_journal().
    """
    global _journal_index
    _journal_index = proj.fills


def _apply_projection_to_position_source(
    proj: JournalProjection, position_source: dict,
) -> int:
    """Restore position_source entries for unresolved COPY fills.

    For any COPY fill not yet resolved to WIN/LOSS and not already in
    position_source, set ``position_source[token_id] = wallet_addr``. This is
    the crash-recovery path for when the agent dies between a fill and the
    next periodic position_source save.

    Args:
        proj: JournalProjection from replay_journal().
        position_source: mutated in-place.

    Returns:
        Number of entries added.
    """
    added = 0
    for tid, fill in proj.fills.items():
        if fill.get("_resolved"):
            continue
        if tid in position_source:
            continue
        src = fill.get("wallet_addr") or ""
        if src:
            position_source[tid] = src
            added += 1
    return added


def _apply_projection_to_wallet_performance(
    proj: JournalProjection, wallet_performance: dict,
) -> int:
    """Restore consecutive_losses from trailing-loss streak per wallet.

    Walks the per-wallet outcome history (already sorted ascending) from the
    end until a WIN is encountered, counting the trailing LOSS run. Only
    raises ``wallet_performance[addr]["consecutive_losses"]`` — never lowers.

    Args:
        proj: JournalProjection from replay_journal().
        wallet_performance: mutated in-place.

    Returns:
        Number of wallets whose streak was updated.
    """
    updated = 0
    for addr, outs in proj.outcomes_by_wallet.items():
        streak = 0
        for oc in reversed(outs):
            if oc.get("win") == 0:
                streak += 1
            else:
                break
        if streak == 0:
            continue
        entry = wallet_performance.setdefault(addr, {
            "fills": 0, "net_pnl": 0.0, "username": "",
            "last_fill_ts": "", "consecutive_losses": 0,
        })
        existing = entry.get("consecutive_losses", 0) or 0
        if streak > existing:
            entry["consecutive_losses"] = streak
            updated += 1
    return updated


def _apply_projection_to_copy_scores(
    proj: JournalProjection, copy_scores: dict,
) -> int:
    """Reconcile copy_scores with journal-derived wallet totals.

    Only overwrites a wallet entry when the journal has strictly more
    resolved outcomes than the on-disk entry — protects older disk records
    from rotated-away journal windows. Preserves existing
    ``consec_loss_streak`` and ``cooldown_until`` fields (owned by the
    cooldown reducer, not this one).

    Args:
        proj: JournalProjection from replay_journal().
        copy_scores: mutated in-place.

    Returns:
        Number of wallets rebuilt.
    """
    rebuilt = 0
    for addr, totals in proj.wallet_totals.items():
        jw, jl = totals["wins"], totals["losses"]
        jr = jw + jl
        existing = copy_scores.get(addr, {})
        ew = existing.get("copy_wins", 0)
        el = existing.get("copy_losses", 0)
        if jr <= (ew + el):
            continue

        outs = proj.outcomes_by_wallet.get(addr, [])
        if len(outs) > WILSON_MAX_OUTCOMES:
            outs = outs[-WILSON_MAX_OUTCOMES:]

        tinv = round(totals["invested"], 4)
        tret = round(totals["returned"], 4)
        avgr = round((tret - tinv) / tinv * 100, 2) if tinv > 0 else 0.0
        nm   = existing.get("name") or totals.get("name") or addr[:12]

        entry = {
            "addr":                 existing.get("addr", addr),
            "name":                 nm,
            "copy_wins":            jw,
            "copy_losses":          jl,
            "copy_resolved":        jr,
            "copy_pnl":             round(totals["pnl"], 4),
            "total_invested":       tinv,
            "total_returned":       tret,
            "avg_roi_pct":          avgr,
            "recent_copy_outcomes": outs,
            "last_updated":         datetime.now(timezone.utc).isoformat(),
        }
        # Preserve cooldown fields — they belong to the cooldown reducer.
        for _k in ("consec_loss_streak", "cooldown_until"):
            if _k in existing:
                entry[_k] = existing[_k]
        entry["copy_wilson"] = _copy_wilson_score(entry)
        copy_scores[addr] = entry
        rebuilt += 1
        log.info(
            f"  🔄 Rebuilt copy_scores for {nm[:18]}: "
            f"{ew}W/{el}L → {jw}W/{jl}L from journal"
        )
    return rebuilt


def _apply_projection_to_cooldowns(
    proj: JournalProjection, copy_scores: dict,
    cooldown_sec: int = 7200, cooldown_loss_count: int = 2,
) -> int:
    """Raise consec_loss_streak / cooldown_until for trailing losses.

    Only sets a cooldown when the journal-derived streak is strictly greater
    than the on-disk streak AND the disk cooldown has already expired. Never
    lowers or clears.

    Args:
        proj: JournalProjection from replay_journal().
        copy_scores: mutated in-place.
        cooldown_sec: cooldown duration in seconds (default 7200 / 2h — must
            match _record_copy_outcome).
        cooldown_loss_count: minimum streak to trigger cooldown (default 2).

    Returns:
        Number of wallets whose cooldown was freshly set.
    """
    now       = time.time()
    set_count = 0
    for addr, outs in proj.outcomes_by_wallet.items():
        if not outs or addr not in copy_scores:
            continue
        streak = 0
        for oc in reversed(outs):
            if oc.get("win") == 0:
                streak += 1
            else:
                break
        if streak == 0:
            continue
        entry = copy_scores[addr]
        disk_streak   = entry.get("consec_loss_streak", 0)
        disk_cooldown = entry.get("cooldown_until", 0.0)
        if streak > disk_streak:
            entry["consec_loss_streak"] = streak
            if streak >= cooldown_loss_count and disk_cooldown <= now:
                entry["cooldown_until"] = now + cooldown_sec
                nm = entry.get("name", addr[:12])
                log.warning(
                    f"  🔄 Rebuilt cooldown for {nm[:18]}: "
                    f"streak {disk_streak}→{streak}, cooldown 2h"
                )
                set_count += 1
    return set_count


def _load_wilson_leader() -> dict:
    """
    Load Wilson Scores from wilson_chain_discover.py output (wilson_leader.json).
    Returns a dict keyed by lowercase address → hf_score score.
    No freshness check — the watchlist is now refreshed immediately after every
    Wilson scan, so the file is always current when this is called.
    """
    try:
        if not os.path.exists(_WILSON_LEADER_FILE):
            return {}
        with open(_WILSON_LEADER_FILE) as f:
            data = json.load(f)
        scores = {}
        _wilson_leader_meta.clear()
        for entry in data.get("ranked", []):   # sorted by leaderboard_score best→worst
            addr = (entry.get("addr") or "").lower()
            if not addr:
                continue
            # sd_score is the Wilson score written by chain discovery (hf_score was legacy)
            ws = float(entry.get("sd_score") or entry.get("hf_score") or 0.0)
            scores[addr] = ws
            _wilson_leader_meta[addr] = {
                "hf_score":      ws,
                "hf_trades":     int(entry.get("total") or entry.get("hf_trades") or 0),
                "avg_roi_pct":   float(entry.get("avg_roi_pct", 0.0)),
                "total_pnl":     float(entry.get("total_pnl", 0.0)),
                "leaderboard_score":  float(entry.get("leaderboard_score") or entry.get("paisal_score") or ws),
            }
        if scores:
            leader = data.get("leader", {})
            log.info(f"  📊 wilson_leader.json loaded — "
                     f"leader: {leader.get('name','?')}  "
                     f"Wilson={leader.get('sd_score', leader.get('hf_score', 0)):.3f}  "
                     f"({len(scores)} wallets scored)")
        return scores
    except Exception as e:
        log.debug(f"  _load_wilson_leader failed: {e}")
        return {}


# ── R9: Copy Graduates sticky list ─────────────────────────────────────────────
# Graduates are copy-proven wallets the scorer has pinned so they survive
# leaderboard churn. We read copy_graduates.json and return a list of wallet
# dicts shaped like the ones WatchlistManager builds from wilson_leader.json.

def _load_copy_graduates() -> list[dict]:
    """Load copy_graduates.json into watchlist-ready wallet dicts.

    Returns a list. Each entry gets tier='copy_graduate' so downstream rules
    can treat them differently from Wilson leaders (e.g. UI, sizing). Empty
    list on any failure — graduates are additive; never block the normal
    leader-path on a bad file.
    """
    try:
        if not os.path.exists(_COPY_GRADUATES_FILE):
            return []
        with open(_COPY_GRADUATES_FILE) as f:
            data = json.load(f)
    except Exception as e:
        log.debug(f"  _load_copy_graduates failed: {e}")
        return []

    out: list[dict] = []
    for g in data.get("graduates", []):
        addr = (g.get("addr") or "").lower()
        if not addr:
            continue
        realized_roi = float(g.get("realized_roi_pct") or 0.0)
        rolling_roi  = float(g.get("rolling_roi_pct") or 0.0)
        copy_wilson  = float(g.get("copy_wilson") or 0.0)
        out.append({
            "address":             addr,
            "username":            g.get("name") or addr[:12],
            "wilson_score":        copy_wilson,
            # Fallback leaderboard score from realized copy ROI, scaled so it
            # slots in cleanly with leaderboard scores in the 0.5–3.0 range.
            # A graduate rejoins the watchlist by virtue of being a graduate,
            # not by winning rank sorts — this just gives a sensible order.
            "leaderboard_score":   max(0.1, min(3.0, 0.5 + realized_roi / 20.0)),
            "win_rate":            0.5,
            "chain":               "polymarket",
            "tier":                "copy_graduate",
            "graduate":            True,
            "realized_roi_pct":    realized_roi,
            "rolling_roi_pct":     rolling_roi,
            "copy_pnl":            float(g.get("copy_pnl") or 0.0),
            "copy_resolved":       int(g.get("copy_resolved") or 0),
            "rolling_n":           int(g.get("rolling_n") or 0),
            "cumulative_wins":     int(g.get("copy_wins") or 0),
            "cumulative_resolved": int(g.get("copy_resolved") or 0),
        })
    return out


# ── Wilson Score ───────────────────────────────────────────────────────────────

def _wilson_score(wins: int, total: int, z: float = 1.96) -> float:
    """
    Lower bound of the Wilson score confidence interval (95% by default).
    Naturally discounts small samples — 5/5 scores lower than 90/100.
    Returns 0.0 if total == 0.
    """
    if total == 0:
        return 0.0
    p = wins / total
    z2 = z * z
    denom = 1.0 + z2 / total
    centre = p + z2 / (2 * total)
    margin = z * math.sqrt((p * (1.0 - p) + z2 / (4 * total)) / total)
    return max(0.0, (centre - margin) / denom)


def _wallet_wilson_lifetime(history_entry: dict) -> float:
    """
    Compute Wilson Score for this wallet using ALL recorded outcomes (lifetime).
    Returns 0.0 if the wallet hasn't met the lifetime resolved-trade floor
    (WILSON_MIN_RESOLVED). Scoring sourced from wilson_chain_discover.py.
    """
    if history_entry.get("cum_resolved", 0) < WILSON_MIN_RESOLVED:
        return 0.0

    outcomes = history_entry.get("recent_outcomes", [])
    wins  = sum(1 for o in outcomes if o.get("win") == 1)
    total = len(outcomes)

    return _wilson_score(wins, total)


def _wallet_wilson_decayed(history_entry: dict) -> float:
    """
    Wilson Score with exponential time decay.
    score × 0.5^(age_hours / WILSON_DECAY_HALF_LIFE_HOURS)
    A wallet last seen 2h ago (one half-life) has its score halved.
    Active wallets (last_seen = now) retain full score.
    """
    ws = _wallet_wilson_lifetime(history_entry)
    if ws == 0.0:
        return 0.0
    last_seen = history_entry.get("last_seen", "")
    if not last_seen:
        return ws
    try:
        ls = datetime.fromisoformat(last_seen.replace("Z", "+00:00"))
        age_hours = (datetime.now(timezone.utc) - ls).total_seconds() / 3600
    except Exception:
        return ws
    decay = 0.5 ** (age_hours / WILSON_DECAY_HALF_LIFE_HOURS)
    return round(ws * decay, 4)


def _update_wallet_history(history: dict, addr: str, scan_result: dict) -> dict:
    """
    Merge a single scan's result into the wallet's cumulative history.
    We update running totals so each scan adds evidence, not replaces it.
    """
    now = datetime.now(timezone.utc).isoformat()
    addr = addr.lower()

    if addr not in history:
        history[addr] = {
            "username":        scan_result.get("username", addr[:16]),
            "first_seen":      now,
            "last_seen":       now,
            "scan_count":      0,
            "cum_wins":        0,
            "cum_resolved":    0,
            "cum_live_tx":     0,
            "recent_outcomes": [],   # [{ts, win}] — rolling window for Wilson Score
        }

    h = history[addr]
    wins     = scan_result.get("wins", 0)
    resolved = scan_result.get("resolved_n", 0)
    live_tx  = scan_result.get("trades", 0)

    # Update username if we got a real one (not a raw address)
    name = scan_result.get("username", "")
    if name and not name.startswith("0x"):
        h["username"] = name

    h["last_seen"]    = now
    h["scan_count"]  += 1

    # Cumulative lifetime totals — track MAX to avoid double-counting
    # (resolved positions disappear from the snapshot after redemption)
    prev_resolved = h["cum_resolved"]
    h["cum_wins"]     = max(h["cum_wins"], wins)
    h["cum_resolved"] = max(h["cum_resolved"], resolved)
    h["cum_live_tx"] += live_tx

    # Rolling outcomes — append any newly resolved trades since last scan
    new_resolved = h["cum_resolved"] - prev_resolved
    if new_resolved > 0:
        prev_wins = h["cum_wins"] - (wins - h.get("_last_wins", 0))
        new_wins  = h["cum_wins"] - max(prev_wins, 0)
        for i in range(new_resolved):
            h["recent_outcomes"].append({
                "ts":  now,
                "win": 1 if i < new_wins else 0,
            })
        # Keep capped to avoid unbounded growth
        if len(h["recent_outcomes"]) > WILSON_MAX_OUTCOMES:
            h["recent_outcomes"] = h["recent_outcomes"][-WILSON_MAX_OUTCOMES:]
    h["_last_wins"] = wins

    return history



# ═══════════════════════════════════════════════════════════════════════════════
#  Wallet discovery — wilson_chain_discover.py (persistent daemon) owns the pool.
# ═══════════════════════════════════════════════════════════════════════════════

HARVEST_INTERVAL = 900   # harvest resolved positions every 15 min
_session_redeemed_tokens: set = set()  # prevent re-redeeming same token in one session
_session_redeemed_conditions: set = set()  # shared across harvest + redeem
_session_counted_losses: set = set()  # prevent double-counting expired-worthless positions

# ── Safe execTransaction redemption helper ──────────────────────────────────
_SAFE_ABI = [
    {"inputs":[],"name":"nonce","outputs":[{"name":"","type":"uint256"}],"stateMutability":"view","type":"function"},
    {"inputs":[{"name":"to","type":"address"},{"name":"value","type":"uint256"},{"name":"data","type":"bytes"},
     {"name":"operation","type":"uint8"},{"name":"safeTxGas","type":"uint256"},{"name":"baseGas","type":"uint256"},
     {"name":"gasPrice","type":"uint256"},{"name":"gasToken","type":"address"},
     {"name":"refundReceiver","type":"address"},{"name":"signatures","type":"bytes"}],
     "name":"execTransaction","outputs":[{"name":"success","type":"bool"}],"stateMutability":"payable","type":"function"},
    {"inputs":[{"name":"to","type":"address"},{"name":"value","type":"uint256"},{"name":"data","type":"bytes"},
     {"name":"operation","type":"uint8"},{"name":"safeTxGas","type":"uint256"},{"name":"baseGas","type":"uint256"},
     {"name":"gasPrice","type":"uint256"},{"name":"gasToken","type":"address"},
     {"name":"refundReceiver","type":"address"},{"name":"_nonce","type":"uint256"}],
     "name":"getTransactionHash","outputs":[{"name":"","type":"bytes32"}],"stateMutability":"view","type":"function"},
]
_CTF_ADDRESS  = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
_USDC_ADDRESS = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
_ZERO_ADDR    = "0x0000000000000000000000000000000000000000"
_POLYGON_RPCS = [
    "https://polygon-rpc.com",
    "https://rpc-mainnet.matic.quiknode.pro",
    "https://1rpc.io/matic",
]

def _polygon_reachable() -> bool:
    """Fast DNS check — returns False immediately if Polygon RPCs are unreachable.
    Prevents the main loop from stalling on 30s retry chains when DNS is down."""
    import socket
    try:
        socket.setdefaulttimeout(2)
        socket.getaddrinfo("polygon-rpc.com", 443)
        return True
    except Exception:
        return False
    finally:
        socket.setdefaulttimeout(None)


def _redeem_via_safe(condition_id: str) -> dict:
    """
    Redeem a resolved position by calling CTF.redeemPositions through the
    Gnosis Safe's execTransaction.  Returns {"tx": "0x...", "status": 1}
    or raises on failure.
    """
    if not _polygon_reachable():
        raise RuntimeError("Polygon RPC unreachable (DNS) — skipping redeem")
    from web3 import Web3 as _W3
    from eth_account import Account as _Acct
    from eth_abi import encode as _abi_encode
    from eth_utils import to_checksum_address as _csa, to_bytes as _tb, keccak as _keccak

    # Connect to Polygon
    _w3 = None
    for _rpc in _POLYGON_RPCS:
        try:
            _c = _W3(_W3.HTTPProvider(_rpc, request_kwargs={"timeout": 10}))
            if _c.is_connected():
                _w3 = _c
                break
        except Exception:
            continue
    if not _w3:
        raise RuntimeError("No Polygon RPC available")

    _acct = _Acct.from_key(POLYMARKET_PRIVATE_KEY)
    _safe = _w3.eth.contract(address=_csa(POLYMARKET_FUNDER), abi=_SAFE_ABI)

    # Build inner redeemPositions calldata
    _cid_hex = condition_id if condition_id.startswith("0x") else "0x" + condition_id
    _cid_bytes = _tb(hexstr=_cid_hex).rjust(32, b"\x00")
    _redeem_sel = _keccak(text="redeemPositions(address,bytes32,bytes32,uint256[])")[:4]
    _inner = _redeem_sel + _abi_encode(
        ["address", "bytes32", "bytes32", "uint256[]"],
        [_csa(_USDC_ADDRESS), b"\x00" * 32, _cid_bytes, [1, 2]],
    )

    # Get Safe nonce & compute tx hash
    _safe_nonce = _safe.functions.nonce().call()
    _safe_tx_hash = _safe.functions.getTransactionHash(
        _csa(_CTF_ADDRESS), 0, _inner, 0, 0, 0, 0,
        _ZERO_ADDR, _ZERO_ADDR, _safe_nonce,
    ).call()

    # Sign with operator key (sole owner, threshold=1)
    _sig = _acct.unsafe_sign_hash(_safe_tx_hash)
    _signature = _sig.r.to_bytes(32, "big") + _sig.s.to_bytes(32, "big") + _sig.v.to_bytes(1, "big")

    # Submit execTransaction
    _tx = _safe.functions.execTransaction(
        _csa(_CTF_ADDRESS), 0, _inner, 0, 0, 0, 0,
        _ZERO_ADDR, _ZERO_ADDR, _signature,
    ).build_transaction({
        "from": _acct.address,
        "nonce": _w3.eth.get_transaction_count(_acct.address),
        "gas": 300_000,
        "gasPrice": int(_w3.eth.gas_price * 1.3),
        "chainId": 137,
    })
    _signed = _acct.sign_transaction(_tx)
    _txhash = _w3.eth.send_raw_transaction(_signed.raw_transaction)
    _receipt = _w3.eth.wait_for_transaction_receipt(_txhash, timeout=60)
    return {"tx": _txhash.hex(), "status": _receipt.status}

STOP_LOSS_INTERVAL_IDLE   = 120  # Check every 2 min when no positions open
STOP_LOSS_INTERVAL_ACTIVE =   5  # Check every 5s when positions are open (5-min markets need fast SL)
STOP_LOSS_THRESHOLD = 0.40 # Sell if best bid drops to 40% of entry price or below
PROFIT_SWEEP_INTERVAL = 30   # Check for profit-taking every 30s — HF markets resolve in 5 min, sub-second granularity wastes API budget
PROFIT_TAKE_THRESHOLD = 0.85  # take profit early — sell any position trading at 85%+ of face  # lowered from 0.90 → 0.85: frees capital earlier; was locked at 97% deployed on 2026-04-05


def _get_polygon_usdc_balance(address: str) -> float:
    """
    Query on-chain USDC.e balance on Polygon for the given address.
    Uses raw JSON-RPC call — no web3 dependency needed.
    USDC.e on Polygon: 0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174 (6 decimals)
    """
    if not _polygon_reachable():
        return 0.0
    USDC_E_CONTRACT = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
    addr_stripped = address.lower().replace("0x", "")
    calldata = f"0x70a08231000000000000000000000000{addr_stripped}"

    for rpc in _POLYGON_RPCS:
        r = safe_post(rpc, json={
            "jsonrpc": "2.0", "id": 1,
            "method": "eth_call",
            "params": [{"to": USDC_E_CONTRACT, "data": calldata}, "latest"]
        }, timeout=10, tag="eth_call")
        if r:
            result = r.json().get("result", "0x0")
            if result and result != "0x":
                balance = int(result, 16) / 1e6
                return balance
    return 0.0


def get_poly_total_value() -> float:
    """
    Query TOTAL Polymarket account value:
      1. Positions MTM  — via data-api.polymarket.com/value
      2. Undeployed USDC.e cash — via Polygon on-chain ERC20 balanceOf
    Sum = true portfolio value. Used to dynamically compute 50% budget cap.
    """
    try:
        address = (POLYMARKET_FUNDER or "").lower()
        if not address:
            from eth_account import Account
            address = Account.from_key(POLYMARKET_PRIVATE_KEY).address.lower()

        # 1. Positions mark-to-market
        positions_value = 0.0
        r = _SESSION.get(f"{POLY_DATA}/value",
                         params={"user": address},
                         timeout=10, headers={"User-Agent": "Mozilla/5.0"})
        if r.ok:
            data = r.json()
            positions_value = float(data[0].get("value", 0)) if isinstance(data, list) and data else 0.0

        # 2. USDC cash balance — prefer Polygon on-chain, fall back to CLOB API
        #    (Polygon RPC may be unreachable on some networks)
        cash_balance = _get_polygon_usdc_balance(address)
        if cash_balance == 0.0:
            try:
                from py_clob_client.client import ClobClient as _ClobClient
                from py_clob_client.clob_types import AssetType as _AssetType, BalanceAllowanceParams as _BAParams
                _creds = _ClobClient(POLY_HOST, key=POLYMARKET_PRIVATE_KEY, chain_id=POLY_CHAIN_ID,
                                     signature_type=POLY_SIG_TYPE, funder=POLYMARKET_FUNDER).derive_api_key()
                _clob  = _ClobClient(POLY_HOST, key=POLYMARKET_PRIVATE_KEY, chain_id=POLY_CHAIN_ID,
                                     signature_type=POLY_SIG_TYPE, funder=POLYMARKET_FUNDER, creds=_creds)
                _bal   = _clob.get_balance_allowance(params=_BAParams(asset_type=_AssetType.COLLATERAL))
                cash_balance = int(_bal.get("balance", 0)) / 1e6
                log.debug(f"  USDC cash from CLOB: ${cash_balance:.2f}")
            except Exception as _be:
                log.debug(f"  CLOB balance fallback failed: {_be}")

        total = positions_value + cash_balance
        log.info(f"  💵 Positions MTM: ${positions_value:.2f} | USDC cash: ${cash_balance:.2f} | Total: ${total:.2f}")
        return total
    except Exception as e:
        log.debug(f"  get_poly_total_value error: {e}")
        return 0.0


def harvest_resolved_positions(poly_client, position_source=None, wallet_performance=None, wallet_active_positions=None, bought_token_ids=None, copy_scores=None) -> float:
    """
    Check all open positions and redeem any that have resolved.
    Runs every 10 minutes inside the main bot loop — no external scheduler needed.
    Returns total USDC harvested this cycle.
    """
    log.info("\n[ 💰 HARVESTING RESOLVED POSITIONS ]")
    try:
        from eth_account import Account

        account = Account.from_key(POLYMARKET_PRIVATE_KEY)
        address = account.address.lower()

        # Fetch positions via Data API — funder address holds the CTF tokens
        funder_addr = (POLYMARKET_FUNDER or address).lower()
        r = _SESSION.get(
            f"{POLY_DATA}/positions",
            params={"user": funder_addr, "sizeThreshold": "0.01"},
            timeout=10,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        if not r.ok:
            log.warning(f"  Positions fetch failed: {r.status_code} — {r.text[:80]}")
            return 0.0
        _all = r.json() if isinstance(r.json(), list) else []
        # Only redeem positions confirmed resolved AND winning by Data API
        positions = [p for p in _all
                     if p.get("redeemable") and float(p.get("currentValue") or 0) > 0.001]
        if not positions:
            log.info(f"  No resolved winners ({len(_all)} position(s) checked)")
            # BUG FIX 2026-04-11: was `return 0.0` here, which skipped the loss
            # detection block below (~line 1115). Losses were ONLY recorded when a
            # winner happened to resolve in the same harvest cycle — which is rare.
            # This caused copy_scores to accumulate wins but miss losses entirely,
            # making every wallet look profitable and breaking soft/hard blocks.
        else:
            log.info(f"  Found {len(positions)} winning position(s) to redeem (of {len(_all)} total)...")

        harvested = 0.0
        harvested_entry = 0.0   # sum of entry costs (not exit values) for deployed_usdc release
        redeemed_count = 0

        for pos in positions[:20]:   # cap at 20 to avoid rate limits
            # Data API fields: asset=tokenId, size=balance, outcome, currentValue
            token_id    = str(pos.get("asset") or pos.get("asset_id") or pos.get("token_id") or "")
            balance     = float(pos.get("size") or pos.get("balance") or 0)
            token_out   = (pos.get("outcome") or pos.get("side") or "YES").upper()
            current_val = float(pos.get("currentValue") or 0)

            if not token_id or balance <= 0:
                continue
            if token_id in _session_redeemed_tokens:
                log.debug(f"  ⏭ Skip: {token_id[:12]}... already redeemed this session")
                continue

            # Market already confirmed resolved + winning by the filter above
            log.info(f"  ✔ {token_id[:12]}...  outcome={token_out}  value=${current_val:.4f}")

            # Redeem via Safe.execTransaction → CTF.redeemPositions
            # The funder is a Gnosis Safe; operator is sole owner (threshold=1)
            _cid_h = pos.get("conditionId") or pos.get("condition_id") or ""
            if not _cid_h:
                log.warning(f"  ⚠ Missing conditionId for {token_id[:12]}... — skipping")
                continue
            _oidx_h = pos.get("outcomeIndex")
            _dedup_key_h = f"{_cid_h}:{_oidx_h}" if _oidx_h is not None else _cid_h
            if _dedup_key_h in _session_redeemed_conditions:
                log.debug(f"  ⏭ Skip: {_cid_h[:12]}... already redeemed this session")
                continue
            try:
                result = _redeem_via_safe(_cid_h)
                log.info(f"  ✅ Redeemed {token_out} {token_id[:12]}...  conditionId={_cid_h[:12]}...  value=${current_val:.2f}  tx={result['tx'][:16]}…")
                harvested += current_val
                # Track entry cost separately so deployed_usdc is released by what was spent
                _hw_fill = _lookup_fill_from_journal(token_id)
                harvested_entry += float(_hw_fill.get("entry_usdc", 0) or 0) or current_val
                redeemed_count += 1
                _session_redeemed_tokens.add(token_id)
                _session_redeemed_conditions.add(_dedup_key_h)
                # Release from per-wallet position cap so the source wallet can fill again
                if wallet_active_positions:
                    for _wap in wallet_active_positions.values():
                        _wap.discard(token_id)
                if bought_token_ids is not None:
                    bought_token_ids.pop(token_id, None)
                if position_source and wallet_performance:
                    _src = position_source.get(token_id, "")
                    if _src and _src in wallet_performance:
                        # Record copy outcome (WIN or LOSS)
                        if copy_scores is not None:
                            _src_name  = wallet_performance[_src].get("username", _src[:12])
                            _fill_info = _lookup_fill_from_journal(token_id)
                            _entry_usdc   = _fill_info.get("entry_usdc", 1.0) or 1.0
                            _entry_price  = _fill_info.get("entry_price", 0.0)
                            _entry_shares = _fill_info.get("shares", 0.0)
                            _market       = _fill_info.get("market", "")
                            _direction    = _fill_info.get("direction", "")
                            _condition_id = _fill_info.get("condition_id", "")
                            _outcome_pnl  = round(current_val - _entry_usdc, 4)

                            if _outcome_pnl >= 0:
                                # WIN: position resolved with profit or break-even
                                wallet_performance[_src]["consecutive_losses"] = 0
                                _record_copy_outcome(
                                    _src, _src_name, True, _outcome_pnl, copy_scores,
                                    token_id=token_id, market=_market, direction=_direction,
                                    entry_price=_entry_price, entry_usdc=_entry_usdc,
                                    exit_value=current_val)
                                _append_journal({
                                    "event": "WIN", "source_wallet": _src,
                                    "source_name": _src_name, "token_id": token_id,
                                    "condition_id": _condition_id,
                                    "market": _market, "direction": _direction,
                                    "entry_price": _entry_price, "entry_usdc": _entry_usdc,
                                    "exit_value": current_val, "pnl": _outcome_pnl,
                                    "roi": round(_outcome_pnl/_entry_usdc, 4) if _entry_usdc > 0 else 0,
                                    "copy_wilson": copy_scores.get(_src.lower(), {}).get("copy_wilson", 0)})
                                # Feedback to discover daemon (resolution WIN)
                                _write_discover_feedback(_src, _condition_id, token_id,
                                    _entry_price, _entry_shares, _entry_usdc, "WIN")
                            else:
                                # LOSS: position resolved with loss
                                wallet_performance[_src]["consecutive_losses"] = (
                                    wallet_performance[_src].get("consecutive_losses", 0) + 1
                                )
                                _lcl = wallet_performance[_src]["consecutive_losses"]
                                log.warning(
                                    f"  📉 Loss recorded for {_src_name} -- "
                                    f"consecutive_losses={_lcl}"
                                )
                                _record_copy_outcome(
                                    _src, _src_name, False, _outcome_pnl, copy_scores,
                                    token_id=token_id, market=_market, direction=_direction,
                                    entry_price=_entry_price, entry_usdc=_entry_usdc,
                                    exit_value=current_val)
                                _append_journal({
                                    "event": "LOSS", "source_wallet": _src,
                                    "source_name": _src_name, "token_id": token_id,
                                    "condition_id": _condition_id,
                                    "market": _market, "direction": _direction,
                                    "entry_price": _entry_price, "entry_usdc": _entry_usdc,
                                    "exit_value": current_val, "pnl": _outcome_pnl,
                                    "roi": round(_outcome_pnl/_entry_usdc, 4) if _entry_usdc > 0 else -1.0,
                                    "copy_wilson": copy_scores.get(_src.lower(), {}).get("copy_wilson", 0)})
                                # Feedback to discover daemon (resolution LOSS — full zero exit only)
                                if current_val <= 0.01:
                                    _write_discover_feedback(_src, _condition_id, token_id,
                                        _entry_price, _entry_shares, _entry_usdc, "LOSS")
            except Exception as e:
                log.warning(f"  ⚠ Redeem error {token_id[:12]}...: {type(e).__name__}: {e}")

        if redeemed_count:
            log.info(f"\n  💵 Harvested {redeemed_count} position(s) → ${harvested:.2f} USDC total")
        else:
            log.info("  No resolved winners to redeem this cycle")

        # -- Loss detection: record expired-worthless positions as consecutive losses
        if position_source and wallet_performance:
            try:
                _r_loss = _SESSION.get(
                    f"{POLY_DATA}/positions",
                    params={"user": funder_addr, "sizeThreshold": "0.5"},
                    timeout=10, headers={"User-Agent": "Mozilla/5.0"},
                )
                if _r_loss.ok:
                    _all_pos = _r_loss.json() if isinstance(_r_loss.json(), list) else []
                    for _lp in _all_pos:
                        _ltid        = str(_lp.get("asset") or _lp.get("token_id") or "")
                        _lcur_price  = float(_lp.get("curPrice") or 0)
                        _lcur_val    = float(_lp.get("currentValue") or 0)
                        # NOTE: Polymarket marks settled losing positions as redeemable=True
                        # (you can "redeem" them for $0 to clear them). Do NOT gate on
                        # redeemable=False — use curPrice/currentValue to detect settled losers.
                        if (
                            _ltid
                            and _ltid in position_source
                            and _ltid not in _session_redeemed_tokens
                            and _ltid not in _session_counted_losses
                            and not _lookup_fill_from_journal(_ltid).get("_resolved", False)  # skip already-journaled losses on restart
                            and _lcur_price < 0.02
                            and _lcur_val   < 0.01
                        ):
                            _lsrc = position_source[_ltid]
                            if _lsrc in wallet_performance:
                                wallet_performance[_lsrc]["consecutive_losses"] = (
                                    wallet_performance[_lsrc].get("consecutive_losses", 0) + 1
                                )
                                _lcl   = wallet_performance[_lsrc]["consecutive_losses"]
                                _lname = wallet_performance[_lsrc].get("username", _lsrc[:12])
                                log.warning(
                                    f"  📉 Loss recorded for {_lname} -- "
                                    f"consecutive_losses={_lcl}"
                                )
                                # Record copy LOSS
                                if copy_scores is not None:
                                    _lfill       = _lookup_fill_from_journal(_ltid)
                                    _l_entry_u   = _lfill.get("entry_usdc", float(_lp.get("initialValue") or 1.0)) or 1.0
                                    _l_entry_p   = _lfill.get("entry_price", 0.0)
                                    _l_shares    = _lfill.get("shares", 0.0)
                                    _l_market    = _lfill.get("market", "")
                                    _l_dir       = _lfill.get("direction", "")
                                    _l_cid       = _lfill.get("condition_id", "")
                                    _l_exit_val  = max(0.0, float(_lp.get("currentValue") or 0))
                                    _loss_pnl    = round(_l_exit_val - _l_entry_u, 4)
                                    _record_copy_outcome(
                                        _lsrc, _lname, False, _loss_pnl, copy_scores,
                                        token_id=_ltid, market=_l_market, direction=_l_dir,
                                        entry_price=_l_entry_p, entry_usdc=_l_entry_u,
                                        exit_value=_l_exit_val)
                                    _append_journal({
                                        "event": "LOSS", "source_wallet": _lsrc,
                                        "source_name": _lname, "token_id": _ltid,
                                        "condition_id": _l_cid,
                                        "market": _l_market, "direction": _l_dir,
                                        "entry_price": _l_entry_p, "entry_usdc": _l_entry_u,
                                        "exit_value": _l_exit_val, "pnl": _loss_pnl,
                                        "roi": round(_loss_pnl/_l_entry_u, 4) if _l_entry_u > 0 else -1.0,
                                        "copy_wilson": copy_scores.get(_lsrc.lower(), {}).get("copy_wilson", 0)})
                                    # Feedback to discover daemon (expired worthless = definitive LOSS)
                                    _write_discover_feedback(_lsrc, _l_cid, _ltid,
                                        _l_entry_p, _l_shares, _l_entry_u, "LOSS")
                            _session_counted_losses.add(_ltid)
                            # Release from per-wallet position cap so the source wallet can fill again
                            if wallet_active_positions:
                                for _wap in wallet_active_positions.values():
                                    _wap.discard(_ltid)
                            if bought_token_ids is not None:
                                bought_token_ids.pop(_ltid, None)
                            # Track loss amount for daily_loss_usd stat
                            _loss_amt = float(_lp.get("initialValue") or _lp.get("currentValue") or 1.0)
                            harvest_losses_usd = getattr(harvest_resolved_positions, '_losses_this_call', 0.0) + _loss_amt
                            harvest_resolved_positions._losses_this_call = harvest_losses_usd
            except Exception as _lerr:
                log.debug(f"  Loss detection error: {_lerr}")

        # -- On-chain resolution outcomes (source of truth from discover daemon) --------
        # Reads funder_resolutions.jsonl written by wilson_chain_discover when
        # ConditionResolution events resolve markets our funder traded in.
        global _funder_res_offset
        if position_source and copy_scores is not None:
            try:
                if os.path.exists(_FUNDER_RESOLUTIONS_FILE):
                    with open(_FUNDER_RESOLUTIONS_FILE) as _frf:
                        all_lines = _frf.readlines()
                    new_lines = all_lines[_funder_res_offset:]
                    for _fl in new_lines:
                        _fl = _fl.strip()
                        if not _fl:
                            _funder_res_offset += 1
                            continue
                        try:
                            _fr = json.loads(_fl)
                        except Exception:
                            _funder_res_offset += 1
                            continue
                        _fr_tid = str(_fr.get("token_id", ""))
                        _fr_cid = str(_fr.get("condition_id", ""))
                        _fr_is_win = _fr.get("is_win", False)
                        _fr_pnl = float(_fr.get("pnl", 0))
                        # Skip if already processed by other paths
                        if (
                            not _fr_tid
                            or _fr_tid in _session_redeemed_tokens
                            or _fr_tid in _session_counted_losses
                            or _lookup_fill_from_journal(_fr_tid).get("_resolved", False)
                        ):
                            _funder_res_offset += 1
                            continue
                        # Must be in position_source (we copied this trade)
                        if _fr_tid not in position_source:
                            _funder_res_offset += 1
                            continue
                        _fr_src = position_source[_fr_tid]
                        _fr_fill = _lookup_fill_from_journal(_fr_tid)
                        _fr_eu = _fr_fill.get("entry_usdc", 1.0) or 1.0
                        _fr_ep = _fr_fill.get("entry_price", 0.0)
                        _fr_sh = _fr_fill.get("shares", 0.0)
                        _fr_mkt = _fr_fill.get("market", _fr.get("question", ""))
                        _fr_dir = _fr_fill.get("direction", "")
                        _fr_exit = max(0.0, _fr_pnl + _fr_eu)
                        _fr_pnl_r = round(_fr_pnl, 4)
                        _fr_name = wallet_performance.get(_fr_src, {}).get("username", _fr_src[:12]) if wallet_performance else _fr_src[:12]
                        if _fr_is_win:
                            log.info(
                                f"  \u2705 On-chain WIN: {_fr_name} \u2014 "
                                f"market={_fr_mkt[:40]} pnl=${_fr_pnl_r:.2f}"
                            )
                            _record_copy_outcome(
                                _fr_src, _fr_name, True, _fr_pnl_r, copy_scores,
                                token_id=_fr_tid, market=_fr_mkt, direction=_fr_dir,
                                entry_price=_fr_ep, entry_usdc=_fr_eu,
                                exit_value=_fr_exit)
                            _append_journal({
                                "event": "WIN", "source_wallet": _fr_src,
                                "source_name": _fr_name, "token_id": _fr_tid,
                                "condition_id": _fr_cid,
                                "market": _fr_mkt, "direction": _fr_dir,
                                "entry_price": _fr_ep, "entry_usdc": _fr_eu,
                                "exit_value": _fr_exit, "pnl": _fr_pnl_r,
                                "roi": round(_fr_pnl_r / _fr_eu, 4) if _fr_eu > 0 else -1.0,
                                "copy_wilson": copy_scores.get(_fr_src.lower(), {}).get("copy_wilson", 0),
                                "_source": "on-chain",
                            })
                            _write_discover_feedback(_fr_src, _fr_cid, _fr_tid,
                                _fr_ep, _fr_sh, _fr_eu, "WIN")
                            if wallet_performance and _fr_src in wallet_performance:
                                wallet_performance[_fr_src]["consecutive_losses"] = 0
                            _session_redeemed_tokens.add(_fr_tid)
                        else:
                            log.warning(
                                f"  \u274c On-chain LOSS: {_fr_name} \u2014 "
                                f"market={_fr_mkt[:40]} pnl=${_fr_pnl_r:.2f}"
                            )
                            _record_copy_outcome(
                                _fr_src, _fr_name, False, _fr_pnl_r, copy_scores,
                                token_id=_fr_tid, market=_fr_mkt, direction=_fr_dir,
                                entry_price=_fr_ep, entry_usdc=_fr_eu,
                                exit_value=_fr_exit)
                            _append_journal({
                                "event": "LOSS", "source_wallet": _fr_src,
                                "source_name": _fr_name, "token_id": _fr_tid,
                                "condition_id": _fr_cid,
                                "market": _fr_mkt, "direction": _fr_dir,
                                "entry_price": _fr_ep, "entry_usdc": _fr_eu,
                                "exit_value": _fr_exit, "pnl": _fr_pnl_r,
                                "roi": round(_fr_pnl_r / _fr_eu, 4) if _fr_eu > 0 else -1.0,
                                "copy_wilson": copy_scores.get(_fr_src.lower(), {}).get("copy_wilson", 0),
                                "_source": "on-chain",
                            })
                            if _fr_exit <= 0.01:
                                _write_discover_feedback(_fr_src, _fr_cid, _fr_tid,
                                    _fr_ep, _fr_sh, _fr_eu, "LOSS")
                            if wallet_performance and _fr_src in wallet_performance:
                                wallet_performance[_fr_src]["consecutive_losses"] = (
                                    wallet_performance[_fr_src].get("consecutive_losses", 0) + 1
                                )
                            _session_counted_losses.add(_fr_tid)
                        # Common cleanup
                        if wallet_active_positions:
                            for _wap in wallet_active_positions.values():
                                _wap.discard(_fr_tid)
                        if bought_token_ids is not None:
                            bought_token_ids.pop(_fr_tid, None)
                        _funder_res_offset += 1
                    # Advance offset past any remaining lines we iterated but didn't increment for
                    # (e.g. lines with no matching position — still consumed, don't reprocess)
                    _funder_res_offset = max(_funder_res_offset, len(all_lines))
                    _save_funder_res_offset(_funder_res_offset)
            except Exception as _fre:
                log.debug(f"  On-chain resolution reader error: {_fre}")

        # -- Closed-positions loss sweep: catch losses that disappear from /positions
        # Polymarket removes worthless positions from /positions after settlement.
        # Cross-check /closed-positions for any tracked token_id we never redeemed.
        if position_source and copy_scores is not None:
            try:
                _r_closed = _SESSION.get(
                    f"{POLY_DATA}/closed-positions",
                    params={"user": funder_addr, "limit": 50,
                            "sortBy": "TIMESTAMP", "sortDirection": "DESC"},
                    timeout=10, headers={"User-Agent": "Mozilla/5.0"},
                )
                if _r_closed.ok:
                    _closed_batch = _r_closed.json() if isinstance(_r_closed.json(), list) else []
                    for _cp in _closed_batch:
                        _cp_tid = str(_cp.get("asset") or _cp.get("token_id") or "")
                        if (
                            _cp_tid
                            and _cp_tid in position_source
                            and _cp_tid not in _session_redeemed_tokens
                            and _cp_tid not in _session_counted_losses
                            and not _lookup_fill_from_journal(_cp_tid).get("_resolved", False)  # skip already-journaled on restart
                        ):
                            _cp_rpnl = float(_cp.get("realizedPnl") or 0)
                            # Shared fields for both WIN and LOSS paths
                            _cp_src  = position_source[_cp_tid]
                            _cp_fill = _lookup_fill_from_journal(_cp_tid)
                            _cp_eu   = _cp_fill.get("entry_usdc", 1.0) or 1.0
                            _cp_ep   = _cp_fill.get("entry_price", 0.0)
                            _cp_sh   = _cp_fill.get("shares", 0.0)
                            _cp_cid  = _cp_fill.get("condition_id", "")
                            _cp_mkt  = _cp_fill.get("market", _cp.get("title",""))
                            _cp_dir  = _cp_fill.get("direction", "")
                            _cp_exit = max(0.0, _cp_rpnl + _cp_eu)  # approx exit val
                            _cp_pnl  = round(_cp_rpnl, 4)
                            _cp_name = wallet_performance.get(_cp_src, {}).get("username", _cp_src[:12]) if wallet_performance else _cp_src[:12]
                            if _cp_rpnl <= 0:
                                # LOSS: position closed at a loss
                                log.warning(
                                    f"  📉 Closed-pos LOSS: {_cp_name} — "
                                    f"market={_cp_mkt[:40]} pnl=${_cp_pnl:.2f}"
                                )
                                _record_copy_outcome(
                                    _cp_src, _cp_name, False, _cp_pnl, copy_scores,
                                    token_id=_cp_tid, market=_cp_mkt, direction=_cp_dir,
                                    entry_price=_cp_ep, entry_usdc=_cp_eu,
                                    exit_value=_cp_exit)
                                _append_journal({
                                    "event": "LOSS", "source_wallet": _cp_src,
                                    "source_name": _cp_name, "token_id": _cp_tid,
                                    "condition_id": _cp_cid,
                                    "market": _cp_mkt, "direction": _cp_dir,
                                    "entry_price": _cp_ep, "entry_usdc": _cp_eu,
                                    "exit_value": _cp_exit, "pnl": _cp_pnl,
                                    "roi": round(_cp_pnl / _cp_eu, 4) if _cp_eu > 0 else -1.0,
                                    "copy_wilson": copy_scores.get(_cp_src.lower(), {}).get("copy_wilson", 0)
                                })
                                if _cp_exit <= 0.01:  # only definitive resolution losses
                                    _write_discover_feedback(_cp_src, _cp_cid, _cp_tid,
                                        _cp_ep, _cp_sh, _cp_eu, "LOSS")
                                if wallet_performance and _cp_src in wallet_performance:
                                    wallet_performance[_cp_src]["consecutive_losses"] = (
                                        wallet_performance[_cp_src].get("consecutive_losses", 0) + 1
                                    )
                            else:
                                # WIN: mirror-exited early with profit (realizedPnl > 0)
                                log.info(
                                    f"  ✅ Closed-pos WIN (early exit): {_cp_name} — "
                                    f"market={_cp_mkt[:40]} pnl=${_cp_pnl:.2f}"
                                )
                                _record_copy_outcome(
                                    _cp_src, _cp_name, True, _cp_pnl, copy_scores,
                                    token_id=_cp_tid, market=_cp_mkt, direction=_cp_dir,
                                    entry_price=_cp_ep, entry_usdc=_cp_eu,
                                    exit_value=_cp_exit)
                                _append_journal({
                                    "event": "WIN", "source_wallet": _cp_src,
                                    "source_name": _cp_name, "token_id": _cp_tid,
                                    "condition_id": _cp_cid,
                                    "market": _cp_mkt, "direction": _cp_dir,
                                    "entry_price": _cp_ep, "entry_usdc": _cp_eu,
                                    "exit_value": _cp_exit, "pnl": _cp_pnl,
                                    "roi": round(_cp_pnl / _cp_eu, 4) if _cp_eu > 0 else -1.0,
                                    "copy_wilson": copy_scores.get(_cp_src.lower(), {}).get("copy_wilson", 0)
                                })
                                _write_discover_feedback(_cp_src, _cp_cid, _cp_tid,
                                    _cp_ep, _cp_sh, _cp_eu, "WIN")
                                if wallet_performance and _cp_src in wallet_performance:
                                    wallet_performance[_cp_src]["consecutive_losses"] = 0
                            # Common cleanup for both WIN and LOSS
                            _session_counted_losses.add(_cp_tid)
                            if wallet_active_positions:
                                for _wap in wallet_active_positions.values():
                                    _wap.discard(_cp_tid)
                            if bought_token_ids is not None:
                                bought_token_ids.pop(_cp_tid, None)
            except Exception as _cperr:
                log.debug(f"  Closed-pos loss sweep error: {_cperr}")

        losses_usd = getattr(harvest_resolved_positions, '_losses_this_call', 0.0)
        harvest_resolved_positions._losses_this_call = 0.0  # reset for next call

        # Append to ledger for P&L tracking
        ledger_path = os.path.join(os.path.dirname(__file__), "harvest_ledger.json")
        try:
            ledger = json.load(open(ledger_path)) if os.path.exists(ledger_path) else []
            ledger.append({
                "timestamp":    datetime.now(timezone.utc).isoformat(),
                "positions_checked": len(positions),
                "redeemed":     redeemed_count,
                "pnl":          harvested,
                "losses_usd":   losses_usd,
                "cumulative":   sum(e.get("pnl", 0) for e in ledger) + harvested,
            })
            json.dump(ledger, open(ledger_path, "w"), indent=2)
            cum = sum(e.get("pnl", 0) for e in ledger)
            log.info(f"  Cumulative harvested P&L: ${cum:.2f}"
                     + (f"  |  Losses this cycle: ${losses_usd:.2f}" if losses_usd > 0 else ""))
        except Exception as e:
            log.debug(f"  Ledger write failed: {e}")

        return (harvested, losses_usd, harvested_entry)

    except Exception as e:
        _log_error("HARVEST_ERROR", f"Harvest cycle crashed: {e}", str(e))
        log.error(f"  Harvest cycle error: {e}")
        return (0.0, 0.0, 0.0)


def check_stop_losses(poly_client, stats: dict, bought_markets: set,
                      wallet_active_positions: dict | None = None,
                      bought_token_ids: dict | None = None) -> float:
    """
    Stop-Loss Sweep — exit positions that are ACTUALLY losing money (cashPnl < 0)
    AND where the market bid has collapsed past the stop threshold.

    Two-gate logic (BOTH must be true to trigger):
      1. cashPnl < 0  → trade is genuinely underwater (not just temporarily dipped)
      2. best_bid ≤ STOP_LOSS_THRESHOLD × avg_entry  → price has meaningfully fallen

    Gate 1 prevents cutting winners that temporarily dip.
    Gate 2 prevents exiting on a tiny unrealised loss with a recoverable bid.
    Positions where bid < 0.02 are basically worthless — let them resolve to $0
    rather than paying gas/fees to exit for pennies.
    Returns total USDC recovered.
    """
    try:
        from py_clob_client.clob_types import MarketOrderArgs, OrderType
        from eth_account import Account

        address = (POLYMARKET_FUNDER or Account.from_key(POLYMARKET_PRIVATE_KEY).address).lower()
        r = _SESSION.get(f"{POLY_DATA}/positions",
                         params={"user": address}, timeout=10,
                         headers={"User-Agent": "Mozilla/5.0"})
        if not r.ok:
            return 0.0

        positions = [p for p in r.json()
                     if float(p.get("size", 0) or 0) > 0.5]
        if not positions:
            return 0.0

        log.info(f"\n[ 🛑 STOP-LOSS CHECK — {len(positions)} open position(s) ]")
        recovered = 0.0

        for pos in positions[:15]:
            token_id = pos.get("asset", "") if isinstance(pos.get("asset"), str) else pos.get("asset_id", "")
            size     = float(pos.get("size", 0) or 0)
            avg_cost = float(pos.get("avgPrice", 0) or pos.get("avgCost", 0) or 0)
            cash_pnl = float(pos.get("cashPnl", 0) or 0)          # realised/unrealised P&L in USD
            cur_val  = float(pos.get("currentValue", 0) or 0)
            title    = (pos.get("title", "") or "")[:50]

            if not token_id or size < 0.5 or avg_cost <= 0:
                continue

            # Gate 1: trade must actually be in loss — no SL on winning/flat positions
            if cash_pnl >= 0:
                log.debug(f"  ✓ SL skip (profitable): \"{title[:40]}\" cashPnl=${cash_pnl:.2f}")
                continue

            # Check current best bid
            ob = safe_get(f"{POLY_HOST}/book",
                          params={"token_id": token_id}, timeout=8, tag="book")
            if not ob:
                continue
            book = ob.json()
            bids = book.get("bids", [])
            best_bid = float(bids[0]["price"]) if bids else 0.0

            # Basically worthless — let it resolve rather than exit for dust
            if best_bid < 0.02:
                log.debug(f"  ⏭ SL skip (near zero, let resolve): \"{title[:40]}\"")
                continue

            # Gate 2: bid must have fallen meaningfully below entry
            sl_price = avg_cost * STOP_LOSS_THRESHOLD
            if best_bid > sl_price:
                log.debug(
                    f"  ✓ SL skip (bid {best_bid:.3f} > SL floor {sl_price:.3f}): \"{title[:40]}\"")
                continue

            log.warning(
                f"  🛑 STOP-LOSS: \"{title}\" — entry={avg_cost:.3f}, bid={best_bid:.3f} "
                f"({best_bid/avg_cost:.0%} of entry), cashPnl=${cash_pnl:.2f} — cutting loss")

            try:
                # GTC limit at best_bid — more reliable than FOK on thin HF books.
                # FOK rejects entirely if liquidity is thin; GTC rests and fills as
                # liquidity arrives, which is acceptable for stop-loss exits.
                from py_clob_client.clob_types import OrderArgs, OrderType as _OT
                _sl_price = round(best_bid, 4)
                _sl_args  = OrderArgs(token_id=token_id, price=_sl_price,
                                      size=round(size, 4), side="SELL")
                _sl_signed = poly_client.create_order(_sl_args)
                resp = poly_client.post_order(_sl_signed, _OT.GTC)
                if resp and resp.get("success"):
                    # Use actual fill amount from response, not estimated
                    _sl_taking = float(resp.get("takingAmount", 0) or 0)
                    _sl_actual = _sl_taking / 1e6 if _sl_taking > 1000 else _sl_taking
                    # Fall back to estimated if API doesn't report fill (GTC may rest)
                    sell_amt = _sl_actual if _sl_actual > 0 else (size * _sl_price)
                    recovered += sell_amt
                    # Decrement by entry cost (size × avg_entry), not exit proceeds —
                    # otherwise a losing exit under-decrements and leaves phantom deployed.
                    _entry_usdc = round(size * avg_cost, 4)
                    stats["deployed_usdc"] = max(0.0, stats["deployed_usdc"] - _entry_usdc)
                    if bought_token_ids is not None:
                        bought_token_ids.pop(token_id, None)
                    if wallet_active_positions:
                        for _p in wallet_active_positions.values():
                            _p.discard(token_id)
                    log.info(f"  ✅ Stop-loss GTC order filled: ${sell_amt:.2f} (actual) @ ${_sl_price:.3f}")
                else:
                    log.warning(f"  ⚠️ Stop-loss GTC order failed: {resp}")
            except Exception as e:
                log.error(f"  Stop-loss sell error: {e}")

        if recovered > 0:
            log.info(f"  🛑 Stop-loss sweep recovered ${recovered:.2f}")
        return recovered

    except Exception as e:
        log.error(f"  Stop-loss check error: {e}")
        return 0.0


def sweep_near_max_profit(poly_client, stats: dict, poly_budget: float, bought_markets: set,
                          wallet_active_positions: dict | None = None,
                          bought_token_ids: dict | None = None) -> float:
    """
    Profit-Taking Sweep — sell positions near max profit to free capital.
    Scans all open positions for any trading at PROFIT_TAKE_THRESHOLD+.
    Sells them at market to lock in profit and release capital.
    Returns total USDC freed this cycle.
    """
    from py_clob_client.clob_types import MarketOrderArgs, OrderType

    deployed = stats.get("deployed_usdc", 0.0)
    pressure = deployed / max(poly_budget, 0.01)
    log.info(f"\n[ 💎 PROFIT-TAKING SWEEP — {pressure:.0%} deployed (${deployed:.2f}/${poly_budget:.2f}) ]")

    try:
        from eth_account import Account
        address = Account.from_key(POLYMARKET_PRIVATE_KEY).address.lower()

        r = _SESSION.get(
            f"{POLY_DATA}/positions",
            params={"user": POLYMARKET_FUNDER.lower(), "sizeThreshold": "0.01"},
            timeout=10, headers={"User-Agent": "Mozilla/5.0"}
        )
        if not r.ok:
            log.warning(f"  Sweep: can't fetch positions ({r.status_code})")
            return 0.0

        positions = r.json()
        freed = 0.0
        sold_count = 0

        for pos in positions:
            token_id = pos.get("asset_id") or pos.get("token_id") or pos.get("token", "")
            balance  = float(pos.get("balance") or pos.get("size") or 0)
            cur_val  = float(pos.get("currentValue") or pos.get("value") or 0)
            avg_cost = float(pos.get("avgPrice", 0) or pos.get("avgCost", 0) or 0)

            if not token_id or balance <= 0:
                continue

            # Check current market price via orderbook
            br = safe_get(f"{POLY_HOST}/book",
                          params={"token_id": token_id}, timeout=8, tag="book")
            if not br:
                continue
            book = br.json()
            bids = sorted(book.get("bids", []), key=lambda x: -float(x.get("price", 0)))
            if not bids:
                continue

            best_bid = float(bids[0]["price"])

            if best_bid < PROFIT_TAKE_THRESHOLD:
                continue  # not near max profit yet

            # Check spread is reasonable before selling
            asks = sorted(book.get("asks", []), key=lambda x: float(x.get("price", 0)))
            best_ask = float(asks[0]["price"]) if asks else best_bid
            spread = best_ask - best_bid
            if spread > POLY_MAX_SPREAD:
                log.info(f"  Skip sweep {token_id[:16]}...: spread {spread:.3f} too wide")
                continue

            # Check bid depth can absorb our sell
            bid_depth = sum(float(b.get("size", 0)) for b in bids
                           if float(b["price"]) >= best_bid - 0.03)
            if bid_depth < balance * 0.5:
                log.info(f"  Skip sweep {token_id[:16]}...: bid depth {bid_depth:.1f} too thin for {balance:.1f} shares")
                continue

            # Execute sell
            question = pos.get("title") or pos.get("question") or token_id[:20]
            log.info(f"  → PROFIT TAKE: SELL {balance:.2f} shares @ ~${best_bid:.3f}  \"{question[:50]}\"")

            try:
                # GTC limit at best_bid — avoids FOK rejection on thin books.
                # At 85%+ price the bid side has real depth; GTC fills quickly.
                from py_clob_client.clob_types import OrderArgs, OrderType as _OT
                _sw_price  = round(best_bid, 4)
                _sw_args   = OrderArgs(token_id=token_id, price=_sw_price,
                                       size=round(balance, 4), side="SELL")
                _sw_signed = poly_client.create_order(_sw_args)
                resp = poly_client.post_order(_sw_signed, _OT.GTC)

                if resp and resp.get("success"):
                    proceeds = round(balance * _sw_price, 4)
                    freed += proceeds
                    sold_count += 1
                    # Decrement by entry cost (size × avg_entry), not current market value —
                    # otherwise a winning exit over-decrements and depleted goes artificially low.
                    _sw_entry = round(balance * avg_cost, 4) if avg_cost > 0 else cur_val
                    stats["deployed_usdc"] = max(0.0, stats["deployed_usdc"] - _sw_entry)
                    if bought_token_ids is not None:
                        bought_token_ids.pop(token_id, None)
                    # Release from per-wallet cap (sweep doesn't know source, clear from all)
                    if wallet_active_positions:
                        for _positions in wallet_active_positions.values():
                            _positions.discard(token_id)
                    log.info(f"  ✅ Profit-take GTC order placed: ~${proceeds:.3f} USDC  (bid={_sw_price:.3f})")
                else:
                    log.warning(f"  ⚠ Sweep sell GTC failed: {resp}")
            except Exception as e:
                log.debug(f"  Sweep sell error: {e}")

            time.sleep(0.3)  # rate limit between sells

        if sold_count:
            log.info(f"\n  💎 Swept {sold_count} position(s) → ${freed:.2f} USDC freed")
        else:
            log.info("  No positions at profit-take threshold")

        return freed

    except Exception as e:
        log.error(f"  Profit sweep error: {e}")
        return 0.0


def redeem_resolved_positions(poly_client=None) -> float:
    """
    Redeem any resolved winning positions via Safe.execTransaction → CTF.redeemPositions.
    The funder is a Gnosis Safe with operator as sole owner.
    Returns total estimated USDC redeemed.
    """
    try:
        r = _SESSION.get(
            f"{POLY_DATA}/positions",
            params={"user": POLYMARKET_FUNDER.lower(), "redeemable": "true", "sizeThreshold": "0.01"},
            timeout=10,
        )
        if not r.ok:
            return 0.0
        positions = r.json()
        if not positions:
            return 0.0

        total_redeemed = 0.0
        redeemed_count = 0

        for pos in positions:
            condition_id = pos.get("conditionId") or pos.get("condition_id") or ""
            outcome_idx  = pos.get("outcomeIndex") if pos.get("outcomeIndex") is not None else pos.get("outcome_index")
            balance      = float(pos.get("balance") or pos.get("size") or 0)
            question     = pos.get("title") or pos.get("question") or condition_id[:20]
            current_val  = float(pos.get("currentValue") or pos.get("value") or 0)

            if not condition_id or balance <= 0:
                continue

            # -- Dedup: skip if already redeemed by either function this session --
            _dedup_key_r = f"{condition_id}:{outcome_idx}" if outcome_idx is not None else condition_id
            if _dedup_key_r in _session_redeemed_conditions:
                log.debug(f"  Skip redeem: {condition_id[:12]}... already redeemed this session")
                continue

            _is_loss = current_val < 0.001
            try:
                result = _redeem_via_safe(condition_id)
                redeemed_count += 1
                total_redeemed += current_val
                _session_redeemed_conditions.add(_dedup_key_r)
                if _is_loss:
                    log.info(f"  🧹 Cleared lost position — \"{question[:50]}\"  tx={result['tx'][:16]}…")
                else:
                    log.info(f"  💰 Redeemed ~${current_val:.2f} — \"{question[:50]}\"  tx={result['tx'][:16]}…")
            except Exception as e:
                log.warning(f"  ⚠ Redeem error for {condition_id[:16]}: {type(e).__name__}: {e}")

        if redeemed_count:
            log.info(f"  💰 Auto-redeemed {redeemed_count} position(s) → ~${total_redeemed:.2f} USDC returned")
        return total_redeemed

    except Exception as e:
        log.error(f"  Redeem sweep error: {e}")
        return 0.0


def _fetch_market_status(condition_id: str) -> tuple[bool, str]:
    """Check if market is still accepting orders. Returns (accepting, reason)."""
    if not condition_id:
        return True, ""
    try:
        mr = _SESSION.get(f"{POLY_HOST}/markets/{condition_id}", timeout=8)
        if mr.ok:
            mkt = mr.json()
            if not mkt.get("accepting_orders", True):
                return False, "market not accepting orders (closed)"
        return True, ""
    except Exception:
        return True, ""  # if CLOB is slow, don't block — let orderbook decide


def _fetch_orderbook(token_id: str, fast_fail: bool = False) -> tuple[list, list, str]:
    """Fetch orderbook with retry-on-empty-asks. Returns (bids, asks, error_reason).
    Audit 2026-04-11: "no asks in orderbook" was 44% of all copy rejections
    before this retry — market makers repost within ~1s after whale sweep.
    fast_fail=True (chain signals): 2 retries × 0.2s — whale swept the book,
    fail fast rather than wait. Standard path: 3 retries × 0.4s."""
    bids = asks = []
    max_attempts = 2 if fast_fail else 3
    retry_sleep  = 0.2 if fast_fail else 0.4
    for _book_attempt in range(max_attempts):
        r = safe_get(f"{POLY_HOST}/book",
                     params={"token_id": token_id},
                     timeout=6 if fast_fail else 10, tag="book")
        if not r:
            if _book_attempt == max_attempts - 1:
                return [], [], "orderbook fetch failed after retries"
            time.sleep(retry_sleep)
            continue
        book = r.json()
        bids = sorted(book.get("bids", []), key=lambda x: -float(x.get("price", 0)))
        asks = sorted(book.get("asks", []), key=lambda x:  float(x.get("price", 0)))
        if asks:
            break
        if _book_attempt < max_attempts - 1:
            time.sleep(retry_sleep)   # wait for MM repost
    if not asks:
        return bids, [], "no asks in orderbook (no liquidity after retries)"
    return bids, asks, ""


# Shared executor for concurrent safety + CLOB pre-warm — 4 threads (warmer uses 1)
_SAFETY_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix="safety")

# ── Safety-check TTL caches ──────────────────────────────────────────────────
# Eliminates redundant network round-trips when multiple signals arrive for the
# same token within a short window (common on 5-min BTC/ETH Up-Down markets).
#
#   market_status: 60s TTL — open/closed state changes rarely within a minute.
#   orderbook:     10s TTL — stale asks detected quickly; only cache on success
#                            (has asks) so empty-book retries still fire fresh.
#
# Thread-safe via _safety_cache_lock (called from _SAFETY_POOL worker threads).
_orderbook_cache:    dict[str, tuple[float, tuple]] = {}  # token_id  → (exp_ts, (bids,asks,err))
_mkt_status_cache:   dict[str, tuple[float, tuple]] = {}  # cond_id   → (exp_ts, (accepting,reason))
_safety_cache_lock   = threading.Lock()
_ORDERBOOK_CACHE_TTL  = 10   # seconds
_MKT_STATUS_CACHE_TTL = 60   # seconds

# ── Proactive orderbook cache warmer ─────────────────────────────────────────
# When we see a chain signal for a token, register it here. A background thread
# refreshes the orderbook cache every 8s (just under TTL) so subsequent signals
# on the same market (e.g. 2nd/3rd whale) get instant cache hits instead of
# waiting 1-3s for a fresh fetch.
_warmer_tokens: dict[str, float] = {}   # token_id → last_seen_ts
_warmer_lock   = threading.Lock()
_WARMER_INTERVAL  = 8    # seconds between refreshes
_WARMER_MAX_AGE   = 120  # stop warming tokens not seen for 2 min

def _run_proactive_warmer():
    """Background daemon — keeps orderbook cache fresh for recently-active tokens."""
    while True:
        try:
            time.sleep(_WARMER_INTERVAL)
            now = time.time()
            with _warmer_lock:
                active = {tid: ts for tid, ts in _warmer_tokens.items()
                          if now - ts < _WARMER_MAX_AGE}
                _warmer_tokens.clear()
                _warmer_tokens.update(active)
            for tid in list(active):
                try:
                    bids, asks, err = _fetch_orderbook(tid, fast_fail=False)
                    if not err and asks:
                        with _safety_cache_lock:
                            _orderbook_cache[tid] = (now + _ORDERBOOK_CACHE_TTL, (bids, asks, err))
                except Exception:
                    pass
        except Exception:
            pass

_warmer_thread = threading.Thread(target=_run_proactive_warmer, daemon=True, name="ob-warmer")
_warmer_thread.start()

def _warmer_register(token_id: str):
    """Register a token_id as recently active — warmer will keep its book cached."""
    with _warmer_lock:
        _warmer_tokens[token_id] = time.time()


def check_poly_market_safety(token_id: str, whale_price: float,
                             condition_id: str = "",
                             skip_status: bool = False,
                             fast_fail: bool = False) -> tuple[bool, str]:
    """
    Check Polymarket orderbook before copying.
    Returns (safe, reason).
    Guards against: thin markets, wide spreads, price already pumped, out-of-range.

    skip_status=True  : skip market-status REST call — chain signals prove the
                        market is active (whale just bought). Saves ~0.5-1s.
    fast_fail=True    : 2×0.2s orderbook retries vs 3×0.4s — for chain signals
                        where a swept book means fail fast, not wait.
    Results cached: orderbook 10s, market-status 60s.
    """
    now = time.time()

    # ── Check caches first ───────────────────────────────────────────────────
    cached_status = cached_book = None
    with _safety_cache_lock:
        _cs = _mkt_status_cache.get(condition_id)
        if _cs and now < _cs[0]:
            cached_status = _cs[1]
        _cb = _orderbook_cache.get(token_id)
        if _cb and now < _cb[0]:
            cached_book = _cb[1]

    cache_hits = ("status" if cached_status is not None else "") + \
                 ("+book"  if cached_book   is not None else "")
    if cache_hits:
        log.debug(f"  🗃  safety cache hit: [{cache_hits}] token={token_id[:12]}…")

    # ── Fire only uncached checks concurrently ───────────────────────────────
    # skip_status: chain signal proves market is live — skip the REST call
    _need_status = cached_status is None and not skip_status and bool(condition_id)
    fut_status = _SAFETY_POOL.submit(_fetch_market_status, condition_id) if _need_status else None
    fut_book   = None if cached_book is not None else _SAFETY_POOL.submit(
        _fetch_orderbook, token_id, fast_fail
    )

    # ── Resolve market status ────────────────────────────────────────────────
    if cached_status is not None:
        accepting, status_reason = cached_status
    elif skip_status:
        accepting, status_reason = True, ""   # chain event = market is live
    else:
        try:
            accepting, status_reason = fut_status.result(timeout=10)
            with _safety_cache_lock:
                _mkt_status_cache[condition_id] = (now + _MKT_STATUS_CACHE_TTL, (accepting, status_reason))
        except Exception:
            accepting, status_reason = True, ""  # don't block on status failure

    if not accepting:
        if fut_book is not None:
            fut_book.cancel()
        return False, status_reason

    # ── Resolve orderbook ────────────────────────────────────────────────────
    if cached_book is not None:
        bids, asks, book_err = cached_book
    else:
        try:
            bids, asks, book_err = fut_book.result(timeout=8 if fast_fail else 12)
            # Only cache a successful result that has asks — empty-book results
            # should NOT be cached so the next call retries fresh.
            if not book_err and asks:
                with _safety_cache_lock:
                    _orderbook_cache[token_id] = (now + _ORDERBOOK_CACHE_TTL, (bids, asks, book_err))
        except Exception as e:
            return False, f"orderbook check failed: {e}"

    if book_err:
        return False, book_err

    try:
        best_ask = float(asks[0]["price"])
        best_bid = float(bids[0]["price"]) if bids else 0
        spread   = best_ask - best_bid

        # Price range guard — avoid near-zero and near-resolved markets
        if best_ask < MIN_POLY_PRICE:
            return False, f"price too low {best_ask:.3f} (dead market)"
        if best_ask > MAX_POLY_PRICE:
            return False, f"price too high {best_ask:.3f} (fully resolved)"

        # Spread guard — wide spread = thin/manipulated market
        if spread > POLY_MAX_SPREAD:
            return False, f"spread too wide {spread:.3f} (max {POLY_MAX_SPREAD})"
        # Upside check skipped — HF markets (5-min BTC/SOL Up-Down) resolve
        # quickly, making (1-ask)/ask irrelevant. The whale's conviction is
        # the signal, not the mathematical upside to resolution.

        # Liquidity depth — need at least 2x our actual order size within 3c of best ask.
        # Use real order size (15% of portfolio) rather than POLY_DEFAULT_SIZE fallback.
        depth = sum(float(a.get("size", 0))
                    for a in asks if float(a["price"]) <= best_ask + 0.03)
        _actual_order_usdc  = (_portfolio_value * POLY_SIZE_PCT) if _portfolio_value > 0 else POLY_DEFAULT_SIZE
        _actual_order_shares = _actual_order_usdc / best_ask if best_ask > 0 else 1.0
        min_depth = _actual_order_shares * 2
        if depth < min_depth:
            return False, f"insufficient depth {depth:.1f} shares (need {min_depth:.1f} for 2× order)"

        return True, f"ok (ask={best_ask:.3f} spread={spread:.3f} depth={depth:.1f})"

    except Exception as e:
        return False, f"orderbook check failed: {e}"



# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 2: TRADE MONITOR — Watch wallets for new trades
# ═══════════════════════════════════════════════════════════════════════════════

class TradeMonitor:
    """Polls tracked wallets for new transactions and extracts trade signals."""

    def __init__(self):
        self.tracked_wallets: dict[str, dict] = {}   # address → wallet info
        self.last_seen_tx: dict[str, str] = {}        # address → last tx sig
        self.cooldowns: dict[str, float] = {}          # address → cooldown until

    def set_wallets(self, wallets: list[dict]):
        """
        Hard-replace tracked_wallets with the current top-N list.

        Previously used a 6-hour merge window which caused the watchlist to
        accumulate every wallet that was ever in the top-N — 63 unique wallets
        over 3 days, all getting trades copied. Now we evict immediately any
        wallet not in the new top-N. The main loop's protection pass already
        re-injects wallets that have open positions before calling set_wallets,
        so those are included in `wallets` and won't be evicted.
        """
        new_addrs = {w["address"] for w in wallets}

        # Evict any wallet no longer in the current top-N list
        evicted = [addr for addr in list(self.tracked_wallets)
                   if addr not in new_addrs]
        for addr in evicted:
            log.info(f"  ✂ Watchlist evicted (not top-N): "
                     f"{self.tracked_wallets[addr].get('username', addr[:12])}")
            del self.tracked_wallets[addr]

        # Add new wallets; update existing ones
        added = []
        for w in wallets:
            addr = w["address"]
            if addr not in self.tracked_wallets:
                self.tracked_wallets[addr] = w
                added.append(w.get("username", addr[:12]))
            else:
                self.tracked_wallets[addr].update(w)

        if added:
            log.info(f"  ➕ Added to watchlist: {', '.join(added)}")
        log.info(f"  👁 Watching {len(self.tracked_wallets)} wallet(s) "
                 f"({len(evicted)} evicted, {len(added)} new)")

    def poll_polymarket_trades(self) -> list[dict]:
        """Poll Polymarket wallets for recent BUY activity via activity API."""
        signals = []
        poly_wallets = [w for w in self.tracked_wallets.values() if w["chain"] == "polymarket"]
        if not poly_wallets:
            return signals

        cutoff = int(time.time()) - MAX_TRADE_AGE_S  # only trades in last 30s

        def _poll_wallet(wallet):
            addr = wallet["address"]
            now = time.time()
            if self.cooldowns.get(addr, 0) > now:
                return []

            try:
                # Use activity API — returns timestamped trades (both BUY and SELL)
                r = _SESSION.get(f"https://data-api.polymarket.com/activity",
                                 params={"user": addr, "type": "TRADE",
                                         "sortBy": "TIMESTAMP",
                                         "sortDirection": "DESC", "limit": 10},
                                 timeout=15,
                                 headers={"User-Agent": "Mozilla/5.0"})
                r.raise_for_status()
                activities = r.json()

                wallet_signals = []
                last_seen = self.last_seen_tx.get(f"poly_{addr}")

                for act in activities:
                    tx_id     = act.get("conditionId", "") + str(act.get("timestamp", ""))
                    timestamp = int(act.get("timestamp", 0) or 0)

                    # Skip old trades or already-seen trades
                    if tx_id == last_seen:
                        break
                    if timestamp < cutoff:
                        continue

                    side         = (act.get("side") or "BUY").upper()
                    token_id     = act.get("asset", "")
                    condition_id = act.get("conditionId", "")
                    outcome      = act.get("outcome", "YES")
                    price        = float(act.get("price", 0) or 0)
                    size         = float(act.get("size", 0) or act.get("tokens", 0) or 0)
                    title        = act.get("title", "?")

                    if not token_id or price <= 0:
                        continue

                    # Apply cooldown only to BUY signals; SELL signals always pass through
                    if side == "BUY" and self.cooldowns.get(addr, 0) > now:
                        continue

                    wallet_signals.append({
                        "chain":         "polymarket",
                        "type":          "TRADE",
                        "token_id":      token_id,
                        "condition_id":  condition_id,
                        "outcome":       outcome,
                        "direction":     outcome,
                        "price":         price,
                        "question":      title,
                        "source_wallet":  addr,
                        "source_wr":      wallet.get("win_rate", 0),
                        "source_wilson":  wallet.get("wilson_score", wallet.get("win_rate", 0)),
                        "size":           size,
                        "timestamp":      timestamp,
                        "action":         side,
                        "source_name":    wallet.get("username", addr[:12]),
                        "tier":           wallet.get("tier", "proven"),
                        "wallet":         wallet.get("username", ""),
                    })

                if activities:
                    first_id = activities[0].get("conditionId", "") + str(activities[0].get("timestamp", ""))
                    self.last_seen_tx[f"poly_{addr}"] = first_id

                if wallet_signals:
                    log.info(f"  🔔 {addr[:12]}: {len(wallet_signals)} new Poly trade(s)")

                return wallet_signals

            except Exception as e:
                log.debug(f"  poll_polymarket({addr[:12]}): {e}")
                return []

        with ThreadPoolExecutor(max_workers=min(len(poly_wallets), 5)) as pool:
            futures = [pool.submit(_poll_wallet, w) for w in poly_wallets]
            for fut in as_completed(futures):
                signals.extend(fut.result())

        return signals


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 3: TRADE EXECUTION — Mirror detected trades
# ═══════════════════════════════════════════════════════════════════════════════


# ─── Polymarket Execution (CLOB order) ───────────────────────────────────────

def _init_polymarket():
    """Lazy-init Polymarket CLOB client."""
    if not POLYMARKET_PRIVATE_KEY:
        return None
    try:
        from py_clob_client.client import ClobClient
        client = ClobClient(POLY_HOST, key=POLYMARKET_PRIVATE_KEY,
                            chain_id=POLY_CHAIN_ID, signature_type=POLY_SIG_TYPE,
                            funder=POLYMARKET_FUNDER)
        creds = client.create_or_derive_api_creds()
        client.set_api_creds(creds)
        return client
    except Exception as e:
        log.error(f"Polymarket client init failed: {e}")
        return None


def get_copy_size(wallet_username: str, tier: str = "proven",
                   _perf_store: dict | None = None, copy_mult: float = 1.0) -> float:
    """
    Position size per trade: POLY_SIZE_PCT (15%) of current portfolio value,
    scaled by copy_mult, floored at the Polymarket marketable-BUY minimum ($1.00).
    No hard upper cap — uses all available money via portfolio % sizing.

    copy_mult [0.5 – 1.5] comes from _copy_size_mult() and reflects our own copy
    outcomes for this specific wallet.  It never gates execution — only adjusts size:
      - 1.0x  neutral / not enough data
      - >1.0x  our copies of this wallet have been profitable → lean in
      - <1.0x  our copies have been losing → reduce exposure without silencing

    Bounds:
      - floor: POLY_MARKETABLE_MIN_USD ($1.00) — exchange minimum, rejection otherwise
      - cap:   portfolio budget check in Executor (no per-trade hard cap)
    """
    base  = (_portfolio_value * POLY_SIZE_PCT) if _portfolio_value > 0 else POLY_BET_FLOOR
    sized = round(base * copy_mult, 2)
    # Floor at $1.20 — clears Polymarket's $1 exchange minimum after copy_mult scaling
    return max(POLY_BET_FLOOR, sized)


_HF_TIME_RE = re.compile(r'(\d{1,2}):(\d{2})\s*(AM|PM)\s*-\s*(\d{1,2}):(\d{2})\s*(AM|PM)',
                          re.IGNORECASE)

def _parse_market_end_ts(question: str) -> float | None:
    """
    Parse the market window end time from an HF title like
    'Bitcoin Up or Down - April 11, 5:05AM-5:10AM ET'
    and return it as a UTC unix timestamp for today (or tomorrow if past midnight).
    Returns None if the title has no recognisable time range.
    """
    m = _HF_TIME_RE.search(question)
    if not m:
        return None
    _h1, _m1, _p1, h2, m2, p2 = m.groups()
    try:
        from zoneinfo import ZoneInfo
        _tz = ZoneInfo("America/New_York")
        _now_et = datetime.now(_tz)
        _end_h  = int(h2) % 12 + (12 if p2.upper() == "PM" else 0)
        _end_m  = int(m2)
        _end_dt = _now_et.replace(hour=_end_h, minute=_end_m, second=0, microsecond=0)
        if _end_dt < _now_et:   # window already ended today → was yesterday's market
            _end_dt = _end_dt + timedelta(days=1)
        return _end_dt.timestamp()
    except Exception:
        return None


# ── R13 — Chain-only duration filter (reads chain_ingest's cid_stats.json) ───
# Enforces "only copy signals on markets resolving soon" using pure onchain
# data (condition_id first-seen + recent trade velocity). Zero API calls.
MAX_MARKET_AGE_SEC    = int(os.getenv("MAX_MARKET_AGE_SEC",    "3600"))  # reject cids trading >1h
MIN_VELOCITY_5M       = int(os.getenv("MIN_VELOCITY_5M",       "3"))     # min trades in last 5m
DURATION_FILTER_ON    = os.getenv("DURATION_FILTER_ON", "1").lower() not in ("0", "false", "no")
_CID_STATS_PATH       = str(_PathCT(__file__).resolve().parent / "cid_stats.json")
_CID_STATS_CACHE: dict = {"ts": 0.0, "data": {}, "mtime": 0.0}
_CID_STATS_CACHE_TTL  = 10.0  # refresh from disk at most every 10s


def _load_cid_stats() -> dict:
    """Load chain_ingest's cid_stats.json with TTL cache + mtime short-circuit.

    Returns the "cids" sub-dict, or empty dict on any failure (fail-open).
    """
    now = time.time()
    if now - _CID_STATS_CACHE["ts"] < _CID_STATS_CACHE_TTL:
        return _CID_STATS_CACHE["data"]
    try:
        st = os.stat(_CID_STATS_PATH)
    except FileNotFoundError:
        _CID_STATS_CACHE["ts"] = now
        return _CID_STATS_CACHE["data"]
    except Exception:
        return _CID_STATS_CACHE["data"]
    if st.st_mtime == _CID_STATS_CACHE["mtime"]:
        _CID_STATS_CACHE["ts"] = now
        return _CID_STATS_CACHE["data"]
    try:
        with open(_CID_STATS_PATH, "rb") as f:
            raw = f.read()
        payload = json.loads(raw)
        cids = payload.get("cids") or {}
        _CID_STATS_CACHE["data"]  = cids
        _CID_STATS_CACHE["mtime"] = st.st_mtime
        _CID_STATS_CACHE["ts"]    = now
    except Exception as e:
        log.debug(f"  cid_stats load failed: {type(e).__name__}: {e}")
    return _CID_STATS_CACHE["data"]


def _chain_only_duration_check(cid: str) -> tuple[bool, str]:
    """R13 — chain-only filter: is this cid a short-duration market?

    Returns (allow: bool, reason: str). Uses ONLY chain_ingest's cid_stats —
    no external API. Fails open if cid is unknown (chain_ingest may not have
    seen this cid yet, e.g. brand-new market created this block).

    Logic:
      BLOCK if cid_age > MAX_MARKET_AGE_SEC and not resolved
              (market has been trading >1h without resolving → long-duration)
      BLOCK if velocity_5m < MIN_VELOCITY_5M
              (even a newly-opened long market is quiet by HF standards)
      ALLOW otherwise (including cid-unknown case).
    """
    if not DURATION_FILTER_ON:
        return True, "filter_disabled"
    if not cid:
        return True, "no_cid"
    stats = _load_cid_stats()
    entry = stats.get(cid)
    if not entry:
        return True, "cid_unknown"  # fail-open — likely brand-new market
    now = time.time()
    first_ts = entry.get("first_ts") or 0
    resolved = bool(entry.get("resolved"))
    count_5m = int(entry.get("count_5m") or 0)
    age = now - first_ts if first_ts else 0
    if age > MAX_MARKET_AGE_SEC and not resolved:
        return False, f"age_{age/60:.0f}m>{MAX_MARKET_AGE_SEC//60}m"
    if count_5m < MIN_VELOCITY_5M:
        return False, f"vel_{count_5m}<{MIN_VELOCITY_5M}_per_5m"
    return True, f"ok_age={age/60:.0f}m_vel={count_5m}"


def _market_duration_mins(question: str) -> int | None:
    """
    Parse market duration from titles like:
      'Bitcoin Up or Down - April 6, 4:20AM-4:25AM ET'  → 5 min
      'Solana Up or Down - April 6, 4:15AM-4:30AM ET'   → 15 min
    Returns None if no time range found (non-HF market title).
    """
    m = _HF_TIME_RE.search(question)
    if not m:
        return None
    h1, m1, p1, h2, m2, p2 = m.groups()
    def to_mins(h, mn, p):
        h = int(h) % 12 + (12 if p.upper() == "PM" else 0)
        return h * 60 + int(mn)
    start = to_mins(h1, m1, p1)
    end   = to_mins(h2, m2, p2)
    if end <= start:          # crosses midnight
        end += 24 * 60
    return end - start


def execute_polymarket_copy(trade: dict, poly_client, active_count: int = 0,
                             copy_scores: dict = None, copy_mult: float = 1.0,
                             open_nonexp_count: int = 0,
                             market_end_ts: float = 0,
                             safety_future=None) -> float | bool:
    """
    Mirror a Polymarket position.

    If we already hold > COPY_LIMIT_OPEN_THRESHOLD (2) currently-held, non-expired
    positions, switch from the default GTC-at-source-price path to a GTD limit
    at (source_price × (1 − COPY_LIMIT_DISCOUNT)) with expiry = market end date.

    This risk-adjusts new entries once the agent is already loaded up — only
    add exposure if the market comes 20% below the whale's fill.  The order
    sits on the book until the market expires (good-till-market-expiry).
    """
    from py_clob_client.clob_types import OrderType

    token_id     = trade.get("token_id", "")
    condition_id = trade.get("condition_id", "")
    direction    = trade.get("direction", "YES")
    question     = trade.get("question", "?")
    price        = trade.get("price", 0)
    tier         = trade.get("tier", "proven")
    wallet       = trade.get("wallet", "")      # wallet username

    if not token_id:
        return False

    # ── R13 — Chain-only duration filter (onchain-only, no API) ──────────────
    # Reject signals on markets that have been trading >1h unresolved, OR
    # markets too quiet to be HF (5-min window trade velocity < threshold).
    # Uses cid_stats.json published by chain_ingest — zero API calls.
    _cid_for_filter = trade.get("condition_id") or ""
    _allow, _reason = _chain_only_duration_check(_cid_for_filter)
    if not _allow:
        log.warning(
            f"  ⏭ Skip \"{question[:50]}\": chain-duration filter — {_reason} "
            f"[cid={_cid_for_filter[:12]}… whale@{price:.3f}]"
        )
        return False

    # ── Near-expiry guard for HF markets ─────────────────────────────────────
    # Chain detection latency ~2-4s, order execution ~2s → 8s is enough buffer.
    # CLOB rejects orders on expired markets, so this is a soft safety only.
    _dur_mins = _market_duration_mins(question)
    if _dur_mins:
        _end_ts      = _parse_market_end_ts(question)
        if _end_ts is None:
            _end_ts = time.time() + _dur_mins * 60   # fallback: assume just started
        _secs_left   = _end_ts - time.time()
        # Chain detection latency ~2-4s + order execution ~2s = ~6s minimum needed.
        # Audit 2026-04-11: 15s grace was killing 20% of otherwise-good signals.
        # Lowered to 8s — still 2s buffer above the pipeline worst case.
        _grace_secs  = 8
        if _secs_left < _grace_secs:
            log.warning(
                f"  ⏭ Skip \"{question[:50]}\": market expiring in {_secs_left:.0f}s "
                f"(grace={_grace_secs:.0f}s, window={_dur_mins}min) [whale@{price:.3f}]"
            )
            return False

    # Safety check + CLOB cache pre-warm run concurrently.
    # The 3 CLOB metadata GETs (tick-size, neg-risk, fee-rate) take ~1.5s on
    # first call per token_id but are cached indefinitely after. By firing them
    # in parallel with the safety check, the first order pays 0s instead of 1.5s.
    # Chain signals: _execute() pre-fires the safety check at the top of the call
    # path (before validate_buy_signal) and passes the future here — we reuse the
    # result instead of making a duplicate REST call (saves ~0.5-1.5s).
    _is_chain = trade.get("_source") == "chain"

    def _prewarm_clob(client, tid):
        try:
            client.get_tick_size(tid)
            client.get_neg_risk(tid)
            client.get_fee_rate_bps(tid)
        except Exception:
            pass  # cache miss is not fatal — create_order will fetch on demand

    fut_warm = _SAFETY_POOL.submit(_prewarm_clob, poly_client, token_id)

    # Use pre-fired future if caller already started the safety check; otherwise run inline.
    if safety_future is not None:
        try:
            safe, reason = safety_future.result(timeout=12)
        except Exception as _sf_exc:
            log.warning(f"  🛡️  Safety future failed ({_sf_exc}), retrying inline")
            safe, reason = check_poly_market_safety(token_id, whale_price=price,
                                                    condition_id=condition_id,
                                                    skip_status=_is_chain,
                                                    fast_fail=_is_chain)
    else:
        safe, reason = check_poly_market_safety(token_id, whale_price=price,
                                                condition_id=condition_id,
                                                skip_status=_is_chain,
                                                fast_fail=_is_chain)

    if not safe:
        fut_warm.cancel()
        log.warning(f"  🛡️  Skip \"{question[:40]}\": {reason} [whale@{price:.3f}]")
        return False
    # Ensure pre-warm finished (should already be done — safety check takes longer)
    try:
        fut_warm.result(timeout=5)
    except Exception:
        pass

    # Size based on Phase 2 efficiency-based positioning, scaled by copy outcome multiplier
    copy_size = get_copy_size(wallet, tier, copy_mult=copy_mult)

    _wallet_addr_key = (trade.get("source_wallet") or "").lower()
    _copy_resolved = 0
    if copy_scores and _wallet_addr_key:
        _copy_resolved = copy_scores.get(_wallet_addr_key, {}).get("copy_resolved", 0)

    # ── Mode selection: GTC-at-source-price vs GTD-at-discount ──────────────
    # Default (trades 1-2): GTC limit at exactly the whale's entry price.
    # Limit-discount mode (trade 3+): kicks in when open_nonexp_count > 2.
    # We post a GTD limit at source × 0.80 (20% discount), good till market
    # expiry — the order sits on the book until the market resolves.
    use_limit_discount = open_nonexp_count > COPY_LIMIT_OPEN_THRESHOLD

    if use_limit_discount:
        # Require a non-zero source price — we're specifically betting that the
        # market will come down to 80% of the whale's fill. No price, no trade.
        try:
            _src_price = float(price or 0)
        except (TypeError, ValueError):
            _src_price = 0.0
        if _src_price <= 0:
            log.warning(
                f"  ⏭ Skip limit-discount: no source price on activity record "
                f"for \"{question[:40]}\" (open_nonexp={open_nonexp_count})"
            )
            return False

        # CLOB tick size = 0.001. Round down (floor to tick) so we never
        # unintentionally pay above the discount target.
        raw_limit = _src_price * (1 - COPY_LIMIT_DISCOUNT)
        limit_price = max(0.01, math.floor(raw_limit * 1000) / 1000)

        size_in_shares = round(copy_size / limit_price, 4)

        # ── Expiry: good-till-market-expiry ──────────────────────────────
        # Use the market_end_ts passed by the caller (authoritative), then
        # try _parse_market_end_ts() from the question string (HF markets).
        # CLOB requires expiration ≥ 60s in the future. Skip if the market
        # ends within 90s — a discounted resting order won't fill in time.
        _mkt_end = market_end_ts if market_end_ts and market_end_ts > time.time() + 90 else None
        if not _mkt_end:
            _mkt_end = _parse_market_end_ts(question)

        _now = time.time()
        if _mkt_end and _mkt_end > _now + 90:
            # CLOB requires expiration ≥ 60s in the future — use market end
            expires_at = int(_mkt_end)
            _expiry_label = f"market-expiry ({datetime.fromtimestamp(_mkt_end, tz=timezone.utc).strftime('%H:%M UTC')})"
        else:
            # Market ending soon or unknown — fall back to legacy TTL so the
            # order still gets placed (may fill immediately at discount price)
            expires_at = int(_now) + COPY_LIMIT_TTL_SEC
            _expiry_label = f"fallback {COPY_LIMIT_TTL_SEC}s"

        log.info(
            f"  → COPY POLY [LIMIT-DISCOUNT]: {direction} on \"{question[:50]}\" "
            f"src={_src_price:.3f} → limit={limit_price:.3f} (−{COPY_LIMIT_DISCOUNT:.0%}) "
            f"(${copy_size}) [GTD {_expiry_label}, open_nonexp={open_nonexp_count}, "
            f"{_copy_resolved} resolved copies]"
        )

        try:
            from py_clob_client.clob_types import OrderArgs
            args = OrderArgs(
                token_id=token_id, price=limit_price, size=size_in_shares,
                side="BUY", expiration=expires_at,
            )
            signed = poly_client.create_order(args)
            resp   = poly_client.post_order(signed, OrderType.GTD)

            if resp and resp.get("success"):
                taking_raw = float(resp.get("takingAmount", 0) or 0)
                making_raw = float(resp.get("makingAmount", 0) or 0)
                # makingAmount is in USDC micro-units (1e6) for BUY orders
                actual_usdc  = making_raw / 1e6 if making_raw > 1000 else making_raw
                actual_shares = taking_raw / 1e6 if taking_raw > 1000 else taking_raw
                filled = actual_usdc > 0
                log.info(
                    f"  ✅ GTD limit placed! ${copy_size} @ {limit_price:.3f} "
                    f"shares={size_in_shares} [{_expiry_label}] "
                    f"actual_usdc=${actual_usdc:.4f} actual_shares={actual_shares:.4f} immediate_fill={filled}"
                )
                # Return ACTUAL filled shares (not intended). An unfilled
                # resting limit should NOT be journaled as a COPY yet — the
                # harvest / reconciliation loop picks it up when /positions
                # sees the fill.
                return actual_shares if filled else False
            else:
                err_msg = str(resp) if resp else "no response"
                log.warning(f"  ⚠️ GTD limit rejected: {err_msg}")
                return False
        except Exception as e:
            err = str(e)
            if "minimum" in err.lower() or "size" in err.lower():
                log.warning(f"  ⏭ Skip: limit-discount below market minimum \"{question[:50]}\" — {err}")
            else:
                _log_error("COPY_LIMIT_FAIL", f"Polymarket limit-discount copy failed: {e}", err)
                log.error(f"  Polymarket limit-discount copy failed: {e}")
            return False

    # ── Default path: GTC limit with slippage awareness ─────────────────────
    # If the best ask is BELOW the whale's fill price (market moved in our
    # favor), enter at best_ask + SLIPPAGE_TOLERANCE instead of the whale's
    # stale price. This avoids posting an over-priced limit that sits unmatched
    # while the market runs away.
    active_position_count = active_count
    _whale_price = min(0.99, max(0.01, round(price, 4)))
    # Reuse cached orderbook if safety check already fetched it
    _ob_best_ask = _whale_price
    try:
        with _safety_cache_lock:
            _ob_entry = _orderbook_cache.get(token_id)
        if _ob_entry and _ob_entry[0] > time.time():
            _cached_asks = _ob_entry[1][1]  # (bids, asks, err)
            if _cached_asks:
                _ob_best_ask = float(_cached_asks[0][0])  # best ask price
    except Exception:
        pass
    if _ob_best_ask < _whale_price:
        # Market moved down — use current best ask + slippage buffer
        limit_price = min(0.99, round(_ob_best_ask + SLIPPAGE_TOLERANCE, 4))
    else:
        limit_price = _whale_price
    order_mode  = f"GTC@{limit_price:.3f}"

    log.info(
        f"  → COPY POLY: {direction} on \"{question[:50]}\" @ {price:.3f} "
        f"(${copy_size}) [GTC limit={limit_price:.3f}, {active_position_count} active, "
        f"open_nonexp={open_nonexp_count}, {_copy_resolved} resolved copies]"
    )

    # ── DRY_RUN: simulate the fill without placing a real order ──────────────
    if DRY_RUN:
        size_in_shares = round(copy_size / limit_price, 4)
        log.info(
            f"  🧪 SIM_BUY: {direction} \"{question[:50]}\" @ {limit_price:.3f} "
            f"${copy_size} shares={size_in_shares} [DRY_RUN — no real order]"
        )
        # Write to simulation journal for later analysis
        try:
            with open(_SIM_JOURNAL, "a") as _sjf:
                _sjf.write(json.dumps({
                    "event": "SIM_BUY", "ts": datetime.now(timezone.utc).isoformat(),
                    "question": question[:80], "direction": direction,
                    "token_id": token_id, "condition_id": trade.get("condition_id", ""),
                    "whale_price": price, "sim_entry": limit_price,
                    "size_usdc": copy_size, "shares": size_in_shares,
                    "source_name": trade.get("source_name", ""),
                    "source_wallet": trade.get("source_wallet", ""),
                }) + "\n")
        except Exception:
            pass
        return size_in_shares  # simulate a successful fill

    try:
        # ── GTC limit order at whale's entry price ────────────────────────────────────
        # We size by OUR threshold (10% of portfolio), not the whale's position size.
        # Polymarket accepts fractional shares — no artificial minimum enforced here.
        from py_clob_client.clob_types import OrderArgs
        size_in_shares = round(copy_size / limit_price, 4)

        args   = OrderArgs(token_id=token_id, price=limit_price, size=size_in_shares, side="BUY")
        signed = poly_client.create_order(args)
        resp   = poly_client.post_order(signed, OrderType.GTC)

        if resp and resp.get("success"):
            taking_raw = float(resp.get("takingAmount", 0) or 0)
            making_raw = float(resp.get("makingAmount", 0) or 0)
            # For BUY: makingAmount=USDC spent, takingAmount=shares received
            actual_usdc   = making_raw / 1e6 if making_raw > 1000 else making_raw
            actual_shares = taking_raw / 1e6 if taking_raw > 1000 else taking_raw
            # If response doesn't report fill amounts (older API), fall back to intended
            if actual_shares <= 0:
                actual_shares = size_in_shares
            log.info(
                f"  ✅ GTC limit placed! ${copy_size} @ {limit_price:.3f} "
                f"shares={size_in_shares} actual_shares={actual_shares:.4f} actual_usdc=${actual_usdc:.4f}"
            )
            return actual_shares  # return ACTUAL filled shares for journal logging
        else:
            err_msg = str(resp) if resp else "no response"
            # Polymarket rejected even after 5-share bump (e.g., price changed, market closed)
            if "minimum" in err_msg.lower() or "size" in err_msg.lower():
                log.warning(
                    f"  ⏭ Skip: API rejected order — {err_msg} "
                    f"(${copy_size:.2f} / {size_in_shares:.4f} shares below market minimum)"
                )
            else:
                log.warning(f"  ⚠️ GTC limit rejected: {err_msg}")
            return False

    except Exception as e:
        err = str(e)
        if "minimum" in err.lower() or "size" in err.lower():
            log.warning(f"  ⏭ Skip: order below market minimum \"{question[:50]}\" — {err}")
        else:
            _log_error("COPY_FAIL", f"Polymarket copy failed: {e}", err)
            log.error(f"  Polymarket copy failed: {e}")
            # Auth errors (401/403) → force re-derive API key
            if any(code in err for code in ("401", "403", "AUTHENTICATION", "Unauthorized")):
                try:
                    _invalidate_client()
                except NameError:
                    pass  # _invalidate_client not yet defined at module level
        return False


def execute_polymarket_sell(token_id: str, question: str, source_name: str, poly_client) -> bool:
    """
    Mirror an exit: sell our full position in a market when the copied wallet sells.
    Queries our live on-chain balance so we always sell the exact amount we hold.
    """
    from py_clob_client.clob_types import MarketOrderArgs, OrderType
    try:
        from eth_account import Account
        # Positions are held under the proxy (funder) wallet, not the signing EOA
        address = (POLYMARKET_FUNDER or Account.from_key(POLYMARKET_PRIVATE_KEY).address).lower()

        # data-api returns open positions with balance > 0
        r = _SESSION.get(f"{POLY_DATA}/positions",
                         params={"user": address, "sizeThreshold": "0.01"},
                         timeout=10)
        if not r.ok:
            log.warning(f"  Exit mirror: can't fetch positions ({r.status_code})")
            return False

        positions = r.json()
        def _pos_token(p):
            a = p.get("asset", "")
            return a if isinstance(a, str) and a else p.get("asset_id", "")

        our_pos = next(
            (p for p in positions
             if _pos_token(p) == token_id
             and float(p.get("size", 0) or 0) > 0),
            None
        )

        if not our_pos:
            log.info(f"  Exit skip \"{question[:40]}\": we don't hold this position")
            return False

        balance = float(our_pos.get("size") or 0)
        log.info(f"  → EXIT MIRROR ({source_name}): SELL {balance:.2f} shares of \"{question[:50]}\"")

        args   = MarketOrderArgs(token_id=token_id, amount=balance,
                                 side="SELL", order_type=OrderType.FOK)
        signed = poly_client.create_market_order(args)
        resp   = poly_client.post_order(signed, OrderType.FOK)

        if resp and resp.get("success"):
            proceeds = float(resp.get("takingAmount", 0) or 0) / 1e6
            log.info(f"  ✅ Exit filled! Received ${proceeds:.3f} USDC  (held {balance:.2f} shares)")
            return True
        else:
            log.warning(f"  ⚠ Exit sell failed: {resp}")
            return False

    except Exception as e:
        log.error(f"  Polymarket exit failed: {e}")
        err = str(e)
        if any(code in err for code in ("401", "403", "AUTHENTICATION", "Unauthorized")):
            try:
                _invalidate_client()
            except NameError:
                pass
        return False


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 4: STATE MANAGER
# ═══════════════════════════════════════════════════════════════════════════════

_SCRIPT_DIR_SM = os.path.dirname(os.path.abspath(__file__))

def _atomic_json_write(path: str, data):
    """Write JSON atomically via tmp + os.replace."""
    tmp = path + ".tmp"
    try:
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except Exception as e:
        log.debug(f"  atomic write failed ({path}): {e}")


class StateManager:
    """Thread-safe owner of all mutable state for the copy-trade bot."""

    def __init__(
        self,
        *,
        copy_scores: dict,
        wallet_performance: dict,
        position_source: dict,
        wilson_external_scores: dict,
        wilson_leader_meta: dict,
        stats: dict,
        poly_budget: float,
        portfolio_value: float,
        min_wilson_score: float,
        max_open_positions: int,
        copy_score_min_resolved: int,
        lock_ttl: float,
        wilson_max_outcomes: int = 50,
    ):
        self._lock = threading.Lock()

        self._stats = stats
        self._copy_scores = copy_scores
        self._wallet_performance = wallet_performance
        self._position_source = position_source
        self._wilson_external_scores = wilson_external_scores
        self._wilson_leader_meta = wilson_leader_meta

        self._bought_questions: dict = {}
        self._bought_markets: dict = {}
        self._bought_token_ids: dict = {}
        self._wallet_active_positions: dict = {}
        self._token_id_end_ts: dict = {}

        # Rehydrate CB-3 skips from disk so state survives restart and is
        # readable by wilson_chain_discover (Option A: zero leaderboard_score
        # for wallets currently in the 1h CB-3 window).
        self._cb_skipped: dict = _load_cb_skipped(max_age=3600.0)
        self._pending_signals: set = set()

        self._poly_budget = poly_budget
        self._portfolio_value = portfolio_value

        self._last_day = datetime.now().date()

        self.MIN_WILSON_SCORE = min_wilson_score
        self.MAX_OPEN_POSITIONS = max_open_positions
        self.COPY_SCORE_MIN_RESOLVED = copy_score_min_resolved
        self.LOCK_TTL = lock_ttl
        self.WILSON_MAX_OUTCOMES = wilson_max_outcomes

        self._COPY_SCORES_FILE = os.path.join(_SCRIPT_DIR_SM, "copy_scores.json")
        self._WALLET_PERF_FILE = os.path.join(_SCRIPT_DIR_SM, "wallet_performance.json")
        self._POS_SOURCE_FILE = os.path.join(_SCRIPT_DIR_SM, "position_source.json")
        self._LOCK_FILE = os.path.join(_SCRIPT_DIR_SM, "market_lock.json")
        self._DAILY_LOSS_FILE = os.path.join(_SCRIPT_DIR_SM, "daily_loss.json")

    # ── Read-only snapshots ──────────────────────────────────────────────────

    def snapshot(self) -> dict:
        with self._lock:
            return copy.deepcopy(self._stats)

    def get_stats(self, key: str, default=None):
        with self._lock:
            return self._stats.get(key, default)

    def get_budget(self) -> float:
        with self._lock:
            return self._poly_budget

    def get_portfolio_value(self) -> float:
        with self._lock:
            return self._portfolio_value

    def get_deployed(self) -> float:
        with self._lock:
            return self._stats.get("deployed_usdc", 0.0)

    def open_position_count(self) -> int:
        with self._lock:
            return len(self._bought_token_ids)

    def get_open_token_ids(self) -> dict:
        with self._lock:
            return dict(self._bought_token_ids)

    def get_position_source(self) -> dict:
        with self._lock:
            return dict(self._position_source)

    def get_copy_scores(self) -> dict:
        with self._lock:
            return copy.deepcopy(self._copy_scores)

    def get_wallet_performance(self) -> dict:
        with self._lock:
            return copy.deepcopy(self._wallet_performance)

    def get_wilson_scores(self) -> dict:
        with self._lock:
            return dict(self._wilson_external_scores)

    def get_wilson_meta(self) -> dict:
        with self._lock:
            return copy.deepcopy(self._wilson_leader_meta)

    def get_cb_skipped(self) -> dict:
        with self._lock:
            return dict(self._cb_skipped)

    def get_wallet_active_positions(self) -> dict:
        with self._lock:
            return {k: set(v) for k, v in self._wallet_active_positions.items()}

    # ── Signal validation ────────────────────────────────────────────────────

    def validate_buy_signal(self, signal: dict) -> tuple:
        src_addr = (signal.get("source_wallet", signal.get("source", "")) or "").lower()
        question = (signal.get("question", "") or "").strip()
        tid = signal.get("token_id", "")
        cid = signal.get("condition_id", "")

        with self._lock:
            # Check CB skip window FIRST so wallets zeroed by Option A (dropped
            # from leaderboard) get the correct reason instead of a misleading
            # "Wilson 0.000 < 0.4" (which happens when addr missing from
            # _wilson_external_scores defaults to 0.0).
            if src_addr in self._cb_skipped:
                return (False, "in CB skip window", {})
            cd_until = self._copy_scores.get(src_addr, {}).get("cooldown_until", 0.0)
            if cd_until > time.time():
                return (False, "in cooldown", {})
            source_score = self._wilson_external_scores.get(src_addr, 0.0)
            if source_score < self.MIN_WILSON_SCORE:
                # Distinguish "not on leaderboard at all" from "low score" —
                # both default to 0.0 in the dict but have different meanings.
                if src_addr not in self._wilson_external_scores:
                    return (False, "not on leaderboard", {})
                return (False, f"Wilson {source_score:.3f} < {self.MIN_WILSON_SCORE}", {})
            copy_mult = self._copy_size_mult(src_addr) * self._streak_size_mult(src_addr)
            if question and self._lock_alive(self._bought_questions, question):
                return (False, f"already holding \"{question[:50]}\"", {})
            if cid and self._lock_alive(self._bought_markets, cid):
                return (False, f"already entered condition {cid[:16]}...", {})
            if tid and tid in self._bought_token_ids:
                return (False, f"repeat token {tid[:16]}...", {})
            if len(self._bought_token_ids) >= self.MAX_OPEN_POSITIONS:
                return (False, f"global cap {len(self._bought_token_ids)}/{self.MAX_OPEN_POSITIONS}", {})
            active_for_wallet = self._wallet_active_positions.get(src_addr, set())
            cap = self._wallet_cap(src_addr)
            if len(active_for_wallet) >= cap:
                return (False, f"per-wallet cap {len(active_for_wallet)}/{cap}", {})
            meta = {
                "copy_mult": copy_mult,
                "wallet_cap": cap,
                "open_nonexpired": self._count_open_nonexpired(),
            }
            return (True, "", meta)

    def check_portfolio_cap(self, copy_amt: float) -> bool:
        with self._lock:
            return (self._stats.get("deployed_usdc", 0.0) + copy_amt) > self._poly_budget

    # ── Fill recording ───────────────────────────────────────────────────────

    def record_buy_fill(
        self, *, src_addr: str, src_name: str, tid: str, cid: str,
        question: str, actual_usdc: float, market_end_ts: float,
        tier: str = "proven",
    ):
        src_addr = src_addr.lower()
        with self._lock:
            self._stats["fills"] = self._stats.get("fills", 0) + 1
            self._stats["daily_trades"] = self._stats.get("daily_trades", 0) + 1
            self._stats["deployed_usdc"] = self._stats.get("deployed_usdc", 0.0) + actual_usdc
            q = question.strip()
            if q:
                self._lock_set(self._bought_questions, q, expiry=market_end_ts)
            if cid:
                self._lock_set(self._bought_markets, cid, expiry=market_end_ts)
            self._save_market_lock_internal()
            self._bought_token_ids[tid] = time.time()
            if src_addr:
                self._wallet_active_positions.setdefault(src_addr, set()).add(tid)
                self._position_source[tid] = src_addr
                self._save_position_source_internal()
            perf = self._wallet_performance.setdefault(src_addr, {
                "fills": 0, "net_pnl": 0.0,
                "username": src_name, "last_fill_ts": 0,
                "consecutive_losses": 0,
            })
            perf["fills"] += 1
            perf["last_fill_ts"] = time.time()
            perf["net_pnl"] -= actual_usdc
            self._save_wallet_performance_internal()

    def record_sell_fill(self, *, tid: str, src_addr: str, exit_usdc: float):
        src_addr = src_addr.lower()
        with self._lock:
            self._stats["fills"] = self._stats.get("fills", 0) + 1
            self._stats["deployed_usdc"] = max(0.0,
                self._stats.get("deployed_usdc", 0.0) - exit_usdc)
            self._bought_token_ids.pop(tid, None)
            if src_addr and src_addr in self._wallet_active_positions:
                self._wallet_active_positions[src_addr].discard(tid)

    def increment_copies(self):
        with self._lock:
            self._stats["copies"] = self._stats.get("copies", 0) + 1

    # ── Harvest / outcome recording ──────────────────────────────────────────

    def record_harvest_result(self, entry_won: float, harvested_lost: float):
        """
        entry_won:      sum of entry_usdc for all winning positions redeemed this cycle
                        (NOT exit/redemption value — using exit would over-decrement on wins)
        harvested_lost: sum of initialValue for all losing positions detected this cycle
                        (initialValue IS the entry cost, so no correction needed)
        """
        with self._lock:
            if entry_won > 0:
                old = self._stats.get("deployed_usdc", 0.0)
                self._stats["deployed_usdc"] = max(0.0, old - entry_won)
                log.info(f"  Harvest freed ${entry_won:.2f} (entry cost) -> deployed ${old:.2f} -> ${self._stats['deployed_usdc']:.2f}")
            if harvested_lost > 0:
                self._stats["deployed_usdc"] = max(0.0,
                    self._stats.get("deployed_usdc", 0.0) - harvested_lost)
                # Persist daily loss atomically so circuit breaker survives crashes
                today_iso = datetime.now().strftime("%Y-%m-%d")
                old_loss = self._stats.get("daily_loss_usd", 0.0)
                self._stats["daily_loss_usd"] = old_loss + harvested_lost
                _save_daily_loss(today_iso, self._stats["daily_loss_usd"])

    def remove_position(self, tid: str):
        with self._lock:
            self._bought_token_ids.pop(tid, None)
            src = self._position_source.pop(tid, None)
            if src and src in self._wallet_active_positions:
                self._wallet_active_positions[src].discard(tid)

    def update_copy_scores(self, new_scores: dict):
        with self._lock:
            self._copy_scores.update(new_scores)
            self._save_copy_scores_internal()

    def persist_after_harvest(self):
        with self._lock:
            self._save_copy_scores_internal()
            self._save_wallet_performance_internal()

    # ── Watchlist ────────────────────────────────────────────────────────────

    def update_wilson_scores(self, scores: dict, meta: dict):
        with self._lock:
            self._wilson_external_scores.clear()
            self._wilson_external_scores.update(scores)
            self._wilson_leader_meta.clear()
            self._wilson_leader_meta.update(meta)

    # ── Risk guard (CB-3 / CB-8) ─────────────────────────────────────────────

    def set_cb_skip(self, addr: str, duration: float = 3600):
        with self._lock:
            self._cb_skipped[addr] = time.time()
            _save_cb_skipped(self._cb_skipped)

    def expire_cb_skips(self, max_age: float = 3600) -> list:
        now = time.time()
        expired = []
        with self._lock:
            for addr in list(self._cb_skipped):
                if (now - self._cb_skipped[addr]) >= max_age:
                    del self._cb_skipped[addr]
                    expired.append(addr)
            if expired:
                _save_cb_skipped(self._cb_skipped)
        return expired

    def get_active_streaks(self, active_addrs: set) -> list:
        with self._lock:
            result = []
            for addr, wp in self._wallet_performance.items():
                if addr in active_addrs:
                    result.append((
                        addr,
                        wp.get("username", addr[:12]),
                        wp.get("consecutive_losses", 0),
                    ))
            return result

    # ── Janitor (lock pruning) ───────────────────────────────────────────────

    def prune_locks(self):
        with self._lock:
            now = time.time()
            for d in (self._bought_questions, self._bought_markets):
                stale = [k for k, exp in d.items() if exp < now]
                for k in stale:
                    del d[k]
            active_tids = set(self._position_source.keys())
            stale_tids = [k for k in self._bought_token_ids if k not in active_tids]
            for k in stale_tids:
                del self._bought_token_ids[k]
            self._pending_signals.clear()
            self._save_market_lock_internal()

    # ── Budget / sweep ───────────────────────────────────────────────────────

    def update_budget(self, budget: float, portfolio_value: float = 0.0):
        with self._lock:
            self._poly_budget = budget
            if portfolio_value > 0:
                self._portfolio_value = portfolio_value

    def set_deployed(self, deployed: float):
        with self._lock:
            self._stats["deployed_usdc"] = round(deployed, 2)

    def refresh_token_end_ts(self, mapping: dict):
        with self._lock:
            self._token_id_end_ts.update(mapping)

    # ── Daily reset ──────────────────────────────────────────────────────────

    def maybe_reset_daily(self) -> bool:
        today = datetime.now().date()
        with self._lock:
            if today != self._last_day:
                self._stats["daily_trades"] = 0
                self._last_day = today
                return True
            return False

    # ── Startup ──────────────────────────────────────────────────────────────

    def load_market_locks(self):
        try:
            now = time.time()
            age = now - os.path.getmtime(self._LOCK_FILE)
            if age > self.LOCK_TTL:
                log.info(f"  Market lock file is {age/60:.0f}m old -- starting fresh")
                return
            with open(self._LOCK_FILE) as f:
                data = json.load(f)
            qs = data.get("questions", {})
            cs = data.get("conditions", {})
            if isinstance(qs, list):
                for q in qs:
                    self._bought_questions[q] = now + self.LOCK_TTL
                for c in (cs if isinstance(cs, list) else []):
                    self._bought_markets[c] = now + self.LOCK_TTL
            else:
                for q, exp in qs.items():
                    if isinstance(exp, (int, float)) and exp > now:
                        self._bought_questions[q] = exp
                for c, exp in cs.items():
                    if isinstance(exp, (int, float)) and exp > now:
                        self._bought_markets[c] = exp
            n = len(self._bought_questions)
            if n:
                log.info(f"  Restored {n} market lock(s) from disk")
        except (FileNotFoundError, json.JSONDecodeError, KeyError):
            pass

    def rebuild_bought_token_ids(self):
        for tid in self._position_source:
            self._bought_token_ids[tid] = time.time()

    # ── Direct access bridge (for harvest/sweep/stop-loss) ───────────────────

    def locked(self):
        return _LockedState(self)

    # ── Internal helpers (called under lock) ─────────────────────────────────

    def _copy_size_mult(self, addr: str) -> float:
        ce = self._copy_scores.get(addr.lower(), {})
        if ce.get("copy_resolved", 0) < self.COPY_SCORE_MIN_RESOLVED:
            return 1.0
        cw = _copy_wilson_score(ce)
        if cw <= 0:
            return 0.5
        return max(0.5, min(1.5, cw / self.MIN_WILSON_SCORE))

    def _streak_size_mult(self, addr: str) -> float:
        losses = self._wallet_performance.get(addr, {}).get("consecutive_losses", 0)
        if losses <= 0:
            return 1.00
        elif losses == 1:
            return 0.75
        elif losses == 2:
            return 0.50
        else:
            return 0.25

    def _wallet_cap(self, addr: str) -> int:
        meta = self._wilson_leader_meta.get(addr.lower(), {})
        ws = meta.get("hf_score", 0.0)
        resolved = meta.get("hf_trades", 0)
        if ws >= 0.60 and resolved >= 20:
            return 3
        elif ws >= 0.50 and resolved >= 30:
            return 3
        elif ws >= 0.50:
            return 2
        return 1

    def _count_open_nonexpired(self) -> int:
        now = time.time()
        n = 0
        for tid in self._bought_token_ids:
            end = self._token_id_end_ts.get(tid)
            if end is None or end > now:
                n += 1
        return n

    def _lock_alive(self, lock_dict: dict, key: str) -> bool:
        exp = lock_dict.get(key)
        return exp is not None and time.time() < exp

    def _lock_set(self, lock_dict: dict, key: str, expiry: float | None = None):
        lock_dict[key] = expiry if expiry is not None else (time.time() + self.LOCK_TTL)

    def _save_copy_scores_internal(self):
        _atomic_json_write(self._COPY_SCORES_FILE, self._copy_scores)

    def _save_wallet_performance_internal(self):
        _atomic_json_write(self._WALLET_PERF_FILE, self._wallet_performance)

    def _save_position_source_internal(self):
        _atomic_json_write(self._POS_SOURCE_FILE, self._position_source)

    def _save_market_lock_internal(self):
        now = time.time()
        qs = {k: exp for k, exp in self._bought_questions.items() if exp > now}
        cs = {k: exp for k, exp in self._bought_markets.items() if exp > now}
        data = {"date": datetime.now().date().isoformat(), "questions": qs, "conditions": cs}
        _atomic_json_write(self._LOCK_FILE, data)


class _LockedState:
    """Context manager that holds the StateManager lock and exposes raw dicts."""

    def __init__(self, sm: StateManager):
        self._sm = sm

    def __enter__(self):
        self._sm._lock.acquire()
        return self

    def __exit__(self, *exc):
        self._sm._lock.release()

    @property
    def stats(self):
        return self._sm._stats

    @property
    def copy_scores(self):
        return self._sm._copy_scores

    @property
    def wallet_performance(self):
        return self._sm._wallet_performance

    @property
    def position_source(self):
        return self._sm._position_source

    @property
    def bought_token_ids(self):
        return self._sm._bought_token_ids

    @property
    def bought_markets(self):
        return self._sm._bought_markets

    @property
    def bought_questions(self):
        return self._sm._bought_questions

    @property
    def wallet_active_positions(self):
        return self._sm._wallet_active_positions

    @property
    def poly_budget(self):
        return self._sm._poly_budget


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 5: WORKERS — independent tasks on their own timers
# ═══════════════════════════════════════════════════════════════════════════════

_SCRIPT_DIR_W = _PathCT(__file__).resolve().parent


class Executor:
    """Blocks on _chain_queue.get(), validates via StateManager, fires orders."""

    def __init__(self, state, chain_queue, get_client, journal_fn, market_end_ts_fn):
        self.state = state
        self._queue = chain_queue
        self._get_client = get_client
        self._append_journal = journal_fn
        self._market_end_ts = market_end_ts_fn
        self._poly_client = None

    def run_forever(self):
        while True:
            try:
                signal = self._queue.get()
            except Exception:
                continue
            if signal is None:
                break
            try:
                self._execute(signal)
            except Exception as e:
                log.warning(f"  ⚡ Executor error: {type(e).__name__}: {e}")

    def _ensure_client(self):
        if self._poly_client is None:
            for _ in range(3):
                self._poly_client = self._get_client()
                if self._poly_client:
                    return True
                time.sleep(1)
        return self._poly_client is not None

    def _execute(self, signal: dict):
        if signal.get("chain", "") != "polymarket":
            return

        action   = signal.get("action", "BUY").upper()
        source   = signal.get("source_wallet", signal.get("source", ""))
        src_addr = (source or "").lower()
        src_name = signal.get("source_name", source[:12] if source else "?")
        question = signal.get("question", "?")
        tid      = signal.get("token_id", "")
        cid      = signal.get("condition_id", "")
        price    = signal.get("price", 0)
        tier     = signal.get("tier", "proven")
        _is_chain = signal.get("_source") == "chain"

        # ── Pre-fire safety check immediately ───────────────────────────────
        # Runs concurrently while validate_buy_signal + cap checks execute (~0ms
        # each). By the time we reach execute_polymarket_copy the result is ready.
        # Also registers the token with the proactive warmer so subsequent signals
        # on the same market get instant cache hits.
        _fut_safety = None
        if action == "BUY" and tid:
            _warmer_register(tid)
            _fut_safety = _SAFETY_POOL.submit(
                check_poly_market_safety, tid, price, cid,
                _is_chain,   # skip_status
                _is_chain,   # fast_fail
            )

        log.info(f"\n  ⚡ INSTANT chain signal: {src_name} → \"{question[:50]}\" [{action}]")

        if action == "SELL":
            if not self._ensure_client():
                log.warning("  ⚡ No client for exit — skip")
                return
            sold = execute_polymarket_sell(tid, question, src_name, self._poly_client)
            if sold:
                exit_size = get_copy_size(src_name, tier,
                    _perf_store=self.state.get_wallet_performance())
                self.state.record_sell_fill(tid=tid, src_addr=src_addr, exit_usdc=exit_size)
                self._append_journal({
                    "event": "EXIT", "fill_num": self.state.get_stats("fills", 0),
                    "wallet_name": src_name, "wallet_addr": src_addr,
                    "tier": tier, "market": question, "condition_id": cid,
                    "token_id": tid, "direction": signal.get("outcome", ""),
                    "price": signal.get("price", 0), "size_usdc": exit_size,
                    "deployed_after": self.state.get_deployed(),
                })
                log.info(f"  ⚡ Exit filled! Deployed: ${self.state.get_deployed():.2f}")
            return

        ok, reason, meta = self.state.validate_buy_signal(signal)
        if not ok:
            log.info(f"  ⚡ Skip: {src_name} — {reason}")
            # Phase 1 event-log mirror — track why we declined.
            # R16: normalized schema (same shape at both reject sites).
            _evlog_emit(
                "signal_rejected",
                wallet=src_addr,
                condition_id=cid,
                source_name=src_name,
                tier=tier,
                token_id=tid,
                reason=reason,
                stage="gate",
                price=signal.get("price", 0),
                question=(question or "")[:100],
            )
            return

        copy_mult = meta["copy_mult"]
        open_nonexp = meta["open_nonexpired"]

        # Phase 1 event-log mirror — a signal passed gates and will be sized/executed.
        _evlog_emit(
            "signal_generated",
            wallet=src_addr,
            condition_id=cid,
            source_name=src_name,
            tier=tier,
            token_id=tid,
            price=signal.get("price", 0),
            direction=signal.get("outcome", ""),
            question=(question or "")[:100],
            copy_mult=copy_mult,
            open_nonexp=open_nonexp,
            wilson=meta.get("wilson", 0.0),
        )

        copy_amt = get_copy_size(src_name, tier,
            _perf_store=self.state.get_wallet_performance(), copy_mult=copy_mult)
        if self.state.check_portfolio_cap(copy_amt):
            budget = self.state.get_budget()
            deployed = self.state.get_deployed()
            log.warning(f"  ⚡ Portfolio cap: ${deployed:.2f} + ${copy_amt:.2f} > ${budget:.2f}")
            return

        if not self._ensure_client():
            log.warning("  ⚡ No client — skip")
            return

        self.state.increment_copies()
        mkt_expiry = self._market_end_ts(signal, tid)

        # Phase 2 Thompson bandit — SHADOW only. Compute what the bandit would
        # have sized to. Live trade size is UNCHANGED. Phase 3 will apply.
        # R16: slimmed payload — alpha/beta are sufficient (posterior_mean,
        # prior/live_wins/losses are derivable). Health counters maintained
        # for periodic bandit_health emit.
        _bandit_mult = 1.0
        _bandit_info: dict = {"_disabled": True}
        try:
            _bandit_mult, _bandit_shadow_usdc, _bandit_info = _bandit_shadow(src_addr, copy_amt)
            global _BANDIT_SAMPLES_SINCE_START, _BANDIT_MULT_SUM, _BANDIT_LAST_CALL_TS
            _BANDIT_SAMPLES_SINCE_START += 1
            _BANDIT_MULT_SUM += float(_bandit_mult)
            _BANDIT_LAST_CALL_TS = _time_el.time()
            _evlog_emit(
                "bandit_shadow",
                wallet=src_addr,
                condition_id=cid,
                base_usdc=copy_amt,
                shadow_usdc=_bandit_shadow_usdc,
                mult=_bandit_mult,
                alpha=_bandit_info.get("alpha"),
                beta=_bandit_info.get("beta"),
                sampled_p=_bandit_info.get("sampled_p"),
            )
        except Exception as _be:  # noqa: BLE001
            import sys as _sys
            print(f"[copy_trade] bandit_shadow call failed (wallet={src_addr}): "
                  f"{type(_be).__name__}: {_be}", file=_sys.stderr, flush=True)

        # Periodic bandit_health emit — independent of any single trade event.
        _maybe_emit_bandit_health()

        # Phase 1 event-log mirror — order is about to be sent to CLOB.
        _evlog_emit(
            "copy_placed",
            wallet=src_addr,
            condition_id=cid,
            source_name=src_name,
            tier=tier,
            token_id=tid,
            direction=signal.get("outcome", ""),
            price=signal.get("price", 0),
            intended_usdc=copy_amt,
            copy_mult=copy_mult,
            bandit_mult_shadow=_bandit_mult,  # cross-ref for later analysis
            market_end_ts=mkt_expiry,
        )

        success = execute_polymarket_copy(
            signal, self._poly_client,
            active_count=int(self.state.get_deployed() / max(get_copy_size(""), 1.0)),
            copy_scores=self.state.get_copy_scores(),
            copy_mult=copy_mult,
            open_nonexp_count=open_nonexp,
            market_end_ts=mkt_expiry,
            safety_future=_fut_safety,   # reuse pre-fired result — avoids duplicate safety REST call
        )

        if success:
            filled_shares = float(success) if isinstance(success, (int, float)) and success is not True else 0
            actual_usdc = round(filled_shares * signal.get("price", 0), 4) if filled_shares > 0 else copy_amt

            self._append_journal({
                "event": "COPY", "fill_num": self.state.get_stats("fills", 0) + 1,
                "wallet_name": src_name, "wallet_addr": src_addr,
                "tier": tier, "market": question, "condition_id": cid,
                "token_id": tid, "direction": signal.get("outcome", ""),
                "price": signal.get("price", 0),
                "shares": filled_shares, "size_usdc": actual_usdc,
            })

            self.state.record_buy_fill(
                src_addr=src_addr, src_name=src_name, tid=tid, cid=cid,
                question=question, actual_usdc=actual_usdc,
                market_end_ts=mkt_expiry, tier=tier,
            )

            log.info(
                f"  ⚡ FILLED! {src_name} → \"{question[:40]}\" "
                f"${actual_usdc:.2f} | Portfolio: ${self.state.get_deployed():.2f}/${self.state.get_budget():.2f}"
            )

            # Phase 1 event-log mirror — fill confirmed.
            _evlog_emit(
                "copy_filled",
                wallet=src_addr,
                condition_id=cid,
                source_name=src_name,
                tier=tier,
                token_id=tid,
                direction=signal.get("outcome", ""),
                price=signal.get("price", 0),
                shares=filled_shares,
                actual_usdc=actual_usdc,
                intended_usdc=copy_amt,
                market_end_ts=mkt_expiry,
            )
        else:
            log.info(f"  ⚡ Order failed for \"{question[:40]}\"")
            # Phase 1 event-log mirror — order rejected/failed.
            # R16: normalized to match the gate-reject shape (same keys, different stage).
            _evlog_emit(
                "signal_rejected",
                wallet=src_addr,
                condition_id=cid,
                source_name=src_name,
                tier=tier,
                token_id=tid,
                reason="order_failed",
                stage="execute",
                price=signal.get("price", 0),
                question=(question or "")[:100],
                intended_usdc=copy_amt,
            )


class WatchlistManager:
    """Watches wilson_leader.json and copy_graduates.json mtimes, reloads +
    re-ranks wallets. Graduates (R9) are unioned into the watchlist so
    copy-proven wallets aren't lost when Wilson scoring demotes them."""

    def __init__(self, state, monitor, chain_watcher, load_wilson_fn):
        self.state = state
        self.monitor = monitor
        self._chain_watcher = chain_watcher
        self._load_wilson = load_wilson_fn
        self._last_mtime = 0.0
        self._last_grad_mtime = 0.0
        self._leader_path = str(_SCRIPT_DIR_W / "wilson_leader.json")
        self._grad_path = _COPY_GRADUATES_FILE
        self._first_run = True

    def run(self):
        try:
            mtime = os.path.getmtime(self._leader_path) if os.path.exists(self._leader_path) else 0.0
        except Exception:
            mtime = 0.0
        try:
            gmtime = os.path.getmtime(self._grad_path) if os.path.exists(self._grad_path) else 0.0
        except Exception:
            gmtime = 0.0

        changed = (mtime != self._last_mtime) or (gmtime != self._last_grad_mtime)
        if not changed and not self._first_run:
            return
        self._last_mtime = mtime
        self._last_grad_mtime = gmtime
        self._first_run = False

        log.info("\n[ WILSON LEADER FILE UPDATED — reloading watchlist ]")

        wilson_scores, wilson_meta = self._load_wilson()
        self.state.update_wilson_scores(wilson_scores, wilson_meta)

        all_wallets = []
        _wl_data = {}
        if os.path.exists(self._leader_path):
            try:
                with open(self._leader_path, 'r') as f:
                    _wl_data = json.load(f)
                def _passes_gate(r):
                    if r.get("disqualified", False):
                        return False
                    return True

                for r in _wl_data.get("ranked", []):
                    if _passes_gate(r):
                        _ws = float(r.get("sd_score") or r.get("hf_score") or 0.0)
                        all_wallets.append({
                            "address":             r.get("addr", ""),
                            "username":            r.get("name", r.get("addr", "")[:12]),
                            "wilson_score":        _ws,
                            "leaderboard_score":   float(r.get("leaderboard_score") or r.get("paisal_score") or _ws),
                            "win_rate":            r.get("win_rate", 0.5),
                            "chain":               "polymarket",
                            "tier":                "wilson_leader",
                            "cumulative_wins":     r.get("wins", r.get("lifetime_wins", 0)),
                            "cumulative_resolved": r.get("total", r.get("hf_trades", 0)),
                        })
                log.info(f"  👑 {len(all_wallets)} Wilson leaders loaded "
                         f"(≥W{MIN_WILSON_SCORE:.2f}, +avg_roi)")
            except Exception as e:
                log.warning(f"  ⚠ Failed to load Wilson leaders: {e}")

        # ── R10: Tier-partitioned watchlist ────────────────────────────────
        # Three tiers, each sorted independently, only tier C gets trimmed.
        #   A — Graduates: sticky copy-proven (≥10 copies, +5% ROI, +$5 PnL).
        #                  NEVER trimmed. Sorted by realized_roi_pct desc.
        #   B — Protected: had PROTECT_MIN_FILLS+ live fills, dropped off LB.
        #                  NEVER trimmed. Sorted by cached leaderboard_score
        #                  with explicit fallback (no silent wilson_score collapse).
        #   C — Leaderboard: fresh discovery wallets. Trimmed to TOP_N_WALLETS.
        # Final: A + B + C, dedup'd (a wallet belongs to at most one tier).
        # Fixes P0-1 (graduates silently ejected by TOP_N_WALLETS trim) and
        # P1-1 (protected wallets falling to wilson_score when LBS cache missing).
        leaderboard_wallets = all_wallets  # tier C — rename for clarity

        # --- Tier A: graduates ---
        try:
            graduates = _load_copy_graduates()
        except Exception as _ge:
            log.warning(f"  🎓 _load_copy_graduates crashed: "
                        f"{type(_ge).__name__}: {_ge}")
            graduates = []

        graduate_wallets: list = []
        if graduates:
            _lb_by_addr = {w["address"].lower(): w for w in leaderboard_wallets}
            _grad_taken: set = set()
            for g in graduates:
                a = g["address"].lower()
                existing = _lb_by_addr.get(a)
                if existing is not None:
                    # Promote LB entry into graduate tier (out of TOP_N budget)
                    # and annotate for dashboard/sizing.
                    existing["graduate"] = True
                    existing["realized_roi_pct"] = g.get("realized_roi_pct")
                    existing["rolling_roi_pct"]  = g.get("rolling_roi_pct")
                    existing["copy_pnl"]         = g.get("copy_pnl")
                    existing["rolling_n"]        = g.get("rolling_n")
                    graduate_wallets.append(existing)
                else:
                    graduate_wallets.append(g)
                _grad_taken.add(a)
            # Remove promoted entries from leaderboard tier
            leaderboard_wallets = [
                w for w in leaderboard_wallets
                if w["address"].lower() not in _grad_taken
            ]
            # Sort graduates by proven realized ROI desc
            graduate_wallets.sort(
                key=lambda w: -float(w.get("realized_roi_pct") or 0.0)
            )

        # --- Tier B: protected ---
        wallet_perf = self.state.get_wallet_performance()
        _taken = {w["address"].lower() for w in graduate_wallets} | \
                 {w["address"].lower() for w in leaderboard_wallets}
        protected_wallets: list = []
        for addr, perf in wallet_perf.items():
            if addr.lower() in _taken:
                continue
            if perf.get("fills", 0) < PROTECT_MIN_FILLS:
                continue
            existing = self.monitor.tracked_wallets.get(addr) if self.monitor.tracked_wallets else None
            if existing:
                existing["protected"] = True
                protected_wallets.append(existing)

        # P1-1 fix: explicit fallback chain instead of `or` truthiness
        # (which silently collapses legitimate 0.0 and None through the same path).
        def _protected_key(w):
            for field in ("leaderboard_score", "paisal_score", "wilson_score"):
                v = w.get(field)
                if v is not None and v != 0:
                    return -float(v)
            return 0.0
        protected_wallets.sort(key=_protected_key)

        # --- Tier C: leaderboard (trimmed) ---
        meta = self.state.get_wilson_meta()

        # Sort: leaderboard_score is authoritative (sd_score × roi × recency × copy_wr).
        # Computed by the leaderboard layer in wilson_chain_discover — copy agent is a consumer.
        # Apply small consecutive-loss penalty on top — max 4% drag.
        def _rank_key(w):
            lbs = float(w.get("leaderboard_score") or w.get("paisal_score") or w.get("wilson_score", 0) or 0)
            consec = wallet_perf.get(w.get("address", ""), {}).get("consecutive_losses", 0)
            return -(lbs - min(consec * 0.01, 0.04))

        leaderboard_wallets.sort(key=_rank_key)
        leaderboard_wallets = leaderboard_wallets[:TOP_N_WALLETS]

        # --- Concatenate tiers ---
        MAX_WATCHLIST = max(25, TOP_N_WALLETS + 20)
        all_wallets = (graduate_wallets + protected_wallets + leaderboard_wallets)[:MAX_WATCHLIST]

        log.info(
            f"  📊 Tiered watchlist: "
            f"{len(graduate_wallets)} graduates + "
            f"{len(protected_wallets)} protected + "
            f"{len(leaderboard_wallets)} leaderboard = "
            f"{len(all_wallets)} total (cap {MAX_WATCHLIST})"
        )

        if all_wallets:
            log.info(f"\n  📊 Watchlist ({len(all_wallets)} wallets):")
            for i, w in enumerate(all_wallets, 1):
                addr = (w.get("address") or "").lower()
                m = meta.get(addr, {})
                roi = float(m.get("avg_roi_pct", 0.0))
                tpnl = float(m.get("total_pnl", 0.0))
                perf = wallet_perf.get(w["address"], {})
                fills_tag = f" [{perf['fills']}fills ${perf['net_pnl']:+.2f}]" if perf.get("fills") else ""
                prot_tag = " 🛡PROTECTED" if w.get("protected") else ""
                below_tag = " ⚠BELOW_MIN" if w.get("wilson_score", 0) < MIN_WILSON_SCORE else ""
                _lbs = w.get('leaderboard_score', w.get('paisal_score', 0))
                log.info(f"    {i:2}. 🔵 {w.get('username', w.get('address','?')[:12]):<22} "
                         f"W={w.get('wilson_score',0):.3f} lbs={_lbs:.4f} "
                         f"roi={roi:+.1f}% pnl=${tpnl:+.0f}"
                         f"{fills_tag}{prot_tag}{below_tag}")
            self.monitor.set_wallets(all_wallets)
            self._chain_watcher.update_whales(list(self.monitor.tracked_wallets.keys()))
        else:
            log.warning("  No qualifying wallets — clearing live watchlist")
            self.monitor.set_wallets([])
            self._chain_watcher.update_whales([])


class RiskGuard:
    """CB-3 / CB-8 consecutive loss circuit breakers."""

    def __init__(self, state, monitor):
        self.state = state
        self.monitor = monitor

    def run(self):
        active = set((self.monitor.tracked_wallets or {}).keys())
        streaks = self.state.get_active_streaks(active)

        for addr, name, consec in streaks:
            if consec >= 8:
                log.critical(f"  🛑 CB-8 STOP: {name} has {consec} consecutive losses — halting permanently.")
                try:
                    stop_path = _SCRIPT_DIR_W.parent / "logs" / "AGENT_STOPPED.txt"
                    stop_path.write_text(f"CB-8 permanent stop: {name} ({addr}) -- {consec} consecutive losses\n")
                except Exception:
                    pass
                sys.exit(2)

            if consec >= 2:
                cb_skipped = self.state.get_cb_skipped()
                if addr not in cb_skipped:
                    log.warning(f"  😴 CB SKIP: {name} has {consec} consecutive losses — 1h skip.")
                    self.state.set_cb_skip(addr, duration=3600)

        expired = self.state.expire_cb_skips(max_age=3600)
        wp = self.state.get_wallet_performance()
        for addr in expired:
            name = wp.get(addr, {}).get("username", addr[:12])
            log.info(f"  ✅ CB-3 skip expired for {name}")



class Harvester:
    """Calls harvest_resolved_positions under StateManager lock."""

    def __init__(self, state, get_client):
        self.state = state
        self._get_client = get_client

    def run(self):
        client = self._get_client()
        if not client:
            return
        with self.state.locked() as s:
            result = harvest_resolved_positions(
                client,
                position_source=s.position_source,
                wallet_performance=s.wallet_performance,
                wallet_active_positions=s.wallet_active_positions,
                bought_token_ids=s.bought_token_ids,
                copy_scores=s.copy_scores,
            )
        self.state.persist_after_harvest()
        if isinstance(result, tuple):
            if len(result) == 3:
                won, lost, won_entry = result
            else:
                won, lost = result
                won_entry = won  # fallback: use exit value if no entry tracking
            self.state.record_harvest_result(won_entry, lost)
        elif isinstance(result, (int, float)) and result > 0:
            self.state.record_harvest_result(float(result), 0.0)

        # Orphan detection: log positions in position_source that aren't in
        # bought_token_ids (they were resolved/removed but source not cleaned).
        try:
            with self.state.locked() as s:
                _ps_keys = set(s.position_source.keys())
                _bt_keys = set(s.bought_token_ids.keys())
                orphans = _ps_keys - _bt_keys
                if orphans:
                    log.warning(f"  🔍 Detected {len(orphans)} orphan positions "
                                f"(in position_source but not bought_token_ids)")
                    _orphan_path = os.path.join(
                        str(_PathCT(__file__).resolve().parent), "orphans.jsonl")
                    with open(_orphan_path, "a") as _of:
                        for _otid in orphans:
                            _of.write(json.dumps({
                                "token_id": _otid[:32],
                                "source": s.position_source.get(_otid, ""),
                                "detected_at": time.time(),
                            }) + "\n")
                    # Clean up: remove orphans from position_source
                    for _otid in orphans:
                        s.position_source.pop(_otid, None)
        except Exception as _oe:
            log.debug(f"  Orphan detection error: {_oe}")


class ProfitSweep:
    """Calls sweep_near_max_profit, refreshes budget from API."""

    def __init__(self, state, get_client, session, poly_data_url, funder_addr):
        self.state = state
        self._get_client = get_client
        self._session = session
        self._poly_data = poly_data_url
        self._funder = funder_addr

    def run(self):
        client = self._get_client()
        if not client:
            return
        with self.state.locked() as s:
            freed = sweep_near_max_profit(
                client, s.stats, s.poly_budget,
                s.bought_markets,
                wallet_active_positions=s.wallet_active_positions,
                bought_token_ids=s.bought_token_ids,
            )
        # Always reconcile deployed_usdc against actual positions (prevents drift)
        total_val = get_poly_total_value()
        if total_val > 0:
            self.state.update_budget(max(total_val, POLY_DEFAULT_SIZE), portfolio_value=total_val)
        try:
            r = self._session.get(
                f"{self._poly_data}/positions",
                params={"user": self._funder.lower(), "sizeThreshold": "0.01"},
                timeout=10, headers={"User-Agent": "Mozilla/5.0"},
            )
            if r.ok:
                pos = r.json()
                deployed = sum(float(p.get("currentValue") or p.get("value") or 0) for p in pos)
                old_deployed = self.state.get_deployed()
                if abs(deployed - old_deployed) > 0.50:
                    log.info(f"  🔄 deployed_usdc drift corrected: ${old_deployed:.2f} -> ${deployed:.2f}")
                self.state.set_deployed(deployed)
                end_ts_map = {}
                for p in pos:
                    tid = p.get("asset_id") or p.get("token_id") or p.get("asset") or ""
                    if not tid:
                        continue
                    end_val = p.get("endDate") or p.get("end_date_iso")
                    if end_val is not None:
                        if isinstance(end_val, (int, float)):
                            end_ts_map[tid] = float(end_val) / 1000.0 if end_val > 1e12 else float(end_val)
                        else:
                            try:
                                s_val = str(end_val).rstrip("Z")
                                end_ts_map[tid] = datetime.fromisoformat(s_val).replace(tzinfo=timezone.utc).timestamp()
                            except (ValueError, TypeError):
                                pass
                if end_ts_map:
                    self.state.refresh_token_end_ts(end_ts_map)
        except Exception:
            pass
        log.info(f"  👎 Reconciled: ${self.state.get_budget():.2f} budget | ${self.state.get_deployed():.2f} deployed")


REDEEM_INTERVAL = 900  # sweep for redeemable positions every 15 min


class RedeemSweep:
    """Periodic sweep to redeem resolved winning positions via Safe.execTransaction.

    Runs every REDEEM_INTERVAL (15 min). The Harvester already redeems as part
    of its 5-min cycle, but that only covers positions it knows about. This
    sweep catches any that slipped through (e.g., positions opened by manual
    trades, or race conditions where harvest missed the 'redeemable' flag).
    """

    def __init__(self, get_client):
        self._get_client = get_client

    def run(self):
        client = self._get_client()
        redeemed = redeem_resolved_positions(poly_client=client)
        if redeemed > 0:
            log.info(f"  💰 RedeemSweep: recovered ${redeemed:.2f} USDC")


class StopLoss:
    """Runs check_stop_losses to cut losers early."""

    def __init__(self, state, get_client):
        self.state = state
        self._get_client = get_client

    def run(self):
        client = self._get_client()
        if not client:
            return
        with self.state.locked() as s:
            try:
                recovered = check_stop_losses(
                    client, s.stats, s.bought_markets,
                    wallet_active_positions=s.wallet_active_positions,
                    bought_token_ids=s.bought_token_ids,
                )
                if recovered > 0:
                    log.info(f"  🛑 Stop-loss recovered: ${recovered:.2f} USDC")
            except Exception as e:
                log.debug(f"  stop-loss sweep error: {e}")


class Janitor:
    """Prunes expired market locks and stale HTTP connections."""

    def __init__(self, state):
        self.state = state

    def run(self):
        self.state.prune_locks()
        _purge_stale_connections()


class StatusWriter:
    """Writes a lightweight JSON status file for the dashboard."""

    def __init__(self, state, monitor):
        self.state = state
        self.monitor = monitor
        self._status_file = _SCRIPT_DIR_W / "agent_status.json"
        self._cycle = 0

    def run(self):
        self._cycle += 1
        snap = self.state.snapshot()
        status = {
            "ts":              datetime.now(timezone.utc).isoformat(),
            "pid":             os.getpid(),
            "cycle":           self._cycle,
            "phase":           "POLLING",
            "watched_wallets": len(self.monitor.tracked_wallets) if hasattr(self.monitor, "tracked_wallets") else 0,
            "stats": {
                "scans":        snap.get("scans", 0),
                "signals":      snap.get("signals", 0),
                "copies":       snap.get("copies", 0),
                "fills":        snap.get("fills", 0),
                "daily_trades": snap.get("daily_trades", 0),
                "deployed_usdc":snap.get("deployed_usdc", 0.0),
            },
        }
        try:
            self._status_file.write_text(json.dumps(status))
        except Exception:
            pass


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 6: SCHEDULER — runs workers on independent timers
# ═══════════════════════════════════════════════════════════════════════════════

class WorkerScheduler:
    """Manages timer-based workers + the blocking executor thread."""

    def __init__(self):
        self._workers: dict = {}
        self._executor_thread = None
        self._running = False
        self._heartbeat = time.time()

    def register(self, name: str, worker, interval: float):
        self._workers[name] = {"worker": worker, "interval": interval, "thread": None}

    def register_executor(self, executor):
        self._executor = executor

    def start(self):
        self._running = True
        self._executor_thread = threading.Thread(
            target=self._executor.run_forever,
            daemon=True,
            name="Executor",
        )
        self._executor_thread.start()
        log.info("  ⚡ Executor thread started")
        for name, entry in self._workers.items():
            self._start_worker(name, entry)
            log.info(f"  🔄 {name} started (every {entry['interval']}s)")
        threading.Thread(
            target=self._watchdog,
            daemon=True,
            name="Watchdog",
        ).start()
        log.info("  ⏱ Watchdog started (10 min stall threshold)")

    def _start_worker(self, name: str, entry: dict):
        def _loop():
            while self._running:
                start = time.time()
                try:
                    entry["worker"].run()
                except SystemExit:
                    raise
                except Exception as e:
                    log.error(f"  [{name}] crashed: {type(e).__name__}: {e}")
                self._heartbeat = time.time()
                elapsed = time.time() - start
                sleep_time = max(0.1, entry["interval"] - elapsed)
                time.sleep(sleep_time)
        t = threading.Thread(target=_loop, daemon=True, name=name)
        t.start()
        entry["thread"] = t

    def _watchdog(self):
        while True:
            time.sleep(60)
            # ── Check for dead worker threads and restart them ──
            for name, entry in self._workers.items():
                t = entry.get("thread")
                if t is not None and not t.is_alive():
                    log.warning(f"  ⏱ WATCHDOG: {name} thread died — restarting")
                    try:
                        self._start_worker(name, entry)
                    except Exception as e:
                        log.error(f"  ⏱ WATCHDOG: failed to restart {name}: {e}")
            # ── Check executor thread ──
            if self._executor_thread and not self._executor_thread.is_alive():
                log.warning("  ⏱ WATCHDOG: Executor thread died — restarting")
                try:
                    self._executor_thread = threading.Thread(
                        target=self._executor.run_forever,
                        daemon=True,
                        name="Executor",
                    )
                    self._executor_thread.start()
                except Exception as e:
                    log.error(f"  ⏱ WATCHDOG: failed to restart Executor: {e}")
            # ── Stall detection (last resort) ──
            stall = time.time() - self._heartbeat
            if stall > 600:  # 10 min — only after thread restarts had no effect
                log.critical(f"  💀 WATCHDOG: no worker ran for {stall:.0f}s — forcing exit")
                os._exit(1)

    def run_forever(self):
        try:
            while self._running:
                time.sleep(1)
        except (KeyboardInterrupt, SystemExit):
            log.info("  Shutting down...")
            self._running = False


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 7: MAIN LOOP
# ═══════════════════════════════════════════════════════════════════════════════

def run():
    log.info("=" * 70)
    log.info("  Copy-Trade Bot — Polymarket")
    log.info(f"  Mode: Auto copy-trade  |  Metric: Wilson Score")
    log.info(f"  Top wallets tracked: {TOP_N_WALLETS}")
    log.info(f"  Min win rate: {MIN_WIN_RATE:.0%}  |  Min Wilson score: {MIN_WILSON_SCORE:.2f}")
    log.info(f"  Poly copy: ${POLY_DEFAULT_SIZE}/trade (variable by wallet)")
    log.info(f"  Poll interval: {POLL_INTERVAL}s  |  Watchlist: reloads on wilson_leader.json change")
    log.info(f"  Wilson: lifetime (scan every 30m)  |  Min resolved: {WILSON_MIN_RESOLVED}")
    log.info("=" * 70)

    # Init execution client
    poly_client = _init_polymarket()

    if poly_client:
        log.info("  Polymarket CLOB: connected")
    else:
        log.warning("  Polymarket execution DISABLED (no POLYMARKET_PRIVATE_KEY)")

    monitor  = TradeMonitor()

    # ── Chain watcher: real-time Polygon event detection (~2-4s vs 30s-4min /activity) ──
    _chain_queue   = queue.Queue()
    _chain_watcher = ChainWatcher(
        whale_addresses=list(_wilson_leader_meta.keys()),
        out_queue=_chain_queue,
        whale_meta=_wilson_leader_meta,
    )
    _chain_watcher.start()
    log.info("  ⛓️  ChainWatcher started — real-time Polygon event monitoring active")

    stats    = {"scans": 0, "signals": 0, "copies": 0, "fills": 0,
                "daily_trades": 0, "skipped_scam": 0,
                "deployed_usdc": 0.0}

    # Load Wilson Scores from wilson_chain_discover.py (wilson_leader.json)
    wilson_external_scores: dict = _load_wilson_leader()

    # Load persisted wallet history (cumulative trade performance per wallet)
    history: dict = _load_wallet_history()

    # Portfolio budget: full portfolio value, refreshed each harvest
    _total_val = get_poly_total_value() if POLYMARKET_PRIVATE_KEY else 0.0
    poly_budget = max(_total_val, POLY_DEFAULT_SIZE)
    global _portfolio_value; _portfolio_value = _total_val if _total_val > 0 else poly_budget
    log.info(f"  📊 Portfolio budget: ${poly_budget:.2f} (full balance) | trade size: ${get_copy_size(''):.2f} ({POLY_SIZE_PCT:.0%} of portfolio, no cap)")

    # Initialize deployed_usdc from LIVE positions on startup (survives restarts)
    if POLYMARKET_PRIVATE_KEY:
        try:
            _in_pos = _SESSION.get(
                f"{POLY_DATA}/positions",
                params={"user": POLYMARKET_FUNDER.lower(), "sizeThreshold": "0.01"},
                timeout=10, headers={"User-Agent": "Mozilla/5.0"}
            )
            if _in_pos.ok:
                _pos_list = _in_pos.json()
                _deployed = sum(float(p.get("currentValue") or p.get("value") or 0) for p in _pos_list)
                stats["deployed_usdc"] = round(_deployed, 2)
                _room = max(0.0, poly_budget - stats["deployed_usdc"])
                log.info(f"  📊 On startup: ${stats['deployed_usdc']:.2f} already deployed | ${_room:.2f} room remaining")
        except Exception:
            pass

    # ── Wallet Performance Tracker ─────────────────────────────────────────
    # Tracks actual copy trade outcomes per source wallet.
    # Wallets with net positive fills are PROTECTED from hourly eviction —
    # "if something is working, keep doing it."
    # Structure: { address: { fills, net_pnl, username, last_fill_ts, consecutive_losses } }
    wallet_performance: dict = _load_wallet_performance()
    if wallet_performance:
        log.info(f"  Restored wallet_performance for {len(wallet_performance)} wallets from disk")
    position_source:    dict = {}   # token_id → source wallet address (for loss streak tracking)
    # CB-5 per-wallet 1-hour skip: addr → timestamp when skip started
    # Wallet is skipped while (now - ts) < 3600. Agent continues for all other wallets.
    _cb5_skipped:       dict = {}

    # ── Persist position_source across restarts ────────────────────────────
    _POS_SOURCE_FILE = os.path.join(os.path.dirname(__file__), 'position_source.json')

    def _rebuild_position_source_from_journal():
        """Fallback: rebuild position_source from COPY entries in journal."""
        rebuilt = {}
        try:
            for line in open(_JOURNAL_FILE):
                try:
                    d = json.loads(line)
                    if d.get("event") == "COPY" and d.get("token_id") and d.get("wallet_addr"):
                        rebuilt[d["token_id"]] = d["wallet_addr"]
                except Exception:
                    continue
        except FileNotFoundError:
            pass
        return rebuilt

    def _load_position_source():
        nonlocal position_source
        try:
            with open(_POS_SOURCE_FILE) as f:
                position_source = json.load(f)
            log.info(f"  Restored {len(position_source)} position→wallet mappings from disk")
        except (FileNotFoundError, json.JSONDecodeError):
            position_source = _rebuild_position_source_from_journal()
            if position_source:
                log.info(f"  Rebuilt {len(position_source)} position→wallet mappings from journal")

    def _save_position_source():
        tmp = _POS_SOURCE_FILE + '.tmp'
        try:
            with open(tmp, 'w') as f:
                json.dump(position_source, f)
            os.replace(tmp, _POS_SOURCE_FILE)
        except Exception as e:
            log.debug(f"  position_source save failed: {e}")

    _load_position_source()

    # ── Startup reconciliation: drop stale position_source entries ─────────────
    # position_source is persisted to disk and rebuilt on restart, but positions
    # that were closed (harvested, stop-loss, sweep) between crash/restart will
    # still appear in the dict. Cross-check against live API on startup.
    # IMPORTANT: before pruning missing positions, check /closed-positions to see
    # if they expired as losses — record any untracked LOSS events first.
    # ── Single-pass journal replay (replaces Blocks A + B + C) ────────────────
    # One file scan instead of three. Produces a JournalProjection used by
    # four idempotent reducers for _journal_index, position_source,
    # wallet_performance, and (further below) copy_scores + cooldowns.
    # See replay_journal() and _apply_projection_to_*() docstrings.
    _journal_proj = replay_journal()
    _apply_projection_to_journal_index(_journal_proj)

    _ps_added = _apply_projection_to_position_source(_journal_proj, position_source)
    if _ps_added:
        _save_position_source()
        log.info(f"  🔄 Rebuilt {_ps_added} position_source entries from journal (crash-recovery)")

    _cl_updated = _apply_projection_to_wallet_performance(_journal_proj, wallet_performance)
    if _cl_updated:
        log.info(f"  🔄 Rebuilt consecutive_losses for {_cl_updated} wallet(s) from journal")
        try:
            _save_wallet_performance(wallet_performance)
        except Exception as _cl_save_err:
            log.warning(f"  wallet_performance save failed: {_cl_save_err}")

    # ── Cache for limit-discount mode: token_id → market endDate (unix ts) ──
    # Populated from every /positions fetch (startup + cycle-end). The
    # _count_open_nonexpired() helper below uses it to decide whether to
    # flip execute_polymarket_copy into limit-discount mode.
    token_id_end_ts:   dict = {}

    def _parse_end_ts(val) -> float | None:
        """Parse an endDate field from /positions response into a unix ts."""
        if val is None or val == "":
            return None
        if isinstance(val, (int, float)):
            # Some endpoints return ms, others seconds
            return float(val) / 1000.0 if val > 1e12 else float(val)
        try:
            s = str(val).rstrip("Z")
            return datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp()
        except (ValueError, TypeError):
            return None

    def _refresh_token_id_end_ts(positions_list):
        """Populate token_id_end_ts from a /positions API response."""
        for _p in positions_list or []:
            _tid = (_p.get("asset_id") or _p.get("token_id") or _p.get("asset") or "")
            if not _tid:
                continue
            _end = _parse_end_ts(_p.get("endDate") or _p.get("end_date_iso"))
            if _end is not None:
                token_id_end_ts[_tid] = _end

    try:
        _recon_r = _SESSION.get(
            f"{POLY_DATA}/positions",
            params={"user": (POLYMARKET_FUNDER or "").lower(), "sizeThreshold": "0.01"},
            timeout=10, headers={"User-Agent": "Mozilla/5.0"},
        )
        if _recon_r.ok:
            _recon_positions = _recon_r.json()
            _live_token_ids = {
                (p.get("asset_id") or p.get("token_id") or p.get("asset") or "")
                for p in _recon_positions
                if float(p.get("balance") or p.get("size") or 0) > 0.01
            }
            # Cache endDate → ts for the limit-discount open-position counter
            _refresh_token_id_end_ts(_recon_positions)
            _stale_keys = [tid for tid in list(position_source) if tid not in _live_token_ids]
            if _stale_keys:
                # Before deleting stale keys, check /closed-positions for untracked losses
                try:
                    _recon_closed_r = _SESSION.get(
                        f"{POLY_DATA}/closed-positions",
                        params={"user": (POLYMARKET_FUNDER or "").lower(),
                                "limit": 50, "sortBy": "TIMESTAMP", "sortDirection": "DESC"},
                        timeout=10, headers={"User-Agent": "Mozilla/5.0"},
                    )
                    if _recon_closed_r.ok:
                        _closed_map = {
                            str(cp.get("asset") or cp.get("token_id") or ""): cp
                            for cp in (_recon_closed_r.json() or [])
                        }
                        _copy_scores_startup = _load_copy_scores()
                        _startup_losses = 0
                        for _sk in _stale_keys:
                            # Skip if already journaled as WIN or LOSS
                            _jfill = _lookup_fill_from_journal(_sk)
                            if _jfill.get("_resolved"):   # already has WIN/LOSS
                                continue
                            _cp = _closed_map.get(_sk)
                            if _cp is None:
                                continue  # not in closed-pos either — genuinely disappeared
                            _cp_rpnl = float(_cp.get("realizedPnl") or 0)
                            if _cp_rpnl > 0:
                                continue  # positive PnL = was a win, already redeemed
                            # Untracked loss — record it now
                            _cp_src  = position_source[_sk]
                            _cp_fill = _lookup_fill_from_journal(_sk)
                            _cp_eu   = _cp_fill.get("entry_usdc", 1.0) or 1.0
                            _cp_ep   = _cp_fill.get("entry_price", 0.0)
                            _cp_mkt  = _cp_fill.get("market", _cp.get("title", ""))
                            _cp_dir  = _cp_fill.get("direction", "")
                            _cp_exit = max(0.0, _cp_rpnl + _cp_eu)
                            _cp_pnl  = round(_cp_rpnl, 4)
                            _cp_name = _cp_src[:12]
                            log.warning(
                                f"  📉 Startup LOSS recovery: {_cp_name} — "
                                f"{_cp_mkt[:40]} pnl=${_cp_pnl:.2f}"
                            )
                            _append_journal({
                                "event": "LOSS", "source_wallet": _cp_src,
                                "source_name": _cp_name, "token_id": _sk,
                                "market": _cp_mkt, "direction": _cp_dir,
                                "entry_price": _cp_ep, "entry_usdc": _cp_eu,
                                "exit_value": _cp_exit, "pnl": _cp_pnl,
                                "roi": round(_cp_pnl / _cp_eu, 4) if _cp_eu > 0 else -1.0,
                                "copy_wilson": 0,
                            })
                            _session_counted_losses.add(_sk)
                            _startup_losses += 1
                        if _startup_losses:
                            log.info(f"  📋 Startup: journaled {_startup_losses} previously-missed LOSS event(s)")
                except Exception as _recon_cl_err:
                    log.debug(f"  Startup closed-pos loss check failed: {_recon_cl_err}")

                for _sk in _stale_keys:
                    del position_source[_sk]
                _save_position_source()
                log.info(f"  🔄 Startup reconciliation: pruned {len(_stale_keys)} stale position(s) "
                         f"not found in live API — {len(position_source)} active remaining")
            else:
                log.info(f"  ✅ Startup reconciliation: all {len(position_source)} position(s) confirmed live")
        else:
            log.warning(f"  ⚠ Startup reconciliation skipped: positions API returned {_recon_r.status_code}")
    except Exception as _recon_err:
        log.warning(f"  ⚠ Startup reconciliation failed: {_recon_err} — using disk state as-is")

    copy_scores:        dict = _load_copy_scores()  # OUR copy outcomes per source wallet

    # ── Apply journal projection to copy_scores + cooldowns (Blocks D + E) ────
    # Same _journal_proj from earlier — no second file scan. Reducers are
    # pure and idempotent. Fixes the 2026-04-11 durrrrrrrr drift bug where
    # copy_scores and consecutive_losses scanned the journal independently
    # and reached different conclusions.
    _cs_rebuilt = _apply_projection_to_copy_scores(_journal_proj, copy_scores)
    if _cs_rebuilt:
        log.info(f"  🔄 copy_scores rebuilt for {_cs_rebuilt} wallet(s) from journal")
        try:
            _save_copy_scores(copy_scores)
        except Exception as _cs_save_err:
            log.warning(f"  copy_scores save failed: {_cs_save_err}")

    _cd_set = _apply_projection_to_cooldowns(_journal_proj, copy_scores)
    if _cd_set:
        log.info(f"  🔄 Rebuilt streaks/cooldowns for {_cd_set} wallet(s)")
        try:
            _save_copy_scores(copy_scores)
        except Exception as _cd_save_err:
            log.warning(f"  copy_scores save failed: {_cd_save_err}")

    # Constants moved to module level: PROTECT_MIN_FILLS, PROTECT_MIN_PNL, DROP_MAX_LOSS_PNL

    # ── Expiring market locks ─────────────────────────────────────────────────
    # dict[str, float] — key → ABSOLUTE EXPIRY timestamp (unix).
    # Lock is alive while time.time() < expiry.  Expiry is set to the market's
    # actual close time (parsed from question string or /positions cache) so the
    # lock drops exactly when the market resolves, not after a fixed window.
    # _LOCK_TTL moved to module level (line ~296)
    bought_markets:    dict = {}   # condition_id → expiry_ts
    bought_questions:  dict = {}   # question string → expiry_ts
    bought_token_ids:  dict = {}   # token_id → ts  (active positions never expire)
    _pending_signals:  set  = set()  # intra-cycle dedup: question strings being executed right now

    import re as _re_end
    # Matches: "... April 10, 9:00PM-9:05PM ET" — captures month, day, end-hour, end-min, AM/PM, tz
    _Q_END_RE = _re_end.compile(
        r'(\w+)\s+(\d+),?\s+'           # "April 10"
        r'\d+:\d+\s*[AP]M\s*[-–]\s*'   # start time + separator (ignored)
        r'(\d+):(\d+)\s*(AM|PM)'        # end time: hour, minute, am/pm
        r'(?:\s+(ET|EST|EDT|CT|PT|MT|UTC))?',
        _re_end.IGNORECASE,
    )
    _TZ_MAP = {
        "ET": "America/New_York", "EST": "America/New_York", "EDT": "America/New_York",
        "CT": "America/Chicago",  "PT": "America/Los_Angeles", "MT": "America/Denver",
        "UTC": "UTC",
    }

    def _market_end_ts(signal: dict, tid: str) -> float:
        """
        Return the unix timestamp when this market closes.
        1. Check token_id_end_ts cache (populated from /positions API responses).
        2. Parse end time from the question string (e.g. "... 9:00PM-9:05PM ET").
        3. Fallback: now + _LOCK_TTL (original fixed-window behaviour).
        """
        # 1. Cache from /positions (most authoritative when available)
        cached = token_id_end_ts.get(tid)
        if cached and cached > time.time() + 30:
            return cached

        # 2. Parse from question string
        q = signal.get("question", "")
        m = _Q_END_RE.search(q)
        if m:
            month_s, day_s, hr_s, min_s, ampm_s, tz_s = (
                m.group(1), m.group(2), m.group(3), m.group(4),
                m.group(5), (m.group(6) or "ET").upper()
            )
            try:
                from zoneinfo import ZoneInfo
                tz = ZoneInfo(_TZ_MAP.get(tz_s, "America/New_York"))
                yr  = datetime.now(tz).year
                end_dt = datetime.strptime(
                    f"{month_s} {day_s} {yr} {hr_s}:{min_s} {ampm_s.upper()}",
                    "%B %d %Y %I:%M %p"
                ).replace(tzinfo=tz)
                end_ts = end_dt.timestamp() + 30  # 30s grace so lock outlives the market
                if end_ts > time.time():
                    return end_ts
                # If already past (rare — market name from yesterday), try next day
                return (end_dt + timedelta(days=1)).timestamp() + 30
            except Exception as _pe:
                log.debug(f"  _market_end_ts parse failed for '{q}': {_pe}")

        # 3. Fallback
        return time.time() + _LOCK_TTL

    def _count_open_nonexpired() -> int:
        """
        Count currently-held positions whose market endDate is still in the future.
        Used to decide whether to switch to limit-discount mode.

        Unknown endDates are treated as non-expired (fail-open toward conservative
        execution: if we can't prove a position is expired, we still count it,
        which makes the agent more likely to trigger limit-mode, not less).
        """
        _now = time.time()
        n = 0
        for _tid in bought_token_ids:
            _end = token_id_end_ts.get(_tid)
            if _end is None or _end > _now:
                n += 1
        return n

    def _lock_alive(lock_dict: dict, key: str) -> bool:
        """Return True if key exists and its absolute expiry is still in the future."""
        exp = lock_dict.get(key)
        if exp is None:
            return False
        return time.time() < exp

    def _lock_set(lock_dict: dict, key: str, expiry: float | None = None):
        """Store key with an absolute expiry timestamp. Defaults to now + _LOCK_TTL."""
        lock_dict[key] = expiry if expiry is not None else (time.time() + _LOCK_TTL)

    def _lock_prune(lock_dict: dict):
        """Remove entries whose expiry has passed (housekeeping, not required for correctness)."""
        now = time.time()
        stale = [k for k, exp in lock_dict.items() if exp < now]
        for k in stale:
            del lock_dict[k]

    # -- Persist market lock across restarts (prevents both-sides on restart) --
    _LOCK_FILE = os.path.join(os.path.dirname(__file__), 'market_lock.json')

    def _load_market_lock():
        try:
            _now = time.time()
            age_secs = _now - os.path.getmtime(_LOCK_FILE)
            if age_secs > _LOCK_TTL:
                log.info(f'  Market lock file is {age_secs/60:.0f}m old — starting fresh (no restore)')
                return
            with open(_LOCK_FILE) as _f:
                _data = json.load(_f)
            # New format: questions/conditions are dicts of {key: expiry_ts}
            # Old format (pre-expiry): lists of strings — handled for backward compat.
            _qs = _data.get('questions', {})
            _cs = _data.get('conditions', {})
            if isinstance(_qs, list):
                # Old list format: restore with fallback TTL
                for q in _qs:
                    bought_questions[q] = _now + _LOCK_TTL
                for c in (_cs if isinstance(_cs, list) else []):
                    bought_markets[c] = _now + _LOCK_TTL
            else:
                # New dict format: restore only unexpired entries
                for q, exp in _qs.items():
                    if isinstance(exp, (int, float)) and exp > _now:
                        bought_questions[q] = exp
                for c, exp in _cs.items():
                    if isinstance(exp, (int, float)) and exp > _now:
                        bought_markets[c] = exp
            _n = len(bought_questions)
            if _n:
                log.info(f'  Restored {_n} market lock(s) from disk (age={age_secs/60:.0f}m)')
        except (FileNotFoundError, json.JSONDecodeError, KeyError):
            pass

    def _save_market_lock():
        _now = time.time()
        # Persist only unexpired entries as {key: expiry_ts} dicts
        _qs = {k: exp for k, exp in bought_questions.items() if exp > _now}
        _cs = {k: exp for k, exp in bought_markets.items()   if exp > _now}
        _data = {'date': datetime.now().date().isoformat(), 'questions': _qs, 'conditions': _cs}
        _tmp = _LOCK_FILE + '.tmp'
        try:
            with open(_tmp, 'w') as _f:
                json.dump(_data, _f)
            os.replace(_tmp, _LOCK_FILE)
        except Exception as _e:
            log.debug(f'  market_lock save failed: {_e}')

    _load_market_lock()

    # Rebuild bought_token_ids from position_source (active positions)
    # so exit/stop-loss/sweep logic always knows about open positions.
    for _tid in position_source:
        bought_token_ids[_tid] = time.time()

    # ── Per-wallet active copy cap (dynamic by trust tier) ─────────────────
    # Limits concurrent open positions per source wallet to reduce single-wallet dependency.
    # Cap scales with earned trust: new wallets get 1 slot, proven wallets get up to 3.
    # Structure: { address: set(token_ids) }
    wallet_active_positions: dict = {}

    def _wallet_cap(addr: str) -> int:
        """Max concurrent positions for this wallet, based on source Wilson score
        and lifetime resolved trades — not our copy execution luck.

        Previously this used wallet_performance (fills + net_pnl from OUR copies),
        which meant execution luck determined cap level. A strong wallet that we
        happened to copy into 2 early losers was stuck at cap=1 indefinitely.

        Now it uses the wallet's own leaderboard metrics:

          Wilson < 0.50  →  cap 1  (marginal — limit exposure)
          Wilson ≥ 0.50, resolved <  30  →  cap 2  (solid score, building history)
          Wilson ≥ 0.50, resolved ≥  30  →  cap 3  (proven depth + quality)
          Wilson ≥ 0.60, resolved ≥  20  →  cap 3  (high conviction early)

        Falls back to cap 1 if wallet isn't in the leaderboard metadata yet.
        """
        meta = _wilson_leader_meta.get(addr.lower(), {})
        ws       = meta.get("hf_score", 0.0)
        resolved = meta.get("hf_trades", 0)
        if ws >= 0.60 and resolved >= 20:
            return 3   # high conviction — elite score with real sample depth
        elif ws >= 0.50 and resolved >= 30:
            return 3   # deep history + solid quality
        elif ws >= 0.50:
            return 2   # solid score, still building resolved history
        return 1       # below 0.50 or not yet in leaderboard — limit exposure

    # ═══════════════════════════════════════════════════════════════════════════
    #  ARCHITECTURE: StateManager + Independent Workers + Scheduler
    # ═══════════════════════════════════════════════════════════════════════════
    # Each concern (execution, watchlist, harvest, risk, janitor, sweep,
    # stop-loss, status) runs on its own timer thread. A crash in one
    # worker never kills another. The Executor blocks on _chain_queue for
    # instant signal-to-order latency.
    #
    # StateManager owns all shared mutable state; workers interact with it
    # through thread-safe methods — no raw dict access, no explicit locks.

    # ── Build StateManager from init'd variables ─────────────────────────────
    state = StateManager(
        copy_scores=copy_scores,
        wallet_performance=wallet_performance,
        position_source=position_source,
        wilson_external_scores=wilson_external_scores,
        wilson_leader_meta=_wilson_leader_meta,
        stats=stats,
        poly_budget=poly_budget,
        portfolio_value=_portfolio_value,
        min_wilson_score=MIN_WILSON_SCORE,
        max_open_positions=MAX_OPEN_POSITIONS,
        copy_score_min_resolved=COPY_SCORE_MIN_RESOLVED,
        lock_ttl=_LOCK_TTL,
        wilson_max_outcomes=WILSON_MAX_OUTCOMES,
    )
    state.load_market_locks()
    state.rebuild_bought_token_ids()

    # ── Wilson loader adapter (returns scores + meta) ────────────────────────
    def _load_wilson_pair():
        scores = _load_wilson_leader()
        return scores, dict(_wilson_leader_meta)

    # ── Poly client accessor ─────────────────────────────────────────────────
    _shared_client = [poly_client]  # mutable ref for reconnect
    _client_created_at = [time.time()]  # track age for periodic re-derive

    def _get_client():
        # Re-derive API key every 20h (Polymarket keys expire ~24h)
        if _shared_client[0] is not None and (time.time() - _client_created_at[0]) > 72000:
            log.info("  🔑 CLOB API key age >20h — re-deriving")
            _shared_client[0] = None
        if _shared_client[0] is None:
            _shared_client[0] = _init_polymarket()
            _client_created_at[0] = time.time()
            if _shared_client[0]:
                log.info("  🔑 CLOB client re-initialized")
        return _shared_client[0]

    def _invalidate_client():
        """Call on 401/403 to force re-derive on next _get_client()."""
        _shared_client[0] = None
        log.warning("  🔑 CLOB client invalidated — will re-derive on next call")

    # ── Instantiate workers ──────────────────────────────────────────────────
    executor = Executor(
        state=state,
        chain_queue=_chain_queue,
        get_client=_get_client,
        journal_fn=_append_journal,
        market_end_ts_fn=_market_end_ts,
    )

    watchlist_mgr = WatchlistManager(
        state=state,
        monitor=monitor,
        chain_watcher=_chain_watcher,
        load_wilson_fn=_load_wilson_pair,
    )

    risk_guard = RiskGuard(state=state, monitor=monitor)

    harvester = Harvester(state=state, get_client=_get_client)

    stop_loss = StopLoss(state=state, get_client=_get_client)

    janitor = Janitor(state=state)

    profit_sweep = ProfitSweep(
        state=state, get_client=_get_client, session=_SESSION,
        poly_data_url=POLY_DATA, funder_addr=POLYMARKET_FUNDER,
    )

    status_writer = StatusWriter(state=state, monitor=monitor)

    redeem_sweep = RedeemSweep(get_client=_get_client)

    # ── Build scheduler and register workers ─────────────────────────────────
    sched = WorkerScheduler()
    sched.register_executor(executor)

    # Worker                   Interval     Why
    sched.register("Watchlist",     watchlist_mgr,   10)    # mtime check every 10s
    sched.register("RiskGuard",     risk_guard,      10)    # CB checks every 10s
    sched.register("StatusWriter",  status_writer,   10)    # dashboard refresh
    sched.register("Harvester",     harvester,       HARVEST_INTERVAL)           # 900s — harvest + redeem every 15 min
    sched.register("ProfitSweep",   profit_sweep,    PROFIT_SWEEP_INTERVAL)      # 30s — sell positions at 85%+
    sched.register("StopLoss",      stop_loss,       STOP_LOSS_INTERVAL_ACTIVE)  # 5s when active
    sched.register("Janitor",       janitor,        300)    # every 5 min
    sched.register("RedeemSweep",   redeem_sweep,   REDEEM_INTERVAL)            # 900s — catch-all redemption

    log.info("\n" + "=" * 70)
    log.info("  All workers registered — starting scheduler")
    log.info("=" * 70)

    # Block main thread; workers run in daemon threads.
    sched.start()
    sched.run_forever()


if __name__ == "__main__":
    import atexit

    # ── Single-instance lock — prevent duplicate runs ────────────────────────
    _LOCK_FILE = _PathCT("/tmp/agent_copytrade.lock")
    _AGENT_NAME = "agent_copy_trade"
    if _LOCK_FILE.exists():
        try:
            _lock_data = _LOCK_FILE.read_text().strip()
            _existing_pid = int(_lock_data.split("|")[0])
            os.kill(_existing_pid, 0)
            # PID alive — but verify it's actually our agent, not PID reuse
            try:
                import subprocess as _sp
                _ps = _sp.run(["ps", "-p", str(_existing_pid), "-o", "command="],
                              capture_output=True, text=True, timeout=5)
                if _AGENT_NAME not in _ps.stdout:
                    print(f"[WARN] PID {_existing_pid} exists but is not {_AGENT_NAME} — removing stale lock")
                else:
                    print(f"[ERROR] {_AGENT_NAME}.py already running as PID {_existing_pid} — exiting to prevent duplicate")
                    sys.exit(1)
            except Exception:
                print(f"[ERROR] {_AGENT_NAME}.py already running as PID {_existing_pid} — exiting to prevent duplicate")
                sys.exit(1)
        except (ProcessLookupError, ValueError, PermissionError, OSError):
            print(f"[INFO] Clearing stale lock (PID in lock is dead)")
    _LOCK_FILE.write_text(f"{os.getpid()}|{time.time():.0f}|{_AGENT_NAME}")
    atexit.register(lambda: _LOCK_FILE.unlink(missing_ok=True))

    try:
        run()
    except KeyboardInterrupt:
        log.info("\nStopped.")
    except Exception as e:
        log.exception(f"Fatal: {e}")
        sys.exit(1)
