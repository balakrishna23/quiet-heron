#!/usr/bin/env python3
import sys, os; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
"""
Polymarket Up/Down Trader v7 — SELF-EVOLVING + ADAPTIVE
=========================================================
Trades Polymarket 15m/1h Up/Down binary markets for BTC, ETH, and SOL.
(5m latency-arb extracted to standalone agent_5m_arb.py)

ARCHITECTURE:
  Strategy Engine  — calibrates every 2 hours on 12h data, backtesting 55 signal
                     combos per timeframe (15m, 1h), picks highest WR strategy each.
  Direction        — calibrated strategy fires against live signals to decide UP/DOWN.
                     No legacy fallback — if calibrated strategy has no signal, skip.
  Confidence       — scored from strategy WR, HTF alignment, CHOP, funding bias.
  Sizing           — Kelly-based (15% Kelly fraction), scaled by strategy WR.

RISK CONTROLS:
  1. Loss streak brake        — 3 consecutive losses → pause for 1 hour
  2. Per-asset loss cooldown  — 2+ consecutive losses on same asset → 3-cycle cooldown
  3. Max open positions       — MAX_OPEN_POSITIONS=5
  4. Emergency trade cap      — MAX_TRADES_PER_DAY=20 (backstop only)
  5. Per-setup EV gate        — blocks setups with proven negative EV (8+ samples)
  6. Choppiness filter        — skips if CHOP index > threshold (ranging market)
  7. ATR volatility filter    — skips if BTC 1m ATR too high or too low
  8. Correlation guard        — when 2+ assets fire same direction, picks lowest-CHOP one
  9. Entry price cap          — never buy above MAX_ENTRY_ASK (bad payout ratio)
  10. Time-of-day memory      — avoids historically bad hours
"""

import re, time, math, json, logging, requests, fcntl, signal
from logging.handlers import RotatingFileHandler
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from statistics import mean
from pathlib import Path
import itertools

# Vectorized numerics -- optional, falls back to pure-Python if unavailable
try:
    import numpy as np
    import pandas as pd
    _HAS_NP = True
except ImportError:
    _HAS_NP = False

# ── CLOB client ───────────────────────────────────────────────────────────────
try:
    from py_clob_client.client import ClobClient
    from py_clob_client.clob_types import (
        MarketOrderArgs, OrderArgs, OrderType, BalanceAllowanceParams, AssetType
    )
    HAS_CLOB = True
except ImportError:
    HAS_CLOB = False


# ═══════════════════════════════════════════════════════════════════════════════
# SHARED HTTP SESSION
# ═══════════════════════════════════════════════════════════════════════════════
_SESSION = requests.Session()
_SESSION.headers.update({"User-Agent": "Mozilla/5.0"})
_adapter = requests.adapters.HTTPAdapter(
    pool_connections=6, pool_maxsize=10, pool_block=True,
    max_retries=requests.adapters.Retry(total=2, backoff_factor=0.3,
                                        status_forcelist=[500, 502, 503, 504]))
_SESSION.mount("https://", _adapter)
_SESSION.mount("http://",  _adapter)

# ═══════════════════════════════════════════════════════════════════════════════
# CONSTANTS
# ═══════════════════════════════════════════════════════════════════════════════
HOST        = "https://clob.polymarket.com"
GAMMA_HOST  = "https://gamma-api.polymarket.com"
CHAIN_ID    = 137

PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "")
FUNDER      = os.environ.get("POLYMARKET_FUNDER", "")
SIG_TYPE    = 2
SCRIPT_DIR  = Path(__file__).parent.parent

ASSETS = [
    {"name": "BTC", "binance": "BTCUSDT", "slug_prefix": "btc-updown"},
    {"name": "ETH", "binance": "ETHUSDT", "slug_prefix": "eth-updown"},
    {"name": "SOL", "binance": "SOLUSDT", "slug_prefix": "sol-updown"},
]

BANKROLL             = 6.00
BET_FRACTION         = 0.05
BET_MIN              = 1.00
MAX_TRADES_PER_DAY   = 20
MAX_TRADES_PER_ASSET = 3
MAX_OPEN_POSITIONS   = 5
CONFLUENCE_MULT      = 1.5

TAKE_PROFIT     = 0.30
STOP_LOSS       = 0.40
STOP_LOSS_FLOOR = 0.25
MID_WINDOW_LOCK = 0.78
MAX_ENTRY_ASK   = 0.55
SLIPPAGE_EST    = 0.010   # expected fill premium above quoted ask (book-walk + latency)

DEFAULT_MIN_CONFIDENCE = 2
DEFAULT_MAX_SPREAD     = 0.03
MIN_CONF_FLOOR         = 5
MIN_CONF_CEILING       = 7
SINGLE_SIG_MAX_SPREAD  = 0.02
MIN_SECS_REMAINING     = 60
ENTRY_WINDOW_PCT       = 0.30

ATR_MAX_PCT = 0.18
ATR_MIN_PCT = 0.008
ATR_PERIOD  = 14

CHOP_PERIOD           = 14
CHOP_MAX              = 61.8
CHOP_HARD_MAX         = 75.0
CHOP_ROUTER_THRESHOLD = 55.0
MID_LOWER             = 45.0

MIN_TRADE_EDGE = 0.04

OUTCOME_CHECK_CYCLES     = 4
ROLLING_WINDOW           = 20
WIN_RATE_TARGET          = 0.75
WIN_RATE_LOWER_BOUND     = 0.60
WIN_RATE_UPPER_BOUND     = 0.82
MAX_CONSECUTIVE_SKIPS    = 999
LOSS_COOLDOWN_CYCLES     = 12
STRATEGY_BLACKLIST_AFTER = 3
CONTRARIAN_AFTER         = 999
CONTRARIAN_EXPIRY_CYCLES = 24
MAX_CONSECUTIVE_LOSSES   = 3

BINANCE_KLINE         = "https://api.binance.com/api/v3/klines"
BINANCE_FUTURES_KLINE = "https://fapi.binance.com/fapi/v1/klines"
CANDLE_INTERVAL_1M    = "1m"
CANDLE_INTERVAL_15M   = "15m"
CANDLE_INTERVAL_1H    = "1h"
CANDLE_LIMIT          = 250

BINANCE_FUNDING     = "https://fapi.binance.com/fapi/v1/fundingRate"
BINANCE_OI          = "https://fapi.binance.com/fapi/v1/openInterest"
FUNDING_BULLISH_THR = -0.0005
FUNDING_BEARISH_THR = 0.001

STATE_FILE   = str(SCRIPT_DIR / "logs" / "btc5m_state.json")
LOG_FILE     = str(SCRIPT_DIR / "logs" / "btc5m.log")
JOURNAL_FILE = SCRIPT_DIR / "logs" / "btc_trade_journal.md"

# ═══════════════════════════════════════════════════════════════════════════════
# LOGGING
# ═══════════════════════════════════════════════════════════════════════════════
_log_handler = RotatingFileHandler(LOG_FILE, maxBytes=2 * 1024 * 1024, backupCount=3)
_log_handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s %(message)s",
    handlers=[logging.StreamHandler(sys.stdout), _log_handler],
)
log = logging.getLogger("btc5m")

# ═══════════════════════════════════════════════════════════════════════════════
# REGIME + SIGNAL SETS
# ═══════════════════════════════════════════════════════════════════════════════

def _pick_regime(chop_val: float) -> str:
    if chop_val >= CHOP_ROUTER_THRESHOLD:
        return "chop"
    if chop_val < MID_LOWER:
        return "trend"
    return "mid"

MEAN_REVERSION_SIGNALS = frozenset({
    "bb_revert", "stoch_obos", "rsi_bounce", "rsi_div", "macd_div",
    "harami", "doji", "hammer", "tweezer", "star",
    "keltner", "sr_bounce", "oi_exhaust",
    "bb_squeeze_fade", "range_fade", "vwap_fade", "doji_cluster",
    "spot_lead",
})

# ═══════════════════════════════════════════════════════════════════════════════
# TRADE JOURNAL
# ═══════════════════════════════════════════════════════════════════════════════

def journal_entry(action: str, details: str):
    try:
        ts   = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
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

# ═══════════════════════════════════════════════════════════════════════════════
# CLOB CLIENT CACHE
# ═══════════════════════════════════════════════════════════════════════════════

_clob_cache = {"client": None, "created_at": 0}
_CLOB_TTL   = 1800  # re-auth every 30 minutes

# ═══════════════════════════════════════════════════════════════════════════════
# STATE PERSISTENCE
# ═══════════════════════════════════════════════════════════════════════════════

def _default_state() -> dict:
    return {
        "trades_today":           0,
        "realized_pnl":           0.0,
        "wins":                   0,
        "losses":                 0,
        "consecutive_skips":      0,
        "last_oi":                0,
        "learned_min_confidence": DEFAULT_MIN_CONFIDENCE,
        "learned_max_spread":     DEFAULT_MAX_SPREAD,
        "pending_outcomes":       [],
        "completed_trades":       [],
        "signal_accuracy":        {},
        "hourly_stats":           {},
        "tune_log":               [],
        "traded_windows":         [],
        "peak_balance":           0.0,
        "per_asset_loss_streak":  {},
    }


def load_state() -> dict:
    try:
        with open(STATE_FILE, "r") as f:
            s       = json.load(f)
            default = _default_state()
            for k, v in default.items():
                s.setdefault(k, v)
            return s
    except Exception:
        return _default_state()


def save_state(state: dict):
    try:
        tmp_path = STATE_FILE + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(state, f, indent=2, default=str)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        os.replace(tmp_path, STATE_FILE)
    except Exception as e:
        log.warning(f"save_state: {e}")


# ═══════════════════════════════════════════════════════════════════════════════
# HTTP UTILITY
# ═══════════════════════════════════════════════════════════════════════════════

def api_get(url, params=None, timeout=6, retries=2):
    for attempt in range(retries):
        try:
            r = _SESSION.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            return r
        except Exception as e:
            if attempt < retries - 1:
                time.sleep(0.5)
            else:
                raise
    return None


def _purge_stale_connections():
    try:
        for prefix in ("https://", "http://"):
            adapter = _SESSION.get_adapter(prefix)
            if hasattr(adapter, 'poolmanager'):
                adapter.poolmanager.clear()
        if _clob_cache.get("client"):
            try:
                client = _clob_cache["client"]
                if hasattr(client, '_session'):
                    for prefix in ("https://", "http://"):
                        adapter = client._session.get_adapter(prefix)
                        if hasattr(adapter, 'poolmanager'):
                            adapter.poolmanager.clear()
            except Exception:
                pass
    except Exception:
        pass


# ═══════════════════════════════════════════════════════════════════════════════
# BINANCE CANDLE FETCH
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_ohlcv(symbol: str, interval: str, limit: int) -> tuple:
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    try:
        r = _SESSION.get(BINANCE_KLINE, params=params, timeout=6)
        if r.status_code == 200:
            data = r.json()
            return ([float(c[1]) for c in data], [float(c[2]) for c in data],
                    [float(c[3]) for c in data], [float(c[4]) for c in data],
                    [float(c[5]) for c in data])
    except Exception:
        pass
    try:
        r = _SESSION.get(BINANCE_FUTURES_KLINE, params=params, timeout=6)
        r.raise_for_status()
        data = r.json()
        return ([float(c[1]) for c in data], [float(c[2]) for c in data],
                [float(c[3]) for c in data], [float(c[4]) for c in data],
                [float(c[5]) for c in data])
    except Exception as e:
        log.error(f"fetch_ohlcv({symbol},{interval}): {e}")
        return [], [], [], [], []


# ═══════════════════════════════════════════════════════════════════════════════
# TECHNICAL INDICATORS
# ═══════════════════════════════════════════════════════════════════════════════

def compute_chop(highs: list, lows: list, closes: list, period: int = CHOP_PERIOD) -> float:
    if len(highs) < period or len(lows) < period or len(closes) < period + 1:
        return 50.0
    h = highs[-period:]
    l = lows[-period:]
    c = closes[-(period + 1):]
    atr_sum = 0.0
    for i in range(period):
        tr = max(h[i] - l[i], abs(h[i] - c[i]), abs(l[i] - c[i]))
        atr_sum += tr
    hl_range = max(h) - min(l)
    if hl_range <= 0 or atr_sum <= 0:
        return 50.0
    chop = 100.0 * math.log10(atr_sum / hl_range) / math.log10(period)
    return round(min(100.0, max(0.0, chop)), 2)


def compute_atr(highs: list, lows: list, closes: list, period: int = ATR_PERIOD) -> float:
    if len(highs) < period + 1 or len(closes) < period + 1:
        return 0.0
    trs = []
    for i in range(1, len(highs)):
        tr = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i-1]),
            abs(lows[i] - closes[i-1])
        )
        trs.append(tr)
    atr = mean(trs[-period:])
    return (atr / closes[-1]) * 100 if closes[-1] > 0 else 0.0


def sma(closes, period):
    return mean(closes[-period:]) if len(closes) >= period else None


def ema_series(closes, period):
    if len(closes) < period:
        return []
    k = 2.0 / (period + 1)
    result = [mean(closes[:period])]
    for price in closes[period:]:
        result.append(price * k + result[-1] * (1 - k))
    return result


def macd_histogram(closes, fast=12, slow=26, signal=9):
    if len(closes) < slow + signal:
        return []
    fe = ema_series(closes, fast)
    se = ema_series(closes, slow)
    ml = [f - s for f, s in zip(fe[slow - fast:], se)]
    sg = ema_series(ml, signal)
    return [m - s for m, s in zip(ml[signal - 1:], sg)]


def htf_trend(closes) -> str | None:
    if len(closes) < 60:
        return None
    s21      = sma(closes,      21)
    s21_5ago = sma(closes[:-5], 21) if len(closes) > 26 else sma(closes[:-1], 21)
    if not all([s21, s21_5ago]):
        return None
    close = closes[-1]
    hist  = macd_histogram(closes)
    if not hist:
        return None
    price_bull = close > s21
    slope_bull = s21   > s21_5ago
    macd_bull  = hist[-1] > 0
    if price_bull and slope_bull and macd_bull:
        return "BULL"
    if not price_bull and not slope_bull and not macd_bull:
        return "BEAR"
    return None


# ═══════════════════════════════════════════════════════════════════════════════
# FUNDING RATE / OPEN INTEREST
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_funding_rate() -> float:
    try:
        r = api_get(BINANCE_FUNDING, params={"symbol": "BTCUSDT", "limit": 1}, timeout=8)
        data = r.json()
        if data:
            return float(data[-1]["fundingRate"])
    except Exception as e:
        log.debug(f"fetch_funding_rate: {e}")
    return 0.0


def fetch_open_interest() -> float:
    try:
        r = api_get(BINANCE_OI, params={"symbol": "BTCUSDT"}, timeout=8)
        return float(r.json().get("openInterest", 0))
    except Exception as e:
        log.debug(f"fetch_oi: {e}")
    return 0.0


def funding_oi_signal(state: dict) -> dict:
    funding  = fetch_funding_rate()
    oi       = fetch_open_interest()
    last_oi  = state.get("last_oi", 0)
    oi_delta = ((oi - last_oi) / last_oi * 100) if last_oi > 0 else 0.0
    log.info(f"  Funding: {funding:+.6f}  OI: {oi:,.0f} BTC  OI delta: {oi_delta:+.2f}%")
    bias    = None
    reasons = []
    if funding <= FUNDING_BULLISH_THR:
        bias = "BULL"; reasons.append(f"funding={funding:+.6f} (squeeze)")
    elif funding >= FUNDING_BEARISH_THR:
        bias = "BEAR"; reasons.append(f"funding={funding:+.6f} (crowded)")
    if abs(oi_delta) > 2.0:
        reasons.append(f"OI{'↑' if oi_delta>0 else '↓'}{oi_delta:+.1f}%")
    return {"bias": bias, "funding": funding, "oi": oi, "oi_delta": oi_delta,
            "reason": "  ".join(reasons) or "neutral"}


# ═══════════════════════════════════════════════════════════════════════════════
# MARKET RESOLUTION + WINDOW CANDLE
# ═══════════════════════════════════════════════════════════════════════════════

def parse_ids(raw):
    if isinstance(raw, list): return raw
    if isinstance(raw, str):  return json.loads(raw)
    return []


def fetch_market_resolution(slug: str) -> str | None:
    try:
        r      = api_get(f"{GAMMA_HOST}/events", params={"slug": slug}, timeout=10)
        events = r.json()
        for ev in events:
            for m in ev.get("markets", []):
                if m.get("resolved"):
                    winner = m.get("winner") or m.get("winnerOutcome") or ""
                    if winner:
                        return str(winner)
                    ids      = parse_ids(m.get("clobTokenIds") or [])
                    outcomes = m.get("outcomes", [])
                    if len(ids) >= 2 and len(outcomes) >= 2:
                        return None
    except Exception as e:
        log.debug(f"fetch_market_resolution({slug}): {e}")
    return None


def fetch_window_candle_ohlc(resolution_ts: int, interval: str = "5m",
                              symbol: str = "BTCUSDT") -> tuple:
    window_secs    = {"1h": 3600, "15m": 900}.get(interval, 300)
    window_open_ms = (resolution_ts - window_secs) * 1000
    window_end_ms  = resolution_ts * 1000
    params = {
        "symbol": symbol, "interval": interval,
        "startTime": window_open_ms, "endTime": window_end_ms,
        "limit": 1
    }
    for url in [BINANCE_KLINE, BINANCE_FUTURES_KLINE]:
        try:
            r = _SESSION.get(url, params=params, timeout=6)
            if r.status_code == 200:
                data = r.json()
                if data:
                    o, c = float(data[0][1]), float(data[0][4])
                    log.debug(f"  Window candle [{resolution_ts}]: open={o:.2f} close={c:.2f}")
                    return o, c
        except Exception:
            pass
    return None, None


# ═══════════════════════════════════════════════════════════════════════════════
# ORDER EXECUTION HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

def _try_sell(client, token_id: str, size: float) -> dict | None:
    try:
        args = MarketOrderArgs(token_id=token_id, amount=size, side="SELL", order_type=OrderType.FOK)
        return client.post_order(client.create_market_order(args), OrderType.FOK)
    except Exception as e:
        log.error(f"  _try_sell: {e}")
        return None


def _try_redeem(client, condition_id: str) -> dict | None:
    try:
        import json as _json, time as _time
        from py_clob_client.signing.hmac import build_hmac_signature

        creds = getattr(client, "creds", None)
        if creds is None:
            log.warning("  _try_redeem: client.creds not set — skipping")
            return None

        body       = {"conditionId": condition_id}
        serialized = _json.dumps(body, separators=(",", ":"), ensure_ascii=False)
        timestamp  = str(int(_time.time()))
        sig = build_hmac_signature(
            secret=creds.api_secret,
            timestamp=timestamp,
            method="POST",
            requestPath="/redeem",
            body=serialized,
        )
        headers = {
            "POLY_ADDRESS":    FUNDER,
            "POLY_SIGNATURE":  sig,
            "POLY_TIMESTAMP":  timestamp,
            "POLY_API_KEY":    creds.api_key,
            "POLY_PASSPHRASE": creds.api_passphrase,
            "Content-Type":    "application/json",
        }
        resp = requests.post(f"{HOST}/redeem", headers=headers, data=serialized, timeout=12)
        if resp.status_code == 200:
            result = resp.json()
            log.info(f"  _try_redeem OK: {result}")
            return result
        elif resp.status_code == 404:
            log.info("  _try_redeem: /redeem endpoint not available (404)")
            return None
        else:
            log.warning(f"  _try_redeem HTTP {resp.status_code}: {resp.text[:200]}")
            return None
    except Exception as e:
        log.warning(f"  _try_redeem: {e}")
    return None


# ═══════════════════════════════════════════════════════════════════════════════
# OUTCOME RESOLUTION
# ═══════════════════════════════════════════════════════════════════════════════

def resolve_pending_outcomes(state: dict, current_btc_price: float, client=None):
    pending = state.get("pending_outcomes", [])
    if not pending:
        return

    for trade in pending:
        trade["cycle_count"] = trade.get("cycle_count", 0) + 1

    def _fetch_trade_data(trade):
        slug           = trade.get("slug", "")
        market_winner  = None
        window_open_p  = None
        window_close_p = None
        if slug and trade["cycle_count"] >= 1:
            market_winner = fetch_market_resolution(slug)
        if not market_winner and trade["cycle_count"] >= trade.get("check_after_cycles", OUTCOME_CHECK_CYCLES):
            if slug:
                try:
                    resolution_ts = int(slug.split("-")[-1])
                    window_open_p, window_close_p = fetch_window_candle_ohlc(
                        resolution_ts,
                        trade.get("interval", "15m"),
                        trade.get("binance_symbol", "BTCUSDT"))
                except Exception:
                    pass
        return market_winner, window_open_p, window_close_p

    with ThreadPoolExecutor(max_workers=min(len(pending), 10)) as pool:
        fetch_futures = [pool.submit(_fetch_trade_data, t) for t in pending]

    still_pending  = []
    resolved_count = 0

    for trade, fut in zip(pending, fetch_futures):
        market_winner, window_open_p, window_close_p = fut.result()

        slug      = trade.get("slug", "")
        direction = trade.get("direction", "")
        signals   = trade.get("signals", [])
        conf      = trade.get("confidence", 0)
        hour      = trade.get("hour", 12)

        can_evaluate = False
        correct      = None
        method       = ""

        if market_winner:
            correct = ((direction == "UP"   and market_winner.lower() in ("up", "yes")) or
                       (direction == "DOWN"  and market_winner.lower() in ("down", "no")))
            method       = f"Polymarket resolved={market_winner}"
            can_evaluate = True
        elif trade["cycle_count"] >= trade.get("check_after_cycles", OUTCOME_CHECK_CYCLES):
            if window_open_p and window_close_p:
                window_move      = (window_close_p - window_open_p) / window_open_p * 100
                actual_direction = "UP" if window_close_p > window_open_p else "DOWN"
                correct          = (direction == actual_direction)
                method = (f"BinanceWindow open={window_open_p:.2f} close={window_close_p:.2f} "
                          f"move={window_move:+.3f}% actual={actual_direction}")
            else:
                entry_price      = trade.get("entry_btc", 0)
                price_change_pct = ((current_btc_price - entry_price) / entry_price * 100
                                    if entry_price > 0 and current_btc_price > 0 else 0)
                correct = ((direction == "UP"  and price_change_pct > 0) or
                           (direction == "DOWN" and price_change_pct < 0))
                method = f"EntryProxy change={price_change_pct:+.3f}% (candle unavailable)"
            can_evaluate = True

        if not can_evaluate:
            still_pending.append(trade)
            continue

        outcome_str = "WIN" if correct else "LOSS"
        entry_ask   = trade.get("entry_ask", 0.50)
        amount      = trade.get("amount", 1.00)
        if entry_ask > 0:
            trade_pnl = amount * (1.0 / entry_ask - 1.0) if correct else -amount
        else:
            trade_pnl = amount if correct else -amount
        state["realized_pnl"] = round(state.get("realized_pnl", 0.0) + trade_pnl, 4)

        log.info(f"  [OUTCOME] {trade.get('id','?')} {direction} -> {outcome_str}  "
                 f"pnl={trade_pnl:+.2f}  total={state['realized_pnl']:+.2f}  ({method})")
        journal_entry("OUTCOME",
            f"{outcome_str} | {direction} | pnl={trade_pnl:+.2f} | "
            f"total_pnl={state['realized_pnl']:+.2f} | ask={entry_ask:.3f} | "
            f"conf={conf} | {method} | signals={','.join(signals)}")

        sig_acc = state.setdefault("signal_accuracy", {})
        for sig in signals:
            sig_acc.setdefault(sig, {"wins": 0, "total": 0})
            sig_acc[sig]["total"] += 1
            if correct:
                sig_acc[sig]["wins"] += 1

        hour_key = str(hour)
        hourly   = state.setdefault("hourly_stats", {})
        hourly.setdefault(hour_key, {"wins": 0, "total": 0})
        hourly[hour_key]["total"] += 1
        if correct:
            hourly[hour_key]["wins"] += 1
            state["wins"] = state.get("wins", 0) + 1
            state["consecutive_losses"] = 0
        else:
            state["losses"] = state.get("losses", 0) + 1
            state["consecutive_losses"] = state.get("consecutive_losses", 0) + 1
            state["cycles_since_loss"]  = 0

            _trade_strat  = trade.get("strategy", "unknown")
            _strat_streak = state.setdefault("per_strategy_losses", {})
            _strat_streak[_trade_strat] = _strat_streak.get(_trade_strat, 0) + 1
            if _strat_streak[_trade_strat] >= STRATEGY_BLACKLIST_AFTER:
                _bl = state.setdefault("strategy_blacklist", [])
                if _trade_strat not in _bl:
                    _bl.append(_trade_strat)
                    log.warning(f"  ⚡ BLACKLIST: '{_trade_strat}' disabled after "
                                f"{_strat_streak[_trade_strat]} consecutive losses")
                    try:
                        if CACHE_FILE.exists():
                            CACHE_FILE.unlink()
                            log.info("  Strategy cache cleared — will recalibrate next cycle")
                    except Exception:
                        pass

            _global_losses = state.get("consecutive_losses", 0)
            if _global_losses >= CONTRARIAN_AFTER and not state.get("contrarian_mode", False):
                state["contrarian_mode"]        = True
                state["contrarian_since_cycle"] = state.get("cycles_since_loss", 0)
                log.warning(f"  ⚡ CONTRARIAN MODE ACTIVATED after {_global_losses} losses")

        if correct:
            state["per_strategy_losses"] = {}
            if state.get("contrarian_mode", False):
                log.info("  WIN in contrarian mode — deactivating contrarian")
                state["contrarian_mode"] = False

        _trade_asset = trade.get("asset", "BTC")
        _streak_map  = state.setdefault("per_asset_loss_streak", {})
        _ast_entry   = _streak_map.setdefault(_trade_asset, {"streak": 0, "cooldown": 0})
        if correct:
            if _ast_entry["streak"] > 0:
                log.info(f"  [ASSET STREAK] {_trade_asset} win — resetting streak")
            _ast_entry["streak"]   = 0
            _ast_entry["cooldown"] = 0
        else:
            _ast_entry["streak"] += 1
            if _ast_entry["streak"] >= 2:
                _ast_entry["cooldown"] = 3
                log.warning(f"  [ASSET COOLDOWN] {_trade_asset} has {_ast_entry['streak']} "
                            f"consecutive losses — cooldown set to 3 cycles")

        if client and not trade.get("settled"):
            tok_id  = trade.get("token_id", "")
            cond_id = trade.get("condition_id", "")
            shares  = trade.get("shares", 0)
            settled = False
            if correct and tok_id and shares > 0:
                sell_resp = _try_sell(client, tok_id, shares)
                if sell_resp and sell_resp.get("success"):
                    log.info(f"  [SETTLE] Sold {shares:.2f} tokens via CLOB → USDC claimed")
                    journal_entry("SETTLE",
                        f"CLOB SELL WIN | {direction} | shares={shares:.2f} | pnl={trade_pnl:+.2f}")
                    settled = True
            if correct and not settled and cond_id:
                rdm = _try_redeem(client, cond_id)
                if rdm:
                    log.info("  [SETTLE] Redeemed via conditionId → USDC claimed")
                    journal_entry("SETTLE", f"REDEEM WIN | {direction} | pnl={trade_pnl:+.2f}")
                    settled = True
            if correct and not settled:
                log.warning("  [SETTLE] Could not claim USDC — retry via check_and_sell next cycle")

        _itv_secs = {"5m": 300, "15m": 900, "1h": 3600}
        _total_s  = _itv_secs.get(trade.get("interval", "15m"), 900)
        _sleft    = trade.get("secs_left")
        _wfe      = round(max(0.0, min(1.0, 1.0 - _sleft / _total_s)), 3) if _sleft is not None else None

        completed = state.setdefault("completed_trades", [])
        completed.append({
            "id":                  trade.get("id", ""),
            "asset":               trade.get("asset", "BTC"),
            "interval":            trade.get("interval", "15m"),
            "direction":           direction,
            "signals":             signals,
            "confidence":          conf,
            "entry_ask":           trade.get("entry_ask", 0.5),
            "predicted_p":         trade.get("predicted_p"),
            "raw_wr":              trade.get("raw_wr"),
            "chop":                trade.get("chop_at_entry", 50.0),
            "strategy":            trade.get("strategy", ""),
            "spread":              trade.get("spread"),
            "router":              trade.get("router", "primary"),
            "regime":              trade.get("regime", "trend"),
            "window_frac_elapsed": _wfe,
            "correct":             correct,
            "method":              method,
        })
        state["completed_trades"] = completed[-100:]
        resolved_count += 1

    state["pending_outcomes"] = still_pending
    if resolved_count:
        log.info(f"  Resolved {resolved_count} pending trade(s).")


# ═══════════════════════════════════════════════════════════════════════════════
# PERFORMANCE METRICS + AUTO-TUNING
# ═══════════════════════════════════════════════════════════════════════════════

def rolling_win_rate(state: dict) -> float | None:
    completed = state.get("completed_trades", [])
    if len(completed) < 5:
        return None
    window = completed[-ROLLING_WINDOW:]
    wins   = sum(1 for t in window if t.get("correct"))
    return wins / len(window)


def rolling_edge(state: dict) -> float | None:
    completed = state.get("completed_trades", [])
    if len(completed) < 5:
        return None
    window = completed[-ROLLING_WINDOW:]
    edges  = []
    for t in window:
        ask = t.get("entry_ask")
        if ask is None:
            continue
        outcome = 1.0 if t.get("correct") else 0.0
        edges.append(outcome - float(ask))
    if not edges:
        return None
    return sum(edges) / len(edges)


SETUP_EV_MIN_TRADES = 8


SETUP_EV_MIN_TRADES_NARROW = 5   # regime+router bucket threshold

def setup_ev(state: dict, strategy: str, asset: str, interval: str,
             entry_ask: float = 0.46,
             regime: str | None = None, router: str | None = None) -> dict | None:
    """EV gate check for a specific setup.

    First tries a narrow bucket (strategy+asset+interval+regime+router_class) if
    we have >= SETUP_EV_MIN_TRADES_NARROW samples; falls back to the broad
    (strategy+asset+interval) bucket needing >= SETUP_EV_MIN_TRADES.
    """
    def _rclass(r):
        return "specialist" if (r and "specialist" in r) else (r or "primary")

    completed = state.get("completed_trades", [])
    broad = [t for t in completed
             if t.get("strategy") == strategy
             and t.get("asset")    == asset
             and t.get("interval") == interval]

    # Attempt narrow bucket — regime + router class
    matching, bucket = broad, "broad"
    if regime and router:
        rc     = _rclass(router)
        cands  = [t for t in broad
                  if t.get("regime") == regime
                  and _rclass(t.get("router", "primary")) == rc]
        if len(cands) >= SETUP_EV_MIN_TRADES_NARROW:
            matching, bucket = cands, f"{regime[:2]}/{rc[:4]}"

    min_n = SETUP_EV_MIN_TRADES_NARROW if bucket != "broad" else SETUP_EV_MIN_TRADES
    if len(matching) < min_n:
        return None

    wins   = sum(1 for t in matching if t.get("correct"))
    wr     = wins / len(matching)
    payout = (1.0 / max(entry_ask, 0.01)) - 1.0
    ev     = wr * payout - (1.0 - wr)
    return {"wr": wr, "ev": round(ev, 4), "n": len(matching),
            "skip": ev < 0, "bucket": bucket}


def log_slice_analytics(state: dict):
    """Log WR/edge/n sliced by ask tier, spread, regime, router, and time bucket.
    Pure analytics — read-only, no decisions altered. Requires >= 15 completed trades."""
    completed = state.get("completed_trades", [])
    if len(completed) < 15:
        return

    def _stats(trades):
        n = len(trades)
        if n < 3:
            return None
        wins  = sum(1 for t in trades if t.get("correct"))
        wr    = wins / n
        edges = [(1.0 if t.get("correct") else 0.0) - float(t.get("entry_ask") or 0.5)
                 for t in trades if t.get("entry_ask") is not None]
        ev    = sum(edges) / len(edges) if edges else 0.0
        return {"wr": wr, "ev": ev, "n": n}

    def _fmt(r):
        if r is None:
            return None
        sign = "+" if r["ev"] >= 0 else ""
        return f"WR={r['wr']:.0%} EV={sign}{r['ev']:.3f} n={r['n']}"

    def _rclass(r):
        return "specialist" if (r and "specialist" in r) else (r or "primary")

    rows = []

    # ── Ask tier ──────────────────────────────────────────────────────────────
    ask_tiers = [
        ("<.46",    lambda t: float(t.get("entry_ask") or 0.5) < 0.46),
        (".46-.50", lambda t: 0.46 <= float(t.get("entry_ask") or 0.5) < 0.50),
        (".50-.54", lambda t: 0.50 <= float(t.get("entry_ask") or 0.5) < 0.54),
        ("≥.54",   lambda t: float(t.get("entry_ask") or 0.5) >= 0.54),
    ]
    parts = []
    for lbl, fn in ask_tiers:
        f = _fmt(_stats([t for t in completed if fn(t)]))
        if f:
            parts.append(f"{lbl}: {f}")
    if parts:
        rows.append("    ask:    " + "  |  ".join(parts))

    # ── Spread tier (only if the field is populated) ──────────────────────────
    sp_trades = [t for t in completed if t.get("spread") is not None]
    if sp_trades:
        sp_tiers = [
            ("tight<.02",  lambda t: float(t["spread"]) < 0.02),
            ("med.02-.05", lambda t: 0.02 <= float(t["spread"]) < 0.05),
            ("wide≥.05",   lambda t: float(t["spread"]) >= 0.05),
        ]
        parts = []
        for lbl, fn in sp_tiers:
            f = _fmt(_stats([t for t in sp_trades if fn(t)]))
            if f:
                parts.append(f"{lbl}: {f}")
        if parts:
            rows.append("    spread: " + "  |  ".join(parts))

    # ── Regime ────────────────────────────────────────────────────────────────
    reg_trades = [t for t in completed if t.get("regime")]
    if reg_trades:
        parts = []
        for reg in ("chop", "mid", "trend"):
            f = _fmt(_stats([t for t in reg_trades if t.get("regime") == reg]))
            if f:
                parts.append(f"{reg}: {f}")
        if parts:
            rows.append("    regime: " + "  |  ".join(parts))

    # ── Router class ──────────────────────────────────────────────────────────
    rt_trades = [t for t in completed if t.get("router")]
    if rt_trades:
        parts = []
        for rt in ("primary", "sniper", "specialist"):
            f = _fmt(_stats([t for t in rt_trades if _rclass(t.get("router")) == rt]))
            if f:
                parts.append(f"{rt}: {f}")
        if parts:
            rows.append("    router: " + "  |  ".join(parts))

    # ── Time bucket (window fraction elapsed at entry) ────────────────────────
    wfe_trades = [t for t in completed if t.get("window_frac_elapsed") is not None]
    if wfe_trades:
        tb_tiers = [
            ("early<.3",  lambda t: float(t["window_frac_elapsed"]) < 0.30),
            ("mid.3-.7",  lambda t: 0.30 <= float(t["window_frac_elapsed"]) < 0.70),
            ("late≥.7",   lambda t: float(t["window_frac_elapsed"]) >= 0.70),
        ]
        parts = []
        for lbl, fn in tb_tiers:
            f = _fmt(_stats([t for t in wfe_trades if fn(t)]))
            if f:
                parts.append(f"{lbl}: {f}")
        if parts:
            rows.append("    time:   " + "  |  ".join(parts))

    if rows:
        log.info(f"  [SLICE ANALYTICS] last {len(completed)} trades:")
        for row in rows:
            log.info(row)


def auto_tune_parameters(state: dict):

    edge              = rolling_edge(state)
    wr                = rolling_win_rate(state)
    current_conf      = state.get("learned_min_confidence", DEFAULT_MIN_CONFIDENCE)
    consecutive_skips = state.get("consecutive_skips", 0)
    tune_log          = state.setdefault("tune_log", [])
    ts                = datetime.now().strftime("%H:%M")

    _cal_info = calibrator_info(state)
    if _cal_info["active"]:
        log.info(f"  [CALIBRATOR] Active — fit on {_cal_info['fit_n']} trades with logged predicted_p")
    elif _cal_info["sklearn_available"]:
        log.info(f"  [CALIBRATOR] Inactive — need {_cal_info['needs']} more trades "
                 f"(have {_cal_info['eligible_trades']}/{20})")
    else:
        log.info("  [CALIBRATOR] sklearn not installed — using raw WR as probability")

    if edge is not None:
        _wr_str = f"{wr:.1%}" if wr is not None else "n/a"
        log.info(f"  [AUTOTUNE] Rolling edge: {edge:+.3f}  (wr={_wr_str}, target edge ≥ +0.03)")

        if edge < -0.02 and current_conf < MIN_CONF_CEILING:
            state["learned_min_confidence"] = current_conf + 1
            msg = f"{ts} EDGE={edge:+.3f} < -0.02 (wr={_wr_str}) → raised min_conf to {current_conf+1}"
            tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

        elif edge > 0.03 and current_conf > MIN_CONF_FLOOR:
            state["learned_min_confidence"] = current_conf - 1
            msg = f"{ts} EDGE={edge:+.3f} > +0.03 (wr={_wr_str}) → lowered min_conf to {current_conf-1}"
            tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

        else:
            log.info(f"  [AUTOTUNE] Edge in acceptable band — no change (min_conf={current_conf})")

    elif wr is not None:
        log.info(f"  [AUTOTUNE] No entry_ask data — falling back to WR tuning. WR={wr:.1%}")

        if wr < WIN_RATE_LOWER_BOUND and current_conf < MIN_CONF_CEILING:
            state["learned_min_confidence"] = current_conf + 1
            msg = (f"{ts} WIN_RATE={wr:.1%} < {WIN_RATE_LOWER_BOUND:.0%} "
                   f"→ raised min_conf to {current_conf+1} (fallback)")
            tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

        elif wr > WIN_RATE_UPPER_BOUND and current_conf > MIN_CONF_FLOOR:
            state["learned_min_confidence"] = current_conf - 1
            msg = (f"{ts} WIN_RATE={wr:.1%} > {WIN_RATE_UPPER_BOUND:.0%} "
                   f"→ lowered min_conf to {current_conf-1} (fallback)")
            tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

        else:
            log.info(f"  [AUTOTUNE] Win rate in target band — no change (min_conf={current_conf})")

    else:
        log.info("  [AUTOTUNE] Not enough data yet for tuning (need 5+ completed trades)")

    if consecutive_skips >= MAX_CONSECUTIVE_SKIPS and current_conf > MIN_CONF_FLOOR:
        state["learned_min_confidence"] = current_conf - 1
        state["consecutive_skips"] = 0
        msg = (f"{ts} {consecutive_skips} consecutive skips "
               f"→ lowered min_conf to {current_conf-1} (drought breaker)")
        tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

    state["tune_log"] = tune_log[-50:]
    log_slice_analytics(state)


def is_bad_hour(state: dict) -> bool:
    hour_key = str(datetime.now(timezone.utc).hour)
    hourly   = state.get("hourly_stats", {})
    if hour_key not in hourly:
        return False
    h     = hourly[hour_key]
    total = h.get("total", 0)
    wins  = h.get("wins", 0)
    if total < 5:
        return False
    wr = wins / total
    if wr < 0.45:
        log.info(f"  [HOURLY] Hour {hour_key} UTC historically bad: {wr:.1%} ({wins}/{total}) — skipping")
        return True
    return False


# ═══════════════════════════════════════════════════════════════════════════════
# SIZING
# ═══════════════════════════════════════════════════════════════════════════════

def bet_size(balance: float, win_rate: float = 0.55,
             entry_ask: float = 0.50, confluence: bool = False,
             regime_mult: float = 1.0) -> float:
    if entry_ask <= 0 or entry_ask >= 1.0:
        return BET_MIN
    payout   = (1.0 / entry_ask) - 1.0
    p        = max(min(win_rate, 0.99), 0.01)
    kelly    = (p * payout - (1.0 - p)) / payout
    kelly    = max(kelly, 0.01)
    fraction = kelly * 0.15
    if confluence:
        fraction *= CONFLUENCE_MULT
    fraction *= max(0.80, min(1.30, regime_mult))
    amount   = round(balance * fraction, 2)
    return min(max(amount, BET_MIN), balance * 0.20)


def _compute_regime_mult(specialist_hit: bool, sniper_hit: bool, chop: float,
                         tf_specialist: dict | None,
                         live_regime: str = "trend") -> float:
    if specialist_hit and tf_specialist:
        spec_wr = (tf_specialist.get("_cell_wr")
                   or tf_specialist.get("_chop_wr")
                   or 0.0) or 0.0
        if spec_wr >= 70.0: return 1.30
        if spec_wr >= 60.0: return 1.15
        return 1.00
    if live_regime == "mid":
        return 0.85
    return 1.00


# ═══════════════════════════════════════════════════════════════════════════════
# MARKET DISCOVERY
# ═══════════════════════════════════════════════════════════════════════════════

MAX_WINDOW_SECS_15M = 1080
MAX_WINDOW_SECS_1H  = 3720


def find_active_market(slug_prefix: str, interval: str) -> dict | None:
    interval_mins_map = {"15m": 15, "1h": 60}
    max_secs_map      = {"15m": MAX_WINDOW_SECS_15M, "1h": MAX_WINDOW_SECS_1H}

    interval_mins = interval_mins_map.get(interval, 15)
    max_secs      = max_secs_map.get(interval, MAX_WINDOW_SECS_15M)
    now_utc       = datetime.now(timezone.utc)

    if interval == "1h":
        window1 = now_utc.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    else:
        remainder = now_utc.minute % interval_mins
        add_mins  = (interval_mins - remainder) if remainder != 0 else interval_mins
        window1   = now_utc.replace(second=0, microsecond=0) + timedelta(minutes=add_mins)

    secs_left = (window1 - now_utc).total_seconds()
    if secs_left < MIN_SECS_REMAINING or secs_left > max_secs:
        log.debug(f"  [{slug_prefix}][{interval}] out of range ({secs_left:.0f}s) — skipping")
        return None

    window_total_secs  = interval_mins * 60
    min_secs_for_entry = window_total_secs * (1.0 - ENTRY_WINDOW_PCT)
    if secs_left < min_secs_for_entry:
        pct_elapsed = (1.0 - secs_left / window_total_secs) * 100
        log.debug(f"  [{slug_prefix}][{interval}] too late to enter — {pct_elapsed:.0f}% elapsed "
                  f"({secs_left:.0f}s left, need >= {min_secs_for_entry:.0f}s) — skipping")
        return None

    # Attempt 1: CURRENT in-progress window
    if interval != "1h":
        window0_start = window1 - timedelta(minutes=interval_mins)
        slug0 = f"{slug_prefix}-{interval}-{int(window0_start.timestamp())}"
        log.debug(f"  [{slug_prefix}][{interval}] Trying CURRENT window {slug0[-16:]} ({secs_left:.0f}s left)")
        try:
            r0      = api_get(f"{GAMMA_HOST}/events", params={"slug": slug0}, timeout=10)
            events0 = r0.json()
            if events0:
                result0 = _parse_market_event(events0,
                                              slug_pattern=f"{slug_prefix}-{interval}",
                                              require_within_secs=max_secs)
                if result0:
                    result0["interval"] = interval
                    log.info(f"  [{slug_prefix}][{interval}] CURRENT window open ({secs_left:.0f}s left) ✓")
                    return result0
        except Exception as e:
            log.debug(f"  [{slug_prefix}][{interval}] current window failed: {e}")

    # Attempt 2: NEXT window
    slug1 = f"{slug_prefix}-{interval}-{int(window1.timestamp())}"
    log.debug(f"  [{slug_prefix}][{interval}] Trying NEXT window {slug1[-16:]}")
    try:
        r      = api_get(f"{GAMMA_HOST}/events", params={"slug": slug1}, timeout=10)
        events = r.json()
        if events:
            result = _parse_market_event(events,
                                         slug_pattern=f"{slug_prefix}-{interval}",
                                         require_within_secs=max_secs)
            if result:
                result["interval"] = interval
                return result
    except Exception as e:
        log.debug(f"  [{slug_prefix}][{interval}] next window failed: {e}")

    return None


def _parse_market_event(events: list, slug_pattern: str = "btc-updown-15m",
                         require_within_secs: int = MAX_WINDOW_SECS_15M) -> dict | None:
    if not events:
        return None
    now = datetime.now(timezone.utc)

    for ev in events:
        slug = ev.get("slug", "")
        if slug_pattern not in slug:
            continue
        for m in ev.get("markets", []):
            if not m.get("acceptingOrders", True):
                continue
            ids = parse_ids(m.get("clobTokenIds") or [])
            if len(ids) < 2:
                continue

            end_ts = None
            for key in ("endDate", "endDateIso"):
                end_str = m.get(key) or ev.get(key) or ""
                if end_str:
                    try:
                        end_ts = datetime.fromisoformat(end_str.replace("Z", "+00:00"))
                        break
                    except Exception:
                        pass

            if end_ts is None:
                continue

            secs_left = (end_ts - now).total_seconds()
            if secs_left < 0:
                log.debug(f"  Market already resolved ({slug})")
                continue
            if secs_left > require_within_secs:
                log.warning(f"  REJECTED far-future market: {slug} resolves in {secs_left/3600:.1f}h")
                continue

            outcomes   = m.get("outcomes", [])
            up_idx, down_idx = 0, 1
            if isinstance(outcomes, list) and len(outcomes) >= 2:
                for i, o in enumerate(outcomes):
                    ol = (o.lower() if isinstance(o, str) else "")
                    if ol in ("up", "yes", "higher"):   up_idx = i
                    elif ol in ("down", "no", "lower"): down_idx = i

            bid = float(m.get("bestBid") or 0)
            ask = float(m.get("bestAsk") or 0)

            log.info(f"  FOUND live market: {m.get('question','?')} | "
                     f"resolves in {secs_left:.0f}s | bid={bid} ask={ask}")

            return {
                "event": ev, "market": m,
                "up_token_id":   ids[up_idx],
                "down_token_id": ids[down_idx],
                "question":    m.get("question") or ev.get("title", "BTC Up/Down"),
                "slug":        slug,
                "condition_id": m.get("conditionId") or "",
                "end_ts":      end_ts,
                "secs_left":   secs_left,
                "bid": bid, "ask": ask, "outcomes": outcomes,
            }

    return None


# ═══════════════════════════════════════════════════════════════════════════════
# ORDER PLACEMENT + DIAGNOSIS
# ═══════════════════════════════════════════════════════════════════════════════

def _classify_order_error(err_str: str) -> tuple[str, bool]:
    e = err_str.lower()
    if "max accuracy" in e or "decimal" in e:   return "DECIMAL_PRECISION", True
    if "min size" in e or "minimum" in e:        return "MIN_SIZE", True
    if "fully filled" in e or "fok" in e:        return "FOK_NO_FILL", True
    if "insufficient" in e or "balance" in e:    return "INSUFFICIENT_BALANCE", False
    if "no orderbook" in e or "404" in e:        return "NO_ORDERBOOK", False
    if "rate limit" in e or "429" in e:          return "RATE_LIMIT", True
    if "timeout" in e or "timed out" in e:       return "TIMEOUT", True
    if "nonce" in e:                             return "NONCE_ERROR", True
    return "UNKNOWN", False


def place_buy(client, token_id: str, amount: float, max_price: float = None):
    try:
        if max_price and max_price > 0 and max_price < 1.0:
            max_price = float(f"{min(max_price + 0.02, 0.99):.2f}")
            size      = max(1, int(amount / max_price))
            usdc_cost = float(f"{size * max_price:.2f}")
            while usdc_cost < 1.0 and max_price > 0:
                size += 1
                usdc_cost = float(f"{size * max_price:.2f}")
            if size < 5:
                size      = 5
                usdc_cost = float(f"{size * max_price:.2f}")
            log.info(f"  place_buy: price={max_price:.2f} size={size} usdc=${usdc_cost:.2f}")
            args   = OrderArgs(token_id=token_id, price=max_price, size=float(size), side="BUY")
            signed = client.create_order(args)
            resp   = client.post_order(signed, OrderType.GTC)
            log.info(f"  Limit BUY (GTC): {size} contracts @ {max_price:.2f} (${usdc_cost:.2f})")
            return resp
        else:
            log.warning("  place_buy: no max_price set — using market order")
            args = MarketOrderArgs(token_id=token_id, amount=amount,
                                   side="BUY", order_type=OrderType.FOK)
            return client.post_order(client.create_market_order(args), OrderType.FOK)
    except Exception as e:
        err_str = str(e)
        log.error(f"place_buy: {e}")
        error_class, recoverable = _classify_order_error(err_str)
        return {
            "success":          False,
            "error":            err_str,
            "error_class":      error_class,
            "price":            max_price or 0,
            "size":             size if 'size' in dir() else 0,
            "usdc_cost":        usdc_cost if 'usdc_cost' in dir() else 0,
            "amount_requested": amount,
            "recoverable":      recoverable,
        }


def diagnose_and_retry(client, resp, token_id, amount, max_price, label, state):
    if not isinstance(resp, dict) or resp.get("success") is not False:
        return None

    err_class   = resp.get("error_class", "UNKNOWN")
    err_str     = resp.get("error", "")
    price       = resp.get("price", 0)
    size        = resp.get("size", 0)
    usdc_cost   = resp.get("usdc_cost", 0)
    recoverable = resp.get("recoverable", False)

    log.warning(
        f"  [DIAGNOSIS] {label} | class={err_class} | recoverable={recoverable}\n"
        f"    price={price:.2f} size={size} usdc=${usdc_cost:.2f} amount_req=${amount:.2f}\n"
        f"    error: {err_str[:120]}"
    )

    failures = state.setdefault("order_failures", [])
    failures.append({
        "time":  datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "class": err_class,
        "price": price,
        "size":  size,
        "label": label,
    })
    state["order_failures"] = failures[-50:]

    recent = [f for f in failures[-10:] if f["class"] == err_class]
    if len(recent) >= 3:
        log.error(f"  [PATTERN] {err_class} has occurred {len(recent)} times in last 10 attempts")

    if not recoverable:
        log.info(f"  [DIAGNOSIS] {err_class} is NOT recoverable — no retry")
        return None

    retry_resp = None

    if err_class == "DECIMAL_PRECISION":
        new_price = float(f"{(max_price + 0.02):.2f}") if max_price else 0
        new_size  = max(2, int(amount / new_price)) if new_price > 0 else 0
        log.info(f"  [RETRY] DECIMAL fix: price={new_price:.2f} size={new_size}")
        retry_resp = place_buy(client, token_id, new_size * new_price, max_price=new_price - 0.02)

    elif err_class == "MIN_SIZE":
        _min_match     = re.search(r"minimum:\s*(\d+)", err_str)
        _min_contracts = int(_min_match.group(1)) if _min_match else 5
        new_amount     = max(1.10, _min_contracts * (max_price or 0.50) * 1.05)
        log.info(f"  [RETRY] MIN_SIZE fix: amount=${new_amount:.2f} min_contracts={_min_contracts}")
        retry_resp = place_buy(client, token_id, new_amount, max_price=max_price)

    elif err_class == "FOK_NO_FILL":
        new_price = float(f"{min((max_price or 0.50) + 0.02, 0.99):.2f}")
        log.info(f"  [RETRY] FOK_NO_FILL: widening price to {new_price:.2f}")
        retry_resp = place_buy(client, token_id, amount, max_price=new_price - 0.02)

    elif err_class == "RATE_LIMIT":
        log.info("  [RETRY] RATE_LIMIT: waiting 2s then retrying same params")
        time.sleep(2)
        retry_resp = place_buy(client, token_id, amount, max_price=max_price)

    elif err_class == "TIMEOUT":
        log.info("  [RETRY] TIMEOUT: retrying same params")
        retry_resp = place_buy(client, token_id, amount, max_price=max_price)

    elif err_class == "NONCE_ERROR":
        log.info("  [RETRY] NONCE_ERROR: waiting 1s for nonce sync")
        time.sleep(1)
        retry_resp = place_buy(client, token_id, amount, max_price=max_price)

    if retry_resp and isinstance(retry_resp, dict):
        if retry_resp.get("success"):
            log.info(f"  [RETRY SUCCESS] {err_class} recovered on retry!")
            state.setdefault("order_recoveries", []).append({
                "time":           datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                "original_class": err_class,
            })
            state["order_recoveries"] = state.get("order_recoveries", [])[-20:]
        elif retry_resp.get("success") is False:
            log.warning(f"  [RETRY FAILED] {err_class} → "
                        f"{retry_resp.get('error_class', '?')}: {retry_resp.get('error', '')[:80]}")

    return retry_resp


# ═══════════════════════════════════════════════════════════════════════════════
# POSITION MANAGEMENT
# ═══════════════════════════════════════════════════════════════════════════════

def _is_recent_position(title: str, max_age_minutes: int = 30) -> bool:
    try:
        m = re.search(
            r'-\s*([A-Z][a-z]+ \d{1,2},\s*\d{1,2}:\d{2}[AP]M)\s*-\s*(\d{1,2}:\d{2}[AP]M)\s*ET',
            title)
        if not m:
            return False
        date_part = m.group(1).rsplit(',', 1)[0].strip()
        time_part = m.group(2).strip()
        year      = datetime.now().year
        dt        = datetime.strptime(f"{date_part} {year} {time_part}", "%B %d %Y %I:%M%p")
        age       = datetime.now() - dt
        return age.total_seconds() <= max_age_minutes * 60
    except Exception:
        return False


def _book_settled_trade_from_exit(state: dict, _trade: dict, correct: bool,
                                   realized_pnl: float, method: str):
    if not _trade:
        return
    tid = _trade.get("id")
    state["pending_outcomes"] = [
        t for t in state.get("pending_outcomes", []) if t.get("id") != tid
    ]
    _cond_id = _trade.get("condition_id") or ""
    _ls = state.get("_last_settle_log", {})
    for _k in [_cond_id, f"autosettle:{_cond_id}"]:
        if _k and _k in _ls:
            _ls.pop(_k, None)

    _itv_s2  = {"5m": 300, "15m": 900, "1h": 3600}
    _tot2    = _itv_s2.get(_trade.get("interval", "15m"), 900)
    _sl2     = _trade.get("secs_left")
    _wfe2    = round(max(0.0, min(1.0, 1.0 - _sl2 / _tot2)), 3) if _sl2 is not None else None

    completed = state.setdefault("completed_trades", [])
    completed.append({
        "id":                  tid,
        "asset":               _trade.get("asset", "BTC"),
        "interval":            _trade.get("interval", "15m"),
        "direction":           _trade.get("direction", ""),
        "signals":             _trade.get("signals", []),
        "confidence":          _trade.get("confidence", 0),
        "entry_ask":           _trade.get("entry_ask", 0.5),
        "predicted_p":         _trade.get("predicted_p"),
        "raw_wr":              _trade.get("raw_wr"),
        "chop":                _trade.get("chop_at_entry", 50.0),
        "strategy":            _trade.get("strategy", ""),
        "spread":              _trade.get("spread"),
        "router":              _trade.get("router", "primary"),
        "regime":              _trade.get("regime", "trend"),
        "window_frac_elapsed": _wfe2,
        "correct":             correct,
        "method":              method,
        "settled_via":         "check_and_sell",
        "realized_pnl":        round(float(realized_pnl), 4),
    })
    state["completed_trades"] = completed[-100:]

    sig_acc = state.setdefault("signal_accuracy", {})
    for sig in _trade.get("signals", []):
        sig_acc.setdefault(sig, {"wins": 0, "total": 0})
        sig_acc[sig]["total"] += 1
        if correct:
            sig_acc[sig]["wins"] += 1

    hourly = state.setdefault("hourly_stats", {})
    hk     = str(_trade.get("hour", 12))
    hourly.setdefault(hk, {"wins": 0, "total": 0})
    hourly[hk]["total"] += 1
    if correct:
        hourly[hk]["wins"] += 1
        state["wins"] = state.get("wins", 0) + 1
        state["consecutive_losses"] = 0
        state["per_strategy_losses"] = {}
    else:
        state["losses"] = state.get("losses", 0) + 1
        state["consecutive_losses"] = state.get("consecutive_losses", 0) + 1
        _strat = _trade.get("strategy", "unknown")
        _sl    = state.setdefault("per_strategy_losses", {})
        _sl[_strat] = _sl.get(_strat, 0) + 1


def redeem_winning_sweep(client, state: dict):
    try:
        r         = api_get("https://data-api.polymarket.com/positions",
                            params={"user": FUNDER, "sizeThreshold": "0.001"})
        positions = r.json()
    except Exception as e:
        log.warning(f"  redeem_winning_sweep: positions fetch failed: {e}")
        return

    if not isinstance(positions, list):
        log.warning(f"  redeem_winning_sweep: unexpected response: {positions}")
        return

    _SWEEP_ASSETS = {"bitcoin", "btc", "ethereum", "eth", "solana", "sol"}
    winners = []
    for p in positions:
        _t         = (p.get("title") or "").lower()
        _is_updown = "up or down" in _t and any(a in _t for a in _SWEEP_ASSETS)
        if (float(p.get("curPrice", 0) or 0) >= 0.95
                and float(p.get("size", 0) or 0) >= 0.001
                and _is_updown
                and _is_recent_position(p.get("title", ""), max_age_minutes=30)):
            winners.append(p)

    if not winners:
        return

    log.info(f"  [REDEEM SWEEP] {len(winners)} winning position(s) to claim:")
    claimed = 0
    for pos in winners:
        title        = pos.get("title", "?")[:55]
        outcome      = pos.get("outcome", "?")
        size         = float(pos.get("size", 0) or 0)
        avg_p        = float(pos.get("avgPrice", 0) or 0)
        cur_p        = float(pos.get("curPrice", 0) or 0)
        token_id     = pos.get("asset", "")
        condition_id = pos.get("conditionId") or pos.get("condition_id") or ""

        log.info(f"    {outcome} | {title} | size={size:.4f} | cur={cur_p:.2f}")
        settled = False

        if token_id and cur_p > 0.02:
            resp = _try_sell(client, token_id, size)
            if resp and resp.get("success"):
                realized = size * (cur_p - avg_p) if avg_p > 0 else size * cur_p
                state["realized_pnl"] = state.get("realized_pnl", 0) + realized
                journal_entry("SETTLE",
                    f"SWEEP SELL | {outcome} | {title} | size={size:.4f} "
                    f"exit={cur_p:.4f} realized=${realized:+.4f}")
                log.info(f"    → SOLD via CLOB  realized=${realized:+.4f}")
                settled = True; claimed += 1

        if not settled and condition_id:
            rdm = _try_redeem(client, condition_id)
            if rdm:
                realized = size * (1.0 - avg_p) if avg_p > 0 else size
                state["realized_pnl"] = state.get("realized_pnl", 0) + realized
                journal_entry("SETTLE",
                    f"SWEEP REDEEM | {outcome} | {title} | size={size:.4f} "
                    f"redeemed=$1.00 realized=${realized:+.4f}")
                log.info(f"    → REDEEMED  realized=${realized:+.4f}  resp={rdm}")
                settled = True; claimed += 1

        if not settled:
            log.warning(f"    → Could not claim — Polymarket will auto-settle")
            journal_entry("SETTLE",
                f"SWEEP SKIP (auto-settle pending) | {outcome} | {title} | "
                f"size={size:.4f} cur={cur_p:.4f} condId={condition_id[:20] if condition_id else 'n/a'}")

    if claimed:
        log.info(f"  [REDEEM SWEEP] Claimed {claimed}/{len(winners)} positions")


def check_and_sell(client, state: dict):
    try:
        r         = api_get("https://data-api.polymarket.com/positions",
                            params={"user": FUNDER, "sizeThreshold": "0.001"})
        positions = r.json()
    except Exception as e:
        log.warning(f"Positions fetch failed: {e}")
        return

    _TRADE_ASSETS = {"bitcoin", "btc", "ethereum", "eth", "solana", "sol"}
    open_pos      = []
    for p in positions:
        title       = (p.get("title") or "").lower()
        has_up_down = "up or down" in title or ("up" in title and "down" in title)
        has_asset   = any(a in title for a in _TRADE_ASSETS)
        if has_up_down and has_asset:
            open_pos.append(p)

    open_pos = [p for p in open_pos
                if _is_recent_position(p.get("title", ""), max_age_minutes=30)]

    if not open_pos:
        log.info("No open Up/Down positions (or all older than 30m).")
        return

    log.info(f"Open Up/Down positions ({len(open_pos)}):")
    for pos in open_pos:
        title        = pos.get("title", "?")[:60]
        outcome      = pos.get("outcome", "?")
        size         = float(pos.get("size", 0) or 0)
        avg_p        = float(pos.get("avgPrice", 0) or 0)
        cur_p        = float(pos.get("curPrice", 0) or 0)
        token_id     = pos.get("asset", "")
        condition_id = pos.get("conditionId") or pos.get("condition_id") or ""
        resolved     = pos.get("resolved") or pos.get("isResolved") or False

        if size < 0.001 or avg_p <= 0:
            continue

        pnl = ((cur_p - avg_p) / avg_p) if cur_p > 0 else 0

        _pending = state.get("pending_outcomes", [])
        _trade   = next((t for t in _pending if t.get("token_id") == token_id), None)
        if _trade is not None:
            if cur_p >= 0.50:
                _trade["crossed_50"] = True
            _crossed_50 = _trade.get("crossed_50", False)
        else:
            _crossed_50 = cur_p >= 0.50

        _trade_iv = _trade.get("interval", "15m") if _trade else "15m"
        _is_short = (_trade_iv == "15m")

        _last_logged = state.setdefault("_last_settle_log", {})
        _cond_key    = condition_id or f"{outcome}:{title}"
        _sig         = f"{round(cur_p, 2)}|{round(size, 2)}|{int(bool(_crossed_50))}|{int(bool(resolved))}"
        if _last_logged.get(_cond_key) != _sig:
            log.info(f"  {outcome} {title}  size={size:.2f}  "
                     f"entry={avg_p:.4f}  now={cur_p:.4f}  P&L={pnl:+.1%}  "
                     f"iv={_trade_iv}  crossed_50={_crossed_50}  resolved={resolved}")
            _last_logged[_cond_key] = _sig

        action = None

        if resolved or cur_p >= 0.85 or cur_p <= 0.05:
            if cur_p >= 0.95:
                action = f"SETTLE WIN (price={cur_p:.4f} ≈ $1)"
            elif cur_p <= 0.05:
                action = f"SETTLE LOSS (price={cur_p:.4f} ≈ $0)"
            elif resolved:
                action = "SETTLE RESOLVED"

        elif cur_p <= STOP_LOSS_FLOOR:
            action = f"STOP LOSS FLOOR (cur={cur_p:.2f} ≤ {STOP_LOSS_FLOOR} — exit before $0)"

        elif not _is_short:
            if cur_p >= MID_WINDOW_LOCK and not resolved:
                action = f"MID-WINDOW LOCK (cur={cur_p:.3f} ≥ {MID_WINDOW_LOCK}, P&L={pnl:+.1%})"
            elif pnl >= TAKE_PROFIT:
                action = f"TAKE PROFIT ({pnl:+.1%})"
            elif _crossed_50 and cur_p <= avg_p:
                action = f"BREAKEVEN EXIT (crossed 50¢, now {cur_p:.3f} ≤ entry {avg_p:.3f})"
            elif pnl <= -STOP_LOSS:
                action = f"STOP LOSS ({pnl:+.1%})"

        if not action:
            continue

        log.info(f"  -> {action}")
        settled = False

        if token_id and cur_p > 0.02:
            resp = _try_sell(client, token_id, size)
            if resp and resp.get("success"):
                realized = size * avg_p * (cur_p / avg_p - 1) if avg_p > 0 else size * cur_p
                state["realized_pnl"] = state.get("realized_pnl", 0) + realized
                journal_entry("SETTLE",
                    f"{action} | {outcome} | {title} | size={size:.2f} "
                    f"entry={avg_p:.4f} exit={cur_p:.4f} P&L={pnl:+.1%} "
                    f"realized=${realized:+.4f}")
                log.info(f"  SETTLED via SELL  realized=${realized:+.4f}")
                _book_settled_trade_from_exit(
                    state, _trade,
                    correct=(cur_p > avg_p),
                    realized_pnl=realized,
                    method=f"CheckAndSell/CLOB-sell {action} exit={cur_p:.3f}")
                settled = True

        if not settled and (resolved or cur_p >= 0.95) and condition_id:
            log.info(f"  CLOB sell failed — attempting redemption (conditionId={condition_id[:20]}...)")
            rdm = _try_redeem(client, condition_id)
            if rdm:
                realized = size * (1.0 - avg_p)
                state["realized_pnl"] = state.get("realized_pnl", 0) + realized
                journal_entry("SETTLE",
                    f"REDEEM WIN | {outcome} | {title} | size={size:.2f} "
                    f"entry={avg_p:.4f} redeemed=$1.00 realized=${realized:+.4f}")
                log.info(f"  REDEEMED  realized=${realized:+.4f}  resp={rdm}")
                _book_settled_trade_from_exit(
                    state, _trade,
                    correct=True,
                    realized_pnl=realized,
                    method=f"CheckAndSell/REDEEM resolved={resolved}")
                settled = True

        if not settled:
            _as_key = f"autosettle:{_cond_key}"
            _as_sig = f"{round(cur_p, 2)}|{round(size, 2)}"
            if _last_logged.get(_as_key) != _as_sig:
                journal_entry("SETTLE",
                    f"AUTO-SETTLE pending | {outcome} | {title} | size={size:.2f} "
                    f"entry={avg_p:.4f} cur={cur_p:.4f} — Polymarket will auto-settle")
                log.info("  Polymarket will auto-settle this position.")
                _last_logged[_as_key] = _as_sig
            if cur_p <= 0.05 and _trade is not None:
                _loss = -(size * avg_p)
                state["realized_pnl"] = state.get("realized_pnl", 0) + _loss
                _book_settled_trade_from_exit(
                    state, _trade,
                    correct=False,
                    realized_pnl=_loss,
                    method=f"AutoSettle cur={cur_p:.3f} ≈ $0 (forced loss)")


# ═══════════════════════════════════════════════════════════════════════════════
# CLOB CLIENT (defined after _clob_cache and all helpers)
# ═══════════════════════════════════════════════════════════════════════════════

def _get_clob_client(force_refresh=False):
    now = time.time()
    if (not force_refresh
            and _clob_cache["client"]
            and (now - _clob_cache["created_at"]) < _CLOB_TTL):
        return _clob_cache["client"]

    client = ClobClient(HOST, key=PRIVATE_KEY, chain_id=CHAIN_ID,
                        signature_type=SIG_TYPE, funder=FUNDER)
    creds  = None
    for _auth_attempt in range(1, 4):
        try:
            creds = client.create_or_derive_api_creds()
            break
        except Exception as _auth_err:
            if _auth_attempt < 3:
                log.warning(f"Auth attempt {_auth_attempt}/3 failed ({_auth_err}); "
                            f"retrying in {_auth_attempt * 5}s…")
                time.sleep(_auth_attempt * 5)
            else:
                raise
    client.set_api_creds(creds)
    log.info(f"Auth OK  api_key={creds.api_key[:14]}...")
    _clob_cache["client"]     = client
    _clob_cache["created_at"] = now
    return client


# ═══════════════════════════════════════════════════════════════════════════════
# MAIN CYCLE
# ═══════════════════════════════════════════════════════════════════════════════

def run_once():
    log.info("=" * 70)
    log.info("  BTC Up/Down Trader v7 — SELF-EVOLVING + ADAPTIVE")
    log.info(f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log.info("=" * 70)

    if not PRIVATE_KEY: log.error("POLYMARKET_PRIVATE_KEY not set."); return
    if not HAS_CLOB:    log.error("py_clob_client not installed."); return

    state  = load_state()
    client = _get_clob_client()

    try:
        bal     = client.get_balance_allowance(BalanceAllowanceParams(asset_type=AssetType.COLLATERAL))
        balance = int(bal.get("balance", 0)) / 1_000_000
        log.info(f"Balance: ${balance:.4f} USDC")
    except Exception:
        balance = 99

    min_conf   = state.get("learned_min_confidence", DEFAULT_MIN_CONFIDENCE)
    max_spread = state.get("learned_max_spread", DEFAULT_MAX_SPREAD)

    def _fetch_asset_candles(ast):
        sym    = ast["binance"]
        is_btc = sym == "BTCUSDT"
        with ThreadPoolExecutor(max_workers=5) as ex:
            f_ohlcv15m = ex.submit(fetch_ohlcv, sym, CANDLE_INTERVAL_15M, CANDLE_LIMIT)
            f_ohlcv1h  = ex.submit(fetch_ohlcv, sym, CANDLE_INTERVAL_1H,  CANDLE_LIMIT)
            f_ohlcv1m  = ex.submit(fetch_ohlcv, sym, CANDLE_INTERVAL_1M,  ATR_PERIOD + 5) if is_btc else None
            f_oi_15m   = ex.submit(_fetch_oi_hist, sym, "15m", 200)
            f_oi_1h    = ex.submit(_fetch_oi_hist, sym, "1h",  200)

        ohlcv15m       = f_ohlcv15m.result()
        ohlcv1h        = f_ohlcv1h.result()
        oi_15m_samples = f_oi_15m.result()
        oi_1h_samples  = f_oi_1h.result()

        result = {
            "c15m": ohlcv15m[3], "c1h": ohlcv1h[3],
            "h15m": ohlcv15m[1], "l15m": ohlcv15m[2],
            "h1h":  ohlcv1h[1],  "l1h":  ohlcv1h[2],
            "ohlcv_15m": {"o": ohlcv15m[0], "h": ohlcv15m[1], "l": ohlcv15m[2],
                           "c": ohlcv15m[3], "v": ohlcv15m[4],
                           "ts": ohlcv15m[5] if len(ohlcv15m) > 5 else []},
            "ohlcv_1h":  {"o": ohlcv1h[0],  "h": ohlcv1h[1],  "l": ohlcv1h[2],
                           "c": ohlcv1h[3],  "v": ohlcv1h[4],
                           "ts": ohlcv1h[5] if len(ohlcv1h) > 5 else []},
            "oi_samples_15m": oi_15m_samples,
            "oi_samples_1h":  oi_1h_samples,
            "c1m": [],
        }

        if is_btc and f_ohlcv1m:
            ohlcv1m        = f_ohlcv1m.result()
            result["c1m"]  = ohlcv1m[3]
            result["h1m"]  = ohlcv1m[1]
            result["l1m"]  = ohlcv1m[2]

        return result

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=len(ASSETS)) as pool:
        raw_futures = {pool.submit(_fetch_asset_candles, ast): ast for ast in ASSETS}

    h_1m, l_1m = [], []
    raw_by_asset = {}
    for fut, ast in raw_futures.items():
        raw_by_asset[ast["name"]] = fut.result()

    _btc_raw = raw_by_asset.get("BTC", {})
    _eth_raw = raw_by_asset.get("ETH", {})
    _btc_ref = {
        "15m": _btc_raw.get("ohlcv_15m", {}).get("c") or [],
        "1h":  _btc_raw.get("ohlcv_1h",  {}).get("c") or [],
    }
    _eth_ref = {
        "15m": _eth_raw.get("ohlcv_15m", {}).get("c") or [],
        "1h":  _eth_raw.get("ohlcv_1h",  {}).get("c") or [],
    }

    asset_data = {}
    for ast in ASSETS:
        raw = raw_by_asset.get(ast["name"])
        if raw is None:
            continue
        if ast["name"] == "BTC":
            h_1m = raw.get("h1m", [])
            l_1m = raw.get("l1m", [])
        c1m, c15m, c1h = raw["c1m"], raw["c15m"], raw["c1h"]
        if not c15m:
            log.warning(f"  No 15m candles for {ast['name']} — skipping asset")
            continue

        chop_15m = compute_chop(raw["h15m"], raw["l15m"], c15m)
        chop_1h  = compute_chop(raw["h1h"],  raw["l1h"],  c1h) if c1h else 50.0
        ht_15m   = htf_trend(c15m) if c15m else None
        ht_1h    = htf_trend(c1h)  if c1h  else None

        _bpd_map = {"15m": 96, "1h": 24}
        _is_btc  = (ast["name"] == "BTC")
        live_signals_by_tf = {}
        for _tf in ("15m", "1h"):
            _ohlcv      = raw.get(f"ohlcv_{_tf}", {})
            _oc         = _ohlcv.get("c", [])
            _oi_samples = raw.get(f"oi_samples_{_tf}") or []
            _oi_aligned = _align_oi_by_position(len(_oc), _oi_samples) if _oc else None
            if _oc and len(_oc) >= 20:
                live_signals_by_tf[_tf] = compute_live_signals(
                    _ohlcv["o"], _ohlcv["h"], _ohlcv["l"], _ohlcv["c"], _ohlcv["v"],
                    bars_per_day=_bpd_map.get(_tf, 96),
                    btc_c=_btc_ref.get(_tf) or None,
                    eth_c=_eth_ref.get(_tf) or None,
                    is_btc=_is_btc,
                    oi_c=_oi_aligned)
            else:
                live_signals_by_tf[_tf] = {}

        asset_data[ast["name"]] = {
            "binance":            ast["binance"],
            "slug_prefix":        ast["slug_prefix"],
            "1m": c1m, "15m": c15m, "1h": c1h,
            "price":              c15m[-1],
            "live_signals_by_tf": live_signals_by_tf,
            "htf_trend_15m":      ht_15m,
            "htf_trend_1h":       ht_1h,
            "chop_15m":           chop_15m,
            "chop_1h":            chop_1h,
        }
        _sig_counts  = {tf: sum(1 for v in sigs.values() if v is not None)
                        for tf, sigs in live_signals_by_tf.items() if sigs}
        _sig_summary = " ".join(f"{tf}={c}" for tf, c in _sig_counts.items())
        log.info(f"  {ast['name']} price=${c15m[-1]:,.2f}  "
                 f"signals_firing=[{_sig_summary}]  "
                 f"HTF(15m={ht_15m} 1h={ht_1h})  "
                 f"CHOP(15m={chop_15m:.1f} 1h={chop_1h:.1f})")
    log.info(f"  Candle fetch completed in {time.time()-t0:.1f}s")

    if not asset_data:
        log.error("No asset data available — aborting cycle")
        save_state(state); return

    btc       = asset_data.get("BTC", next(iter(asset_data.values())))
    btc_price = btc["price"]

    auto_tune_parameters(state)
    min_conf   = state.get("learned_min_confidence", DEFAULT_MIN_CONFIDENCE)
    max_spread = state.get("learned_max_spread", DEFAULT_MAX_SPREAD)

    btc_1m  = btc.get("1m", [])
    atr_pct = compute_atr(h_1m, l_1m, btc_1m[-ATR_PERIOD-5:] if btc_1m else [], ATR_PERIOD)
    if atr_pct > ATR_MAX_PCT:
        journal_entry("SKIP", f"ATR too high: {atr_pct:.4f}%")
        state["consecutive_skips"] = state.get("consecutive_skips", 0) + 1
        save_state(state); return
    if 0 < atr_pct < ATR_MIN_PCT:
        journal_entry("SKIP", f"ATR too low: {atr_pct:.4f}%")
        state["consecutive_skips"] = state.get("consecutive_skips", 0) + 1
        save_state(state); return

    def _find_market(ast, interval):
        return ast, interval, find_active_market(ast["slug_prefix"], interval)

    market_jobs = [(ast, iv) for ast in ASSETS
                   if ast["name"] in asset_data
                   for iv in ["15m", "1h"]]

    with ThreadPoolExecutor(max_workers=len(market_jobs) + 1) as pool:
        mkt_futures = [pool.submit(_find_market, ast, iv) for ast, iv in market_jobs]
        f_funding   = pool.submit(funding_oi_signal, state)

    available_markets = []
    for fut in mkt_futures:
        ast, interval, mkt = fut.result()
        if mkt:
            mkt["asset"]          = ast["name"]
            mkt["binance_symbol"] = ast["binance"]
            available_markets.append(mkt)
            log.info(f"  FOUND [{ast['name']}][{interval}] {mkt.get('slug','?')[-16:]}")

    funding_info      = f_funding.result()
    state["last_oi"]  = funding_info["oi"]
    _funding_bias     = funding_info.get("bias")

    _blacklist = state.get("strategy_blacklist", [])
    if _blacklist:
        log.info(f"  BLACKLIST active: {_blacklist}")
    _strategies, _snipers, _regime_specialists = get_best_strategies(
        min_trades=30, min_wr=52.0, blacklist=_blacklist)

    if not available_markets:
        log.info("  No active markets found — skipping cycle")
        state["consecutive_skips"] = state.get("consecutive_skips", 0) + 1
        save_state(state); return

    if is_bad_hour(state):
        journal_entry("SKIP", f"Bad hour UTC={datetime.now(timezone.utc).hour}")
        state["consecutive_skips"] = state.get("consecutive_skips", 0) + 1
        save_state(state); return

    if "starting_bankroll" not in state:
        state["starting_bankroll"] = BANKROLL

    if balance < BET_MIN:
        log.warning(f"Balance ${balance:.4f} < ${BET_MIN} — skip")
        save_state(state); return

    _contrarian       = state.get("contrarian_mode", False)
    _contrarian_since = state.get("contrarian_since_cycle", 0)
    if _contrarian:
        _cycles_in_contrarian = state.get("cycles_since_loss", 0) - _contrarian_since
        if _cycles_in_contrarian >= CONTRARIAN_EXPIRY_CYCLES:
            log.info(f"  CONTRARIAN MODE expired after {_cycles_in_contrarian} cycles — reverting")
            state["contrarian_mode"] = False
            _contrarian = False
        else:
            log.warning(f"  ⚡ CONTRARIAN MODE ACTIVE — flipping all directions "
                        f"(cycle {_cycles_in_contrarian}/{CONTRARIAN_EXPIRY_CYCLES})")

    for _tf_log in ("15m", "1h"):
        _s      = _strategies.get(_tf_log)
        _sn     = _snipers.get(_tf_log)
        _regimes = _regime_specialists.get(_tf_log, {}) if _regime_specialists else {}
        if _s:
            log.info(f"  STRATEGY [{_tf_log}]: primary={_s['label']}  WR={_s['wr']:.1f}%  "
                     f"trades/day={_s['tpd']:.1f}")
        else:
            log.warning(f"  STRATEGY [{_tf_log}]: none — no calibrated strategy, will skip this TF")
        if _sn:
            _sn_dom = _sn.get("_dominant_regime", "any")
            log.info(f"  STRATEGY [{_tf_log}]: sniper={_sn['label']}  WR={_sn['wr']:.1f}%  "
                     f"trades/day={_sn['tpd']:.1f}  dom={_sn_dom}")
        for _rg in ("chop", "mid", "trend"):
            _cs = _regimes.get(_rg)
            if _cs:
                log.info(f"  STRATEGY [{_tf_log}]: {_rg}-specialist={_cs['label']}  "
                         f"cell_WR={_cs.get('_cell_wr',0):.1f}%  "
                         f"cell_net=${_cs.get('_cell_net',0):+.2f}")

    _prime_candidates: dict = {}
    for _m in available_markets:
        _aname   = _m.get("asset", "BTC")
        _ad      = asset_data.get(_aname, btc)
        _iv      = _m.get("interval", "15m")
        _is1h_iv = _iv == "1h"
        _tf_sigs = _ad.get("live_signals_by_tf", {}).get(_iv, {})
        _d, _sigs = None, []
        _sn = _snipers.get(_iv)
        if _sn:
            _d, _sigs = get_direction_from_strategy(_sn, _tf_sigs)
        if not _d:
            _tf_strat = _strategies.get(_iv)
            _d, _sigs = get_direction_from_strategy(_tf_strat, _tf_sigs)
        if _d:
            _chop_key = "chop_1h" if _is1h_iv else "chop_15m"
            _chop_val = _ad.get(_chop_key, 99)
            _prime_candidates.setdefault((_iv, _d), []).append((_aname, _chop_val))

    _corr_allowed: dict = {}
    for (_iv, _d), _group in _prime_candidates.items():
        if len(_group) >= 2:
            _group.sort(key=lambda x: x[1])
            _winner = _group[0][0]
            _corr_allowed[(_iv, _d)] = _winner
            _others = [g[0] for g in _group[1:]]
            log.info(f"  CORRELATION [{_iv}/{_d}]: elected {_winner}, suppressing {_others}")

    _IV_PRIORITY      = {"15m": 2, "1h": 3}
    _asset_elected_iv: dict = {}
    for _m in available_markets:
        _aname   = _m.get("asset", "BTC")
        _iv      = _m.get("interval", "15m")
        _is1h_iv = _iv == "1h"
        _ad      = asset_data.get(_aname, btc)
        _tf_sigs = _ad.get("live_signals_by_tf", {}).get(_iv, {})
        _d, _sigs = None, []
        _chop_here   = _ad.get("chop_1h" if _is1h_iv else "chop_15m", 50.0)
        _regime_here = _pick_regime(_chop_here)
        _regs_iv     = _regime_specialists.get(_iv, {}) if _regime_specialists else {}
        _cs_iv       = _regs_iv.get(_regime_here)
        if _cs_iv:
            _d, _sigs = get_direction_from_strategy(_cs_iv, _tf_sigs)
        if not _d:
            _sn = _snipers.get(_iv)
            if _sn and _sn.get("_dominant_regime", "any") in (_regime_here, "any"):
                _d, _sigs = get_direction_from_strategy(_sn, _tf_sigs)
        if not _d:
            _tf_strat = _strategies.get(_iv)
            _d, _sigs = get_direction_from_strategy(_tf_strat, _tf_sigs)
        if not _d:
            continue
        current_iv = _asset_elected_iv.get(_aname)
        if current_iv is None or _IV_PRIORITY.get(_iv, 0) > _IV_PRIORITY.get(current_iv, 0):
            _asset_elected_iv[_aname] = _iv
    for _aname, _elected in _asset_elected_iv.items():
        _all_ivs    = [_m.get("interval") for _m in available_markets if _m.get("asset") == _aname]
        _suppressed = [iv for iv in _all_ivs if iv != _elected and iv in _IV_PRIORITY]
        if _suppressed:
            log.info(f"  SAME-ASSET [{_aname}]: elected {_elected}, suppressing {_suppressed}")

    state["cycles_since_loss"] = state.get("cycles_since_loss", 999) + 1
    _consec_losses = state.get("consecutive_losses", 0)
    _cycles_since  = state.get("cycles_since_loss", 999)
    if _consec_losses >= MAX_CONSECUTIVE_LOSSES and _cycles_since < LOSS_COOLDOWN_CYCLES:
        _mins_left = (LOSS_COOLDOWN_CYCLES - _cycles_since) * 5
        log.warning(f"  LOSS STREAK COOLDOWN: {_consec_losses} consecutive losses, "
                    f"paused for ~{_mins_left} min ({_cycles_since}/{LOSS_COOLDOWN_CYCLES} cycles)")
        journal_entry("SKIP", f"Loss streak cooldown: {_consec_losses}L, "
                      f"cycle {_cycles_since}/{LOSS_COOLDOWN_CYCLES}")
        save_state(state); return
    if _consec_losses >= MAX_CONSECUTIVE_LOSSES and _cycles_since >= LOSS_COOLDOWN_CYCLES:
        log.info(f"  Loss streak cooldown complete — resuming")
        state["consecutive_losses"] = 0

    _streak_map = state.setdefault("per_asset_loss_streak", {})
    for _ast, _ast_data in _streak_map.items():
        if _ast_data.get("cooldown", 0) > 0:
            _ast_data["cooldown"] -= 1
            if _ast_data["cooldown"] == 0:
                log.info(f"  [ASSET COOLDOWN] {_ast} cooldown expired — re-enabled")
                _ast_data["streak"] = 0

    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if state.get("trade_day") != today_str:
        state["trade_day"]            = today_str
        state["trades_today"]         = 0
        state["day_start_balance"]    = balance
        state["consecutive_losses"]   = 0
        state["strategy_blacklist"]   = []
        state["contrarian_mode"]      = False
        state["per_strategy_losses"]  = {}
        state["completed_trades"]     = []
        state["hourly_stats"]         = {}
        state["signal_accuracy"]      = {}
    trades_today = state.get("trades_today", 0)

    if trades_today >= MAX_TRADES_PER_DAY:
        log.info(f"  Daily trade limit reached ({trades_today}/{MAX_TRADES_PER_DAY}) — skipping cycle")
        save_state(state); return

    _day_start  = float(state.get("day_start_balance", 0.0) or 0.0)
    _halted_day = state.get("drawdown_halt_day", "")
    _today_utc  = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    DRAWDOWN_HALT_PCT = 0.35
    if _day_start > 0 and balance < (1.0 - DRAWDOWN_HALT_PCT) * _day_start:
        if _halted_day != _today_utc:
            state["drawdown_halt_day"] = _today_utc
            _dd_pct = (1.0 - balance / _day_start) * 100
            log.warning(f"  [BREAKER] DRAWDOWN HALT — balance=${balance:.2f} "
                        f"< {(1.0 - DRAWDOWN_HALT_PCT)*100:.0f}% × day_start ${_day_start:.2f} "
                        f"(down {_dd_pct:.1f}%) — no new entries until UTC day rollover")
            journal_entry("BREAKER",
                f"DRAWDOWN HALT balance=${balance:.2f} day_start=${_day_start:.2f} dd={_dd_pct:.1f}%")
        save_state(state); return
    elif _halted_day == _today_utc:
        log.info(f"  [BREAKER] Drawdown halt still active for {_today_utc} — skipping entries")
        save_state(state); return

    avail_balance  = balance
    _active_slugs  = {m.get("slug", "") for m in available_markets}
    traded_windows = [w for w in state.get("traded_windows", []) if w in _active_slugs]
    state["traded_windows"] = traded_windows
    traded_any     = False
    direction      = None
    confidence     = 0
    active_signals = []

    for mkt in available_markets:
        asset_name  = mkt.get("asset", "BTC")
        ad          = asset_data.get(asset_name, btc)
        interval    = mkt.get("interval", "15m")
        is_15m      = interval == "15m"
        is_1h       = interval == "1h"
        check_cyc   = 13 if is_1h else OUTCOME_CHECK_CYCLES
        mkt_slug    = mkt.get("slug", "")
        mkt_bid     = mkt.get("bid", 0)
        mkt_ask     = mkt.get("ask", 0)
        mkt_spread  = mkt_ask - mkt_bid
        label       = f"[{asset_name}][{interval}]"
        asset_price = ad.get("price", btc_price)

        _tf_live_sigs   = ad.get("live_signals_by_tf", {}).get(interval, {})
        _sniper_hit     = False
        _specialist_hit = False
        _tf_strategy    = None

        _route_chop  = ad.get("chop_1h" if is_1h else "chop_15m", 50.0)
        _live_regime = _pick_regime(_route_chop)

        _tf_regmap     = _regime_specialists.get(interval, {}) if _regime_specialists else {}
        _tf_specialist = _tf_regmap.get(_live_regime)
        if _tf_specialist:
            direction, active_signals = get_direction_from_strategy(_tf_specialist, _tf_live_sigs)
            if direction:
                _specialist_hit = True
                log.info(f"  {label} Step1 {_live_regime.upper()}-SPECIALIST={_tf_specialist['label']} "
                         f"(CHOP={_route_chop:.1f}) → dir={direction} sigs={active_signals}")

        _tf_sniper    = _snipers.get(interval)
        _sniper_dom   = _tf_sniper.get("_dominant_regime", "any") if _tf_sniper else "any"
        _sniper_allowed = _sniper_dom in (_live_regime, "any")
        if not _specialist_hit and _tf_sniper and _sniper_allowed:
            direction, active_signals = get_direction_from_strategy(_tf_sniper, _tf_live_sigs)
            if direction:
                _sniper_hit = True
                log.info(f"  {label} Step1 SNIPER={_tf_sniper['label']} "
                         f"(dom={_sniper_dom}) → dir={direction} sigs={active_signals}")
        elif not _specialist_hit and _tf_sniper and not _sniper_allowed:
            log.info(f"  {label} Step1 sniper={_tf_sniper['label']} SKIPPED "
                     f"(dom={_sniper_dom} ≠ live={_live_regime})")

        if not _specialist_hit and not _sniper_hit:
            _tf_strategy    = _strategies.get(interval)
            direction, active_signals = get_direction_from_strategy(_tf_strategy, _tf_live_sigs)
            _strategy_label = _tf_strategy["label"] if _tf_strategy else "none"
            log.info(f"  {label} Step1 primary={_strategy_label} → dir={direction} sigs={active_signals}")

        if not direction:
            log.info(f"  {label} SKIP — no signal from calibrated strategy")
            continue

        if _contrarian:
            _orig_dir = direction
            direction = "DOWN" if direction == "UP" else "UP"
            log.info(f"  {label} CONTRARIAN FLIP: {_orig_dir} → {direction}")

        if is_15m:
            _htf_key, _htf_tf = "htf_trend_1h", "1h"
        elif is_1h:
            _htf_key, _htf_tf = None, None
        else:
            _htf_key, _htf_tf = "htf_trend_15m", "15m"
        _htf          = ad.get(_htf_key) if _htf_key else None
        _htf_expected = "BULL" if direction == "UP" else "BEAR"
        _htf_aligned  = None

        if _htf_key:
            log.info(f"  {label} Step2 HTF({_htf_tf})={_htf or 'NEUTRAL'} (need {_htf_expected})")
            if _htf is None:
                _htf_aligned = None
            elif _htf == _htf_expected:
                _htf_aligned = True
            else:
                _htf_aligned = False
                log.info(f"  {label} HTF {_htf_tf}={_htf} conflicts with {direction} → penalty")

        chop       = ad.get("chop_1h" if is_1h else "chop_15m", 50.0)
        confidence = 1

        if _specialist_hit:
            _spec_cell_wr = ((_tf_specialist.get("_cell_wr") or _tf_specialist.get("_chop_wr") or 0.0)
                             if _tf_specialist else 0.0)
            if _spec_cell_wr >= 65:   confidence += 2
            elif _spec_cell_wr >= 55: confidence += 1
            active_signals.append(f"{_live_regime.upper()}_SPECIALIST")
            log.info(f"  {label} {_live_regime.upper()}-SPECIALIST hit "
                     f"(cell_WR={_spec_cell_wr:.1f}%) → conf+"
                     f"{2 if _spec_cell_wr>=65 else (1 if _spec_cell_wr>=55 else 0)}")
        elif _sniper_hit:
            confidence += 2
            active_signals.append("SNIPER")
            log.info(f"  {label} SNIPER hit → conf+2")

        if _specialist_hit:
            _active_strat = _tf_specialist
        elif _sniper_hit:
            _active_strat = _tf_sniper
        else:
            _active_strat = _strategies.get(interval)
        if _active_strat:
            _strat_wr = _active_strat.get("wr", 50)
            if _strat_wr >= 65:   confidence += 2
            elif _strat_wr >= 55: confidence += 1
        if "CONFLUENCE" in active_signals:
            confidence += 1
        if chop is not None and chop < 50:
            confidence += 1
            active_signals.append("Trending")

        _pre_ask_lag = mkt_ask if direction == "UP" else max(1.0 - mkt_bid, 0.01)
        if "spot_lead" in active_signals and _pre_ask_lag <= 0.55:
            confidence += 2
            active_signals.append("PRICE_LAG")
            log.info(f"  {label} PRICE_LAG bonus: spot_lead + ask={_pre_ask_lag:.3f}≤0.55 → conf+2")

        if _htf_key:
            if _htf_aligned is True:
                confidence += 2
                active_signals.append(f"HTF{_htf_tf}")
            elif _htf_aligned is False:
                confidence = max(0, confidence - 1)
                active_signals.append(f"HTF{_htf_tf}_CONFLICT")

        _dir_bias = "BULL" if direction == "UP" else "BEAR"
        if _funding_bias:
            if _funding_bias == _dir_bias:
                confidence += 1
                active_signals.append(f"FUNDING_{_funding_bias}")
                log.info(f"  {label} Funding bias={_funding_bias} AGREES → conf+1")
            else:
                confidence = max(0, confidence - 1)
                log.info(f"  {label} Funding bias={_funding_bias} CONFLICTS → conf-1")

        _strat_wr_display = f"{_active_strat['wr']:.1f}" if _active_strat else "N/A"
        log.info(f"  {label} conf={confidence} CHOP={chop:.1f} strategy_wr={_strat_wr_display} "
                 f"signals={active_signals}")

        if avail_balance < BET_MIN:
            log.info(f"  {label} SKIP — avail_balance ${avail_balance:.2f} < BET_MIN ${BET_MIN}")
            continue

        _open_count = len(state.get("pending_outcomes", []))
        if _open_count >= MAX_OPEN_POSITIONS:
            log.info(f"  {label} SKIP — {_open_count} open positions (max {MAX_OPEN_POSITIONS})")
            journal_entry("SKIP", f"{label} open positions {_open_count}/{MAX_OPEN_POSITIONS}")
            break

        if state.get("trades_today", 0) >= MAX_TRADES_PER_DAY:
            log.info(f"  {label} SKIP — daily limit reached ({MAX_TRADES_PER_DAY})")
            continue

        if mkt_slug and mkt_slug in traded_windows:
            log.info(f"  {label} SKIP — already traded {mkt_slug[-12:]}")
            continue

        _ast_streak = state.get("per_asset_loss_streak", {}).get(asset_name, {})
        if _ast_streak.get("cooldown", 0) > 0:
            log.info(f"  {label} SKIP — {asset_name} on cooldown "
                     f"({_ast_streak['cooldown']} cycles remaining)")
            journal_entry("SKIP", f"{label} per-asset cooldown: {_ast_streak.get('streak',0)}L, "
                          f"{_ast_streak['cooldown']} cycles left")
            continue

        _asset_trades_today = sum(1 for t in state.get("completed_trades", [])
                                  if t.get("asset") == asset_name)
        if _asset_trades_today >= MAX_TRADES_PER_ASSET:
            log.info(f"  {label} SKIP — {asset_name} at daily cap "
                     f"({_asset_trades_today}/{MAX_TRADES_PER_ASSET})")
            continue

        log.info(f"  {label} CHOP={chop:.1f} (limits soft={CHOP_MAX} hard={CHOP_HARD_MAX})")
        if chop > CHOP_HARD_MAX:
            log.info(f"  {label} SKIP — CHOP={chop:.1f} > {CHOP_HARD_MAX} (pure noise)")
            journal_entry("SKIP", f"{label} CHOP={chop:.1f} > {CHOP_HARD_MAX} (noise)")
            continue
        if chop > CHOP_MAX:
            _raw_sigs      = list(_active_strat["signals"]) if _active_strat else []
            _strat_sigs    = {s for s in _raw_sigs if not s.startswith("!")}
            _has_trend_neg = any(s.startswith("!") for s in _raw_sigs)
            _is_mr_only    = bool(_strat_sigs) and (
                _strat_sigs.issubset(MEAN_REVERSION_SIGNALS) or _has_trend_neg
            )
            if not _is_mr_only:
                log.info(f"  {label} SKIP — CHOP={chop:.1f} > {CHOP_MAX} and strategy is not MR-only")
                journal_entry("SKIP", f"{label} CHOP={chop:.1f} > {CHOP_MAX} (trend combo in chop)")
                continue
            log.info(f"  {label} CHOP={chop:.1f} > {CHOP_MAX} but strategy is MR-only → ALLOW")

        if confidence < min_conf:
            log.info(f"  {label} conf={confidence} < min_conf={min_conf} — EV gate will decide")

        if (interval, direction) in _corr_allowed and _corr_allowed[(interval, direction)] != asset_name:
            _elected = _corr_allowed[(interval, direction)]
            log.info(f"  {label} SKIP — correlated window {direction}/{interval}, elected={_elected}")
            journal_entry("SKIP", f"{label} correlated {direction}/{interval} — elected {_elected}")
            continue

        if asset_name in _asset_elected_iv and _asset_elected_iv[asset_name] != interval:
            _elected_iv = _asset_elected_iv[asset_name]
            log.info(f"  {label} SKIP — {asset_name} elected on {_elected_iv}, suppressing {interval}")
            journal_entry("SKIP", f"{label} same-asset multi-interval — elected {_elected_iv}")
            continue

        _has_htf_conflict = any(s.startswith("HTF") and s.endswith("_CONFLICT")
                                for s in active_signals)
        if _has_htf_conflict:
            log.info(f"  {label} SKIP — HTF CONFLICT detected: higher timeframe disagrees")
            journal_entry("SKIP", f"{label} HTF conflict hard block — direction={direction}")
            continue

        if confidence >= 4:
            spread_limit = 0.06
        elif confidence >= 2:
            spread_limit = max_spread
        else:
            spread_limit = 0.02
        if mkt_spread > spread_limit:
            log.info(f"  {label} SKIP — spread {mkt_spread:.4f} > {spread_limit}")
            journal_entry("SKIP", f"{label} Wide spread {mkt_spread:.4f} limit={spread_limit}")
            continue

        end_ts    = mkt.get("end_ts")
        secs_left = (end_ts - datetime.now(timezone.utc)).total_seconds() if end_ts else 999
        if secs_left < MIN_SECS_REMAINING:
            log.info(f"  {label} SKIP — resolving imminently ({secs_left:.0f}s)")
            continue

        _pre_ask = mkt_ask if direction == "UP" else max(1.0 - mkt_bid, 0.01)
        if _pre_ask > MAX_ENTRY_ASK:
            log.info(f"  {label} SKIP — entry {_pre_ask:.2f}¢ > cap {MAX_ENTRY_ASK}")
            journal_entry("SKIP", f"{label} entry_ask={_pre_ask:.3f} > MAX_ENTRY_ASK={MAX_ENTRY_ASK}")
            continue

        if _specialist_hit and _tf_specialist:
            _active_wr = (_tf_specialist.get("_cell_wr")
                          or _tf_specialist.get("_chop_wr")
                          or _tf_specialist.get("wr"))
        elif _sniper_hit and _tf_sniper:
            _active_wr = _tf_sniper["wr"]
        else:
            _active_wr = _tf_strategy["wr"] if _tf_strategy else None
        _raw_wr      = (_active_wr / 100.0) if _active_wr else (rolling_win_rate(state) or 0.55)
        _cal         = fit_calibrator(state)
        _ev_wr       = calibrate_probability(_raw_wr, _cal)
        _predicted_p = _ev_wr

        _effective_ask  = min(_pre_ask + SLIPPAGE_EST, 0.99)
        _base_ev_buffer = 0.03
        _conf_tilt      = (min_conf - DEFAULT_MIN_CONFIDENCE) * 0.01
        _ev_buffer      = max(0.01, _base_ev_buffer + _conf_tilt)
        _ev_ratio       = (_ev_wr / _effective_ask) - 1.0 if _effective_ask > 0 else 0.0

        if _ev_wr < _effective_ask + _ev_buffer:
            _cal_note = f" (raw={_raw_wr:.1%}, cal={_ev_wr:.1%})" if _cal is not None else ""
            log.info(f"  {label} SKIP — EV gate: p={_ev_wr:.1%} < eff_ask={_effective_ask:.3f} "
                     f"(ask={_pre_ask:.3f}+slip={SLIPPAGE_EST:.3f}) + buf={_ev_buffer:.2f} "
                     f"(ev_ratio={_ev_ratio:+.1%}){_cal_note}")
            journal_entry("SKIP", f"{label} neg_EV p={_ev_wr:.1%} eff_ask={_effective_ask:.3f} "
                          f"buf={_ev_buffer:.2f} ev_ratio={_ev_ratio:+.1%}")
            continue
        log.info(f"  {label} EV gate PASS: p={_ev_wr:.1%} eff_ask={_effective_ask:.3f} "
                 f"(ask={_pre_ask:.3f}+slip={SLIPPAGE_EST:.3f}) buf={_ev_buffer:.2f} "
                 f"ev_ratio={_ev_ratio:+.1%} conf={confidence}")

        _strat_name_ev = _active_strat["label"] if _active_strat else "unknown"
        _setup = setup_ev(state, _strat_name_ev, asset_name, interval, _pre_ask,
                          regime=_live_regime, router=_router_tag)
        if _setup and _setup["skip"]:
            _bkt = _setup.get("bucket", "broad")
            log.info(f"  {label} SKIP — setup EV negative: {_strat_name_ev}/{asset_name}/{interval} "
                     f"WR={_setup['wr']:.1%} EV={_setup['ev']:+.3f} n={_setup['n']} [{_bkt}]")
            journal_entry("SKIP", f"{label} setup_ev={_setup['ev']:+.3f} "
                          f"WR={_setup['wr']:.1%} n={_setup['n']} bucket={_bkt}")
            continue
        if _setup:
            _bkt = _setup.get("bucket", "broad")
            log.info(f"  {label} setup EV: {_strat_name_ev}/{asset_name}/{interval} "
                     f"WR={_setup['wr']:.1%} EV={_setup['ev']:+.3f} n={_setup['n']} [{_bkt}]")

        token_id       = mkt["up_token_id"] if direction == "UP" else mkt["down_token_id"]
        entry_ask      = _pre_ask
        has_confluence = "CONFLUENCE" in active_signals
        # EV-native sizing: use calibrated p throughout, cost model via effective_ask
        _regime_mult   = _compute_regime_mult(_specialist_hit, _sniper_hit, chop,
                                              _tf_specialist, live_regime=_live_regime)
        if _regime_mult != 1.0:
            log.info(f"  {label} regime sizing multiplier: {_regime_mult:.2f}x")
        amount   = min(bet_size(avail_balance, _predicted_p, _effective_ask, has_confluence,
                                regime_mult=_regime_mult), avail_balance)
        trade_id = f"{datetime.now().strftime('%H%M%S')}-{interval}-{direction}"

        _strat_name = _active_strat["label"] if _active_strat else "unknown"
        _router_tag = (f"{_live_regime}-specialist" if _specialist_hit
                       else ("sniper" if _sniper_hit else "primary"))
        log.info(f"\n  >>> TRADE {label}: {direction} | conf={confidence} | "
                 f"${amount:.2f} | {_router_tag}={_strat_name} <<<")
        log.info(f"  Market : {mkt.get('question','?')}")
        log.info(f"  Token  : {token_id[:30]}...")

        resp = place_buy(client, token_id, amount, max_price=entry_ask)

        if isinstance(resp, dict) and resp.get("success") is False:
            retry_resp = diagnose_and_retry(client, resp, token_id, amount, entry_ask, label, state)
            if retry_resp is not None:
                resp = retry_resp

        if resp and resp.get("success"):
            log.info(f"  FILLED! shares={resp.get('takingAmount')}")
            state["trades_today"] = state.get("trades_today", 0) + 1
            state["consecutive_skips"] = 0
            avail_balance -= amount

            if mkt_slug and mkt_slug not in traded_windows:
                traded_windows.append(mkt_slug)
            state["traded_windows"] = traded_windows[-100:]

            entry_ask = mkt_ask if direction == "UP" else max(1.0 - mkt_bid, 0.01)
            shares    = float(resp.get("takingAmount") or 0)
            state["pending_outcomes"].append({
                "id":                 trade_id,
                "slug":               mkt_slug,
                "condition_id":       mkt.get("condition_id", ""),
                "token_id":           token_id,
                "shares":             shares,
                "entry_btc":          asset_price,
                "entry_ask":          entry_ask,
                "predicted_p":        _predicted_p,
                "raw_wr":             _raw_wr,
                "amount":             amount,
                "direction":          direction,
                "signals":            active_signals,
                "confidence":         confidence,
                "hour":               datetime.now(timezone.utc).hour,
                "interval":           interval,
                "asset":              asset_name,
                "binance_symbol":     mkt.get("binance_symbol", "BTCUSDT"),
                "strategy":           _strat_name,
                "router":             _router_tag,
                "regime":             _live_regime,
                "chop_at_entry":      chop,
                "spread":             mkt_spread,
                "secs_left":          secs_left,
                "check_after_cycles": check_cyc,
                "cycle_count":        0,
                "settled":            False,
            })
            edge = abs(0.5 - entry_ask)
            journal_entry("BUY",
                f"${amount:.2f} {direction} {label} conf={confidence} ask={entry_ask:.3f} "
                f"edge={edge:.3f} spread={mkt_spread:.4f} ATR={atr_pct:.4f}% "
                f"signals={','.join(active_signals)}")
            traded_any = True
        elif resp:
            log.warning(f"  {label} Order response: {resp}")
        else:
            log.warning(f"  {label} No fill (GTC pending or rejected)")

    if not traded_any:
        state["consecutive_skips"] = state.get("consecutive_skips", 0) + 1

    wr      = rolling_win_rate(state)
    wr_str  = f"{wr:.0%}" if wr is not None else "n/a"
    sigs_str = ",".join(active_signals) if active_signals else "none"
    pnl      = state.get("realized_pnl", 0.0)
    bankroll = state.get("starting_bankroll", BANKROLL)
    roi_str  = f"{pnl / bankroll * 100:+.1f}%" if bankroll > 0 else "n/a"
    deployed = sum(t.get("amount", 0) for t in state.get("pending_outcomes", [])
                   if not t.get("settled"))
    mkts_str = "+".join(m.get("interval","?") for m in available_markets)
    log.info(
        f"  {datetime.now().strftime('%H:%M')} │ BTC=${btc_price:,.0f} │ ATR={atr_pct:.3f}% │ "
        f"markets=[{mkts_str}] signals=[{sigs_str}] │ → {direction or 'SKIP'} conf={confidence} │ "
        f"{state['wins']}W/{state['losses']}L WR={wr_str} │ "
        f"P&L=${pnl:+.2f} ROI={roi_str} │ deployed=${deployed:.2f}/${bankroll:.2f} │ "
        f"conf_floor={min_conf}"
    )

    resolve_pending_outcomes(state, btc_price, client=client)
    redeem_winning_sweep(client, state)
    check_and_sell(client, state)

    save_state(state)


# ═══════════════════════════════════════════════════════════════════════════════

# SELF-EVOLVING STRATEGY ENGINE (inlined)
# ═══════════════════════════════════════════════════════════════════════════════


BINANCE_OI_HIST = "https://fapi.binance.com/futures/data/openInterestHist"
CACHE_FILE = SCRIPT_DIR / "logs" / "strategy_cache.json"
CALIBRATION_INTERVAL = 1 * 3600  # re-calibrate every 2 hours

# Backtest params matching the live bot
LOOKAHEAD = 1      # predict next candle direction (5 min)
COOLDOWN = 6       # bars between trades
MAX_DAILY = 50     # uncapped for calibration
MIN_TRADES = 30    # minimum trades to consider a strategy valid
ENTRY_COST = 0.50
WIN_PAYOUT = 1.00
BET_FRAC = 0.10
MIN_BET = 0.50
STARTING = 10.0

# ═══════════════════════════════════════════════════════════════════════════════
# DATA FETCHING
# ═══════════════════════════════════════════════════════════════════════════════
def _fetch_klines(symbol, interval, start_ms, end_ms):
    out = []
    cursor = start_ms
    while cursor < end_ms:
        p = {"symbol": symbol, "interval": interval,
             "startTime": cursor, "endTime": end_ms, "limit": 1000}
        try:
            r = requests.get(BINANCE_KLINE, params=p, timeout=10); r.raise_for_status()
            data = r.json()
        except Exception as e:
            log.warning(f"klines err: {e}"); time.sleep(1); continue
        if not data: break
        out.extend(data)
        cursor = data[-1][0] + 1
        if len(data) < 1000: break
        time.sleep(0.05)
    return out

def _fetch_oi_hist(symbol: str, period: str, limit: int = 500):
    """Fetch Binance futures open interest history.
    Returns list of (ts_ms, sum_open_interest) tuples. Binance caps limit at 500.
    Only the last `limit` samples are returned, covering roughly:
      5m=41h, 15m=125h, 1h=500h, 4h=2000h.
    Returns empty list on failure (caller should handle gracefully).
    """
    limit = min(limit, 500)
    try:
        r = requests.get(BINANCE_OI_HIST,
                         params={"symbol": symbol, "period": period, "limit": limit},
                         timeout=10)
        r.raise_for_status()
        data = r.json()
        if not isinstance(data, list):
            return []
        return [(int(row["timestamp"]), float(row["sumOpenInterest"])) for row in data]
    except Exception as e:
        log.warning(f"oi hist err {symbol}/{period}: {e}")
        return []


def _align_oi_by_position(n_bars: int, oi_samples):
    """Positional alignment fallback for callers that don't track bar timestamps.
    Assumes oi_samples were fetched at the same interval as the klines and that
    the last OI sample corresponds to the most recent bar. Pads with None on the
    left when fewer samples than bars are available.
    """
    if not oi_samples or n_bars <= 0:
        return [None] * n_bars
    samples = sorted(oi_samples, key=lambda x: x[0])
    vals = [float(v) for _, v in samples]
    if len(vals) >= n_bars:
        return vals[-n_bars:]
    return [None] * (n_bars - len(vals)) + vals


def _align_oi_to_bars(kline_ts_ms, oi_samples):
    """Align OI history samples to kline timestamps by forward-filling.
    Each kline bar gets the most recent OI sample <= its timestamp, or None if none.
    Returns list of float-or-None same length as kline_ts_ms.
    """
    n = len(kline_ts_ms)
    out = [None] * n
    if not oi_samples:
        return out
    # oi_samples are in chronological order from Binance
    oi_samples = sorted(oi_samples, key=lambda x: x[0])
    j = 0
    last_val = None
    for i, ts in enumerate(kline_ts_ms):
        while j < len(oi_samples) and oi_samples[j][0] <= ts:
            last_val = oi_samples[j][1]
            j += 1
        out[i] = last_val
    return out


# ═══════════════════════════════════════════════════════════════════════════════
# INDICATORS — numpy/pandas vectorized implementations
# ═══════════════════════════════════════════════════════════════════════════════
# All helpers accept lists (or arrays) and return Python lists-of-floats with
# None for warmup positions. This preserves the exact downstream API while the
# internals compute in C via numpy/pandas (10-30× speedup on large inputs).
# Falls back to pure-Python branches if numpy/pandas are unavailable.
# ═══════════════════════════════════════════════════════════════════════════════

def _to_list_with_none(arr, valid_from: int):
    """Convert a numpy/pandas array to a Python list, with None for indices < valid_from."""
    out = [None if (i < valid_from or (arr[i] != arr[i])) else float(arr[i])
           for i in range(len(arr))]
    return out


def _ema(c, p):
    n = len(c)
    if n < p:
        return [None] * n
    if not _HAS_NP:
        k = 2.0 / (p + 1); r = [None] * (p - 1); v = sum(c[:p]) / p; r.append(v)
        for x in c[p:]:
            v = x * k + v * (1 - k); r.append(v)
        return r
    arr = np.asarray(c, dtype=float)
    # Seed the EMA with the SMA of the first p values, then run ewm over the tail.
    # This matches the old formula: r[p-1] = sum(c[:p])/p, then EMA with k=2/(p+1).
    seed = arr[:p].mean()
    # ewm(adjust=False) uses recursive formula; we prepend the seed to get correct init.
    tail = pd.Series(np.concatenate([[seed], arr[p:]]))
    smoothed = tail.ewm(alpha=2.0 / (p + 1), adjust=False).mean().to_numpy()
    result = np.full(n, np.nan)
    result[p - 1:] = smoothed
    return _to_list_with_none(result, p - 1)


def _sma(c, p):
    n = len(c)
    if n < p:
        return [None] * n
    if not _HAS_NP:
        r = [None] * n; s = sum(c[:p]); r[p - 1] = s / p
        for i in range(p, n):
            s += c[i] - c[i - p]; r[i] = s / p
        return r
    arr = np.asarray(c, dtype=float)
    sma = pd.Series(arr).rolling(p, min_periods=p).mean().to_numpy()
    return _to_list_with_none(sma, p - 1)


def _rsi(c, p=14):
    n = len(c)
    if n < p + 2:
        return [None] * n
    if not _HAS_NP:
        r = [None] * n
        d = [c[i] - c[i - 1] for i in range(1, n)]
        g = [max(x, 0) for x in d]; lo = [max(-x, 0) for x in d]
        ag = sum(g[:p]) / p; al = sum(lo[:p]) / p
        for i in range(p, len(d)):
            ag = (ag * (p - 1) + g[i]) / p; al = (al * (p - 1) + lo[i]) / p
            r[i + 1] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
        return r
    arr = np.asarray(c, dtype=float)
    delta = np.diff(arr)              # length n-1
    gains = np.where(delta > 0, delta, 0.0)
    losses = np.where(delta < 0, -delta, 0.0)
    # Wilder smoothing: seed with simple mean of first p deltas, then recursive
    # (ag*(p-1)+new)/p — equivalent to ewm(alpha=1/p, adjust=False) seeded with the SMA.
    seed_g = gains[:p].mean(); seed_l = losses[:p].mean()
    gs = pd.Series(np.concatenate([[seed_g], gains[p:]])).ewm(alpha=1.0 / p, adjust=False).mean().to_numpy()
    ls = pd.Series(np.concatenate([[seed_l], losses[p:]])).ewm(alpha=1.0 / p, adjust=False).mean().to_numpy()
    with np.errstate(divide='ignore', invalid='ignore'):
        rs = np.where(ls == 0, np.inf, gs / ls)
        rsi = 100.0 - 100.0 / (1.0 + rs)
        rsi = np.where(ls == 0, 100.0, rsi)
    # Place into length-n output: first real value is at index p+1 (matches old code)
    result = np.full(n, np.nan)
    result[p:p + len(rsi)] = rsi      # rsi[0] corresponds to old r[p] (seed); old r[p] was None
    # Old code only sets r[i+1] for i in range(p, len(d)); first non-None is at index p+1.
    out = [None] * n
    for i in range(p + 1, min(n, p + len(rsi))):
        v = rsi[i - p]
        if v == v:  # not NaN
            out[i] = float(v)
    return out


def _atr(h, l, c, p=14):
    n = len(c)
    if n < p + 1:
        return [None] * n
    if not _HAS_NP:
        r = [None] * n; trs = []
        for i in range(1, n):
            tr = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
            trs.append(tr)
        v = sum(trs[:p]) / p; r[p] = v
        for i in range(p, len(trs)):
            v = (v * (p - 1) + trs[i]) / p; r[i + 1] = v
        return r
    ha = np.asarray(h, dtype=float); la = np.asarray(l, dtype=float); ca = np.asarray(c, dtype=float)
    tr = np.maximum.reduce([ha[1:] - la[1:], np.abs(ha[1:] - ca[:-1]), np.abs(la[1:] - ca[:-1])])
    # Wilder smoothing on TR, seeded with simple average of first p TRs
    seed = tr[:p].mean()
    atr_vals = pd.Series(np.concatenate([[seed], tr[p:]])).ewm(alpha=1.0 / p, adjust=False).mean().to_numpy()
    # Old code: r[p] = seed, r[p+1..] = recursive. atr_vals[0] = seed, atr_vals[1:] = rest.
    out = [None] * n
    for i in range(len(atr_vals)):
        out[p + i] = float(atr_vals[i])
    return out


def _adx(h, l, c, p=14):
    """Wilder's ADX with +DI / -DI. Returns (adx, plus_di, minus_di) lists of len(c),
    with None for warmup positions. ADX > 25 = strong trend; < 20 = range/chop.
    Direction is taken from +DI vs -DI comparison.
    """
    n = len(c)
    if n < 2 * p + 1:
        return [None] * n, [None] * n, [None] * n

    if not _HAS_NP:
        # Pure-Python fallback
        tr_list = [0.0] * n
        plus_dm = [0.0] * n
        minus_dm = [0.0] * n
        for i in range(1, n):
            up_move = h[i] - h[i - 1]
            down_move = l[i - 1] - l[i]
            plus_dm[i] = up_move if (up_move > down_move and up_move > 0) else 0.0
            minus_dm[i] = down_move if (down_move > up_move and down_move > 0) else 0.0
            tr_list[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))

        def _wilder_smooth(arr):
            out = [None] * n
            seed = sum(arr[1:p + 1])
            out[p] = seed
            for i in range(p + 1, n):
                out[i] = out[i - 1] - out[i - 1] / p + arr[i]
            return out

        tr_sm = _wilder_smooth(tr_list)
        p_dm_sm = _wilder_smooth(plus_dm)
        m_dm_sm = _wilder_smooth(minus_dm)
        plus_di = [None] * n; minus_di = [None] * n; dx = [None] * n
        for i in range(p, n):
            if tr_sm[i] is None or tr_sm[i] == 0:
                continue
            plus_di[i] = 100.0 * p_dm_sm[i] / tr_sm[i]
            minus_di[i] = 100.0 * m_dm_sm[i] / tr_sm[i]
            s = plus_di[i] + minus_di[i]
            dx[i] = 100.0 * abs(plus_di[i] - minus_di[i]) / s if s > 0 else 0.0
        adx = [None] * n
        first_dx_i = p
        if n >= p + p:
            seed_dx = sum(dx[i] for i in range(first_dx_i, first_dx_i + p) if dx[i] is not None) / p
            adx[first_dx_i + p - 1] = seed_dx
            for i in range(first_dx_i + p, n):
                if dx[i] is None: continue
                adx[i] = (adx[i - 1] * (p - 1) + dx[i]) / p
        return adx, plus_di, minus_di

    # Vectorized
    ha = np.asarray(h, dtype=float)
    la = np.asarray(l, dtype=float)
    ca = np.asarray(c, dtype=float)

    up_move = ha[1:] - ha[:-1]
    dn_move = la[:-1] - la[1:]
    plus_dm = np.where((up_move > dn_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np.where((dn_move > up_move) & (dn_move > 0), dn_move, 0.0)
    tr = np.maximum.reduce([ha[1:] - la[1:], np.abs(ha[1:] - ca[:-1]), np.abs(la[1:] - ca[:-1])])

    # Wilder smoothing of TR/+DM/-DM, seeded with the simple sum of first p values
    def _wilder(arr):
        s = pd.Series(np.concatenate([[arr[:p].sum()], arr[p:]])).ewm(
            alpha=1.0 / p, adjust=False).mean().to_numpy() * p / 1.0
        # The ewm trick above isn't quite right — do direct loop for accuracy
        out = np.empty(len(arr) - p + 1, dtype=float)
        out[0] = arr[:p].sum()
        for i in range(1, len(out)):
            out[i] = out[i - 1] - out[i - 1] / p + arr[p + i - 1]
        return out

    tr_sm = _wilder(tr)          # indices map to bars [p, p+1, ..., n-1]
    p_dm_sm = _wilder(plus_dm)
    m_dm_sm = _wilder(minus_dm)

    with np.errstate(divide='ignore', invalid='ignore'):
        plus_di_arr = np.where(tr_sm > 0, 100.0 * p_dm_sm / tr_sm, 0.0)
        minus_di_arr = np.where(tr_sm > 0, 100.0 * m_dm_sm / tr_sm, 0.0)
        di_sum = plus_di_arr + minus_di_arr
        dx_arr = np.where(di_sum > 0, 100.0 * np.abs(plus_di_arr - minus_di_arr) / di_sum, 0.0)

    # ADX = Wilder smoothed DX — seed with the mean of the first p DX values
    adx_arr = np.full_like(dx_arr, np.nan)
    if len(dx_arr) >= p:
        seed = dx_arr[:p].mean()
        adx_arr[p - 1] = seed
        for i in range(p, len(dx_arr)):
            adx_arr[i] = (adx_arr[i - 1] * (p - 1) + dx_arr[i]) / p

    # Map back to n-length lists, offset by p (TR arrays started at index 1 and smoothing
    # first valid index is bar p).
    adx_out = [None] * n; plus_out = [None] * n; minus_out = [None] * n
    for j in range(len(tr_sm)):
        bar_i = p + j
        plus_out[bar_i] = float(plus_di_arr[j])
        minus_out[bar_i] = float(minus_di_arr[j])
        if not np.isnan(adx_arr[j]):
            adx_out[bar_i] = float(adx_arr[j])
    return adx_out, plus_out, minus_out


def _stdev(c, p=20):
    n = len(c)
    if n < p:
        return [None] * n
    if not _HAS_NP:
        r = [None] * n; s = _sma(c, p)
        for i in range(p - 1, n):
            if s[i] is None: continue
            ss = sum((c[j] - s[i]) ** 2 for j in range(i - p + 1, i + 1)) / p
            r[i] = math.sqrt(ss)
        return r
    arr = np.asarray(c, dtype=float)
    # Population stdev (ddof=0) to match old code which divided by p.
    sd = pd.Series(arr).rolling(p, min_periods=p).std(ddof=0).to_numpy()
    return _to_list_with_none(sd, p - 1)


def _bollinger(c, p=20, mult=2.0):
    n = len(c)
    mid = _sma(c, p); sd = _stdev(c, p)
    if not _HAS_NP:
        upper = [None] * n; lower = [None] * n; bw = [None] * n
        for i in range(n):
            if mid[i] is None or sd[i] is None: continue
            upper[i] = mid[i] + mult * sd[i]; lower[i] = mid[i] - mult * sd[i]
            bw[i] = (upper[i] - lower[i]) / mid[i] * 100 if mid[i] > 0 else 0
        return mid, upper, lower, bw
    mid_arr = np.array([np.nan if v is None else v for v in mid], dtype=float)
    sd_arr = np.array([np.nan if v is None else v for v in sd], dtype=float)
    with np.errstate(divide='ignore', invalid='ignore'):
        upper_arr = mid_arr + mult * sd_arr
        lower_arr = mid_arr - mult * sd_arr
        bw_arr = np.where(mid_arr > 0, (upper_arr - lower_arr) / mid_arr * 100, 0.0)
    upper = [None if np.isnan(v) else float(v) for v in upper_arr]
    lower = [None if np.isnan(v) else float(v) for v in lower_arr]
    bw = [None if (mid[i] is None or sd[i] is None) else float(bw_arr[i]) for i in range(n)]
    return mid, upper, lower, bw


def _macd(c, fast=12, slow=26, sig=9):
    n = len(c)
    ef = _ema(c, fast); es = _ema(c, slow)
    ml = [None] * n
    for i in range(n):
        if ef[i] is not None and es[i] is not None:
            ml[i] = ef[i] - es[i]
    if not _HAS_NP:
        valid = [(i, ml[i]) for i in range(n) if ml[i] is not None]
        sl = [None] * n
        if len(valid) >= sig:
            k = 2.0 / (sig + 1); v = sum(x[1] for x in valid[:sig]) / sig
            sl[valid[sig - 1][0]] = v
            for j in range(sig, len(valid)):
                v = valid[j][1] * k + v * (1 - k); sl[valid[j][0]] = v
        hist = [None] * n
        for i in range(n):
            if ml[i] is not None and sl[i] is not None:
                hist[i] = ml[i] - sl[i]
        return ml, sl, hist
    # Vectorized signal line: EWM of the valid (non-None) portion of ml, seeded by its SMA.
    valid_idxs = [i for i in range(n) if ml[i] is not None]
    sl = [None] * n
    hist = [None] * n
    if len(valid_idxs) >= sig:
        valid_vals = np.array([ml[i] for i in valid_idxs], dtype=float)
        seed = valid_vals[:sig].mean()
        tail = pd.Series(np.concatenate([[seed], valid_vals[sig:]]))
        sig_vals = tail.ewm(alpha=2.0 / (sig + 1), adjust=False).mean().to_numpy()
        # Place sig_vals back into sl at positions starting from valid_idxs[sig-1]
        for k_i, i in enumerate(valid_idxs[sig - 1:]):
            sl[i] = float(sig_vals[k_i])
        for i in range(n):
            if ml[i] is not None and sl[i] is not None:
                hist[i] = ml[i] - sl[i]
    return ml, sl, hist


def _stochastic(h, l, c, k_p=14, d_p=3):
    n = len(c)
    if not _HAS_NP:
        pk = [None] * n
        for i in range(k_p - 1, n):
            hh = max(h[i - k_p + 1:i + 1]); ll = min(l[i - k_p + 1:i + 1]); rng = hh - ll
            pk[i] = ((c[i] - ll) / rng) * 100 if rng > 0 else 50
        pd_list = _sma([x if x is not None else 0 for x in pk], d_p)
        for i in range(n):
            if pk[i] is None: pd_list[i] = None
        return pk, pd_list
    ha = np.asarray(h, dtype=float); la = np.asarray(l, dtype=float); ca = np.asarray(c, dtype=float)
    hh = pd.Series(ha).rolling(k_p, min_periods=k_p).max().to_numpy()
    ll = pd.Series(la).rolling(k_p, min_periods=k_p).min().to_numpy()
    rng = hh - ll
    with np.errstate(divide='ignore', invalid='ignore'):
        pk_arr = np.where(rng > 0, (ca - ll) / rng * 100.0, 50.0)
    pk = [None if i < k_p - 1 else float(pk_arr[i]) for i in range(n)]
    pd_list = _sma([x if x is not None else 0 for x in pk], d_p)
    for i in range(n):
        if pk[i] is None:
            pd_list[i] = None
    return pk, pd_list


def _heikin_ashi(o, h, l, c):
    n = len(c)
    if n == 0:
        return [], [], [], []
    if not _HAS_NP:
        ho = [0.0] * n; hh = [0.0] * n; hl = [0.0] * n; hc = [0.0] * n
        hc[0] = (o[0] + h[0] + l[0] + c[0]) / 4
        ho[0] = (o[0] + c[0]) / 2; hh[0] = h[0]; hl[0] = l[0]
        for i in range(1, n):
            hc[i] = (o[i] + h[i] + l[i] + c[i]) / 4
            ho[i] = (ho[i - 1] + hc[i - 1]) / 2
            hh[i] = max(h[i], ho[i], hc[i]); hl[i] = min(l[i], ho[i], hc[i])
        return ho, hh, hl, hc
    oa = np.asarray(o, dtype=float); ha_arr = np.asarray(h, dtype=float)
    la = np.asarray(l, dtype=float); ca = np.asarray(c, dtype=float)
    # HA Close is fully vectorized.
    hc_arr = (oa + ha_arr + la + ca) / 4.0
    # HA Open is recursive: ho[i] = (ho[i-1] + hc[i-1]) / 2. Must loop.
    ho_arr = np.empty(n)
    ho_arr[0] = (oa[0] + ca[0]) / 2.0
    for i in range(1, n):
        ho_arr[i] = (ho_arr[i - 1] + hc_arr[i - 1]) / 2.0
    hh_arr = np.maximum.reduce([ha_arr, ho_arr, hc_arr])
    hl_arr = np.minimum.reduce([la, ho_arr, hc_arr])
    return ho_arr.tolist(), hh_arr.tolist(), hl_arr.tolist(), hc_arr.tolist()

# ═══════════════════════════════════════════════════════════════════════════════
# SIGNAL SCANNERS — returns dict of signal_name → array of "BULL"/"BEAR"/None
# ═══════════════════════════════════════════════════════════════════════════════
def compute_all_signals(o5, h5, l5, c5, v5, bars_per_day=288,
                        btc_c=None, eth_c=None, is_btc=False, oi_c=None):
    """Compute all signals on OHLCV data. bars_per_day: 288 for 5m, 96 for 15m, 24 for 1h.

    Cross-asset signals (btc_lead, btc_trend, eth_btc_ratio) activate when the
    optional reference close series are provided and is_btc is False.
    - btc_c: BTC close prices aligned to this asset's bars (for btc_lead, btc_trend)
    - eth_c: ETH close prices aligned to this asset's bars (for eth_btc_ratio, used on ETH only)
    - is_btc: True when computing signals for BTC itself — cross-asset signals return all-None
    - oi_c:  open-interest sum aligned to bars (for oi_exhaust). None = signal inactive.
    """
    n = len(c5)
    if n < 2:
        return {sn: [None]*n for sn in ALL_SIGNALS}
    signals = {}

    # ── Bollinger Band Mean Reversion ─────────────────────────────────────
    bb_mid, bb_up, bb_lo, bb_bw = _bollinger(c5, 20, 2.0)
    sig = [None]*n
    for i in range(1, n):
        if bb_up[i] is None or bb_lo[i] is None or bb_up[i-1] is None or bb_lo[i-1] is None: continue
        if c5[i-1] <= bb_lo[i-1] and c5[i] > bb_lo[i]: sig[i] = "BULL"
        elif c5[i-1] >= bb_up[i-1] and c5[i] < bb_up[i]: sig[i] = "BEAR"
    signals["bb_revert"] = sig

    # ── MACD Crossover ────────────────────────────────────────────────────
    ml, sl, hist = _macd(c5, 12, 26, 9)
    sig = [None]*n
    for i in range(1, n):
        if ml[i] is None or sl[i] is None or ml[i-1] is None or sl[i-1] is None: continue
        if ml[i-1] <= sl[i-1] and ml[i] > sl[i]: sig[i] = "BULL"
        elif ml[i-1] >= sl[i-1] and ml[i] < sl[i]: sig[i] = "BEAR"
    signals["macd_cross"] = sig

    # ── MACD Histogram Flip ───────────────────────────────────────────────
    sig = [None]*n
    for i in range(1, n):
        if hist[i] is None or hist[i-1] is None: continue
        if hist[i-1] <= 0 and hist[i] > 0: sig[i] = "BULL"
        elif hist[i-1] >= 0 and hist[i] < 0: sig[i] = "BEAR"
    signals["macd_hist"] = sig

    # ── Stochastic OB/OS Crossover ────────────────────────────────────────
    sk, sd = _stochastic(h5, l5, c5, 14, 3)
    sig = [None]*n
    for i in range(1, n):
        if sk[i] is None or sd[i] is None or sk[i-1] is None or sd[i-1] is None: continue
        if sk[i-1] <= sd[i-1] and sk[i] > sd[i] and sk[i] < 30: sig[i] = "BULL"
        elif sk[i-1] >= sd[i-1] and sk[i] < sd[i] and sk[i] > 70: sig[i] = "BEAR"
    signals["stoch_obos"] = sig

    # ── Stochastic Mid-Zone ───────────────────────────────────────────────
    sig = [None]*n
    for i in range(1, n):
        if sk[i] is None or sd[i] is None or sk[i-1] is None or sd[i-1] is None: continue
        if sk[i-1] <= sd[i-1] and sk[i] > sd[i] and 30 <= sk[i] <= 70: sig[i] = "BULL"
        elif sk[i-1] >= sd[i-1] and sk[i] < sd[i] and 30 <= sk[i] <= 70: sig[i] = "BEAR"
    signals["stoch_mid"] = sig

    # ── RSI Bounce ────────────────────────────────────────────────────────
    rsi_arr = _rsi(c5, 14)
    sig = [None]*n
    for i in range(1, n):
        if rsi_arr[i] is None or rsi_arr[i-1] is None: continue
        if rsi_arr[i-1] < 30 and rsi_arr[i] >= 30: sig[i] = "BULL"
        elif rsi_arr[i-1] > 70 and rsi_arr[i] <= 70: sig[i] = "BEAR"
    signals["rsi_bounce"] = sig

    # ── RSI Divergence ────────────────────────────────────────────────────
    sig = [None]*n
    lb = 20
    for i in range(lb, n):
        if rsi_arr[i] is None: continue
        seg_c = c5[i-lb:i+1]; seg_r = [rsi_arr[j] for j in range(i-lb, i+1)]
        if None in seg_r: continue
        if c5[i] == max(seg_c) and seg_r[-1] < max(seg_r[:-1]): sig[i] = "BEAR"
        elif c5[i] == min(seg_c) and seg_r[-1] > min(seg_r[:-1]): sig[i] = "BULL"
    signals["rsi_div"] = sig

    # ── MACD Divergence ───────────────────────────────────────────────────
    sig = [None]*n
    for i in range(lb, n):
        if hist[i] is None: continue
        seg_c = c5[i-lb:i+1]; seg_h = [hist[j] for j in range(i-lb, i+1)]
        if None in seg_h: continue
        if c5[i] == max(seg_c) and seg_h[-1] < max(seg_h[:-1]): sig[i] = "BEAR"
        elif c5[i] == min(seg_c) and seg_h[-1] > min(seg_h[:-1]): sig[i] = "BULL"
    signals["macd_div"] = sig

    # ── Engulfing ─────────────────────────────────────────────────────────
    sig = [None]*n
    for i in range(1, n):
        op,cp=o5[i-1],c5[i-1]; oc,cc=o5[i],c5[i]
        if cp-op<0 and cc-oc>0 and cc>op and oc<cp: sig[i]="BULL"
        elif cp-op>0 and cc-oc<0 and cc<op and oc>cp: sig[i]="BEAR"
    signals["engulf"] = sig

    # ── Doji ──────────────────────────────────────────────────────────────
    sig = [None]*n
    for i in range(1, n):
        rng = h5[i]-l5[i]
        if rng == 0: continue
        body = abs(c5[i]-o5[i])
        if body/rng < 0.1:
            if c5[i-1] > c5[max(0,i-3)]: sig[i] = "BEAR"
            elif c5[i-1] < c5[max(0,i-3)]: sig[i] = "BULL"
    signals["doji"] = sig

    # ── Harami (Inside Bar) ───────────────────────────────────────────────
    sig = [None]*n
    for i in range(1, n):
        if h5[i] <= h5[i-1] and l5[i] >= l5[i-1]:
            if c5[i-1] < o5[i-1] and c5[i] > o5[i]: sig[i] = "BULL"
            elif c5[i-1] > o5[i-1] and c5[i] < o5[i]: sig[i] = "BEAR"
    signals["harami"] = sig

    # ── Hammer / Shooting Star ────────────────────────────────────────────
    sig = [None]*n
    for i in range(1, n):
        rng = h5[i]-l5[i]
        if rng == 0: continue
        body = abs(c5[i]-o5[i]); body_pct = body/rng
        upper_wick = h5[i]-max(c5[i],o5[i]); lower_wick = min(c5[i],o5[i])-l5[i]
        if body_pct < 0.3 and lower_wick > 2*body and c5[i-1] < c5[max(0,i-3)]:
            sig[i] = "BULL"
        elif body_pct < 0.3 and upper_wick > 2*body and c5[i-1] > c5[max(0,i-3)]:
            sig[i] = "BEAR"
    signals["hammer"] = sig

    # ── Heikin Ashi Color Flip ────────────────────────────────────────────
    ha_o, ha_h, ha_l, ha_c = _heikin_ashi(o5, h5, l5, c5)
    sig = [None]*n
    for i in range(1, n):
        prev_g = ha_c[i-1] > ha_o[i-1]; curr_g = ha_c[i] > ha_o[i]
        if not prev_g and curr_g: sig[i] = "BULL"
        elif prev_g and not curr_g: sig[i] = "BEAR"
    signals["ha_flip"] = sig

    # ── Heikin Ashi 3-bar Trend ───────────────────────────────────────────
    sig = [None]*n
    for i in range(2, n):
        g0=ha_c[i]>ha_o[i]; g1=ha_c[i-1]>ha_o[i-1]; g2=ha_c[i-2]>ha_o[i-2]
        r0=ha_c[i]<ha_o[i]; r1=ha_c[i-1]<ha_o[i-1]; r2=ha_c[i-2]<ha_o[i-2]
        if g0 and g1 and g2: sig[i] = "BULL"
        elif r0 and r1 and r2: sig[i] = "BEAR"
    signals["ha_trend"] = sig

    # ── Tweezer ───────────────────────────────────────────────────────────
    sig = [None]*n
    for i in range(1, n):
        rng = h5[i]-l5[i]
        if rng == 0: continue
        tol = rng * 0.05
        if abs(l5[i]-l5[i-1]) < tol and c5[i] > o5[i] and c5[i-1] < o5[i-1]:
            sig[i] = "BULL"
        elif abs(h5[i]-h5[i-1]) < tol and c5[i] < o5[i] and c5[i-1] > o5[i-1]:
            sig[i] = "BEAR"
    signals["tweezer"] = sig

    # ── Morning Star / Evening Star ───────────────────────────────────────
    sig = [None]*n
    for i in range(2, n):
        r0=h5[i]-l5[i]; r1=h5[i-1]-l5[i-1]; r2=h5[i-2]-l5[i-2]
        if r1==0 or r2==0: continue
        b0=abs(c5[i]-o5[i]); b1=abs(c5[i-1]-o5[i-1]); b2=abs(c5[i-2]-o5[i-2])
        if (c5[i-2]<o5[i-2] and b2/r2>0.5 and b1/r1<0.3 and
            c5[i]>o5[i] and b0/max(r0,0.001)>0.5 and c5[i]>((o5[i-2]+c5[i-2])/2)):
            sig[i] = "BULL"
        elif (c5[i-2]>o5[i-2] and b2/r2>0.5 and b1/r1<0.3 and
              c5[i]<o5[i] and b0/max(r0,0.001)>0.5 and c5[i]<((o5[i-2]+c5[i-2])/2)):
            sig[i] = "BEAR"
    signals["star"] = sig

    # ── Three White Soldiers / Three Black Crows ──────────────────────────
    sig = [None]*n
    for i in range(2, n):
        if (c5[i]>o5[i] and c5[i-1]>o5[i-1] and c5[i-2]>o5[i-2] and
            c5[i]>c5[i-1]>c5[i-2] and o5[i]>o5[i-1]>o5[i-2]):
            sig[i] = "BULL"
        elif (c5[i]<o5[i] and c5[i-1]<o5[i-1] and c5[i-2]<o5[i-2] and
              c5[i]<c5[i-1]<c5[i-2] and o5[i]<o5[i-1]<o5[i-2]):
            sig[i] = "BEAR"
    signals["soldiers"] = sig

    # ── Keltner Channel Breakout ──────────────────────────────────────────
    at = _atr(h5, l5, c5, 10)
    k_mid = _ema(c5, 20)
    sig = [None]*n
    for i in range(1, n):
        if k_mid[i] is None or at[i] is None or k_mid[i-1] is None or at[i-1] is None: continue
        ku = k_mid[i] + 1.5*at[i]; kl = k_mid[i] - 1.5*at[i]
        ku_p = k_mid[i-1] + 1.5*at[i-1]; kl_p = k_mid[i-1] - 1.5*at[i-1]
        if c5[i-1] <= ku_p and c5[i] > ku: sig[i] = "BULL"
        elif c5[i-1] >= kl_p and c5[i] < kl: sig[i] = "BEAR"
    signals["keltner"] = sig

    # ── ATR Breakout ──────────────────────────────────────────────────────
    at14 = _atr(h5, l5, c5, 14)
    sig = [None]*n
    for i in range(1, n):
        if at14[i] is None: continue
        move = c5[i] - o5[i]
        if move > 1.5 * at14[i]: sig[i] = "BULL"
        elif move < -1.5 * at14[i]: sig[i] = "BEAR"
    signals["atr_break"] = sig

    # ── VWAP Reclaim/Rejection (from signal_scanner.py) ───────────────────
    # Session VWAP with volume confirmation (above-avg volume)
    cum_pv = 0; cum_v = 0; vwap_arr = [None]*n
    vol_avg = _sma(v5, 20)
    for i in range(n):
        if i % bars_per_day == 0: cum_pv = 0; cum_v = 0
        typical = (h5[i]+l5[i]+c5[i])/3
        cum_pv += typical*v5[i]; cum_v += v5[i]
        vwap_arr[i] = cum_pv/cum_v if cum_v > 0 else c5[i]
    sig = [None]*n
    for i in range(1, n):
        if vwap_arr[i] is None or vwap_arr[i-1] is None: continue
        va_i = i - 19 if i >= 19 else None  # vol_avg index
        has_vol = va_i is not None and vol_avg[i] is not None and v5[i] > vol_avg[i] * 1.2
        if c5[i-1] < vwap_arr[i-1] and c5[i] > vwap_arr[i] and has_vol:
            sig[i] = "BULL"
        elif c5[i-1] > vwap_arr[i-1] and c5[i] < vwap_arr[i] and has_vol:
            sig[i] = "BEAR"
    signals["vwap_vol"] = sig

    # ── EMA21 Pullback (from signal_scanner.py) ──────────────────────────
    ema9 = _ema(c5, 9); ema21 = _ema(c5, 21)
    sig = [None]*n
    for i in range(1, n):
        if ema9[i] is None or ema21[i] is None: continue
        if ema9[i] > ema21[i]:  # uptrend
            dist = abs(l5[i] - ema21[i]) / ema21[i] * 100
            if dist < 0.3 and c5[i] > ema21[i]: sig[i] = "BULL"
        elif ema9[i] < ema21[i]:  # downtrend
            dist = abs(h5[i] - ema21[i]) / ema21[i] * 100
            if dist < 0.3 and c5[i] < ema21[i]: sig[i] = "BEAR"
    signals["ema21_pull"] = sig

    # ═══════════ PHASE 4 — CHOP-NATIVE FEATURES ═════════════════════════════
    # These are explicit chop signals. They fire on range-bound, mean-reverting
    # setups where trend signals stay silent, so they tend to accumulate in the
    # CHOP >= 50 cells without polluting trend performance.

    # ── bb_squeeze_fade: Bollinger Band compression → fade touches of the band
    # When bb_bw is in the bottom 25th percentile of the last 50 bars the band
    # has compressed. Any close beyond the outer band under compression is
    # statistically a mean-reversion setup — fire against the touch.
    sig = [None]*n
    SQ_WIN = 50
    for i in range(SQ_WIN, n):
        if bb_up[i] is None or bb_lo[i] is None or bb_bw[i] is None: continue
        window = [bb_bw[j] for j in range(i - SQ_WIN, i) if bb_bw[j] is not None]
        if len(window) < 20: continue
        window_sorted = sorted(window)
        p25 = window_sorted[len(window_sorted) // 4]
        if bb_bw[i] > p25: continue   # not squeezed
        if c5[i] >= bb_up[i]:         # stretched top under compression → fade down
            sig[i] = "BEAR"
        elif c5[i] <= bb_lo[i]:       # stretched bottom under compression → fade up
            sig[i] = "BULL"
    signals["bb_squeeze_fade"] = sig

    # ── range_fade: position within recent 20-bar high/low range
    # If price trades in the top/bottom 12% of the last 20-bar range, fade it.
    # Pure range-location signal — ignores momentum entirely.
    sig = [None]*n
    RF_WIN = 20
    for i in range(RF_WIN, n):
        hh = max(h5[i - RF_WIN + 1: i + 1])
        ll = min(l5[i - RF_WIN + 1: i + 1])
        span = hh - ll
        if span <= 0: continue
        pos = (c5[i] - ll) / span
        if pos >= 0.88:   sig[i] = "BEAR"
        elif pos <= 0.12: sig[i] = "BULL"
    signals["range_fade"] = sig

    # ── vwap_fade: distance from session VWAP in ATR units
    # |c - vwap| / atr > 1.5 → stretched, fade toward vwap. Complements vwap_vol
    # which fires on reclaims; this one fires on over-extension away from vwap.
    sig = [None]*n
    for i in range(1, n):
        if vwap_arr[i] is None or at14[i] is None or at14[i] == 0: continue
        z = (c5[i] - vwap_arr[i]) / at14[i]
        if z >= 1.5:      sig[i] = "BEAR"   # too far above vwap → fade down
        elif z <= -1.5:   sig[i] = "BULL"   # too far below vwap → fade up
    signals["vwap_fade"] = sig

    # ── doji_cluster: 2+ doji in the last 3 bars → indecision, fade prior move
    # Two small-body candles in a 3-bar window is a strong chop fingerprint.
    # Direction fades the last strong candle before the cluster.
    sig = [None]*n
    for i in range(4, n):
        def _is_doji(k):
            body = abs(c5[k] - o5[k])
            rng  = h5[k] - l5[k]
            return rng > 0 and body / rng < 0.15
        doji_count = sum(1 for k in (i, i-1, i-2) if _is_doji(k))
        if doji_count < 2: continue
        # Find the most recent non-doji bar in the last 5, fade its direction
        fade_dir = None
        for k in range(i-1, max(i-6, 0), -1):
            if _is_doji(k): continue
            fade_dir = "BEAR" if c5[k] > o5[k] else "BULL"
            break
        if fade_dir: sig[i] = fade_dir
    signals["doji_cluster"] = sig

    # ══════════════════════════════════════════════════════════════════════════
    # SPOT LEAD — latency arbitrage signal
    # Thesis: spot price leads Polymarket binary-option repricing. If spot just
    # moved sharply (measured vs ATR), the binary market hasn't caught up yet.
    # On 5m windows this is nearly deterministic; on 15m/1h it's a moderate
    # edge that the calibrator can combine with other signals.
    # Fire direction = direction of the spot move.
    # ══════════════════════════════════════════════════════════════════════════
    sig = [None]*n
    # Look back K bars; if the move over that window exceeds LEAD_MULT × ATR, fire.
    LEAD_K    = 3           # 3 bars (= 15 min on 5m TF, 45 min on 15m, etc.)
    LEAD_MULT = 1.2         # 1.2 × ATR is a significant spot move
    for i in range(max(LEAD_K, 1), n):
        if at14[i] is None or at14[i] == 0:
            continue
        move = c5[i] - c5[i - LEAD_K]
        ratio = abs(move) / at14[i]
        if ratio >= LEAD_MULT:
            sig[i] = "BULL" if move > 0 else "BEAR"
    signals["spot_lead"] = sig

    # ── Support/Resistance Bounce (from signal_scanner.py) ────────────────
    sig = [None]*n
    for i in range(60, n):
        lookback_lows = l5[i-50:i-5]
        lookback_highs = h5[i-50:i-5]
        if lookback_lows:
            recent_low = min(lookback_lows)
            if abs(l5[i] - recent_low) / recent_low * 100 < 0.2 and c5[i] > o5[i]:
                sig[i] = "BULL"
        if lookback_highs and sig[i] is None:
            recent_high = max(lookback_highs)
            if abs(h5[i] - recent_high) / recent_high * 100 < 0.2 and c5[i] < o5[i]:
                sig[i] = "BEAR"
    signals["sr_bounce"] = sig

    # ══════════════════════════════════════════════════════════════════════════
    # ADX REGIME / DIRECTIONAL TREND (Step 5)
    # Thesis: pattern signals work best in trending regimes. ADX > 25 means a
    # strong trend is present; direction taken from +DI vs -DI. In chop
    # (ADX < 20) we emit no signal — let other signals do their own thing.
    # Fire only on the bar where either (a) ADX first crosses up through 25,
    # or (b) DI lines cross during an already-trending regime. This keeps
    # adx_trend as a clean event rather than a continuous state flag.
    # ══════════════════════════════════════════════════════════════════════════
    adx_arr, pdi_arr, mdi_arr = _adx(h5, l5, c5, 14)
    sig = [None]*n
    for i in range(1, n):
        if (adx_arr[i] is None or adx_arr[i-1] is None
                or pdi_arr[i] is None or mdi_arr[i] is None
                or pdi_arr[i-1] is None or mdi_arr[i-1] is None):
            continue
        trending_now = adx_arr[i] >= 25.0
        trending_prev = adx_arr[i-1] >= 25.0
        # Event 1: fresh trend initiation — ADX just crossed 25 going up
        if trending_now and not trending_prev:
            sig[i] = "BULL" if pdi_arr[i] > mdi_arr[i] else "BEAR"
            continue
        # Event 2: DI crossover inside an already-trending regime
        if trending_now:
            if pdi_arr[i-1] <= mdi_arr[i-1] and pdi_arr[i] > mdi_arr[i]:
                sig[i] = "BULL"
            elif pdi_arr[i-1] >= mdi_arr[i-1] and pdi_arr[i] < mdi_arr[i]:
                sig[i] = "BEAR"
    signals["adx_trend"] = sig

    # ══════════════════════════════════════════════════════════════════════════
    # OI EXHAUSTION / DIVERGENCE (Step 4)
    # Thesis: when open interest is falling, positions are being unwound — a
    # move that's accompanied by shrinking OI is running out of fuel. Fade it.
    # When price drops hard and OI drops hard, shorts are closing (covering)
    # into the dip → reversal up. When price rallies hard and OI drops hard,
    # longs are taking profit into strength → reversal down. Signal is no-op
    # when oi_c isn't supplied (backward compatible). Funding rate stays in
    # the bot's live gate rather than this signal — its 8h cadence is too
    # coarse to add value at 15m bar resolution.
    # ══════════════════════════════════════════════════════════════════════════
    sig = [None]*n
    if oi_c is not None and len(oi_c) >= n:
        oi_arr = oi_c[-n:]
        LB = 3                       # 3-bar lookback (45 min on 15m, 3h on 1h)
        PRICE_THR = 0.003            # 0.3% move
        OI_THR    = 0.003            # 0.3% OI drop
        for i in range(LB, n):
            if oi_arr[i] is None or oi_arr[i-LB] is None or oi_arr[i-LB] == 0:
                continue
            if c5[i-LB] == 0:
                continue
            p_chg = (c5[i] - c5[i-LB]) / c5[i-LB]
            o_chg = (oi_arr[i] - oi_arr[i-LB]) / oi_arr[i-LB]
            # Exhaustion requires OI falling meaningfully
            if o_chg >= -OI_THR:
                continue
            if p_chg < -PRICE_THR:
                # Price down + OI down = short covering into dip → reversal up
                sig[i] = "BULL"
            elif p_chg > PRICE_THR:
                # Price up + OI down = longs taking profit into rally → reversal down
                sig[i] = "BEAR"
    signals["oi_exhaust"] = sig

    # ══════════════════════════════════════════════════════════════════════════
    # CROSS-ASSET SIGNALS (Step 3) — only active when reference closes provided
    # and this asset is NOT BTC itself. Altcoins (ETH/SOL) often lag BTC on
    # sub-hour timeframes, and an ETH/BTC ratio reveals risk-on/off rotation.
    # ══════════════════════════════════════════════════════════════════════════

    # ── BTC Lead/Lag ──────────────────────────────────────────────────────
    # Thesis: If BTC has moved sharply over the last 2 bars but this altcoin
    # hasn't caught up, the altcoin tends to follow. Directional only when
    # BTC's 2-bar move is larger (in %) than this asset's own 2-bar move —
    # the "catch-up" setup. Returns all-None for BTC itself or if no btc_c.
    sig = [None]*n
    if btc_c is not None and not is_btc and len(btc_c) >= n:
        # Align BTC to this asset's bars by taking the last n entries.
        btc_aligned = btc_c[-n:]
        for i in range(2, n):
            if btc_aligned[i] is None or btc_aligned[i-2] is None or btc_aligned[i-2] == 0:
                continue
            btc_ret = (btc_aligned[i] - btc_aligned[i-2]) / btc_aligned[i-2]
            if c5[i-2] == 0:
                continue
            alt_ret = (c5[i] - c5[i-2]) / c5[i-2]
            # BTC moved > 0.15% over 2 bars AND altcoin still lags (alt_ret < btc_ret * 0.6)
            if btc_ret > 0.0015 and alt_ret < btc_ret * 0.6:
                sig[i] = "BULL"
            elif btc_ret < -0.0015 and alt_ret > btc_ret * 0.6:
                sig[i] = "BEAR"
    signals["btc_lead"] = sig

    # ── BTC Trend Alignment ───────────────────────────────────────────────
    # Thesis: altcoins mostly follow BTC's trend regime. Signal fires when
    # BTC EMA9 > EMA21 AND BTC is above its EMA9 (clean uptrend), and mirror
    # for downtrend. Acts as a regime-aligned directional bias for altcoins.
    sig = [None]*n
    if btc_c is not None and not is_btc and len(btc_c) >= n:
        btc_aligned = btc_c[-n:]
        btc_ema9  = _ema(btc_aligned, 9)
        btc_ema21 = _ema(btc_aligned, 21)
        for i in range(1, n):
            if (btc_ema9[i] is None or btc_ema21[i] is None
                    or btc_ema9[i-1] is None or btc_ema21[i-1] is None):
                continue
            up_now   = btc_ema9[i]  > btc_ema21[i]  and btc_aligned[i] > btc_ema9[i]
            up_prev  = btc_ema9[i-1]  > btc_ema21[i-1]
            dn_now   = btc_ema9[i]  < btc_ema21[i]  and btc_aligned[i] < btc_ema9[i]
            dn_prev  = btc_ema9[i-1]  < btc_ema21[i-1]
            # Only fire on the bar where BTC's trend just confirmed or newly reinforced
            if up_now and not up_prev: sig[i] = "BULL"
            elif dn_now and not dn_prev: sig[i] = "BEAR"
            elif up_now and (c5[i] - c5[i-1]) < 0 < (btc_aligned[i] - btc_aligned[i-1]):
                # BTC up, altcoin dipping → catch-up bull
                sig[i] = "BULL"
            elif dn_now and (c5[i] - c5[i-1]) > 0 > (btc_aligned[i] - btc_aligned[i-1]):
                sig[i] = "BEAR"
    signals["btc_trend"] = sig

    # ── ETH/BTC Ratio Momentum ────────────────────────────────────────────
    # Thesis: ETH outperforming BTC = risk-on altseason rotation (bullish
    # for altcoins generally). Computed from eth_c / btc_c ratio trend.
    # Active on any non-BTC asset when both eth_c and btc_c are supplied.
    sig = [None]*n
    if (eth_c is not None and btc_c is not None and not is_btc
            and len(eth_c) >= n and len(btc_c) >= n):
        eth_aligned = eth_c[-n:]
        btc_aligned = btc_c[-n:]
        ratio = [None]*n
        for i in range(n):
            if btc_aligned[i] is None or btc_aligned[i] == 0 or eth_aligned[i] is None:
                continue
            ratio[i] = eth_aligned[i] / btc_aligned[i]
        for i in range(3, n):
            if ratio[i] is None or ratio[i-3] is None or ratio[i-3] == 0:
                continue
            r_chg = (ratio[i] - ratio[i-3]) / ratio[i-3]
            # ETH outperforming BTC by >0.2% over 3 bars = risk-on → BULL alt
            if r_chg > 0.002:
                sig[i] = "BULL"
            elif r_chg < -0.002:
                sig[i] = "BEAR"
    signals["eth_btc_ratio"] = sig

    return signals

ALL_SIGNALS = [
    "bb_revert", "macd_cross", "macd_hist", "stoch_obos", "stoch_mid",
    "rsi_bounce", "rsi_div", "macd_div", "engulf", "doji", "harami",
    "hammer", "ha_flip", "ha_trend", "tweezer", "star", "soldiers",
    "keltner", "atr_break", "vwap_vol", "ema21_pull", "sr_bounce",
    # Cross-asset (Step 3) — no-ops on BTC itself, no-ops without btc_c/eth_c
    "btc_lead", "btc_trend", "eth_btc_ratio",
    # ADX regime-aware directional signal (Step 5)
    "adx_trend",
    # OI exhaustion / divergence (Step 4)
    "oi_exhaust",
    # Phase 4: chop-native features
    "bb_squeeze_fade", "range_fade", "vwap_fade", "doji_cluster",
    # Spot-lead latency arb signal
    "spot_lead",
]

# Phase 3: chop-focused expansion of the combo search space.
#
# CHOP_FOCUS_SIGNALS: mean-reversion / exhaustion signals that historically
# dominate chop cells. Used to seed triplet search and negation combos.
CHOP_FOCUS_SIGNALS = [
    "bb_revert", "rsi_bounce", "stoch_obos", "harami",
    "hammer", "macd_hist", "ema21_pull", "sr_bounce",
    # Phase 4 chop-native features
    "bb_squeeze_fade", "range_fade", "vwap_fade", "doji_cluster",
    # Spot-lead: on shorter TFs this is the latency-arb edge
    "spot_lead",
]

# TREND_NEGATORS: signals whose *absence* is a chop gate. A combo like
# ["bb_revert", "rsi_bounce", "!adx_trend"] fires when both mean-reversion
# signals agree AND adx_trend is not firing (market is not in a clean trend).
# Semantics: "!X" at a given bar is satisfied when signals[X][i] is None.
TREND_NEGATORS = ["adx_trend", "ha_trend", "btc_trend"]

def _build_combo_pool():
    pool = [[s] for s in ALL_SIGNALS]                             # 27 singles
    pool += [list(p) for p in itertools.combinations(ALL_SIGNALS, 2)]  # 351 pairs
    # Triplets restricted to chop-focus signals: C(8,3) = 56 combos.
    pool += [list(t) for t in itertools.combinations(CHOP_FOCUS_SIGNALS, 3)]
    # Negation pair combos: for every chop-focus pair (C(8,2)=28), prepend
    # each trend negator → 28 * 3 = 84 combos. These fire when the pair agrees
    # AND the trend signal is silent.
    for pair in itertools.combinations(CHOP_FOCUS_SIGNALS, 2):
        for neg in TREND_NEGATORS:
            pool.append(list(pair) + ["!" + neg])
    return pool

COMBO_POOL = _build_combo_pool()

# ═══════════════════════════════════════════════════════════════════════════════
# BACKTEST ENGINE (pure WR — no compounding, just counts correct predictions)
# ═══════════════════════════════════════════════════════════════════════════════
BARS_PER_DAY = {"5m": 288, "15m": 96, "1h": 24}

def _backtest_combo(c5, ts5, signals, signal_names, num_days, lookahead=1, timeframe="15m"):
    """Test a signal combination. Returns (wins, losses, total, wr, trades_per_day)."""
    n = len(c5)
    bpd = BARS_PER_DAY.get(timeframe, 96)
    bars_need = int(num_days * bpd)
    warmup = max(30, bpd // 5)  # ~5 hours warmup regardless of TF
    start = max(warmup, n - bars_need) if n > bars_need + warmup else warmup

    w = l = 0; cd = 0; daily = {}
    for i in range(start, n - lookahead):
        if i < cd: continue
        dk = ts5[i] // 86400000
        if daily.get(dk, 0) >= MAX_DAILY: continue

        direction = None
        fired = True
        for sn in signal_names:
            if sn.startswith("!"):
                # Negation: satisfied only when the referenced signal is NOT firing
                if signals[sn[1:]][i] is not None:
                    fired = False; break
                continue
            sv = signals[sn][i]
            if sv is None: direction = None; fired = False; break
            ed = "UP" if sv == "BULL" else "DOWN"
            if direction is None: direction = ed
            elif direction != ed: direction = None; fired = False; break
        if not fired or direction is None: continue

        correct = (c5[i + lookahead] > c5[i]) == (direction == "UP")
        if correct: w += 1
        else: l += 1
        daily[dk] = daily.get(dk, 0) + 1
        cd = i + COOLDOWN

    tot = w + l
    wr = w / tot * 100 if tot else 0
    tpd = tot / max(num_days, 1)
    return w, l, tot, wr, tpd

# ── Realistic ask distribution for backtest ──────────────────────────────────
# Polymarket Up/Down asks rarely sit at the theoretical 0.50 — by the time a
# signal fires the winning-side ask is typically already pushed up into the
# 0.52–0.60 band. Backtesting at a flat 0.50 systematically overstates net PnL
# and favors high-WR strategies that wouldn't actually clear the live ask.
#
# We sample each trade's entry cost from a pessimistic ask distribution:
#   40% chance of 0.52, 30% of 0.55, 20% of 0.58, 10% of 0.62
# Expected cost ≈ 0.551 vs. theoretical 0.50. Sampling is deterministic
# (seeded per-(combo, bar_index)) so ranking is reproducible across runs.
REALISTIC_ASK_DIST = [
    (0.52, 0.40),
    (0.55, 0.30),
    (0.58, 0.20),
    (0.62, 0.10),
]

def _sample_ask(seed_int):
    """Deterministic ask sampler — pure function of the seed integer."""
    # LCG-ish mix to get a float in [0,1) from the seed without importing random
    x = (seed_int * 2654435761) & 0xFFFFFFFF
    u = (x / 4294967296.0)
    acc = 0.0
    for ask, p in REALISTIC_ASK_DIST:
        acc += p
        if u < acc:
            return ask
    return REALISTIC_ASK_DIST[-1][0]


# ── Rolling Choppiness Index (period=14, Fibonacci-threshold convention) ─────
# Used by the calibrator to tag each backtest trade with its entry-bar CHOP so
# we can score combos inside specific regimes (chop vs trend vs mid) rather
# than only globally. Mirrors agent_updown.compute_chop but computes the full
# per-bar series instead of a single point.
CHOP_SPECIALIST_THRESHOLD = 61.8   # Fib: ≥ this = "chop cell"
CHOP_MID_THRESHOLD        = 50.0   # 50-61.8 = "mid/leaning chop"

def _rolling_chop(h, l, c, period=14):
    n = len(c)
    out = [50.0] * n
    if n < period + 1:
        return out
    tr = [0.0] * n
    tr[0] = h[0] - l[0]
    for i in range(1, n):
        tr[i] = max(h[i] - l[i], abs(h[i] - c[i-1]), abs(l[i] - c[i-1]))
    logp = math.log10(period)
    for i in range(period, n):
        atr_sum = sum(tr[i-period+1:i+1])
        hh = max(h[i-period+1:i+1])
        ll = min(l[i-period+1:i+1])
        hlr = hh - ll
        if hlr <= 0 or atr_sum <= 0:
            continue
        v = 100.0 * math.log10(atr_sum / hlr) / logp
        out[i] = min(100.0, max(0.0, v))
    return out


def _backtest_combo_pnl(c5, ts5, signals, signal_names, num_days, lookahead=1,
                        timeframe="15m", realistic_asks=True, chops=None):
    """Full P&L backtest with compounding. Returns dict with bank, wr, trades, etc.

    If realistic_asks=True (default) each trade's entry cost is sampled from
    REALISTIC_ASK_DIST (mean ≈ 0.551) instead of the theoretical 0.50. This
    makes the net-PnL ranking much more predictive of live performance, because
    strategies whose WR edge doesn't survive the real ask curve get de-ranked.

    If `chops` (per-bar CHOP index series, same length as c5) is provided, the
    result dict also includes regime-sliced sub-stats:
      chop_cell:  {n, w, net}   # CHOP >= 61.8
      mid_cell:   {n, w, net}   # 50 <= CHOP < 61.8
      trend_cell: {n, w, net}   # CHOP < 50
    These let the calibrator rank combos by their edge *inside* a regime, so
    chop specialists whose global score is mediocre are still discoverable.
    """
    n = len(c5)
    bpd = BARS_PER_DAY.get(timeframe, 96)
    bars_need = int(num_days * bpd)
    warmup = max(30, bpd // 5)
    start = max(warmup, n - bars_need) if n > bars_need + warmup else warmup

    # Deterministic seed prefix so two runs over the same data give the same PnL
    combo_hash = abs(hash("|".join(signal_names))) & 0xFFFFFF

    # Per-regime cells (only populated if `chops` is provided)
    chop_cell  = {"n": 0, "w": 0, "net": 0.0}
    mid_cell   = {"n": 0, "w": 0, "net": 0.0}
    trend_cell = {"n": 0, "w": 0, "net": 0.0}

    bank = STARTING; w = l = 0; cd = 0; pk = bank; mdd = 0; daily = {}
    for i in range(start, n - lookahead):
        if bank < MIN_BET: break
        if i < cd: continue
        dk = ts5[i] // 86400000
        if daily.get(dk, 0) >= MAX_DAILY: continue

        direction = None
        fired = True
        for sn in signal_names:
            if sn.startswith("!"):
                if signals[sn[1:]][i] is not None:
                    fired = False; break
                continue
            sv = signals[sn][i]
            if sv is None: direction = None; fired = False; break
            ed = "UP" if sv == "BULL" else "DOWN"
            if direction is None: direction = ed
            elif direction != ed: direction = None; fired = False; break
        if not fired or direction is None: continue

        # Entry cost: sampled from realistic ask distribution or theoretical 0.50
        if realistic_asks:
            entry_cost = _sample_ask(combo_hash ^ (i * 1103515245))
        else:
            entry_cost = ENTRY_COST

        bet = max(MIN_BET, bank * BET_FRAC)
        if bet > bank: bet = bank
        nc = bet / entry_cost
        correct = (c5[i + lookahead] > c5[i]) == (direction == "UP")
        if correct:
            pnl = nc * WIN_PAYOUT - bet
            bank += pnl; w += 1
            trade_win = True
        else:
            pnl = -bet
            bank += pnl; l += 1
            trade_win = False
        if bank > pk: pk = bank
        dd = (pk - bank) / pk if pk > 0 else 0
        if dd > mdd: mdd = dd

        # Regime cell attribution (only if chops provided)
        if chops is not None and i < len(chops):
            cv = chops[i]
            if cv >= CHOP_SPECIALIST_THRESHOLD:
                cell = chop_cell
            elif cv >= CHOP_MID_THRESHOLD:
                cell = mid_cell
            else:
                cell = trend_cell
            cell["n"]  += 1
            cell["w"]  += 1 if trade_win else 0
            cell["net"] += pnl

        daily[dk] = daily.get(dk, 0) + 1
        cd = i + COOLDOWN

    tot = w + l
    return {"bank": bank, "trades": tot, "w": w, "l": l,
            "wr": w/tot*100 if tot else 0, "mdd": mdd*100,
            "tpd": tot / max(num_days, 1),
            "chop_cell": chop_cell, "mid_cell": mid_cell, "trend_cell": trend_cell}


# ═══════════════════════════════════════════════════════════════════════════════
# CALIBRATION — test all combos, rank, return best
# ═══════════════════════════════════════════════════════════════════════════════
TIMEFRAMES = ["5m", "15m", "1h"]

def calibrate(num_days=0.5, timeframe="5m", blacklist=None):
    """
    Fetch data for a specific timeframe, test all combos, return ranked list.
    Returns list of dicts sorted by WR descending:
      [{"signals": [...], "wr": 58.0, "trades": 219, "tpd": 31.3,
        "bank": 138.0, "mdd": 51.3, "label": "macd_div + stoch_obos"}, ...]
    """
    now = datetime.now(timezone.utc)
    start_ms = int((now - timedelta(days=num_days + 2)).timestamp() * 1000)
    end_ms = int(now.timestamp() * 1000)

    assets = [
        {"name": "BTC", "symbol": "BTCUSDT"},
        {"name": "ETH", "symbol": "ETHUSDT"},
        {"name": "SOL", "symbol": "SOLUSDT"},
    ]

    log.info("=" * 80)
    log.info("STRATEGY CALIBRATION [%s] — testing all combos on last %.1f days (%.0fh)", timeframe, num_days, num_days * 24)
    log.info("=" * 80)

    # Fetch all 3 assets in parallel — was sequential (3× ~300ms = ~900ms → now ~300ms)
    def _fetch_asset(a):
        klines = _fetch_klines(a["symbol"], timeframe, start_ms, end_ms)
        return a["name"], klines

    with ThreadPoolExecutor(max_workers=3) as ex:
        fetch_futures = [ex.submit(_fetch_asset, a) for a in assets]

    # First pass: collect raw OHLCV for all assets so we can build BTC/ETH
    # reference close series (for cross-asset signals) before computing signals.
    raw_by_name = {}
    _bpd = BARS_PER_DAY.get(timeframe, 96)
    for fut in fetch_futures:
        name, klines = fut.result()
        log.info("  %s %s: %d bars", name, timeframe, len(klines) if klines else 0)
        if not klines:
            log.warning("No data for %s %s", name, timeframe); continue
        ts = [x[0] for x in klines]
        o5 = [float(x[1]) for x in klines]; h5 = [float(x[2]) for x in klines]
        l5 = [float(x[3]) for x in klines]; c5 = [float(x[4]) for x in klines]
        v5 = [float(x[5]) for x in klines]
        raw_by_name[name] = {"ts": ts, "o": o5, "h": h5, "l": l5, "c": c5, "v": v5}

    # Cross-asset reference close series (aligned by last-N bars when sizes differ).
    btc_ref = raw_by_name.get("BTC", {}).get("c")
    eth_ref = raw_by_name.get("ETH", {}).get("c")

    # Fetch OI history per asset in parallel (Binance futures endpoint, capped at 500).
    # Aligned to each asset's kline timestamps via forward-fill. When OI fetch fails
    # or is sparse, the oi_exhaust signal just stays silent for those bars.
    oi_period = timeframe if timeframe in ("5m", "15m", "1h", "4h") else "1h"
    oi_by_name = {}
    name_to_sym = {a["name"]: a["symbol"] for a in assets}
    def _fetch_oi_for(name):
        sym = name_to_sym.get(name)
        if not sym:
            return name, []
        return name, _fetch_oi_hist(sym, oi_period, limit=500)
    with ThreadPoolExecutor(max_workers=3) as ex:
        oi_futs = [ex.submit(_fetch_oi_for, n) for n in raw_by_name.keys()]
        for f in oi_futs:
            nm, samples = f.result()
            oi_by_name[nm] = samples
            if samples:
                log.info("  %s OI hist (%s): %d samples", nm, oi_period, len(samples))

    all_data = []
    for name, r in raw_by_name.items():
        is_btc = (name == "BTC")
        oi_aligned = _align_oi_to_bars(r["ts"], oi_by_name.get(name, []))
        signals = compute_all_signals(
            r["o"], r["h"], r["l"], r["c"], r["v"],
            bars_per_day=_bpd,
            btc_c=btc_ref, eth_c=eth_ref, is_btc=is_btc,
            oi_c=oi_aligned,
        )
        # Per-bar CHOP so the backtest can tag each trade with its entry regime.
        chops = _rolling_chop(r["h"], r["l"], r["c"], period=14)
        all_data.append({"name": name, "c5": r["c"], "ts": r["ts"],
                         "signals": signals, "chops": chops})

    if not all_data:
        log.error("No data available for calibration")
        return []

    # Test each combo across all assets
    results = []
    for combo in COMBO_POOL:
        label = " + ".join(combo)
        total_w = total_l = total_trades = 0
        total_bank = 0.0; total_mdd = 0.0
        # Cross-asset accumulators for regime cells
        chop_n = chop_w = 0; chop_net = 0.0
        mid_n  = mid_w  = 0; mid_net  = 0.0
        trend_n = trend_w = 0; trend_net = 0.0

        for d in all_data:
            w, l, tot, wr, tpd = _backtest_combo(d["c5"], d["ts"], d["signals"],
                                                   combo, num_days, lookahead=LOOKAHEAD,
                                                   timeframe=timeframe)
            total_w += w; total_l += l; total_trades += tot

            pnl = _backtest_combo_pnl(d["c5"], d["ts"], d["signals"],
                                       combo, num_days, lookahead=LOOKAHEAD,
                                       timeframe=timeframe,
                                       chops=d.get("chops"))
            total_bank += pnl["bank"]; total_mdd += pnl["mdd"]
            # Fold regime cells across assets
            cc = pnl.get("chop_cell",  {"n":0,"w":0,"net":0.0})
            mc = pnl.get("mid_cell",   {"n":0,"w":0,"net":0.0})
            tc = pnl.get("trend_cell", {"n":0,"w":0,"net":0.0})
            chop_n  += cc["n"]; chop_w  += cc["w"]; chop_net  += cc["net"]
            mid_n   += mc["n"]; mid_w   += mc["w"]; mid_net   += mc["net"]
            trend_n += tc["n"]; trend_w += tc["w"]; trend_net += tc["net"]

        total = total_w + total_l
        wr = total_w / total * 100 if total else 0
        tpd = total_trades / max(num_days, 1)
        avg_mdd = total_mdd / len(all_data)
        net = total_bank - len(all_data) * STARTING

        results.append({
            "signals": combo,
            "label": label,
            "wr": round(wr, 2),
            "w": total_w,
            "l": total_l,
            "trades": total_trades,
            "tpd": round(tpd, 1),
            "bank": round(total_bank, 2),
            "net": round(net, 2),
            "mdd": round(avg_mdd, 1),
            # Regime sub-stats (aggregated across BTC/ETH/SOL)
            "chop_cell":  {"n": chop_n,  "w": chop_w,  "net": round(chop_net, 2),
                           "wr": round(100.0*chop_w/chop_n, 1) if chop_n else 0.0},
            "mid_cell":   {"n": mid_n,   "w": mid_w,   "net": round(mid_net, 2),
                           "wr": round(100.0*mid_w/mid_n,  1) if mid_n  else 0.0},
            "trend_cell": {"n": trend_n, "w": trend_w, "net": round(trend_net, 2),
                           "wr": round(100.0*trend_w/trend_n, 1) if trend_n else 0.0},
        })

    # Filter out blacklisted strategies (live kill switch)
    if blacklist:
        results = [r for r in results if r["label"] not in blacklist]
        log.info("  Blacklist active: filtered out %s", blacklist)

    # Sort by simulated net PnL descending. Keep a WR>=46% sanity floor (pure-noise
    # cutoff) but the primary ranking is now "which strategy actually makes money
    # in the sim" — because a 55% WR at cheap asks beats a 70% WR at expensive asks.
    results = [r for r in results if r["wr"] >= 46.0]
    results.sort(key=lambda x: x.get("net", 0), reverse=True)

    # Log top 15
    log.info("\n  TOP 15 STRATEGIES [%s] (last %.0fh):", timeframe, num_days * 24)
    log.info("  %-35s %6s %6s %6s %8s %6s", "Strategy", "WR", "Trades", "Tr/D", "$Final", "MDD")
    log.info("  " + "-" * 75)
    for r in results[:15]:
        mk = "***" if r.get("net", 0) > 0 and r["trades"] >= MIN_TRADES else "   "
        log.info("  %s %-32s %5.1f%% %6d %5.1f  $%6.2f %5.1f%% net=$%+.2f",
                 mk, r["label"], r["wr"], r["trades"], r["tpd"], r["bank"], r["mdd"], r.get("net", 0))

    return results


# Lookback windows tried on every calibration — engine auto-elects the best per TF.
# Shorter window catches regime shifts faster; longer window has more sample confidence.
# The winner is the one whose best strategy scores highest on: net × log(trades+2).
#
# Windows are Fibonacci-spaced in DAYS and timeframe-specific. The floor is set so
# every window clears warmup (30 bars) + MIN_TRADES=30 even after cooldown spacing:
#   1h:   3d = 72 bars,  enough for ~7 post-warmup trades at cooldown=6
#   15m:  1d = 96 bars,  enough for ~11 post-warmup trades at cooldown=6
# Shorter ladders than this are degenerate — the sim filters them out and the
# calibrator ends up running on one window instead of many. Don't go below these.
LOOKBACK_WINDOWS_5M  = [0.25, 0.5, 1.0, 3.0]    # 6h, 12h, 24h, 3d → 72, 144, 288, 864 bars
LOOKBACK_WINDOWS_15M = [1.0, 3.0, 5.0, 8.0]     # Fib days: 96, 288, 480, 768 bars
LOOKBACK_WINDOWS_1H  = [3.0, 5.0, 8.0, 13.0]    # Fib days: 72, 120, 192, 312 bars

def _windows_for(tf):
    if tf == "1h":  return LOOKBACK_WINDOWS_1H
    if tf == "5m":  return LOOKBACK_WINDOWS_5M
    return LOOKBACK_WINDOWS_15M

# Back-compat alias — anything that imported the old name still works (defaults to 15m ladder).
LOOKBACK_WINDOWS = LOOKBACK_WINDOWS_15M


def _validate_on_7d(strategy: dict, timeframe: str, blacklist=None):
    """
    Validate an elected strategy against 7 days of data.
    Returns True if 7-day WR >= 55% (profitable + margin for entry cost).
    This catches data-snooped strategies that overfit a short calibration window
    but fail on a longer history.
    """
    if not strategy:
        return False
    combo = strategy["signals"]
    label = strategy["label"]
    log.info("  [VALIDATE] Testing %s on 7 days of %s data...", label, timeframe)
    results = calibrate(num_days=7, timeframe=timeframe, blacklist=blacklist)
    for r in results:
        if r["signals"] == combo:
            log.info("  [VALIDATE] %s 7d: WR=%.1f%% trades=%d net=$%.2f",
                     label, r["wr"], r["trades"], r.get("net", 0))
            return r["wr"] >= 55.0 and r.get("net", 0) >= 0
    log.warning("  [VALIDATE] %s not found in 7d results (no trades?)", label)
    return False


def _elect_best(results_by_window: dict, min_trades: int, min_wr: float):
    """
    Given calibration results from multiple lookback windows, elect the single
    best (strategy, window) pair per timeframe.

    Scoring: net_PnL × log2(trades + 2) / mdd_factor
      — rewards strategies that actually make money (not just high WR)
      — log(trades) penalises tiny sample sizes so a lucky 2-trade run can't win
      — mdd_factor penalises high-drawdown strategies
      — a strategy with 55% WR buying cheap beats 70% WR buying expensive
        because only the first one shows positive net in the sim

    Returns (best_strategy_dict | None, winning_num_days, all_candidates_list)
    """
    best_strat   = None
    best_score   = -1e18
    # Seed with the smallest window actually present in results (falls back to 15m ladder)
    best_days    = min(results_by_window.keys()) if results_by_window else LOOKBACK_WINDOWS_15M[0]
    all_valid    = []

    for nd, results in results_by_window.items():
        for r in results:
            if r["trades"] < min_trades or r["wr"] < min_wr:
                continue
            if r.get("net", 0) <= 0:
                continue   # simulation lost money or broke even — skip
            # MDD penalty: divide by (1 + mdd/100) so 20% MDD = 16.7% penalty.
            mdd_factor = 1.0 + r.get("mdd", 0) / 100.0
            # Score by realized net PnL (from _backtest_combo_pnl simulation),
            # confidence-weighted by log(trades) and drawdown-penalised.
            score = r["net"] * math.log2(r["trades"] + 2) / mdd_factor
            r["_score"] = round(score, 2)
            r["_window"] = nd
            all_valid.append(r)
            if score > best_score:
                best_score = score
                best_strat = r
                best_days  = nd

    all_valid.sort(key=lambda x: x["_score"], reverse=True)
    return best_strat, best_days, all_valid


def _rank_by_cell(results_by_window, cell_key, min_n, tf, regime_name):
    """Phase 6-8 generalization of the chop-specialist ranker.

    Scans every combo across every window, keeps only those whose *cell* PnL is
    positive with ≥min_n trades, scores = cell_net × log2(cell_n+2), dedups by
    label, returns the top candidate (or None) and logs the top 3.

    cell_key: one of "chop_cell", "mid_cell", "trend_cell" — must already have
    been populated by _backtest_combo_pnl with the {n, w, net, wr} shape.
    """
    candidates = []
    for nd_key, res in results_by_window.items():
        for r in res:
            cc = r.get(cell_key) or {}
            cn = cc.get("n", 0)
            cnet = cc.get("net", 0.0)
            if cn < min_n or cnet <= 0:
                continue
            cw = cc.get("w", 0)
            cwr = (cw / cn * 100.0) if cn else 0.0
            score = cnet * math.log2(cn + 2)
            candidates.append({
                **{k: r[k] for k in ("signals", "label", "wr", "trades", "net",
                                     "mdd", "chop_cell", "mid_cell", "trend_cell")
                   if k in r},
                "_window": nd_key,
                "_cell_score": round(score, 2),
                "_cell_n": cn, "_cell_wr": round(cwr, 1),
                "_cell_net": round(cnet, 2),
                "_regime": regime_name,
            })
    # Dedup by label, keeping best score per label
    seen_best = {}
    for cand in candidates:
        lbl = cand["label"]
        if lbl not in seen_best or cand["_cell_score"] > seen_best[lbl]["_cell_score"]:
            seen_best[lbl] = cand
    ranked = sorted(seen_best.values(), key=lambda x: x["_cell_score"], reverse=True)

    if ranked:
        top = ranked[0]
        log.info("[%s] ✦ %s-SPECIALIST: %s  n=%d  WR=%.1f%%  net=$%+.2f  window=%.0fd",
                 tf, regime_name.upper(), top["label"], top["_cell_n"],
                 top["_cell_wr"], top["_cell_net"], top["_window"])
        log.info("[%s]   TOP 3 %s-specialists (cell only, n≥%d):", tf, regime_name, min_n)
        for i, cand in enumerate(ranked[:3], 1):
            log.info("[%s]     %d. %-35s  n=%d wr=%.1f%% net=$%+.2f  "
                     "(global net=$%+.2f on %d trades)",
                     tf, i, cand["label"][:35], cand["_cell_n"], cand["_cell_wr"],
                     cand["_cell_net"], cand.get("net", 0), cand.get("trades", 0))
        return top
    else:
        log.info("[%s] ✦ %s-SPECIALIST: none met criteria (need n≥%d, net>0)",
                 tf, regime_name.upper(), min_n)
        return None


def get_best_strategies(num_days=None, min_trades=30, min_wr=52.0, blacklist=None):
    """
    Returns the best strategy PER TIMEFRAME (15m, 1h), auto-selecting the
    optimal lookback window (12h vs 24h) for each timeframe independently.

    Both windows are always calibrated; the winner is the one whose top
    strategy has the highest WR × log(trades) score — high accuracy with
    enough sample size beats high accuracy on 2 trades.

    Returns (strategies, snipers) dicts keyed by TF.
    Each strategy dict has an extra "_window" key showing which lookback won.
    """
    # Check cache
    try:
        if CACHE_FILE.exists():
            cache = json.loads(CACHE_FILE.read_text())
            age = time.time() - cache.get("timestamp", 0)
            if age < CALIBRATION_INTERVAL:
                strategies = cache.get("strategies")
                cached_snipers = cache.get("snipers", {})
                if strategies:
                    for tf, s in strategies.items():
                        win_h = f"{s['_window']:.0f}d" if s and "_window" in s else "?"
                        if s:
                            log.info("Using cached [%s] primary (age: %.0f min, window=%s): %s (WR=%.1f%%, %.1f tr/d)",
                                     tf, age/60, win_h, s["label"], s["wr"], s["tpd"])
                        else:
                            log.info("Using cached [%s] primary (age: %.0f min): None", tf, age/60)
                    for tf, s in cached_snipers.items():
                        if s:
                            win_h = f"{s['_window']:.0f}d" if "_window" in s else "?"
                            log.info("Using cached [%s] sniper (age: %.0f min, window=%s): %s (WR=%.1f%%, %.1f tr/d)",
                                     tf, age/60, win_h, s["label"], s["wr"], s["tpd"])
                    # Phase 6-8: tri-regime specialists (chop/mid/trend).
                    # Supports both new cache shape (regime_specialists = {tf: {regime: spec}})
                    # and legacy shape (chop_specialists = {tf: spec}) for graceful upgrade.
                    cached_regime = cache.get("regime_specialists") or {}
                    if not cached_regime and cache.get("chop_specialists"):
                        cached_regime = {tf: {"chop": s, "mid": None, "trend": None}
                                         for tf, s in cache.get("chop_specialists", {}).items()}
                    for tf, regmap in cached_regime.items():
                        for regime, s in (regmap or {}).items():
                            if s:
                                log.info("Using cached [%s] %s-specialist: %s  n=%d WR=%.1f%% net=$%+.2f",
                                         tf, regime, s["label"], s.get("_cell_n", s.get("_chop_n", 0)),
                                         s.get("_cell_wr", s.get("_chop_wr", 0.0)),
                                         s.get("_cell_net", s.get("_chop_net", 0.0)))
                    return strategies, cached_snipers, cached_regime
    except Exception as e:
        log.warning("Cache read error: %s", e)

    strategies         = {}
    snipers            = {}
    # Phase 6-8: regime specialists — {tf: {"chop": {...}, "mid": {...}, "trend": {...}}}
    regime_specialists = {}
    all_tf_data        = {}   # for cache storage

    for tf in TIMEFRAMES:
        windows = _windows_for(tf)
        log.info("━━━ AUTO-CALIBRATING [%s]: trying windows %s ━━━",
                 tf, [f"{w:.0f}d" for w in windows])

        # Min trades per TF — scale with the shorter window so we still get data
        tf_min = {"5m":  max(20, int(min_trades * 0.40)),
                  "15m": max(12, int(min_trades * 0.25)),
                  "1h":  max(5, int(min_trades * 0.15))}.get(tf, 12)

        # Run calibration for every window
        results_by_window = {}
        for nd in windows:
            results = calibrate(nd, timeframe=tf, blacklist=blacklist)
            results_by_window[nd] = results

        all_tf_data[tf] = {nd: r[:20] for nd, r in results_by_window.items()}

        # ── Elect best primary strategy ───────────────────────────────────────
        best, best_days, all_valid = _elect_best(results_by_window, tf_min, min_wr)

        if not best:
            log.warning("[%s] No strategy met criteria across any window — trying relaxed WR≥46%%", tf)
            # Relaxed fallback: any window, WR≥46, at least 3 trades
            for nd, results in results_by_window.items():
                for r in results:
                    if r["wr"] >= 46 and r["trades"] >= 3:
                        score = r["wr"] * math.log2(r["trades"] + 2)
                        r["_score"] = round(score, 2)
                        r["_window"] = nd
                        if score > (best["_score"] if best else -1):
                            best = r
                            best_days = nd
            if best:
                log.info("[%s] FALLBACK: %s (WR=%.1f%%, %d trades, window=%.0fd)",
                         tf, best["label"], best["wr"], best["trades"], best_days)
        else:
            log.info("[%s] ✓ ELECTED: %s  WR=%.1f%%  trades=%d  window=%.0fd  score=%.1f",
                     tf, best["label"], best["wr"], best["trades"], best_days, best["_score"])
            # Log the runner-up so we can see what was beat
            if len(all_valid) > 1:
                runner = all_valid[1]
                log.info("[%s]   runner-up: %s  WR=%.1f%%  trades=%d  window=%.0fd  score=%.1f",
                         tf, runner["label"], runner["wr"], runner["trades"],
                         runner["_window"], runner["_score"])

        # ── 7-day validation: reject data-snooped strategies ──────────────
        if best and not _validate_on_7d(best, tf, blacklist=blacklist):
            log.warning("[%s] ✗ 7d validation FAILED for %s — trying runner-up", tf, best["label"])
            replaced = False
            for runner in all_valid[1:]:
                if _validate_on_7d(runner, tf, blacklist=blacklist):
                    log.info("[%s] ✓ Runner-up %s passed 7d validation", tf, runner["label"])
                    best = runner
                    replaced = True
                    break
            if not replaced:
                log.warning("[%s] No strategy passed 7d validation — keeping original %s with caution",
                            tf, best["label"] if best else "none")

        strategies[tf] = best

        # ── Sniper: best strategy DIFFERENT from primary, WR ≥ 65% ─────────
        # Exclude signal subsets of the primary — a singleton that is a component
        # of the primary combo would intercept the primary in the bot's sniper-first
        # loop, making the higher-WR composite unreachable.
        primary_sigs = set(best["signals"]) if best else set()
        sniper = None
        for cand in all_valid:
            cand_sigs = set(cand["signals"])
            if (cand["wr"] >= 65.0
                    and cand["label"] != (best["label"] if best else "")
                    and not cand_sigs < primary_sigs   # not a proper subset of primary
                    and cand is not sniper):
                # Validate sniper on 7d data too — 0W/3L snipers destroy WR
                if _validate_on_7d(cand, tf, blacklist=blacklist):
                    sniper = cand
                    break
                else:
                    log.warning("[%s] Sniper candidate %s failed 7d validation — skipping",
                                tf, cand["label"])

        # ── Subset-swap: if primary is a superset of sniper, swap roles ──────
        # Correct architecture: high-WR combo → sniper (less frequent, +2 conf boost)
        #                       lower-WR singleton → primary (workhorse, fires often)
        # Without this swap the singleton sniper always intercepts, leaving the
        # high-WR composite permanently unreachable.
        if best and sniper:
            best_sigs   = set(best["signals"])
            sniper_sigs = set(sniper["signals"])
            if sniper_sigs < best_sigs:   # sniper is a proper subset of primary
                log.info("[%s] Subset-swap: %s→primary, %s→sniper (composite is high-WR sniper)",
                         tf, sniper["label"], best["label"])
                best, sniper = sniper, best
                strategies[tf] = best   # update elected primary

        snipers[tf] = sniper
        if sniper:
            # Phase 7: tag sniper with its dominant regime cell so the live router
            # can gate sniper fires to the regime where its edge was actually earned.
            _sc = sniper.get("chop_cell")  or {"n": 0}
            _sm = sniper.get("mid_cell")   or {"n": 0}
            _st = sniper.get("trend_cell") or {"n": 0}
            _cells = {"chop": _sc.get("n", 0), "mid": _sm.get("n", 0), "trend": _st.get("n", 0)}
            _total_cells = sum(_cells.values())
            _dom = max(_cells, key=_cells.get) if _total_cells > 0 else "any"
            # If the dominant cell is <60% of total the edge is diffuse — treat as "any"
            if _total_cells > 0 and _cells[_dom] / _total_cells < 0.60:
                _dom = "any"
            sniper["_dominant_regime"] = _dom
            log.info("[%s] ✓ SNIPER: %s  WR=%.1f%%  trades=%d  window=%.0fd  dom=%s  (cells chop=%d mid=%d trend=%d)",
                     tf, sniper["label"], sniper["wr"], sniper["trades"],
                     sniper["_window"], _dom, _cells["chop"], _cells["mid"], _cells["trend"])

        # ── Phase 6-8: Tri-regime specialist ranking ─────────────────────────
        # For each regime cell (chop/mid/trend) rank all candidates purely on
        # that cell's PnL. Surfaces combos whose global score is mediocre but
        # whose cell performance dominates — the exact class the global ranker
        # never picks because it optimizes for global net.
        regime_specialists[tf] = {
            "chop":  _rank_by_cell(results_by_window, "chop_cell",  15, tf, "chop"),
            "mid":   _rank_by_cell(results_by_window, "mid_cell",   15, tf, "mid"),
            "trend": _rank_by_cell(results_by_window, "trend_cell", 20, tf, "trend"),
        }

    # Save cache
    try:
        CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        CACHE_FILE.write_text(json.dumps({
            "timestamp": time.time(),
            "strategies": strategies,
            "snipers": snipers,
            "regime_specialists": regime_specialists,   # phases 6-8: tri-regime
            "all_tf_data": all_tf_data,
            "calibrated_at": datetime.now(timezone.utc).isoformat(),
        }, indent=2))
    except Exception as e:
        log.warning("Cache write error: %s", e)

    return strategies, snipers, regime_specialists


def get_direction_from_strategy(strategy, signals_live):
    """
    Given a strategy dict and live-computed signals dict (signal_name → "BULL"/"BEAR"/None),
    returns ("UP", signal_list) or ("DOWN", signal_list) or (None, []).

    This replaces the old decide_direction() in the bot.
    """
    if not strategy:
        return None, []

    sig_names = strategy["signals"]
    direction = None
    active = []

    for sn in sig_names:
        if sn.startswith("!"):
            # Negation: only satisfied when the underlying signal is silent
            if signals_live.get(sn[1:]) is not None:
                return None, []
            active.append(sn)
            continue
        sv = signals_live.get(sn)
        if sv is None:
            return None, []
        expected = "UP" if sv == "BULL" else "DOWN"
        if direction is None:
            direction = expected
        elif direction != expected:
            return None, []  # conflicting signals
        active.append(sn)

    # "CONFLUENCE" only counts real (non-negation) agreeing signals
    _non_neg = [s for s in active if not s.startswith("!")]
    if direction and len(_non_neg) >= 2:
        active.append("CONFLUENCE")

    return direction, active


# ═══════════════════════════════════════════════════════════════════════════════
# LIVE SIGNAL COMPUTATION (single bar — called by bot each cycle)
# ═══════════════════════════════════════════════════════════════════════════════
def compute_live_signals(o5, h5, l5, c5, v5, bars_per_day=288,
                         btc_c=None, eth_c=None, is_btc=False, oi_c=None):
    """
    Compute all signals and return the LATEST bar's values.
    Returns dict: signal_name → "BULL" / "BEAR" / None

    Cross-asset signals (btc_lead, btc_trend, eth_btc_ratio) only fire when
    reference close series are supplied and is_btc is False. oi_exhaust only
    fires when oi_c is supplied.
    """
    all_sigs = compute_all_signals(
        o5, h5, l5, c5, v5,
        bars_per_day=bars_per_day,
        btc_c=btc_c, eth_c=eth_c, is_btc=is_btc, oi_c=oi_c,
    )
    n = len(c5)
    if n == 0:
        return {sn: None for sn in ALL_SIGNALS}

    live = {}
    for sn in ALL_SIGNALS:
        arr = all_sigs.get(sn, [])
        live[sn] = arr[-1] if len(arr) >= n else None
    return live


# ═══════════════════════════════════════════════════════════════════════════════
# PROBABILITY CALIBRATION (inlined)
# ═══════════════════════════════════════════════════════════════════════════════


try:
    from sklearn.isotonic import IsotonicRegression
    _HAS_SKLEARN = True
except ImportError:
    _HAS_SKLEARN = False

MIN_TRADES_FOR_CAL = 20    # need this many calibrated trades before mapping activates
REFIT_INTERVAL_SEC = 3600  # refit calibrator at most once per hour
_cache = {"calibrator": None, "fit_time": 0.0, "n_trades": 0, "last_signature": None}


def _trade_signature(completed: list) -> tuple:
    """Fingerprint the completed_trades list so we can detect when refitting is needed."""
    if not completed:
        return (0, 0.0)
    return (len(completed), completed[-1].get("id", ""), completed[-1].get("correct", False))


def fit_calibrator(state: dict, force: bool = False):
    """
    Fit an IsotonicRegression on (predicted_p, correct) pairs from completed_trades.
    Returns the fitted model, or None if insufficient data or sklearn unavailable.
    Cached module-level; refits at most once per hour unless force=True or trade set changed.
    """
    if not _HAS_SKLEARN:
        return None

    completed = state.get("completed_trades", [])
    sig = _trade_signature(completed)
    now = time.time()

    # Return cached model if nothing changed and cache is fresh
    if (not force and _cache["calibrator"] is not None
            and sig == _cache["last_signature"]
            and now - _cache["fit_time"] < REFIT_INTERVAL_SEC):
        return _cache["calibrator"]

    # Extract (predicted_p, outcome) pairs with composite weights:
    #   temporal decay  — half-life 30 trades, so recent outcomes matter more
    #   label confidence — Polymarket resolution=1.0, BinanceWindow scaled by move
    #                      size, EntryProxy (sign-only, no magnitude)=0.3
    DECAY_HALFLIFE = 30.0
    raw_pairs = []
    for t in completed:
        p = t.get("predicted_p")
        if p is None:
            continue
        try:
            p_f = float(p)
        except (TypeError, ValueError):
            continue
        if not (0.0 < p_f < 1.0):
            continue
        raw_pairs.append((p_f, 1.0 if t.get("correct") else 0.0, t.get("method", "")))

    if len(raw_pairs) < MIN_TRADES_FOR_CAL:
        _cache.update({"calibrator": None, "fit_time": now,
                       "n_trades": len(raw_pairs), "last_signature": sig})
        return None

    n = len(raw_pairs)
    X = []; y = []; sample_weights = []
    for i, (p_f, outcome, method) in enumerate(raw_pairs):
        age      = n - i - 1                          # 0 = most recent
        decay_w  = 0.5 ** (age / DECAY_HALFLIFE)

        if "Polymarket resolved" in method:
            method_w = 1.0                            # gold label — actual settlement
        elif "BinanceWindow" in method:
            m = re.search(r'move=([+-]?\d+\.?\d*)', method)
            move_pct = abs(float(m.group(1))) if m else 0.0
            method_w = min(1.0, 0.4 + move_pct * 0.5)   # 0%→0.4, ≥1.2%→1.0
        else:                                         # EntryProxy: sign-only, noisiest
            method_w = 0.3

        X.append(p_f)
        y.append(outcome)
        sample_weights.append(decay_w * method_w)

    try:
        model = IsotonicRegression(out_of_bounds="clip", y_min=0.0, y_max=1.0)
        model.fit(X, y, sample_weight=sample_weights)
    except Exception as e:
        log.warning(f"Calibrator fit failed: {e}")
        return None

    _cache.update({"calibrator": model, "fit_time": now,
                   "n_trades": n, "last_signature": sig})

    # Diagnostic: show mapping + effective sample breakdown
    try:
        poly_n  = sum(1 for *_, m in raw_pairs if "Polymarket resolved" in m)
        bwin_n  = sum(1 for *_, m in raw_pairs if "BinanceWindow" in m)
        proxy_n = n - poly_n - bwin_n
        samples = [0.50, 0.55, 0.60, 0.65, 0.70, 0.75]
        mapped  = model.predict(samples)
        mapping_str = " | ".join(f"{s:.2f}→{m:.2f}" for s, m in zip(samples, mapped))
        log.info(f"  [CALIBRATOR] Fit on {n} trades "
                 f"(poly={poly_n} bwin={bwin_n} proxy={proxy_n}, "
                 f"decay+method weighted): {mapping_str}")
    except Exception:
        pass

    return model


def calibrate_probability(raw_p, calibrator) -> float:
    """
    Map a raw backtest win rate (or model probability) through the fitted calibrator.
    Returns raw_p unchanged if calibrator is None (insufficient data or sklearn unavailable).
    Input/output clipped to [0.01, 0.99].
    """
    if raw_p is None:
        return 0.5
    try:
        p = float(raw_p)
    except (TypeError, ValueError):
        return 0.5
    p = max(0.01, min(0.99, p))
    if calibrator is None:
        return p
    try:
        calibrated = float(calibrator.predict([p])[0])
        return max(0.01, min(0.99, calibrated))
    except Exception:
        return p


def calibrator_info(state: dict) -> dict:
    """Return diagnostic info about the current calibrator (for logging)."""
    completed = state.get("completed_trades", [])
    n_eligible = sum(1 for t in completed if t.get("predicted_p") is not None)
    return {
        "active": _cache["calibrator"] is not None,
        "fit_n": _cache["n_trades"],
        "eligible_trades": n_eligible,
        "needs": max(0, MIN_TRADES_FOR_CAL - n_eligible),
        "sklearn_available": _HAS_SKLEARN,
    }

# ENTRY POINT
# ═══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    _LOCK_FILE = Path(SCRIPT_DIR) / "logs" / "agent_updown.lock"
    _LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    _lock_fp = open(_LOCK_FILE, "w")
    try:
        fcntl.flock(_lock_fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        _lock_fp.write(str(os.getpid()))
        _lock_fp.flush()
    except BlockingIOError:
        log.error("agent_updown.py already running (fcntl lock held) — exiting")
        sys.exit(1)

    _PID_FILE = "/tmp/btc_bot_sandbox.pid"
    Path(_PID_FILE).write_text(str(os.getpid()))

    def _cleanup(sig=None, frame=None):
        Path(_PID_FILE).unlink(missing_ok=True)
        try:
            fcntl.flock(_lock_fp.fileno(), fcntl.LOCK_UN)
            _lock_fp.close()
        except Exception:
            pass
        try:
            _LOCK_FILE.unlink(missing_ok=True)
        except Exception:
            pass
        log.info("Bot stopped.")
        sys.exit(0)

    signal.signal(signal.SIGINT,  _cleanup)
    signal.signal(signal.SIGTERM, _cleanup)

    _INTERVAL = 300

    def _secs_until_next_boundary():
        return _INTERVAL - (time.time() % _INTERVAL)

    def _monitor_once():
        state   = load_state()
        pending = [t for t in state.get("pending_outcomes", []) if not t.get("settled")]
        if not pending:
            return
        log.info(f"  [1m monitor] {len(pending)} open position(s) — checking exits")
        if not PRIVATE_KEY or not HAS_CLOB:
            return
        try:
            mc = _get_clob_client()
            check_and_sell(mc, state)
            save_state(state)
        except Exception as _me:
            log.error(f"  [1m monitor] error: {_me}")
            _clob_cache["client"] = None

    log.info("=" * 60)
    log.info("  Polymarket Up/Down Bot — exact window boundaries, zero jitter")
    log.info(f"  PID {os.getpid()} saved to {_PID_FILE}")
    log.info("  Stop with: Ctrl+C  or  kill $(cat /tmp/btc_bot_sandbox.pid)")
    log.info("=" * 60)

    while True:
        _wait    = _secs_until_next_boundary()
        _fire_at = datetime.fromtimestamp(time.time() + _wait).strftime("%H:%M:%S")
        log.info(f"Next fire at {_fire_at} (in {_wait:.1f}s)")

        _deadline = time.time() + _wait
        while time.time() < _deadline:
            _chunk = min(60, max(1, _deadline - time.time()))
            time.sleep(_chunk)
            if time.time() < _deadline:
                try:
                    _monitor_once()
                except Exception as _e:
                    log.error(f"Monitor loop error: {_e}")

        log.info(">>> FIRING <<<")
        _purge_stale_connections()
        try:
            run_once()
        except KeyboardInterrupt:
            _cleanup()
        except Exception as e:
            log.error(f"run_once failed: {e}", exc_info=True)


# ═══════════════════════════════════════════════════════════════════════════════
