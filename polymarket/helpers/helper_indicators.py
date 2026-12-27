"""
helper_indicators.py — HTTP utility, Binance OHLCV/funding/OI fetchers,
and technical indicator computations (CHOP, ATR, SMA, EMA, MACD, HTF trend).

Depends on: helper_config
"""

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import math, time
from statistics import mean

from helpers.helper_config import (
    _SESSION,
    BINANCE_KLINE, BINANCE_FUTURES_KLINE, BINANCE_FUNDING, BINANCE_OI,
    FUNDING_BULLISH_THR, FUNDING_BEARISH_THR,
    CHOP_PERIOD, ATR_PERIOD,
    log,
)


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


# ═══════════════════════════════════════════════════════════════════════════════
# BINANCE CANDLE FETCH
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_ohlcv(symbol: str, interval: str, limit: int) -> tuple[list, list, list, list, list]:
    """Return (opens, highs, lows, closes, volumes) for strategy engine signals."""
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
    """
    Choppiness Index — quantifies how choppy/trending the market is.
      > 61.8 = choppy/ranging  — whipsaw risk, skip trading
      < 38.2 = strong trend    — best conditions for directional trades
      38–62  = transitional

    Formula: 100 × log10( Σ(TR, n) / (HH(n) − LL(n)) ) / log10(n)
    Returns 50.0 (neutral) if not enough data.
    """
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
    """Average True Range as % of price."""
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
    """
    Higher-timeframe trend direction — used in Gate 2.2 to filter 15m trades.

    For a 15m trade → pass 1h closes (are we trading WITH the 1h trend?)

    Three conditions must ALL agree:
      1. Price side of SMA21   — close above = bull, below = bear
      2. SMA21 slope (5-bar)   — SMA21 now vs 5 bars ago
      3. MACD histogram sign   — positive = bull momentum

    If all three agree → BULL or BEAR.
    Any disagreement   → None (mixed/transitioning).
    """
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
    funding = fetch_funding_rate()
    oi      = fetch_open_interest()
    last_oi = state.get("last_oi", 0)
    oi_delta = ((oi - last_oi) / last_oi * 100) if last_oi > 0 else 0.0
    log.info(f"  Funding: {funding:+.6f}  OI: {oi:,.0f} BTC  OI delta: {oi_delta:+.2f}%")
    bias = None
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
# CLUSTER BURST SIGNAL (TOS REPLICATION)
# ═══════════════════════════════════════════════════════════════════════════════

def detect_ma_cluster_burst(opens: list, highs: list, lows: list, closes: list, volumes: list,
                            cluster_threshold=1.5, vol_multiplier=1.2) -> str | None:
    """
    Python implementation of the MA Cluster Burst (Medium Conviction) scanner.
    Returns "BULL" or "BEAR" if a burst is detected on the final candle, else None.
    Requires at least 51 candles to compute 50 SMA.
    """
    if len(closes) < 51:
        return None

    # Compute MAs
    ma8 = sma(closes, 8)
    ma20 = sma(closes, 20)
    ma50 = sma(closes, 50)
    
    if None in (ma8, ma20, ma50):
        return None

    # Compute ATR
    atr20 = compute_atr(highs, lows, closes, 20)
    
    # 1. Clustering
    max_ma = max(ma8, ma20, ma50)
    min_ma = min(ma8, ma20, ma50)
    ma_spread = max_ma - min_ma
    
    is_clustered = False
    if atr20 > 0:
        # compute_atr returns a percentage. We need to convert it back to absolute price to compare with ma_spread.
        # Wait, compute_atr() returns: (atr / closes[-1]) * 100.
        # So absolute ATR = (atr_pct / 100) * closes[-1]
        abs_atr = (atr20 / 100.0) * closes[-1]
        if abs_atr > 0 and (ma_spread / abs_atr) <= cluster_threshold:
            is_clustered = True

    # 2. Trend Alignment
    ma50_prev = sma(closes[:-1], 50)
    slow_up = ma50 >= ma50_prev
    slow_dn = ma50 <= ma50_prev

    # 3. Momentum (MACD 5,35,5)
    hist = macd_histogram(closes, fast=5, slow=35, signal=5)
    if len(hist) < 2:
        return None
    macd_up = hist[-1] > hist[-2]
    macd_dn = hist[-1] < hist[-2]

    # 4. Volume Confirmation
    if len(volumes) < 20:
        return None
    avg_vol = mean(volumes[-20:])
    vol_surge = volumes[-1] >= avg_vol * vol_multiplier

    # 5. Candle Strength
    rng = highs[-1] - lows[-1]
    close_pos = (closes[-1] - lows[-1]) / rng if rng > 0 else 0
    strong_bull = closes[-1] > opens[-1] and close_pos >= 0.60
    strong_bear = closes[-1] < opens[-1] and close_pos <= 0.40

    # 6. Burst Through 20MA
    burst_bull = opens[-1] <= ma20 and closes[-1] > ma20
    burst_bear = opens[-1] >= ma20 and closes[-1] < ma20

    # Final Signals
    bull_setup = (is_clustered and strong_bull and burst_bull and 
                  slow_up and macd_up and vol_surge)
    
    bear_setup = (is_clustered and strong_bear and burst_bear and 
                  slow_dn and macd_dn and vol_surge)

    if bull_setup:
        return "BULL"
    if bear_setup:
        return "BEAR"
        
    return None

