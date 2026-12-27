"""
features.py — 22 signals.

Each signal is a pure function: (ohlcv, context) -> float | str | None.

Design rules:
    - No globals, no side effects (besides reading from feed.py inside compute()).
    - Each signal independently testable.
    - Returns None if data insufficient (caller substitutes neutral value).
    - All numeric signals returned as floats in [-1, 1] or natural units (Z, bps).
    - Categorical signals return string codes.

The 15 (manually picked from v1's high-importance set):
    1.  rsi_div          — RSI bullish/bearish divergence
    2.  macd_div         — MACD histogram divergence
    3.  vwap_fade        — distance from VWAP normalized by ATR
    4.  bb_revert        — Bollinger band reversion signal
    5.  obv_div          — On-balance volume divergence
    6.  cvd_div          — Cumulative volume delta divergence
    7.  book_imbalance   — Binance L2 bid/ask imbalance ratio
    8.  poly_velocity    — Polymarket token price velocity (bps/min)
    9.  smart_money      — top-wallet directional convergence ("BULL"/"BEAR"/None)
   10.  funding_extreme  — funding rate Z-score
   11.  news_blackout    — high-impact news in window (bool→0/1)
   12.  liq_cluster      — liquidation map proximity (stub for now)
   13.  htf_align        — higher-TF EMA-trend agreement
   14.  regime           — flat/chop/mid/trend (categorical)
   15.  time_elapsed_pct — fraction of binary window elapsed

The 7 new signals:
   16.  htf_rsi          — RSI on htf_klines, overbought/oversold signal
   17.  htf_macd         — MACD histogram sign/momentum on htf_klines
   18.  htf_bb_pos       — Bollinger band position on htf_klines
   19.  book_depth_ratio — bid vs ask depth within ±3% of mid (Binance L2)
   20.  book_wall        — largest wall dominance (bid wall vs ask wall)
   21.  poly_implied_p   — Polymarket UP token mid price (crowd P)
   22.  poly_spread_pct  — UP token bid-ask spread as fraction of mid
"""

from __future__ import annotations

import math
import time
from typing import Any

from . import polymarket_feed as feed

FEATURE_NAMES = [
    "rsi_div", "macd_div", "vwap_fade", "bb_revert", "obv_div", "cvd_div",
    "book_imbalance", "poly_velocity", "smart_money", "funding_extreme",
    "news_blackout", "liq_cluster", "htf_align", "regime", "time_elapsed_pct",
    # New signals (16-22)
    "htf_rsi", "htf_macd", "htf_bb_pos", "book_depth_ratio", "book_wall",
    "poly_implied_p", "poly_spread_pct",
    # Tier-1 upgrade signals (23-24)
    "poly_book_imbalance", "rel_strength_btc",
    # Tier-2 microstructure / regime signals (25-28)
    "ofi", "realized_vol", "funding_momentum", "oi_delta",
    # Tier-3 asymmetric-data signals (29-31)
    "spot_perp_basis", "stable_mint_flow", "funding_divergence",
    # Tier-4 pro-trader positioning + forced flow (32-34)
    "top_trader_lsr", "taker_lsr", "liquidation_imbalance",
    # Tier-5 Hyperliquid on-chain perp microstructure (35-38)
    "hl_book_imbalance", "hl_taker_flow", "hl_funding_premium", "hl_oi_velocity",
]


# ─────────────────────────────────────────────────────────────────────────────
# Low-level TA helpers
# ─────────────────────────────────────────────────────────────────────────────
def _ema(values: list[float], period: int) -> list[float]:
    if not values:
        return []
    k = 2 / (period + 1)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def _rsi(closes: list[float], period: int = 14) -> list[float]:
    if len(closes) < period + 1:
        return []
    gains, losses = [], []
    for i in range(1, len(closes)):
        d = closes[i] - closes[i - 1]
        gains.append(max(d, 0))
        losses.append(max(-d, 0))
    avg_g = sum(gains[:period]) / period
    avg_l = sum(losses[:period]) / period
    rsis = []
    for i in range(period, len(gains)):
        avg_g = (avg_g * (period - 1) + gains[i]) / period
        avg_l = (avg_l * (period - 1) + losses[i]) / period
        rs = avg_g / avg_l if avg_l > 1e-12 else 100.0
        rsis.append(100 - (100 / (1 + rs)))
    return rsis


def _macd_hist(closes: list[float], fast: int = 12, slow: int = 26, sig: int = 9) -> list[float]:
    if len(closes) < slow + sig:
        return []
    ema_f = _ema(closes, fast)
    ema_s = _ema(closes, slow)
    macd = [f - s for f, s in zip(ema_f, ema_s)]
    sig_line = _ema(macd, sig)
    return [m - s for m, s in zip(macd, sig_line)]


def _atr(klines: list[dict], period: int = 14) -> float | None:
    if len(klines) < period + 1:
        return None
    trs = []
    for i in range(1, len(klines)):
        h, l, pc = klines[i]["high"], klines[i]["low"], klines[i - 1]["close"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    return sum(trs[-period:]) / period if trs else None


def _stdev(values: list[float]) -> float:
    if len(values) < 2:
        return 0.0
    m = sum(values) / len(values)
    return math.sqrt(sum((v - m) ** 2 for v in values) / len(values))


# ─────────────────────────────────────────────────────────────────────────────
# The 15 signals
# ─────────────────────────────────────────────────────────────────────────────
def rsi_div(klines: list[dict], ctx: dict) -> float | None:
    """+1 bullish div, -1 bearish div, 0 neutral. Compares last two pivot windows."""
    if not klines or len(klines) < 30:
        return None
    closes = [k["close"] for k in klines]
    rsis = _rsi(closes)
    if len(rsis) < 20:
        return None
    win = 10
    p1_low_idx = min(range(len(closes) - 2 * win, len(closes) - win),
                     key=lambda i: closes[i])
    p2_low_idx = min(range(len(closes) - win, len(closes)),
                     key=lambda i: closes[i])
    p1_high_idx = max(range(len(closes) - 2 * win, len(closes) - win),
                      key=lambda i: closes[i])
    p2_high_idx = max(range(len(closes) - win, len(closes)),
                      key=lambda i: closes[i])
    # align rsi index
    rsi_offset = len(closes) - len(rsis)
    # bullish: price LL, RSI HL
    if (closes[p2_low_idx] < closes[p1_low_idx] and
        rsis[p2_low_idx - rsi_offset] > rsis[p1_low_idx - rsi_offset]):
        return 1.0
    # bearish: price HH, RSI LH
    if (closes[p2_high_idx] > closes[p1_high_idx] and
        rsis[p2_high_idx - rsi_offset] < rsis[p1_high_idx - rsi_offset]):
        return -1.0
    return 0.0


def macd_div(klines: list[dict], ctx: dict) -> float | None:
    """MACD-histogram divergence; same logic as rsi_div."""
    if not klines or len(klines) < 50:
        return None
    closes = [k["close"] for k in klines]
    hist = _macd_hist(closes)
    if len(hist) < 20:
        return None
    win = 8
    offset = len(closes) - len(hist)
    p1_low = min(range(len(closes) - 2 * win, len(closes) - win),
                 key=lambda i: closes[i])
    p2_low = min(range(len(closes) - win, len(closes)),
                 key=lambda i: closes[i])
    p1_high = max(range(len(closes) - 2 * win, len(closes) - win),
                  key=lambda i: closes[i])
    p2_high = max(range(len(closes) - win, len(closes)),
                  key=lambda i: closes[i])
    if (closes[p2_low] < closes[p1_low] and
        hist[p2_low - offset] > hist[p1_low - offset]):
        return 1.0
    if (closes[p2_high] > closes[p1_high] and
        hist[p2_high - offset] < hist[p1_high - offset]):
        return -1.0
    return 0.0


def vwap_fade(klines: list[dict], ctx: dict) -> float | None:
    """Distance from session VWAP normalized by ATR. Positive=above VWAP."""
    if not klines or len(klines) < 20:
        return None
    pv = sum((k["high"] + k["low"] + k["close"]) / 3 * k["volume"] for k in klines)
    vol = sum(k["volume"] for k in klines) or 1.0
    vwap = pv / vol
    atr = _atr(klines) or 1.0
    last = klines[-1]["close"]
    return max(-3.0, min(3.0, (last - vwap) / atr))


def bb_revert(klines: list[dict], ctx: dict) -> float | None:
    """Bollinger position. >+1 over upper band, <-1 under lower."""
    if not klines or len(klines) < 25:
        return None
    closes = [k["close"] for k in klines[-20:]]
    mean = sum(closes) / len(closes)
    sd = _stdev(closes)
    if sd < 1e-12:
        return 0.0
    return (klines[-1]["close"] - mean) / (2 * sd)


def obv_div(klines: list[dict], ctx: dict) -> float | None:
    """OBV trend vs price trend divergence."""
    if not klines or len(klines) < 30:
        return None
    obv = [0.0]
    for i in range(1, len(klines)):
        d = klines[i]["close"] - klines[i - 1]["close"]
        sign = 1 if d > 0 else (-1 if d < 0 else 0)
        obv.append(obv[-1] + sign * klines[i]["volume"])
    win = 15
    price_slope = klines[-1]["close"] - klines[-win]["close"]
    obv_slope = obv[-1] - obv[-win]
    if price_slope > 0 and obv_slope < 0:
        return -1.0  # bearish div
    if price_slope < 0 and obv_slope > 0:
        return 1.0  # bullish div
    return 0.0


def cvd_div(klines: list[dict], ctx: dict) -> float | None:
    """Cumulative volume delta divergence (uses taker_buy_volume)."""
    if not klines or len(klines) < 30:
        return None
    cvd = [0.0]
    for k in klines[1:]:
        buy = k.get("taker_buy_volume", k["volume"] / 2)
        sell = k["volume"] - buy
        cvd.append(cvd[-1] + buy - sell)
    win = 15
    price_slope = klines[-1]["close"] - klines[-win]["close"]
    cvd_slope = cvd[-1] - cvd[-win]
    if price_slope > 0 and cvd_slope < 0:
        return -1.0
    if price_slope < 0 and cvd_slope > 0:
        return 1.0
    return 0.0


def book_imbalance(klines: list[dict], ctx: dict) -> float | None:
    """Top-N Binance L2 bid/ask volume imbalance. Range [-1, 1]."""
    symbol = ctx.get("binance_symbol")
    if not symbol:
        return None
    book = ctx.get("binance_book") or feed.fetch_binance_book(symbol, depth=20)
    if not book:
        return None
    bid_vol = sum(q for _, q in book["bids"][:10])
    ask_vol = sum(q for _, q in book["asks"][:10])
    tot = bid_vol + ask_vol
    if tot < 1e-9:
        return 0.0
    return (bid_vol - ask_vol) / tot


def poly_velocity(klines: list[dict], ctx: dict) -> float | None:
    """Polymarket token price velocity in bps/minute over last 5 min."""
    token_id = ctx.get("up_token_id")
    if not token_id:
        return None
    # one-shot: we only have spot. For proper velocity, caller should store recent.
    # Stub uses the cached prev if available in ctx; else 0.
    cur = feed.fetch_polymarket_price(token_id)
    if cur is None:
        return None
    prev = ctx.get("poly_price_prev")
    prev_ts = ctx.get("poly_price_prev_ts", 0)
    now = int(time.time())
    if prev is None or prev_ts <= 0 or now <= prev_ts:
        return 0.0
    dt_min = max((now - prev_ts) / 60.0, 1e-3)
    return (cur - prev) / max(prev, 1e-6) * 10000 / dt_min


def smart_money(klines: list[dict], ctx: dict) -> str | None:
    """
    Whale flow signal from Polymarket data-api trades (primary source).
    Falls back to copytrade DB if condition_id unavailable.
    Returns 'BULL', 'BEAR', or None.

    Primary path: fetch recent market trades, find trades >= $1000 notional,
    compute directional bias toward UP vs DOWN outcome. Threshold: |net_flow| > 0.30.
    """
    # Primary: Polymarket whale flow via data-api
    condition_id = ctx.get("condition_id")
    if condition_id:
        try:
            from . import polymarket_whale_tracker as wt
            direction, _strength = wt.whale_signal(condition_id)
            if direction:
                return direction
        except Exception:
            pass  # fall through to copytrade

    # Fallback: copytrade DB (legacy)
    db_path = ctx.get("copytrade_db_path")
    asset = ctx.get("asset")
    if not db_path or not asset:
        return None
    try:
        import sqlite3
        from pathlib import Path
        if not Path(db_path).exists():
            return None
        cx = sqlite3.connect(db_path, timeout=2.0)
        cx.row_factory = sqlite3.Row
        now = int(time.time())
        rows = cx.execute(
            """SELECT side, COUNT(*) as n FROM trades
               WHERE asset = ? AND ts > ?
               GROUP BY side""",
            (asset, now - 3600),
        ).fetchall()
        cx.close()
        if not rows:
            return None
        counts = {r["side"]: r["n"] for r in rows}
        buys = counts.get("BUY", 0) + counts.get("UP", 0)
        sells = counts.get("SELL", 0) + counts.get("DOWN", 0)
        if buys > sells * 2 and buys >= 3:
            return "BULL"
        if sells > buys * 2 and sells >= 3:
            return "BEAR"
        return None
    except Exception:
        return None


def funding_extreme(klines: list[dict], ctx: dict) -> float | None:
    """Funding rate Z-score vs typical (~0.0001). Range clipped to [-5, 5]."""
    symbol = ctx.get("binance_symbol")
    if not symbol:
        return None
    rate = feed.fetch_funding_rate(symbol)
    if rate is None:
        return None
    # crude Z: typical SD ~0.0003 for crypto perps
    z = rate / 0.0003
    return max(-5.0, min(5.0, z))


def news_blackout(klines: list[dict], ctx: dict) -> float | None:
    """
    1.0 if a HIGH-impact news event is imminent, else 0.0.

    TODO: re-implement using local Qwen as background scraper.
    Currently returns 0 always — feature reserved for future use.
    """
    return 0.0


def liq_cluster(klines: list[dict], ctx: dict) -> float | None:
    """Liquidation-magnet proxy via swing high/low proximity.
    +1 = price hugging recent swing high (short-side stop cluster overhead).
    -1 = price hugging recent swing low (long-side stop cluster underneath).
    XGB learns which sign predicts direction.
    Exclude current bar so we measure structure, not the active move.
    """
    if not klines or len(klines) < 30:
        return None
    atr = _atr(klines, 14)
    if atr is None or atr < 1e-9:
        return 0.0
    last = klines[-1]["close"]
    recent = klines[-50:-1] if len(klines) > 50 else klines[:-1]
    if not recent:
        return 0.0
    swing_high = max(k["high"] for k in recent)
    swing_low = min(k["low"] for k in recent)
    dist_high = max(0.0, (swing_high - last)) / atr
    dist_low = max(0.0, (last - swing_low)) / atr
    tot = dist_high + dist_low
    if tot < 1e-9:
        return 0.0
    # +1 if very close to swing high, -1 if very close to swing low
    return (dist_low - dist_high) / tot


def poly_book_imbalance(klines: list[dict], ctx: dict) -> float | None:
    """Polymarket UP token bid vs ask depth imbalance (top 5 levels).
    Range [-1, 1]. Positive = bid-heavy (crowd buying UP), negative = ask-heavy.
    Direct measure of crowd flow into the binary contract."""
    token_id = ctx.get("up_token_id")
    if not token_id:
        return None
    book = ctx.get("poly_book") or feed.fetch_polymarket_book(token_id)
    if not book:
        return None
    bids = book.get("bids", [])
    asks = book.get("asks", [])
    bid_qty = sum(q for _, q in bids[:5])
    ask_qty = sum(q for _, q in asks[:5])
    tot = bid_qty + ask_qty
    if tot < 1e-9:
        return 0.0
    return (bid_qty - ask_qty) / tot


def ofi(klines: list[dict], ctx: dict) -> float | None:
    """Order Flow Imbalance: signed taker-buy minus taker-sell volume,
    normalized as Z-score across recent bars.
    +1.5 = unusually buy-heavy, -1.5 = unusually sell-heavy. Range ~[-3, 3]."""
    if not klines or len(klines) < 20:
        return None
    signed = []
    for k in klines[-30:]:
        vol = k.get("volume", 0.0) or 0.0
        if vol <= 0:
            signed.append(0.0)
            continue
        buy = k.get("taker_buy_volume", vol / 2.0)
        sell = vol - buy
        signed.append((buy - sell) / vol)  # range [-1, 1] per bar
    if len(signed) < 5:
        return None
    mean = sum(signed[:-1]) / max(len(signed) - 1, 1)
    sd = _stdev(signed[:-1])
    if sd < 1e-9:
        return 0.0
    z = (signed[-1] - mean) / sd
    return max(-3.0, min(3.0, z))


def realized_vol(klines: list[dict], ctx: dict) -> float | None:
    """Parkinson realized volatility over last 20 bars.
    σ_P = sqrt(sum(ln(H/L)^2) / (4*ln(2)*N))
    Returned scaled by 100 so typical 15m crypto vol ~ 0.5-2.0. Range clipped [0, 5]."""
    if not klines or len(klines) < 20:
        return None
    vals = []
    for k in klines[-20:]:
        h = k.get("high", 0.0)
        l = k.get("low", 0.0)
        if h > 0 and l > 0 and h > l:
            vals.append(math.log(h / l) ** 2)
    if not vals:
        return 0.0
    sigma = math.sqrt(sum(vals) / (4.0 * math.log(2) * len(vals)))
    return min(5.0, sigma * 100.0)


def funding_momentum(klines: list[dict], ctx: dict) -> float | None:
    """Slope of recent funding rates. Positive = funding rising (longs paying more,
    bearish reversal pressure). Negative = funding falling.
    Linear regression slope over last 12 funding readings.
    Scaled so typical move = ±1.0. None if data unavailable."""
    symbol = ctx.get("binance_symbol")
    if not symbol:
        return None
    rates = feed.fetch_funding_history(symbol, limit=12)
    if not rates or len(rates) < 5:
        return None
    n = len(rates)
    xs = list(range(n))
    mx = sum(xs) / n
    my = sum(rates) / n
    num = sum((xs[i] - mx) * (rates[i] - my) for i in range(n))
    den = sum((xs[i] - mx) ** 2 for i in range(n))
    if den < 1e-12:
        return 0.0
    slope = num / den
    # Scale: 0.0001 per cycle = ±1.0
    return max(-3.0, min(3.0, slope / 0.0001))


def oi_delta(klines: list[dict], ctx: dict) -> float | None:
    """Open interest velocity: pct change of recent OI vs N bars ago.
    +0.05 = +5% OI buildup (new positions entering, often pre-move).
    -0.05 = -5% OI unwind (positions closing, often post-move).
    Range clipped to [-1, 1] after scaling ×20 (so 5% = ±1.0)."""
    symbol = ctx.get("binance_symbol")
    if not symbol:
        return None
    ois = feed.fetch_open_interest_hist(symbol, period="5m", limit=12)
    if not ois or len(ois) < 6:
        return None
    base = ois[0]
    last = ois[-1]
    if base <= 0:
        return 0.0
    pct = (last - base) / base
    return max(-1.0, min(1.0, pct * 20.0))


def rel_strength_btc(klines: list[dict], ctx: dict) -> float | None:
    """Asset's 20-bar pct change minus BTC's 20-bar pct change, scaled.
    Positive = asset outperforming BTC (relative strength).
    Identity (asset=BTC) returns 0.0. Range clipped roughly [-1, 1]."""
    if ctx.get("asset") == "BTC":
        return 0.0
    if not klines or len(klines) < 21:
        return None
    btc_klines = ctx.get("btc_klines")
    if not btc_klines or len(btc_klines) < 21:
        return None
    a0 = max(klines[-21]["close"], 1e-9)
    b0 = max(btc_klines[-21]["close"], 1e-9)
    asset_chg = (klines[-1]["close"] - klines[-21]["close"]) / a0
    btc_chg = (btc_klines[-1]["close"] - btc_klines[-21]["close"]) / b0
    diff = asset_chg - btc_chg
    # Scale: 10% relative move = ±1.0
    return max(-1.0, min(1.0, diff * 10.0))


def htf_align(klines: list[dict], ctx: dict) -> float | None:
    """Higher-TF EMA20 trend agreement. +1 same dir, -1 opposite, 0 mixed."""
    htf_klines = ctx.get("htf_klines")
    if not htf_klines or len(htf_klines) < 25:
        return None
    closes = [k["close"] for k in htf_klines]
    ema = _ema(closes, 20)
    if len(ema) < 5:
        return None
    htf_trend = 1 if ema[-1] > ema[-5] else -1
    # local trend
    if not klines or len(klines) < 10:
        return 0.0
    local_closes = [k["close"] for k in klines]
    local_ema = _ema(local_closes, 10)
    local_trend = 1 if local_ema[-1] > local_ema[-3] else -1
    return 1.0 if htf_trend == local_trend else -1.0


def regime(klines: list[dict], ctx: dict) -> str | None:
    """Returns 'flat', 'chop', 'mid', or 'trend' based on ATR / range."""
    if not klines or len(klines) < 30:
        return None
    atr = _atr(klines)
    if atr is None:
        return None
    closes = [k["close"] for k in klines[-20:]]
    rng = max(closes) - min(closes)
    if rng < 1e-9 or atr < 1e-9:
        return "flat"
    ratio = rng / atr
    if ratio < 2.0:
        return "flat"
    if ratio < 4.0:
        return "chop"
    if ratio < 7.0:
        return "mid"
    return "trend"


def time_elapsed_pct(klines: list[dict], ctx: dict) -> float | None:
    """Fraction of the binary market's window that has elapsed [0,1]."""
    start_ts = ctx.get("market_start_ts")
    end_ts = ctx.get("market_end_ts")
    if not start_ts or not end_ts or end_ts <= start_ts:
        return None
    now = int(time.time())
    return max(0.0, min(1.0, (now - start_ts) / (end_ts - start_ts)))


# ─────────────────────────────────────────────────────────────────────────────
# The 7 new signals (16-22)
# ─────────────────────────────────────────────────────────────────────────────
def htf_rsi(klines: list[dict], ctx: dict) -> float | None:
    """
    RSI on htf_klines. RSI > 70 → -1.0 (overbought, fade), RSI < 30 → +1.0
    (oversold, buy), 40-60 → 0.0, linear interpolation between.
    Returns None if htf_klines missing or too short (<30). Clamp to [-1, 1].
    """
    htf_klines = ctx.get("htf_klines")
    if not htf_klines or len(htf_klines) < 30:
        return None
    closes = [k["close"] for k in htf_klines]
    rsis = _rsi(closes)
    if not rsis:
        return None
    r = rsis[-1]
    if r > 70:
        # linear interp from 0 at 70 to -1 at 100+
        val = -((r - 70) / 30.0)
    elif r < 30:
        # linear interp from 0 at 30 to +1 at 0
        val = (30 - r) / 30.0
    elif 40 <= r <= 60:
        val = 0.0
    elif r < 40:
        # linear interp from +1 at 0→30 down to 0 at 40
        val = (40 - r) / 10.0
    else:
        # r > 60 and r <= 70: linear interp from 0 at 60 down to -1 at 70
        val = -((r - 60) / 10.0)
    return max(-1.0, min(1.0, val))


def htf_macd(klines: list[dict], ctx: dict) -> float | None:
    """
    MACD histogram sign/magnitude on htf_klines.
    Returns +1.0 if hist[-1] > 0 and hist[-1] > hist[-3] (rising),
            -1.0 if hist[-1] < 0 and hist[-1] < hist[-3] (falling),
            else 0.0. None if data insufficient.
    """
    htf_klines = ctx.get("htf_klines")
    if not htf_klines or len(htf_klines) < 30:
        return None
    closes = [k["close"] for k in htf_klines]
    hist = _macd_hist(closes)
    if len(hist) < 3:
        return None
    last = hist[-1]
    prev = hist[-3]
    if last > 0 and last > prev:
        return 1.0
    if last < 0 and last < prev:
        return -1.0
    return 0.0


def htf_bb_pos(klines: list[dict], ctx: dict) -> float | None:
    """
    Bollinger band position on htf_klines (last 20 bars).
    Returns (close - mean) / (2 * sd). None if htf_klines missing.
    Clamp to [-3, 3].
    """
    htf_klines = ctx.get("htf_klines")
    if not htf_klines or len(htf_klines) < 20:
        return None
    closes = [k["close"] for k in htf_klines[-20:]]
    mean = sum(closes) / len(closes)
    sd = _stdev(closes)
    if sd < 1e-12:
        return 0.0
    val = (htf_klines[-1]["close"] - mean) / (2 * sd)
    return max(-3.0, min(3.0, val))


def book_depth_ratio(klines: list[dict], ctx: dict) -> float | None:
    """
    Bid vs ask depth within ±3% of mid price from Binance L2 book.
    Mid = avg of best bid and best ask. Sum bid qty for levels in [mid*0.97, mid],
    sum ask qty for levels in [mid, mid*1.03].
    Return (bid_depth - ask_depth) / (bid_depth + ask_depth). Range [-1, 1].
    0 if empty. None if no symbol.
    """
    symbol = ctx.get("binance_symbol")
    if not symbol:
        return None
    book = ctx.get("binance_book") or feed.fetch_binance_book(symbol, depth=50)
    if not book:
        return None
    bids = book.get("bids", [])
    asks = book.get("asks", [])
    if not bids or not asks:
        return 0.0
    best_bid = bids[0][0]
    best_ask = asks[0][0]
    mid = (best_bid + best_ask) / 2.0
    lo = mid * 0.97
    hi = mid * 1.03
    bid_depth = sum(q for p, q in bids if lo <= p <= mid)
    ask_depth = sum(q for p, q in asks if mid <= p <= hi)
    total = bid_depth + ask_depth
    if total < 1e-9:
        return 0.0
    return (bid_depth - ask_depth) / total


def book_wall(klines: list[dict], ctx: dict) -> float | None:
    """
    Detect largest wall in L2 book. A "wall" is a level with qty > 3× average
    qty of all levels on that side. If largest bid wall > largest ask wall → +1.0.
    If largest ask wall > largest bid wall → -1.0. 0.0 if no clear wall.
    None if no symbol.
    """
    symbol = ctx.get("binance_symbol")
    if not symbol:
        return None
    book = ctx.get("binance_book") or feed.fetch_binance_book(symbol, depth=50)
    if not book:
        return None
    bids = book.get("bids", [])
    asks = book.get("asks", [])

    def _largest_wall(levels: list) -> float:
        if not levels:
            return 0.0
        qtys = [q for _, q in levels]
        avg = sum(qtys) / len(qtys)
        threshold = avg * 3.0
        walls = [q for q in qtys if q > threshold]
        return max(walls) if walls else 0.0

    bid_wall = _largest_wall(bids)
    ask_wall = _largest_wall(asks)
    if bid_wall > ask_wall:
        return 1.0
    if ask_wall > bid_wall:
        return -1.0
    return 0.0


def poly_implied_p(klines: list[dict], ctx: dict) -> float | None:
    """
    Polymarket UP token mid price (crowd's P(market resolves Up)).
    Returns raw mid price float [0, 1], None if unavailable.
    """
    token_id = ctx.get("up_token_id")
    if not token_id:
        return None
    return feed.fetch_polymarket_price(token_id)


def poly_spread_pct(klines: list[dict], ctx: dict) -> float | None:
    """
    UP token bid-ask spread as fraction of mid price.
    spread = (ask[0][0] - bid[0][0]) / max(mid, 0.01). Clamp [0, 2].
    None if unavailable.
    """
    token_id = ctx.get("up_token_id")
    if not token_id:
        return None
    book = feed.fetch_polymarket_book(token_id)
    if not book:
        return None
    bids = book.get("bids", [])
    asks = book.get("asks", [])
    if not bids or not asks:
        return None
    best_bid = bids[0][0]
    best_ask = asks[0][0]
    mid = (best_bid + best_ask) / 2.0
    spread = (best_ask - best_bid) / max(mid, 0.01)
    return max(0.0, min(2.0, spread))


# ─────────────────────────────────────────────────────────────────────────────
# Tier-3 asymmetric-data signals (wrappers around polymarket_alt_data)
# ─────────────────────────────────────────────────────────────────────────────
def spot_perp_basis(klines: list[dict], ctx: dict) -> float | None:
    """Binance spot/perp premium %. Mean-revert signal for positioning extremes."""
    sym = ctx.get("binance_symbol")
    if not sym:
        return None
    try:
        from . import polymarket_alt_data as alt
        return alt.spot_perp_basis(sym)
    except Exception:
        return None


def stable_mint_flow(klines: list[dict], ctx: dict) -> float | None:
    """Net USDC+USDT mint-burn 24h pct change. Leading indicator for crypto inflows."""
    try:
        from . import polymarket_alt_data as alt
        return alt.stable_mint_flow()
    except Exception:
        return None


def funding_divergence(klines: list[dict], ctx: dict) -> float | None:
    """Cross-exchange funding spread Z-score. Positioning imbalance signal."""
    sym = ctx.get("binance_symbol")
    if not sym:
        return None
    try:
        from . import polymarket_alt_data as alt
        return alt.funding_divergence(sym)
    except Exception:
        return None


def top_trader_lsr(klines: list[dict], ctx: dict) -> float | None:
    """Top trader long/short position ratio Z-score (smart-money proxy)."""
    sym = ctx.get("binance_symbol")
    if not sym:
        return None
    try:
        from . import polymarket_alt_data as alt
        return alt.top_trader_lsr(sym, period=ctx.get("tf", "15m"))
    except Exception:
        return None


def taker_lsr(klines: list[dict], ctx: dict) -> float | None:
    """Taker buy/sell volume ratio Z-score (aggressive flow direction)."""
    sym = ctx.get("binance_symbol")
    if not sym:
        return None
    try:
        from . import polymarket_alt_data as alt
        return alt.taker_lsr(sym, period=ctx.get("tf", "15m"))
    except Exception:
        return None


def liquidation_imbalance(klines: list[dict], ctx: dict) -> float | None:
    """Net liquidation imbalance (long vs short forced flow). Cascade signal."""
    sym = ctx.get("binance_symbol")
    if not sym:
        return None
    try:
        from . import polymarket_alt_data as alt
        return alt.liquidation_imbalance(sym)
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Tier-5: Hyperliquid on-chain perp microstructure (free, leads broader market)
# ─────────────────────────────────────────────────────────────────────────────
def hl_book_imbalance(klines: list[dict], ctx: dict) -> float | None:
    """Hyperliquid L2 depth imbalance. Pro-venue order-book pressure."""
    asset = ctx.get("asset")
    if not asset:
        return None
    try:
        from . import polymarket_hyperliquid as hl
        return hl.hl_book_imbalance(asset)
    except Exception:
        return None


def hl_taker_flow(klines: list[dict], ctx: dict) -> float | None:
    """Hyperliquid recent-trades taker imbalance. Aggressive flow on pro venue."""
    asset = ctx.get("asset")
    if not asset:
        return None
    try:
        from . import polymarket_hyperliquid as hl
        return hl.hl_taker_flow(asset)
    except Exception:
        return None


def hl_funding_premium(klines: list[dict], ctx: dict) -> float | None:
    """Hyperliquid funding + premium combined. Perp-vs-spot pressure."""
    asset = ctx.get("asset")
    if not asset:
        return None
    try:
        from . import polymarket_hyperliquid as hl
        return hl.hl_funding_premium(asset)
    except Exception:
        return None


def hl_oi_velocity(klines: list[dict], ctx: dict) -> float | None:
    """Hyperliquid open-interest velocity. Position buildup → trend signal."""
    asset = ctx.get("asset")
    if not asset:
        return None
    try:
        from . import polymarket_hyperliquid as hl
        return hl.hl_oi_velocity(asset)
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Compute all 38 signals
# ─────────────────────────────────────────────────────────────────────────────
SIGNAL_FNS = {
    "rsi_div": rsi_div,
    "macd_div": macd_div,
    "vwap_fade": vwap_fade,
    "bb_revert": bb_revert,
    "obv_div": obv_div,
    "cvd_div": cvd_div,
    "book_imbalance": book_imbalance,
    "poly_velocity": poly_velocity,
    "smart_money": smart_money,
    "funding_extreme": funding_extreme,
    "news_blackout": news_blackout,
    "liq_cluster": liq_cluster,
    "htf_align": htf_align,
    "regime": regime,
    "time_elapsed_pct": time_elapsed_pct,
    # New signals (16-22)
    "htf_rsi": htf_rsi,
    "htf_macd": htf_macd,
    "htf_bb_pos": htf_bb_pos,
    "book_depth_ratio": book_depth_ratio,
    "book_wall": book_wall,
    "poly_implied_p": poly_implied_p,
    "poly_spread_pct": poly_spread_pct,
    # Tier-1 upgrade signals (23-24)
    "poly_book_imbalance": poly_book_imbalance,
    "rel_strength_btc": rel_strength_btc,
    # Tier-2 microstructure / regime signals (25-28)
    "ofi": ofi,
    "realized_vol": realized_vol,
    "funding_momentum": funding_momentum,
    "oi_delta": oi_delta,
    # Tier-3 asymmetric-data signals (29-31)
    "spot_perp_basis": spot_perp_basis,
    "stable_mint_flow": stable_mint_flow,
    "funding_divergence": funding_divergence,
    # Tier-4 pro-trader positioning + forced flow (32-34)
    "top_trader_lsr": top_trader_lsr,
    "taker_lsr": taker_lsr,
    "liquidation_imbalance": liquidation_imbalance,
    # Tier-5 Hyperliquid on-chain perp microstructure (35-38)
    "hl_book_imbalance": hl_book_imbalance,
    "hl_taker_flow": hl_taker_flow,
    "hl_funding_premium": hl_funding_premium,
    "hl_oi_velocity": hl_oi_velocity,
}


def compute_all(klines: list[dict], ctx: dict) -> dict:
    """Run all 24 signals. Returns {name: value} with None for failed."""
    # Enrich ctx with shared pre-fetches to avoid duplicate API calls.
    # book_imbalance, book_depth_ratio, and book_wall all need the Binance L2 book;
    # fetch it once here (depth=50 satisfies all three callers).
    extra: dict = {}
    if ctx.get("binance_symbol") and "binance_book" not in ctx:
        try:
            fetched = feed.fetch_binance_book(ctx["binance_symbol"], depth=50)
            if fetched is not None:
                extra["binance_book"] = fetched
        except Exception:
            pass
    # Pre-fetch BTC klines for rel_strength_btc (skip if asset already BTC).
    if ctx.get("asset") != "BTC" and "btc_klines" not in ctx:
        try:
            tf = ctx.get("tf", "15m")
            btc_kl = feed.fetch_binance_klines("BTCUSDT", tf, limit=200)
            if btc_kl is not None:
                extra["btc_klines"] = btc_kl
        except Exception:
            pass
    # Pre-fetch Polymarket UP-token book for poly_book_imbalance / poly_implied_p / poly_spread_pct.
    if ctx.get("up_token_id") and "poly_book" not in ctx:
        try:
            pb = feed.fetch_polymarket_book(ctx["up_token_id"])
            if pb is not None:
                extra["poly_book"] = pb
        except Exception:
            pass
    if extra:
        ctx = {**ctx, **extra}
    out = {}
    for name, fn in SIGNAL_FNS.items():
        try:
            out[name] = fn(klines, ctx)
        except Exception:
            out[name] = None
    return out


def to_model_vector(features: dict, ctx: dict) -> dict:
    """
    Flatten features + context (asset/tf one-hot, hour_utc) into a numeric dict
    that model.predict accepts.

    Categoricals (smart_money, regime) -> numeric encoding.
    None -> 0.0 (neutral).
    """
    vec: dict[str, float] = {}
    for name in FEATURE_NAMES:
        v = features.get(name)
        if name == "smart_money":
            vec[name] = 1.0 if v == "BULL" else (-1.0 if v == "BEAR" else 0.0)
        elif name == "regime":
            for r in ("flat", "chop", "mid", "trend"):
                vec[f"regime_{r}"] = 1.0 if v == r else 0.0
        else:
            try:
                vec[name] = float(v) if v is not None else 0.0
            except Exception:
                vec[name] = 0.0
    # context one-hots
    for a in ("BTC", "ETH", "SOL"):
        vec[f"asset_{a}"] = 1.0 if ctx.get("asset") == a else 0.0
    for t in ("15m", "1h"):
        vec[f"tf_{t}"] = 1.0 if ctx.get("tf") == t else 0.0
    vec["hour_utc"] = float(ctx.get("hour_utc", 0))
    # Apply auto-applied feature drops (auto_apply analyzer decision)
    try:
        from . import polymarket_overrides as ovr
        for fname in ovr.dropped_features():
            if fname in vec:
                vec[fname] = 0.0
    except Exception:
        pass
    return vec
