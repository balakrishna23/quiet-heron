"""
perp_rs.py — Port of the ThinkOrSwim "RS Perfect Long Entry" scanner.

Source script (verbatim, captured from user 2026-05-30):

    input rsMin = 1.5; input adxLength = 14;
    input adxThreshold = 25; input cooldownBars = 3;

    def spy = close("SPY"); def qqq = close("QQQ");
    def rs3 = (close/close[3]-1)*100 - (spy/spy[3]-1)*100/2 - (qqq/qqq[3]-1)*100/2;
    def rs5 = ...; def rs8 = ...;          # same shape, 5/8-bar lookbacks
    def rs8Lead = rs8 > (Highest(rs8,13)+Lowest(rs8,13))/2;
    def ma20 = Average(close,20); def ma200 = Average(close,200);
    def aboveLT = close > ma200 and ma200 > ma200[20];
    def rising = ma20 > ma20[1]; def strong = ma20 > ma20[7];
    def atr20  = Average(TrueRange(...),20);
    def distA  = (close - ma20)/atr20;
    def macdOK = MACD(5,35,5) hist rising + value>0;
    def macroOK= spy > spy_ma20 and spy_ma20 rising;
    def adxOK  = ADX(14) > 25 and DI+ > DI-;
    def nearMA = low <= ma20*1.02 and distA <= 1.5;
    def thrust = close > open and close > high[1];
    def isEntr = !isExt and nearMA and baseQ and thrust and macdOK and adxOK
                 and rs3Up and rs5Up and rs8Up and rs8Imp and rs8Lead
                 + 3-bar cooldown

Output: pure boolean entry scan. **No exits in the original.**

Trading translation:
    isEntr=True   -> ENTER LONG (stop set by exit module, see below)
    no signal     -> FLAT (this scanner is long-only by design)

Exits (added — original script has none — designed for pullback-to-MA entries):
    1. Initial stop = max(low_of_entry_bar, entry - STOP_ATR_MULT*ATR20)
       tight, assumes MA20 pullback holds; designer's intent was perfect entry
       at a pullback bottom.
    2. Breakeven trigger: once price moves +1R, ratchet stop -> entry
    3. MA-trail: once price moves +2R, ratchet stop -> max(stop, MA20)
    4. Profit target: +3R full close (R-multiple, no scale-out for v0)
    5. Regime exit: 2 consecutive bar closes below MA20 -> close
    6. Time-stop: MAX_BARS_HELD without target or regime exit -> close at mid

Macro proxies (HL xyz dex doesn't list SPY/QQQ — use closest available):
    SPY -> xyz:SP500    (S&P 500 oracle perp)
    QQQ -> xyz:XYZ100   (XYZ broad US equity index)
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

log = logging.getLogger("perp_rs")

# ─────────────────────────────────────────────────────────────────────────────
# Original TOS inputs (1:1 with the script)
# ─────────────────────────────────────────────────────────────────────────────
RS_MIN = 1.5
ADX_LEN = 14
ADX_THRESHOLD = 25.0
COOLDOWN_BARS = 3

MA_FAST = 20
MA_SLOW = 200
ATR_LEN = 20
MACD_FAST = 5
MACD_SLOW = 35
MACD_SIG = 5
RS_LOOKBACKS = (3, 5, 8)
RS8_BAND_LEN = 13
DIST_NEAR_MAX = 1.5
DIST_EXT_MAX = 3.0
NEAR_MA_PCT = 1.02

# ─────────────────────────────────────────────────────────────────────────────
# Exit design (mine — original has none)
# ─────────────────────────────────────────────────────────────────────────────
STOP_ATR_MULT = 1.5
BE_TRIGGER_R = 1.0       # +1R → stop to breakeven
MATRAIL_TRIGGER_R = 2.0  # +2R → stop to MA20
PROFIT_R = 3.0
REGIME_EXIT_BARS = 2     # consec closes < MA20 → exit
MAX_BARS_HELD = 50

# Macro proxies on the xyz dex
SPY_PROXY = "SP500"
QQQ_PROXY = "XYZ100"


# ─────────────────────────────────────────────────────────────────────────────
# Primitives
# ─────────────────────────────────────────────────────────────────────────────
def _ema(s: pd.Series, n: int) -> pd.Series:
    return s.ewm(span=n, adjust=False).mean()


def _sma(s: pd.Series, n: int) -> pd.Series:
    return s.rolling(n).mean()


def _true_range(h: pd.Series, c: pd.Series, l: pd.Series) -> pd.Series:
    pc = c.shift(1)
    return pd.concat([h - l, (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1)


def _adx_di(df: pd.DataFrame, n: int = 14) -> tuple[pd.Series, pd.Series, pd.Series]:
    """Standard Wilder ADX, +DI, -DI."""
    h, l, c = df["h"], df["l"], df["c"]
    up = h.diff()
    dn = -l.diff()
    plus_dm = ((up > dn) & (up > 0)).astype(float) * up.clip(lower=0)
    minus_dm = ((dn > up) & (dn > 0)).astype(float) * dn.clip(lower=0)
    tr = _true_range(h, c, l)
    atr = tr.ewm(alpha=1.0 / n, adjust=False).mean()
    plus_di = 100.0 * plus_dm.ewm(alpha=1.0 / n, adjust=False).mean() / atr
    minus_di = 100.0 * minus_dm.ewm(alpha=1.0 / n, adjust=False).mean() / atr
    dx = (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0.0, np.nan) * 100.0
    adx = dx.ewm(alpha=1.0 / n, adjust=False).mean()
    return adx, plus_di, minus_di


def _macd(c: pd.Series, fast: int, slow: int, sig: int) -> tuple[pd.Series, pd.Series]:
    """Returns (value, hist) matching TOS MACD(fast,slow,sig).Value/.Diff."""
    line = _ema(c, fast) - _ema(c, slow)
    signal = _ema(line, sig)
    hist = line - signal
    return line, hist


def _rs_n(c: pd.Series, spy: pd.Series, qqq: pd.Series, n: int) -> pd.Series:
    """TOS: rsN = (c/c[n]-1)*100 - (spy/spy[n]-1)*100/2 - (qqq/qqq[n]-1)*100/2"""
    own = (c / c.shift(n) - 1.0) * 100.0
    s = (spy / spy.shift(n) - 1.0) * 100.0 / 2.0
    q = (qqq / qqq.shift(n) - 1.0) * 100.0 / 2.0
    return (own - s - q).fillna(0.0)


# ─────────────────────────────────────────────────────────────────────────────
# Indicator + signal
# ─────────────────────────────────────────────────────────────────────────────
def compute(df: pd.DataFrame, spy: pd.Series, qqq: pd.Series) -> pd.DataFrame:
    """Add all RS-scanner columns to a ticker DataFrame.

    df: OHLC for the ticker (index = bar ts).
    spy, qqq: close series of the macro proxies, ALIGNED to df's index.
    """
    if df.empty or "c" not in df.columns:
        return df
    df = df.copy()
    c = df["c"].astype(float)

    rs3 = _rs_n(c, spy, qqq, 3)
    rs5 = _rs_n(c, spy, qqq, 5)
    rs8 = _rs_n(c, spy, qqq, 8)
    df["rs3"], df["rs5"], df["rs8"] = rs3, rs5, rs8
    df["rs3Up"] = rs3 >= rs3.shift(1)
    df["rs5Up"] = rs5 >= rs5.shift(1)
    df["rs8Up"] = rs8 >= rs8.shift(1)
    df["rs8Imp"] = rs8 > rs8.shift(3)
    rs8_mid = (rs8.rolling(RS8_BAND_LEN).max() + rs8.rolling(RS8_BAND_LEN).min()) / 2.0
    df["rs8Lead"] = rs8 > rs8_mid

    ma20 = _sma(c, MA_FAST)
    ma200 = _sma(c, MA_SLOW)
    df["ma20"], df["ma200"] = ma20, ma200
    df["aboveLT"] = (c > ma200) & (ma200 > ma200.shift(20))
    df["rising"] = ma20 > ma20.shift(1)
    df["strong"] = ma20 > ma20.shift(7)

    tr = _true_range(df["h"], c, df["l"])
    atr20 = _sma(tr, ATR_LEN)
    df["atr20"] = atr20
    df["distA"] = (c - ma20) / atr20

    line, hist = _macd(c, MACD_FAST, MACD_SLOW, MACD_SIG)
    df["macd_v"], df["macd_h"] = line, hist
    df["macdOK"] = (hist > hist.shift(1)) & (line > 0) & (hist > 0)

    spy_ma20 = _sma(spy, MA_FAST)
    df["macroOK"] = (spy > spy_ma20) & (spy_ma20 > spy_ma20.shift(1))

    adx, plus_di, minus_di = _adx_di(df, ADX_LEN)
    df["adx"], df["plus_di"], df["minus_di"] = adx, plus_di, minus_di
    df["adxOK"] = (adx > ADX_THRESHOLD) & (plus_di > minus_di)

    df["isExt"] = df["distA"] > DIST_EXT_MAX
    df["touchedMA"] = df["l"] <= ma20 * NEAR_MA_PCT
    df["closeNear"] = df["distA"] <= DIST_NEAR_MAX
    df["nearMA"] = df["touchedMA"] & df["closeNear"]
    df["greenCandle"] = c > df["o"]
    df["thrustUp"] = c > df["h"].shift(1)
    df["perfectEntry"] = df["greenCandle"] & df["thrustUp"]

    df["baseQ"] = (df["rising"] & df["strong"] & df["aboveLT"]
                   & (rs5 > RS_MIN) & df["macroOK"])

    df["isEntrRaw"] = (
        (~df["isExt"]) & df["nearMA"] & df["baseQ"] & df["perfectEntry"]
        & df["macdOK"] & df["adxOK"]
        & df["rs3Up"] & df["rs5Up"] & df["rs8Up"] & df["rs8Imp"] & df["rs8Lead"]
    )

    # Cooldown: any signal in last COOLDOWN_BARS suppresses next fire
    rolled = df["isEntrRaw"].shift(1, fill_value=False).astype(int)
    cd_block = rolled.rolling(COOLDOWN_BARS).max().fillna(0).astype(bool)
    df["isEntr"] = df["isEntrRaw"] & (~cd_block)
    return df


def signal(df: pd.DataFrame) -> dict:
    """Decision for the LAST bar."""
    if df.empty or "isEntr" not in df.columns:
        return {"action": "FLAT", "reason": "no_indicator"}
    last = df.iloc[-1]
    if pd.isna(last.get("atr20")) or last["atr20"] <= 0:
        return {"action": "FLAT", "reason": "no_atr"}
    if not bool(last["isEntr"]):
        # surface diagnostic so logs show why a near-miss didn't fire
        missing = _missing_gates(last)
        return {"action": "FLAT", "reason": "no_entry",
                "missing": missing}

    px = float(last["c"])
    atr = float(last["atr20"])
    low = float(last["l"])
    stop_floor = max(low, px - STOP_ATR_MULT * atr)
    stop_dist = max(px - stop_floor, atr * 0.5)        # never zero
    target_dist = stop_dist * PROFIT_R
    return {
        "action": "ENTER", "direction": "LONG",
        "entry_ref": px, "stop_dist": stop_dist,
        "target_dist": target_dist,
        "stage": "RS_ENTR",
        "conf": _conf(last),
        "sigma_bps": float(atr / px * 1e4),
        "rs3": round(float(last["rs3"]), 3),
        "rs5": round(float(last["rs5"]), 3),
        "rs8": round(float(last["rs8"]), 3),
        "adx": round(float(last["adx"]), 2),
        "reason": "rs_perfect_entry",
    }


def _missing_gates(last) -> list[str]:
    out = []
    if bool(last.get("isExt", False)): out.append("extended")
    if not bool(last.get("nearMA", False)): out.append("not_near_ma20")
    if not bool(last.get("baseQ", False)): out.append("baseQ")
    if not bool(last.get("perfectEntry", False)): out.append("no_thrust")
    if not bool(last.get("macdOK", False)): out.append("macd")
    if not bool(last.get("adxOK", False)): out.append("adx")
    if not (bool(last.get("rs3Up")) and bool(last.get("rs5Up")) and bool(last.get("rs8Up"))):
        out.append("rs_not_rising")
    if not bool(last.get("rs8Imp", False)): out.append("rs8_not_improving")
    if not bool(last.get("rs8Lead", False)): out.append("rs8_not_leading")
    return out


def _conf(last) -> float:
    # composite: ADX strength + RS magnitude + distance-to-MA (closer = better)
    adx_norm = min(max((float(last["adx"]) - ADX_THRESHOLD) / 25.0, 0.0), 1.0)
    rs_norm = min(max(float(last["rs5"]) / 5.0, 0.0), 1.0)
    near_norm = 1.0 - min(max(float(last["distA"]) / DIST_NEAR_MAX, 0.0), 1.0)
    return round(0.4 * adx_norm + 0.4 * rs_norm + 0.2 * near_norm, 3)


# ─────────────────────────────────────────────────────────────────────────────
# Exit logic (designed — original script has none)
# ─────────────────────────────────────────────────────────────────────────────
def exit_signal(df: pd.DataFrame, pos: dict) -> tuple[bool, str, dict]:
    """Stage-based exit check for an open RS position. Returns
    (should_exit, reason, ratchet_dict) — ratchet may carry an updated
    stop_px that the caller persists even if not exiting yet.

    pos must carry: entry, stop_px (mutable, gets ratcheted), stop_dist,
    target_px, bars_in (incremented each cycle), below_ma_streak."""
    if df.empty or "isEntr" not in df.columns:
        return False, "", {}
    last = df.iloc[-1]
    px = float(last["c"])
    ma20 = float(last["ma20"]) if not pd.isna(last["ma20"]) else px
    side = pos.get("side", "LONG")
    entry = pos["entry"]
    stop_px = pos["stop_px"]
    stop_dist = pos["stop_dist"]
    target_px = pos["target_px"]
    bars_in = int(pos.get("bars_in", 0))

    if side != "LONG":
        return False, "", {}

    move = px - entry
    r = move / stop_dist if stop_dist > 0 else 0.0
    new_stop = stop_px

    # Ratchet rules (only ever tighten — never widen)
    if r >= MATRAIL_TRIGGER_R and ma20 > stop_px:
        new_stop = max(stop_px, ma20)
    elif r >= BE_TRIGGER_R and stop_px < entry:
        new_stop = entry

    # Target hit
    if px >= target_px:
        return True, "target", {"stop_px": new_stop}
    # Hard stop (intra-bar low through stop)
    if float(last["l"]) <= new_stop:
        return True, "stop", {"stop_px": new_stop}
    # Regime exit: 2 consecutive closes below MA20
    below = int(pos.get("below_ma_streak", 0))
    if px < ma20:
        below += 1
    else:
        below = 0
    if below >= REGIME_EXIT_BARS:
        return True, "regime_below_ma", {"stop_px": new_stop, "below_ma_streak": below}
    if bars_in >= MAX_BARS_HELD:
        return True, "time_stop", {"stop_px": new_stop, "below_ma_streak": below}
    return False, "", {"stop_px": new_stop, "below_ma_streak": below}


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────
# Regular trading hours (ET) — the TOS script was authored on RTH equity bars.
# Equity perps trade 24/7 but the oracle is flat/gappy outside RTH, so ~82% of
# raw bars are dead and poison MA200/ATR/RS. Filtering to RTH makes perp bars
# match what the indicator expects (MA200 ≈ 200 *trading* bars, not calendar).
RTH_ONLY = True
_RTH_OPEN_MIN = 9 * 60 + 30
_RTH_CLOSE_MIN = 16 * 60


def _rth_mask(idx: pd.DatetimeIndex, daily: bool = False) -> pd.Series:
    et = idx.tz_convert("America/New_York")
    weekday = pd.Series(et.weekday < 5, index=idx)
    if daily:
        # daily bars stamp 20:00 ET — keep all weekday bars, drop weekends
        return weekday
    mins = et.hour * 60 + et.minute
    intraday = pd.Series((mins >= _RTH_OPEN_MIN) & (mins < _RTH_CLOSE_MIN), index=idx)
    return weekday & intraday


def candles_to_df(candles: list[dict], interval: str | None = None) -> pd.DataFrame:
    """Build OHLCV frame. When RTH_ONLY and an `interval` is given, filter to
    regular trading hours (intraday) or weekdays (daily) so indicators match
    the TOS script's RTH-equity assumptions."""
    if not candles:
        return pd.DataFrame()
    df = pd.DataFrame(candles)
    df["ts"] = pd.to_datetime(df["t"], unit="ms", utc=True)
    df = df[["ts", "o", "h", "l", "c", "v", "n"]].set_index("ts")
    if RTH_ONLY and interval is not None and not df.empty:
        df = df[_rth_mask(df.index, daily=(interval == "1d")).values]
    return df


def align_macro(ticker_df: pd.DataFrame,
                spy_df: pd.DataFrame,
                qqq_df: pd.DataFrame) -> tuple[pd.Series, pd.Series]:
    """Reindex macro closes to the ticker's bar timestamps, forward-fill gaps."""
    idx = ticker_df.index
    spy = spy_df["c"].reindex(idx, method="ffill").astype(float) if not spy_df.empty else pd.Series(np.nan, index=idx)
    qqq = qqq_df["c"].reindex(idx, method="ffill").astype(float) if not qqq_df.empty else pd.Series(np.nan, index=idx)
    return spy, qqq


def fetch_for(ticker: str, interval: str, bars: int):
    """Fetch ticker + macro proxies on the same interval. Returns
    (ticker_df, spy_series, qqq_series). Lazy-imports hl_client."""
    try:
        from . import perp_hl_client as hl
    except ImportError:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).parent.parent.parent))
        from agents.polymarket import perp_hl_client as hl
    # RTH filtering drops ~82% of intraday bars, so over-fetch to still land
    # `bars` usable RTH bars (≈6.5 RTH h / 24 h ⇒ ~3.7×; use 7× for safety).
    raw = bars if (interval == "1d" or not RTH_ONLY) else bars * 7
    cs = hl.candles(ticker, interval, raw)
    spy_cs = hl.candles(SPY_PROXY, interval, raw)
    qqq_cs = hl.candles(QQQ_PROXY, interval, raw)
    tdf = candles_to_df(cs, interval)
    sdf = candles_to_df(spy_cs, interval)
    qdf = candles_to_df(qqq_cs, interval)
    if tdf.empty:
        return tdf, pd.Series(dtype=float), pd.Series(dtype=float)
    spy, qqq = align_macro(tdf, sdf, qdf)
    return tdf, spy, qqq


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def _main():
    import argparse, json as _json
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--ticker", default="AAPL")
    ap.add_argument("--interval", default="1h")
    ap.add_argument("--bars", type=int, default=400)
    args = ap.parse_args()
    tdf, spy, qqq = fetch_for(args.ticker, args.interval, args.bars)
    if tdf.empty:
        print("no data"); return
    df = compute(tdf, spy, qqq)
    print(f"{args.ticker} {args.interval} last_ts={df.index[-1]} "
          f"c={df.iloc[-1]['c']:.3f} ma20={df.iloc[-1]['ma20']:.3f} "
          f"adx={df.iloc[-1]['adx']:.1f} rs5={df.iloc[-1]['rs5']:+.2f}")
    sig = signal(df)
    print("signal:", _json.dumps(sig, default=str, indent=2))
    fires = int(df["isEntr"].sum())
    print(f"\nhistorical fires in {len(df)} bars: {fires}")


if __name__ == "__main__":
    _main()
