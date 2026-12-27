"""
perp_fbb.py — Port of the ThinkOrSwim "FBB Momentum Stage Indicator" to Python.

Source spec captured in claude-mem obs #481 / #482 and
``~/.claude/plans/input-fbblength-33-wobbly-cupcake.md``. This module faithfully
mirrors the ThinkScript:

    basis        = EMA(close, 33)
    dev          = StDev(close, 33) * 2.0
    upper_full   = basis + dev
    lower_full   = basis - dev
    upper_618    = basis + dev * 0.618
    lower_618    = basis - dev * 0.618

    shortBxRaw   = RSI(EMA(close,5) - EMA(close,20), 15) - 50
    longBx       = RSI(EMA(close,20), 15) - 50

    cycleOn      = longBx > 0 AND longBx rising AND close > basis
    cycleOff     = longBx < 0 OR close < basis
    bullishRev   = shortBxRaw V-bottom over 3 bars
    bearishRev   = shortBxRaw inverted-V over 3 bars

    swing_hi/lo  = 60-bar rolling high/low
    inSmartZone  = price in 0.786..0.826 retrace of swing_hi (deep pullback in up)
    inBearZone   = mirror from swing_lo

    entryTrigger = cycleOn  + bullishRev + (inSmartZone OR close <= lower_618*1.02)
    bearTrigger  = cycleOff + bearishRev + (inBearZone  OR close >= upper_618*0.98)

    superExt     = close > basis * 1.15     (blow-off top)
    superDn      = close < basis * 0.85     (capitulation)
    extended     = close > upper_full
    bearExh      = isBear AND close < lower_full AND shortBxRaw < -20

Stage label (priority — first match wins):
    EXTN UPUP | EXTN DOWN | BULL ENTR | BEAR ENTR | BULL EXST | BEAR EXST
    BULL HOLD | BULL TRND | BEAR TRND | BEAR HOLD | FLAT WAIT

Trading translation (this module's signal()):
    BULL ENTR        -> ENTER LONG
    BEAR ENTR        -> ENTER SHORT
    EXTN UPUP/BULL EXST -> EXIT LONG  (exhaustion close)
    EXTN DOWN/BEAR EXST -> EXIT SHORT
    cycleOff while long / cycleOn while short -> EXIT (regime flip)
    everything else  -> HOLD/FLAT

CLI:
    python3 -m agents.polymarket.perp_fbb --ticker AAPL --interval 5m
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

try:
    from . import perp_constants as C
except ImportError:
    from agents.polymarket import perp_constants as C

log = logging.getLogger("perp_fbb")

# ─────────────────────────────────────────────────────────────────────────────
# Tunables (1:1 with ThinkScript inputs)
# ─────────────────────────────────────────────────────────────────────────────
FBB_LEN = 33
FBB_MULT = 2.0
INNER_FIB = 0.618
SWING_LB = 60
RSI_LEN = 15
EMA_FAST = 5
EMA_SLOW = 20
FIB_LOW = 0.786
FIB_HIGH = 0.826
BAND_NEAR_LOWER = 1.02   # close <= lower_618 * 1.02 ⇒ near lower band
BAND_NEAR_UPPER = 0.98
SUPER_EXT = 1.15
SUPER_DN = 0.85
LONGBX_BEAR_TRND = -10
BEAR_EXH_BX = -20

# ─────────────────────────────────────────────────────────────────────────────
# Live-execution flags (validated by perp_backtest on 44 stocks × 5d 5m bars).
# Defaults below produced 57% WR / +4bps avg vs raw TOS rules at 39% / −1bps.
# Source for the asymmetry: TOS cycleOff = OR-gate (longBx<0 OR close<basis)
# fires bear-exits on minor pullbacks → kills 92/198 trades at −20bps avg.
# Equity perps drift up intraday → SHORT entries get steamrolled.
# ─────────────────────────────────────────────────────────────────────────────
NO_CYCLE_EXIT = True   # ignore cycleOff/cycleOn flips for position exits
LONGS_ONLY = True      # skip BEAR ENTR signals (intraday equity drift bias)
STOP_MULT = 1.5        # widen stop vs lower_618 distance. Walk-forward OOS
                       # winner (perp_research): longs+noCycle+R1.5+stopX1.5
                       # → 658 OOS trades, 63.1% WR, +5.95bps, PF 1.26, +0.18R.


# ─────────────────────────────────────────────────────────────────────────────
# Primitives
# ─────────────────────────────────────────────────────────────────────────────
def _ema(s: pd.Series, n: int) -> pd.Series:
    return s.ewm(span=n, adjust=False).mean()


def _rsi(series: pd.Series, n: int) -> pd.Series:
    """Wilder's RSI on an arbitrary series (TOS RSI accepts any input)."""
    delta = series.diff()
    up = delta.clip(lower=0.0)
    dn = -delta.clip(upper=0.0)
    # Wilder smoothing == EMA with alpha = 1/n
    roll_up = up.ewm(alpha=1.0 / n, adjust=False).mean()
    roll_dn = dn.ewm(alpha=1.0 / n, adjust=False).mean()
    rs = roll_up / roll_dn.replace(0.0, np.nan)
    return (100.0 - 100.0 / (1.0 + rs)).fillna(50.0)


# ─────────────────────────────────────────────────────────────────────────────
# Indicator + stage classifier
# ─────────────────────────────────────────────────────────────────────────────
def compute(df: pd.DataFrame) -> pd.DataFrame:
    """Add FBB indicator columns to a DataFrame with at least a 'c' (close) column.

    Returns the same DataFrame with new columns:
        basis, dev, upper_full, lower_full, upper_618, lower_618,
        shortBxRaw, longBx, cycleOn, cycleOff,
        bullishRev, bearishRev, inSmartZone, inBearZone,
        entryTrigger, bearTrigger, superExt, superDn, extended, bearExh,
        stage (str), bias (+1/-1/0).
    """
    if df.empty or "c" not in df.columns:
        return df
    df = df.copy()
    c = df["c"].astype(float)

    basis = _ema(c, FBB_LEN)
    dev = c.rolling(FBB_LEN).std(ddof=0) * FBB_MULT
    df["basis"] = basis
    df["dev"] = dev
    df["upper_full"] = basis + dev
    df["lower_full"] = basis - dev
    df["upper_618"] = basis + dev * INNER_FIB
    df["lower_618"] = basis - dev * INNER_FIB

    ema_fast = _ema(c, EMA_FAST)
    ema_slow = _ema(c, EMA_SLOW)
    df["shortBxRaw"] = _rsi(ema_fast - ema_slow, RSI_LEN) - 50.0
    df["longBx"] = _rsi(ema_slow, RSI_LEN) - 50.0

    isBull = c > basis
    isBear = c < basis
    df["isBull"] = isBull
    df["isBear"] = isBear
    df["dist_pct"] = (c - basis) / basis * 100.0

    longBx = df["longBx"]
    longBx_rising = longBx > longBx.shift(1)
    df["cycleOn"] = (longBx > 0) & longBx_rising & isBull
    df["cycleOff"] = (longBx < 0) | (c < basis)

    # 3-bar pivot reversal on shortBxRaw (V / inverted-V at the middle bar)
    bx = df["shortBxRaw"]
    bx_prev = bx.shift(1)
    bx_next = bx.shift(-1)
    df["bullishRev"] = (bx_prev > bx) & (bx_next > bx)         # local min
    df["bearishRev"] = (bx_prev < bx) & (bx_next < bx)         # local max

    swing_hi = c.rolling(SWING_LB).max()
    swing_lo = c.rolling(SWING_LB).min()
    span = (swing_hi - swing_lo).replace(0.0, np.nan)
    retrace_from_hi = (swing_hi - c) / span                    # 0 at hi, 1 at lo
    retrace_from_lo = (c - swing_lo) / span                    # 0 at lo, 1 at hi
    df["inSmartZone"] = retrace_from_hi.between(FIB_LOW, FIB_HIGH)
    df["inBearZone"] = retrace_from_lo.between(FIB_LOW, FIB_HIGH)

    df["entryTrigger"] = (
        df["cycleOn"] & df["bullishRev"]
        & (df["inSmartZone"] | (c <= df["lower_618"] * BAND_NEAR_LOWER))
    )
    df["bearTrigger"] = (
        df["cycleOff"] & df["bearishRev"]
        & (df["inBearZone"] | (c >= df["upper_618"] * BAND_NEAR_UPPER))
    )

    df["superExt"] = c > basis * SUPER_EXT
    df["superDn"] = c < basis * SUPER_DN
    df["extended"] = c > df["upper_full"]
    df["bearExh"] = isBear & (c < df["lower_full"]) & (df["shortBxRaw"] < BEAR_EXH_BX)

    df["stage"] = _stage(df)
    df["bias"] = _bias(df["stage"])
    return df


def _stage(df: pd.DataFrame) -> pd.Series:
    """Hierarchical stage label, priority order matches the ThinkScript."""
    out = pd.Series(["FLAT WAIT"] * len(df), index=df.index, dtype=object)
    # priority cascade — assign from lowest priority up so higher overwrites
    out[df["cycleOff"]] = "BEAR HOLD"
    out[df["cycleOff"] & (df["longBx"] < LONGBX_BEAR_TRND)] = "BEAR TRND"
    out[df["cycleOn"]] = "BULL TRND"
    out[df["cycleOn"] & df["inSmartZone"]] = "BULL HOLD"
    out[df["bearExh"]] = "BEAR EXST"
    out[df["extended"] & df["isBull"]] = "BULL EXST"
    out[df["bearTrigger"]] = "BEAR ENTR"
    out[df["entryTrigger"]] = "BULL ENTR"
    out[df["superDn"]] = "EXTN DOWN"
    out[df["superExt"]] = "EXTN UPUP"
    return out


def _bias(stage: pd.Series) -> pd.Series:
    m = {
        "BULL ENTR": 1, "BULL TRND": 1, "BULL HOLD": 1,
        "BEAR ENTR": -1, "BEAR TRND": -1, "BEAR HOLD": -1,
        "BULL EXST": 0, "BEAR EXST": 0, "EXTN UPUP": 0, "EXTN DOWN": 0,
        "FLAT WAIT": 0,
    }
    return stage.map(m).fillna(0).astype(int)


# ─────────────────────────────────────────────────────────────────────────────
# Signal (entry decision for the trader)
# ─────────────────────────────────────────────────────────────────────────────
def signal(df: pd.DataFrame) -> dict:
    """Decision for the LAST bar.

    Returns {action, direction, stage, entry, stop, target, reason}.

    Stops/targets use the same R-multiple framework as the momentum strategy
    so perp_trader's _manage() exits work unchanged. Stop = distance to the
    opposite outer band (upper_full for shorts, lower_full for longs) but
    bounded by ATR-like dev to avoid huge stops in low-vol regimes."""
    if df.empty or "stage" not in df.columns:
        return {"action": "FLAT", "reason": "no_indicator"}
    last = df.iloc[-1]
    stage = last["stage"]
    px = float(last["c"])
    basis = float(last["basis"])
    dev = float(last["dev"]) if not pd.isna(last["dev"]) else 0.0

    if stage == "BULL ENTR":
        stop_dist = max(px - float(last["lower_618"]), dev * 0.5) * STOP_MULT
        # TOS exits via stage flip — target = R-multiple of stop for trader fallback
        return {
            "action": "ENTER", "direction": "LONG",
            "entry_ref": px, "stop_dist": stop_dist,
            "target_dist": stop_dist * C.R_MULTIPLE,
            "stage": stage, "conf": _conf(last, "LONG"),
            "sigma_bps": _sigma_bps(dev, basis),
            "reason": "fbb_bull_entr",
        }
    if stage == "BEAR ENTR" and not LONGS_ONLY:
        stop_dist = max(float(last["upper_618"]) - px, dev * 0.5) * STOP_MULT
        return {
            "action": "ENTER", "direction": "SHORT",
            "entry_ref": px, "stop_dist": stop_dist,
            "target_dist": stop_dist * C.R_MULTIPLE,
            "stage": stage, "conf": _conf(last, "SHORT"),
            "sigma_bps": _sigma_bps(dev, basis),
            "reason": "fbb_bear_entr",
        }
    return {"action": "FLAT", "stage": stage, "reason": stage.lower().replace(" ", "_")}


def exit_signal(df: pd.DataFrame, side: str) -> tuple[bool, str]:
    """Stage-based exit (separate from price-stop / target). Returns
    (should_exit, reason). Mirrors the TOS exhaustion + cycle-flip logic."""
    if df.empty or "stage" not in df.columns:
        return False, ""
    last = df.iloc[-1]
    s = last["stage"]
    if side == "LONG":
        if s in ("EXTN UPUP", "BULL EXST"):
            return True, f"fbb_{s.lower().replace(' ','_')}"
        if not NO_CYCLE_EXIT and last["cycleOff"]:
            return True, "fbb_cycle_off"
    if side == "SHORT":
        if s in ("EXTN DOWN", "BEAR EXST"):
            return True, f"fbb_{s.lower().replace(' ','_')}"
        if not NO_CYCLE_EXIT and last["cycleOn"]:
            return True, "fbb_cycle_on"
    return False, ""


def _conf(last, direction: str) -> float:
    """Composite confidence from momentum + band proximity + cycle strength."""
    bx_s = float(last["shortBxRaw"])
    bx_l = float(last["longBx"])
    if direction == "LONG":
        # both oscillators positive + bullishRev + deep-pullback bonus
        score = (max(bx_l, 0) + max(bx_s, 0)) / 40.0
        if last["inSmartZone"]:
            score += 0.3
    else:
        score = (max(-bx_l, 0) + max(-bx_s, 0)) / 40.0
        if last["inBearZone"]:
            score += 0.3
    return float(min(1.0, max(0.0, score)))


def _sigma_bps(dev: float, basis: float) -> float:
    if not basis or basis <= 0 or pd.isna(dev):
        return 0.0
    # dev already = 2σ_price; convert to per-bar bps approx
    return float(dev / basis * 1e4 / FBB_MULT)


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────
def candles_to_df(candles: list[dict]) -> pd.DataFrame:
    if not candles:
        return pd.DataFrame()
    df = pd.DataFrame(candles)
    df["ts"] = pd.to_datetime(df["t"], unit="ms", utc=True)
    return df[["ts", "o", "h", "l", "c", "v", "n"]].set_index("ts")


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def _main():
    import argparse
    import json as _json
    try:
        from . import perp_hl_client as hl
    except ImportError:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).parent.parent.parent))
        from agents.polymarket import perp_hl_client as hl

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--ticker", default="AAPL")
    ap.add_argument("--interval", default="5m")
    ap.add_argument("--bars", type=int, default=400)
    ap.add_argument("--stages", action="store_true",
                    help="dump stage counts across history")
    args = ap.parse_args()

    cs = hl.candles(args.ticker, args.interval, args.bars)
    df = compute(candles_to_df(cs))
    if df.empty:
        print("no data"); return
    last = df.iloc[-1]
    print(f"{args.ticker} {args.interval} last bar ts={df.index[-1]} "
          f"c={last['c']:.3f} stage={last['stage']} "
          f"longBx={last['longBx']:+.2f} shortBx={last['shortBxRaw']:+.2f}")
    sig = signal(df)
    print("signal:", _json.dumps(sig, default=str, indent=2))
    if args.stages:
        print("\nstage histogram:")
        print(df["stage"].value_counts().to_string())


if __name__ == "__main__":
    _main()
