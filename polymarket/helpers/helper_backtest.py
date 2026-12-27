#!/usr/bin/env python3
# backtest_v6_last24h.py
#
# Local replay for your v6 bot using real Binance candles.
# Assumes fixed 0.50 entry price (binary-even odds) because we do not have
# historical Polymarket CLOB bid/ask snapshots.
#
# Run:
#   python backtest_v6_last24h.py
#
# Requirements:
#   pip install requests pandas
#   your local project must expose:
#       from polymarket.strategyengine import getbeststrategies, computelivesignals, getdirectionfromstrategy

import math
import requests
import pandas as pd
from statistics import mean
from datetime import datetime, timedelta, timezone

from polymarket.helper_strategy_engine import (
    getbeststrategies,
    computelivesignals,
    getdirectionfromstrategy,
)

# -----------------------------
# Config copied / approximated from v6
# -----------------------------
ASSETS = [
    {"name": "BTC", "binance": "BTCUSDT"},
    {"name": "ETH", "binance": "ETHUSDT"},
    {"name": "SOL", "binance": "SOLUSDT"},
]

BANKROLL_START = 10.0
BETMIN = 0.50
BETFRACTION = 0.10
CONFLUENCEMULT = 1.5

DEFAULTMINCONFIDENCE = 2
MINCONFFLOOR = 2
MINCONFCEILING = 4

ATRMAXPCT = 0.18
ATRMINPCT = 0.005
ATRPERIOD = 14

CHOPPERIOD = 14
CHOPMAX = 61.8

ROLLINGWINDOW = 20
MAXTRADESPERDAY = 20
DAILYDRAWDOWNPCT = 0.10

LOSSCOOLDOWNCYCLES = 3
MAXCONSECUTIVELOSSES = 4

SETUPEVMINTRADES = 8

ENTRY_ASK = 0.50  # fixed venue approximation
PAYOUT = (1.0 / ENTRY_ASK) - 1.0  # = 1.0 profit multiple on win

IV_PRIORITY = {"5m": 1, "15m": 2, "1h": 3}

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "Mozilla/5.0"})
SPOT = "https://api.binance.com/api/v3/klines"
FUT = "https://fapi.binance.com/fapi/v1/klines"

# -----------------------------
# Helpers
# -----------------------------
def api_klines(symbol, interval, start_ms=None, end_ms=None, limit=1000):
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    if start_ms is not None:
        params["startTime"] = int(start_ms)
    if end_ms is not None:
        params["endTime"] = int(end_ms)

    last_err = None
    for url in (SPOT, FUT):
        try:
            r = SESSION.get(url, params=params, timeout=20)
            if r.status_code == 200:
                return r.json()
            last_err = f"{url} -> {r.status_code} {r.text[:200]}"
        except Exception as e:
            last_err = str(e)
    raise RuntimeError(f"Binance fetch failed: {last_err}")

def fetch_ohlcv(symbol, interval, start_dt, end_dt):
    out = []
    cursor = int(start_dt.timestamp() * 1000)

    while True:
        chunk = api_klines(symbol, interval, start_ms=cursor, end_ms=int(end_dt.timestamp() * 1000), limit=1000)
        if not chunk:
            break
        out.extend(chunk)
        last_open = chunk[-1][0]
        next_cursor = last_open + 1
        if next_cursor <= cursor:
            break
        cursor = next_cursor
        if last_open >= int(end_dt.timestamp() * 1000):
            break
        if len(chunk) < 1000:
            break

    if not out:
        return pd.DataFrame()

    df = pd.DataFrame(out, columns=[
        "open_time", "open", "high", "low", "close", "volume",
        "close_time", "quote_volume", "trades", "tb_base", "tb_quote", "ignore"
    ])
    for c in ["open", "high", "low", "close", "volume"]:
        df[c] = df[c].astype(float)
    df["open_time"] = pd.to_datetime(df["open_time"], unit="ms", utc=True)
    df["close_time"] = pd.to_datetime(df["close_time"], unit="ms", utc=True)
    df = df.sort_values("open_time").drop_duplicates("open_time").reset_index(drop=True)
    return df

def sma(closes, period):
    if len(closes) < period:
        return None
    return mean(closes[-period:])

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
    ml = [f - s for f, s in zip(fe[slow-fast:], se)]
    sg = ema_series(ml, signal)
    return [m - s for m, s in zip(ml[signal-1:], sg)]

def htf_trend(closes):
    if len(closes) < 60:
        return None
    s21 = sma(closes, 21)
    s21_5ago = mean(closes[-26:-5]) if len(closes) >= 26 else sma(closes[:-1], 21)
    if s21 is None or s21_5ago is None:
        return None
    hist = macd_histogram(closes)
    if not hist:
        return None
    close = closes[-1]
    pricebull = close > s21
    slopebull = s21 > s21_5ago
    macdbull = hist[-1] > 0
    if pricebull and slopebull and macdbull:
        return "BULL"
    if (not pricebull) and (not slopebull) and (not macdbull):
        return "BEAR"
    return None

def compute_chop(highs, lows, closes, period=CHOPPERIOD):
    if len(highs) < period or len(lows) < period or len(closes) < period + 1:
        return 50.0
    h = highs[-period:]
    l = lows[-period:]
    c = closes[-period-1:]
    atrsum = 0.0
    for i in range(period):
        hi, li, pc = h[i], l[i], c[i]
        tr = max(hi - li, abs(hi - pc), abs(li - pc))
        atrsum += tr
    hlrange = max(h) - min(l)
    if hlrange == 0 or atrsum == 0:
        return 50.0
    chop = 100.0 * math.log10(atrsum / hlrange) / math.log10(period)
    return round(min(100.0, max(0.0, chop)), 2)

def compute_atr_pct(highs, lows, closes, period=ATRPERIOD):
    if len(highs) < period + 1 or len(closes) < period + 1:
        return 0.0
    trs = []
    for i in range(1, len(highs)):
        tr = max(highs[i] - lows[i], abs(highs[i] - closes[i-1]), abs(lows[i] - closes[i-1]))
        trs.append(tr)
    atr = mean(trs[-period:])
    return atr / closes[-1] * 100 if closes[-1] else 0.0

def rolling_winrate(state):
    completed = state["completed_trades"]
    if len(completed) < 5:
        return None
    window = completed[-ROLLINGWINDOW:]
    wins = sum(1 for t in window if t["correct"])
    return wins / len(window)

def setup_ev(state, strategy, asset, interval):
    matching = [
        t for t in state["completed_trades"]
        if t["strategy"] == strategy and t["asset"] == asset and t["interval"] == interval
    ]
    n = len(matching)
    if n < SETUPEVMINTRADES:
        return None
    wins = sum(1 for t in matching if t["correct"])
    wr = wins / n
    ev = wr * PAYOUT - (1.0 - wr)
    return {"wr": wr, "ev": ev, "n": n, "skip": ev < 0}

def is_bad_hour(state, now_utc):
    hourkey = str(now_utc.hour)
    h = state["hourly"].get(hourkey)
    if not h:
        return False
    total = h.get("total", 0)
    wins = h.get("wins", 0)
    if total < 5:
        return False
    wr = wins / total
    return wr < 0.45

def bet_size(balance, winrate=0.55, entryask=ENTRY_ASK, confluence=False):
    if entryask <= 0 or entryask >= 1:
        return BETMIN
    payout = 1.0 / entryask - 1.0
    p = max(min(winrate, 0.99), 0.01)
    kelly = (p * payout - (1.0 - p)) / payout
    kelly = max(kelly, 0.01)
    frac = kelly * 0.15
    if confluence:
        frac *= CONFLUENCEMULT
    amount = round(balance * frac, 2)
    return min(max(amount, BETMIN), round(balance * 0.20, 2))

def utc_floor_5m(ts):
    return ts.replace(minute=(ts.minute // 5) * 5, second=0, microsecond=0)

def interval_aligned(ts, interval):
    if interval == "5m":
        return ts.minute % 5 == 0
    if interval == "15m":
        return ts.minute % 15 == 0
    if interval == "1h":
        return ts.minute == 0
    return False

def find_candle_row(df, ts):
    m = df[df["open_time"] == ts]
    return None if m.empty else m.iloc[0]

def hist_until(df, ts):
    return df[df["open_time"] < ts].copy()

def hist_including(df, ts):
    return df[df["open_time"] <= ts].copy()

# -----------------------------
# Fetch data
# -----------------------------
now = datetime.now(timezone.utc)
test_end = utc_floor_5m(now)
test_start = test_end - timedelta(hours=24)

# extra lookback so indicators and 1h/15m/5m live signals have history
lookback_start = test_start - timedelta(days=12)
one_min_start = test_start - timedelta(hours=30)

data = {}

for a in ASSETS:
    sym = a["binance"]
    data[a["name"]] = {
        "1m": fetch_ohlcv(sym, "1m", one_min_start, test_end),
        "5m": fetch_ohlcv(sym, "5m", lookback_start, test_end),
        "15m": fetch_ohlcv(sym, "15m", lookback_start, test_end),
        "1h": fetch_ohlcv(sym, "1h", lookback_start, test_end),
    }

# -----------------------------
# Strategy selection
# NOTE: This uses your current selector API exactly as exposed.
# It is a frozen-strategy replay for the last 24h unless you later
# add an as_of parameter to the strategy engine.
# -----------------------------
strategies = getbeststrategies(numdays=7, mintrades=30, minwr=50.0)

# -----------------------------
# State
# -----------------------------
state = {
    "balance": BANKROLL_START,
    "starting_balance": BANKROLL_START,
    "peak_balance": BANKROLL_START,
    "completed_trades": [],
    "hourly": {},
    "consecutive_losses": 0,
    "cycles_since_loss": 999,
    "per_asset_loss_streak": {a["name"]: {"streak": 0, "cooldown": 0} for a in ASSETS},
    "trade_day": None,
    "day_start_balance": BANKROLL_START,
    "trades_today": 0,
}

trade_rows = []

# main replay clock = every 5 minutes over last 24h
ticks = pd.date_range(test_start, test_end - timedelta(minutes=5), freq="5min", tz="UTC")

for now_utc in ticks:
    # new UTC day reset
    day_str = now_utc.strftime("%Y-%m-%d")
    if state["trade_day"] != day_str:
        state["trade_day"] = day_str
        state["trades_today"] = 0
        state["day_start_balance"] = state["balance"]

    # per-cycle cooldown tick
    for ast, astdata in state["per_asset_loss_streak"].items():
        if astdata["cooldown"] > 0:
            astdata["cooldown"] -= 1
            if astdata["cooldown"] == 0:
                astdata["streak"] = 0

    state["cycles_since_loss"] += 1

    # hard daily brakes
    if state["trades_today"] >= MAXTRADESPERDAY:
        continue

    daystart = state["day_start_balance"]
    if daystart > 0 and (daystart - state["balance"]) / daystart >= DAILYDRAWDOWNPCT:
        continue

    if state["consecutive_losses"] >= MAXCONSECUTIVELOSSES and state["cycles_since_loss"] < LOSSCOOLDOWNCYCLES:
        continue
    if state["consecutive_losses"] >= MAXCONSECUTIVELOSSES and state["cycles_since_loss"] >= LOSSCOOLDOWNCYCLES:
        state["consecutive_losses"] = 0

    if is_bad_hour(state, now_utc):
        continue

    # BTC 1m ATR gate
    btc1m_hist = hist_until(data["BTC"]["1m"], now_utc)
    if len(btc1m_hist) >= ATRPERIOD + 5:
        atrpct = compute_atr_pct(
            btc1m_hist["high"].tolist()[-(ATRPERIOD+5):],
            btc1m_hist["low"].tolist()[-(ATRPERIOD+5):],
            btc1m_hist["close"].tolist()[-(ATRPERIOD+5):],
            ATRPERIOD,
        )
        if atrpct > ATRMAXPCT or (0 < atrpct < ATRMINPCT):
            continue

    # build live signal package by asset/timeframe
    asset_ctx = {}
    for a in ASSETS:
        aname = a["name"]

        h5 = hist_until(data[aname]["5m"], now_utc)
        h15 = hist_until(data[aname]["15m"], now_utc)
        h1h = hist_until(data[aname]["1h"], now_utc)

        if len(h5) < 30:
            continue

        chop5m = compute_chop(h5["high"].tolist(), h5["low"].tolist(), h5["close"].tolist())
        chop15m = compute_chop(h15["high"].tolist(), h15["low"].tolist(), h15["close"].tolist()) if len(h15) >= 20 else 50.0
        chop1h = compute_chop(h1h["high"].tolist(), h1h["low"].tolist(), h1h["close"].tolist()) if len(h1h) >= 20 else 50.0

        ht15 = htf_trend(h15["close"].tolist()) if len(h15) >= 60 else None
        ht1h = htf_trend(h1h["close"].tolist()) if len(h1h) >= 60 else None

        livesigs = {}
        for tf, hist_df in [("5m", h5), ("15m", h15), ("1h", h1h)]:
            if len(hist_df) >= 20:
                livesigs[tf] = computelivesignals(
                    hist_df["open"].tolist(),
                    hist_df["high"].tolist(),
                    hist_df["low"].tolist(),
                    hist_df["close"].tolist(),
                    hist_df["volume"].tolist(),
                )
            else:
                livesigs[tf] = {}

        last_price = h5.iloc[-1]["close"]

        asset_ctx[aname] = {
            "price": last_price,
            "livesigs": livesigs,
            "htftrend15m": ht15,
            "htftrend1h": ht1h,
            "chop5m": chop5m,
            "chop15m": chop15m,
            "chop1h": chop1h,
        }

    if not asset_ctx:
        continue

    # candidate discovery
    prime_candidates = {}      # key=(interval,direction) -> [(asset, chop)]
    asset_elected_iv = {}      # asset -> highest interval this cycle

    raw_candidates = []

    for aname, ctx in asset_ctx.items():
        for interval in ("5m", "15m", "1h"):
            if not interval_aligned(now_utc, interval):
                continue

            tf_strategy = strategies.get(interval)
            tf_sigs = ctx["livesigs"].get(interval, {})
            direction, active_signals = getdirectionfromstrategy(tf_strategy, tf_sigs)

            if not direction:
                continue

            raw_candidates.append((aname, interval, direction, active_signals, tf_strategy))

            cur = asset_elected_iv.get(aname)
            if cur is None or IV_PRIORITY[interval] > IV_PRIORITY[cur]:
                asset_elected_iv[aname] = interval

            chop_val = ctx["chop1h"] if interval == "1h" else ctx["chop15m"] if interval == "15m" else ctx["chop5m"]
            prime_candidates.setdefault((interval, direction), []).append((aname, chop_val))

    # correlation guard: keep lowest CHOP asset when >=2 assets fire same dir in same TF
    corr_allowed = {}
    for key, group in prime_candidates.items():
        if len(group) >= 2:
            group = sorted(group, key=lambda x: x[1])
            corr_allowed[key] = group[0][0]
        else:
            corr_allowed[key] = group[0][0]

    avail_balance = state["balance"]

    for aname, interval, direction, active_signals, tf_strategy in raw_candidates:
        if state["trades_today"] >= MAXTRADESPERDAY:
            break

        # same-asset highest TF only
        if asset_elected_iv.get(aname) != interval:
            continue

        # correlation suppress
        if corr_allowed.get((interval, direction)) != aname:
            continue

        # per-asset cooldown
        if state["per_asset_loss_streak"][aname]["cooldown"] > 0:
            continue

        ctx = asset_ctx[aname]
        chop = ctx["chop1h"] if interval == "1h" else ctx["chop15m"] if interval == "15m" else ctx["chop5m"]

        # Gate 1: CHOP
        if chop > CHOPMAX:
            continue

        # confidence
        stratwr = tf_strategy.get("wr", 50.0) if tf_strategy else 50.0
        confidence = 1
        if stratwr >= 65:
            confidence = 2
        elif stratwr >= 55:
            confidence = 1

        if "CONFLUENCE" in active_signals:
            confidence += 1
        if chop < 50:
            confidence += 1

        htfkey = "htftrend1h" if interval == "15m" else "htftrend15m" if interval == "5m" else None
        htf = ctx.get(htfkey) if htfkey else None
        htf_expected = "BULL" if direction == "UP" else "BEAR"
        if htfkey and htf == htf_expected:
            confidence += 1

        minconf = DEFAULTMINCONFIDENCE
        if confidence < minconf:
            continue

        # setup EV gate using replay-generated completed trades
        strategy_label = tf_strategy.get("label", "unknown") if tf_strategy else "unknown"
        sev = setup_ev(state, strategy_label, aname, interval)
        if sev and sev["skip"]:
            continue

        # bankroll gate
        if avail_balance < BETMIN:
            continue

        wr_for_kelly = (tf_strategy.get("wr", 55.0) / 100.0) if tf_strategy else (rolling_winrate(state) or 0.55)
        amount = min(bet_size(avail_balance, wr_for_kelly, ENTRY_ASK, "CONFLUENCE" in active_signals), avail_balance)
        if amount < BETMIN:
            continue

        # resolve against the actual candle for this interval starting at now_utc
        row = find_candle_row(data[aname][interval], now_utc)
        if row is None:
            continue

        actual = "UP" if row["close"] > row["open"] else "DOWN"
        correct = (direction == actual)
        pnl = amount * PAYOUT if correct else -amount

        state["balance"] += pnl
        state["peak_balance"] = max(state["peak_balance"], state["balance"])
        state["trades_today"] += 1
        avail_balance -= amount

        # global streak / hourly
        hourkey = str(now_utc.hour)
        state["hourly"].setdefault(hourkey, {"wins": 0, "total": 0})
        state["hourly"][hourkey]["total"] += 1

        # per-asset streak
        ast = state["per_asset_loss_streak"][aname]
        if correct:
            state["hourly"][hourkey]["wins"] += 1
            state["consecutive_losses"] = 0
            ast["streak"] = 0
            ast["cooldown"] = 0
        else:
            state["consecutive_losses"] += 1
            state["cycles_since_loss"] = 0
            ast["streak"] += 1
            if ast["streak"] >= 2:
                ast["cooldown"] = 3

        state["completed_trades"].append({
            "time": now_utc,
            "asset": aname,
            "interval": interval,
            "direction": direction,
            "correct": correct,
            "strategy": strategy_label,
            "confidence": confidence,
            "amount": amount,
            "pnl": pnl,
            "entryask": ENTRY_ASK,
        })

        trade_rows.append({
            "time": now_utc.isoformat(),
            "asset": aname,
            "interval": interval,
            "direction": direction,
            "actual": actual,
            "correct": correct,
            "strategy": strategy_label,
            "confidence": confidence,
            "stake": round(amount, 4),
            "pnl": round(pnl, 4),
            "balance_after": round(state["balance"], 4),
        })

# -----------------------------
# Output
# -----------------------------
trades_df = pd.DataFrame(trade_rows)

wins = int(trades_df["correct"].sum()) if not trades_df.empty else 0
losses = int((~trades_df["correct"]).sum()) if not trades_df.empty else 0
final_balance = round(state["balance"], 4)
profit = round(final_balance - BANKROLL_START, 4)
roi = round((final_balance / BANKROLL_START - 1.0) * 100.0, 2) if BANKROLL_START else 0.0
wr = round((wins / len(trades_df) * 100.0), 2) if not trades_df.empty else 0.0

print("=" * 70)
print("V6 LAST-24H BINANCE REPLAY (fixed 0.50 entry ask approximation)")
print("=" * 70)
print(f"Start balance : ${BANKROLL_START:.2f}")
print(f"Final balance : ${final_balance:.2f}")
print(f"Profit / Loss : ${profit:.2f}")
print(f"ROI           : {roi:.2f}%")
print(f"Trades        : {len(trades_df)}")
print(f"Wins / Losses : {wins} / {losses}")
print(f"Win rate      : {wr:.2f}%")
print("=" * 70)

if not trades_df.empty:
    trades_df.to_csv("backtest_v6_last24h_trades.csv", index=False)
    print("Saved trade ledger to backtest_v6_last24h_trades.csv")
else:
    print("No trades were taken in the last 24h under these rules.")

