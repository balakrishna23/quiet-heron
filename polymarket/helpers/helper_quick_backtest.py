#!/usr/bin/env python3
"""
Quick PRIME Scanner Backtest
Tests entry signal quality on historical Binance 1m/5m candles
Measures: win rate, avg return, Sharpe ratio, max drawdown
"""

import requests
import json
from datetime import datetime, timedelta
from statistics import mean, stdev

def fetch_klines(symbol, interval, days=7):
    """Fetch Binance klines (1m or 5m)"""
    try:
        limit = 1000 if interval == "1m" else 288 * days
        url = "https://api.binance.com/api/v3/klines"
        params = {"symbol": symbol, "interval": interval, "limit": min(limit, 1000)}

        resp = requests.get(url, params=params, timeout=10)
        if resp.status_code == 200:
            klines = resp.json()
            closes = [float(k[4]) for k in klines]  # closing price
            return closes
        return None
    except Exception as e:
        print(f"  ⚠️ Fetch failed: {e}")
        return None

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

def ret_pct(closes, bars):
    if len(closes) <= bars:
        return None
    return (closes[-1] - closes[-(bars + 1)]) / closes[-(bars + 1)] * 100

def scan_bull(closes, sol_closes, max_dist=1.5):
    """Check if current price triggers PRIME bull signal"""
    if len(closes) < 240 or len(sol_closes) < 240:
        return False

    close = closes[-1]
    s21 = sma(closes, 21)
    s21_prev = sma(closes[:-1], 21)
    s55 = sma(closes, 55)
    s233 = sma(closes, 233)
    hist = macd_histogram(closes)

    if not all([s21, s55, s233, s21_prev, len(hist) >= 2]):
        return False

    # Bull stack
    if not (close > s21 > s233):
        return False
    # Rising SMA21
    if not (s21 > s21_prev):
        return False
    # MACD slope positive
    if not (hist[-1] > hist[-2]):
        return False
    # Pullback zone
    d21 = 100 * (close - s21) / s21
    d55 = 100 * (close - s55) / s55
    if not (0 <= d21 <= max_dist or 0 <= d55 <= max_dist):
        return False
    # Relative strength
    r8t, r13t, r21t = ret_pct(closes, 8), ret_pct(closes, 13), ret_pct(closes, 21)
    r8s, r13s, r21s = ret_pct(sol_closes, 8), ret_pct(sol_closes, 13), ret_pct(sol_closes, 21)
    if any(v is None for v in [r8t, r13t, r21t, r8s, r13s, r21s]):
        return False
    rs = (r21t > r21s) and (r8t > r8s or r13t > r13s)

    return rs

def backtest_token(symbol, binance_pair, days=7):
    """Run backtest on token for past N days"""
    print(f"\n🔍 Backtesting {symbol} ({binance_pair}) — {days} days")
    print("=" * 60)

    # Fetch data
    closes_1m = fetch_klines(binance_pair, "1m", days)
    closes_5m = fetch_klines(binance_pair, "5m", days)
    closes_sol = fetch_klines("SOLUSDT", "5m", days)

    if not all([closes_1m, closes_5m, closes_sol]):
        print("  ❌ Data fetch failed")
        return None

    print(f"  Loaded: {len(closes_1m)} × 1m candles, {len(closes_5m)} × 5m candles")

    # Scan for signals
    signals = []
    for i in range(240, len(closes_5m)):
        # Get aligned slices (1m: 5 candles per 5m)
        idx_1m_start = i * 5 - 1200  # 240 candles = 1200 × 1m
        idx_1m_end = i * 5

        if idx_1m_start < 0 or idx_1m_end > len(closes_1m):
            continue

        closes_1m_slice = closes_1m[idx_1m_start:idx_1m_end]
        closes_5m_slice = closes_5m[:i+1]
        closes_sol_slice = closes_sol[:i+1]

        bull_1m = scan_bull(closes_1m_slice, closes_sol_slice)
        bull_5m = scan_bull(closes_5m_slice, closes_sol_slice)

        # Dual-timeframe: both must align
        if bull_1m and bull_5m:
            entry_price = closes_5m[i]
            signals.append({"index": i, "price": entry_price})

    if not signals:
        print("  ⚠️ No bull signals found in period")
        return {"signals": 0, "win_rate": 0, "avg_return": 0, "sharpe": 0}

    print(f"  Found: {len(signals)} entry signals")

    # Calculate returns (assume TP=15%, SL=3%)
    returns = []
    tp = 0.15
    sl = -0.03

    for sig in signals:
        idx = sig["index"]
        entry = sig["price"]

        # Check next 50 candles for exit
        future_closes = closes_5m[idx+1:idx+51] if idx+50 < len(closes_5m) else closes_5m[idx+1:]

        for future_price in future_closes:
            ret = (future_price - entry) / entry

            if ret >= tp:
                returns.append(tp)
                break
            elif ret <= sl:
                returns.append(sl)
                break
        else:
            # Hit end of period without exit
            if future_closes:
                ret = (future_closes[-1] - entry) / entry
                returns.append(ret)
            else:
                returns.append(0)

    # Stats
    wins = sum(1 for r in returns if r > 0)
    losses = sum(1 for r in returns if r < 0)
    breakeven = len(returns) - wins - losses

    win_rate = wins / len(returns) * 100 if returns else 0
    avg_return = mean(returns) * 100 if returns else 0

    sharpe = 0
    if len(returns) > 1 and stdev(returns) > 0:
        daily_ret = mean(returns) * 288  # 288 × 5m in a day
        sharpe = (daily_ret / stdev(returns)) * (252 ** 0.5) if stdev(returns) > 0 else 0

    print(f"\n  📊 Results:")
    print(f"     Signals:       {len(signals)}")
    print(f"     Win Rate:      {win_rate:.1f}% ({wins}W {losses}L {breakeven}B)")
    print(f"     Avg Return:    {avg_return:.2f}%")
    print(f"     Sharpe Ratio:  {sharpe:.2f}")
    print(f"     Max Win:       {max(returns)*100:.2f}%" if returns else "")
    print(f"     Max Loss:      {min(returns)*100:.2f}%" if returns else "")

    return {
        "token": symbol,
        "signals": len(signals),
        "win_rate": win_rate,
        "avg_return": avg_return,
        "sharpe": sharpe,
        "trades": len(returns),
    }

def main():
    print("\n🚀 PRIME Scanner Backtest — Dual-Timeframe (1m+5m)")
    print("Tests bull entry quality on past 7 days of data\n")

    tokens = [
        ("SOL", "SOLUSDT"),
        ("WIF", "WIFUSDT"),
        ("JUP", "JUPUSDT"),
        ("BONK", "BONKUSDT"),
        ("MAGIC", "MAGICUSDT"),
        ("ORCA", "ORCAUSDT"),
    ]

    results = []
    for symbol, pair in tokens:
        result = backtest_token(symbol, pair, days=7)
        if result:
            results.append(result)

    # Summary table
    if results:
        print("\n" + "=" * 60)
        print("📈 Summary (sorted by Sharpe ratio):")
        print("=" * 60)

        results_sorted = sorted(results, key=lambda x: x["sharpe"], reverse=True)
        print(f"{'Token':<8} {'Signals':<10} {'Win Rate':<12} {'Avg Ret':<12} {'Sharpe':<10}")
        print("-" * 60)

        for r in results_sorted:
            print(f"{r['token']:<8} {r['signals']:<10} {r['win_rate']:.1f}%{'':<7} {r['avg_return']:+.2f}%{'':<7} {r['sharpe']:.2f}")

if __name__ == "__main__":
    main()
