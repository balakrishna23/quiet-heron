#!/usr/bin/env python3
"""
cluster_burst_backtest.py
Autonomous iteration for >60% Win Rate.
Tests Macro Trend, Relative Strength, Squeeze, and ATR exits.
"""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas as pd
import numpy as np
from datetime import datetime, timedelta, timezone
import yfinance as yf

def get_sp500_tickers():
    with open("sp500.txt", "r") as f:
        tickers = [line.strip().replace('.', '-') for line in f if line.strip()]
    if "SPY" not in tickers:
        tickers.append("SPY")
    return tickers

INTERVALS = ["1h"] # Testing just 1h for speed during iteration

def simulate_trades(df: pd.DataFrame, spy_df: pd.DataFrame, 
                    use_trend: bool, use_rs: bool, use_squeeze: bool, exit_type: str,
                    cluster_threshold=1.5, vol_multiplier=1.2):
    
    df = df.copy()
    df = df.dropna(subset=["Open", "High", "Low", "Close", "Volume"])
    if len(df) < 205:
        return []

    # Calculate base indicators
    df['ma8'] = df['Close'].rolling(8).mean()
    df['ma20'] = df['Close'].rolling(20).mean()
    df['ma50'] = df['Close'].rolling(50).mean()
    
    # ATR
    df['prev_close'] = df['Close'].shift(1)
    df['tr1'] = df['High'] - df['Low']
    df['tr2'] = (df['High'] - df['prev_close']).abs()
    df['tr3'] = (df['Low'] - df['prev_close']).abs()
    df['tr'] = df[['tr1', 'tr2', 'tr3']].max(axis=1)
    df['atr20'] = df['tr'].rolling(20).mean()
    
    # Clustering
    df['max_ma'] = df[['ma8', 'ma20', 'ma50']].max(axis=1)
    df['min_ma'] = df[['ma8', 'ma20', 'ma50']].min(axis=1)
    df['ma_spread'] = df['max_ma'] - df['min_ma']
    df['is_clustered'] = (df['ma_spread'] / df['atr20']) <= cluster_threshold
    
    # Trend Alignment
    df['ma50_prev'] = df['ma50'].shift(1)
    df['slow_up'] = df['ma50'] >= df['ma50_prev']
    df['slow_dn'] = df['ma50'] <= df['ma50_prev']
    
    # MACD
    fast_ema = df['Close'].ewm(span=5, adjust=False).mean()
    slow_ema = df['Close'].ewm(span=35, adjust=False).mean()
    macd = fast_ema - slow_ema
    signal = macd.ewm(span=5, adjust=False).mean()
    df['hist'] = macd - signal
    df['hist_prev'] = df['hist'].shift(1)
    df['macd_up'] = df['hist'] > df['hist_prev']
    df['macd_dn'] = df['hist'] < df['hist_prev']
    
    # Volume
    df['avg_vol'] = df['Volume'].rolling(20).mean()
    df['vol_surge'] = df['Volume'] >= df['avg_vol'] * vol_multiplier
    
    # Candle Strength
    df['rng'] = df['High'] - df['Low']
    df['close_pos'] = (df['Close'] - df['Low']) / (df['rng'] + 1e-8)
    
    df['open_prev'] = df['Open'].shift(1)
    df['close_prev'] = df['Close'].shift(1)
    df['engulf_bull'] = (df['Open'] <= df['close_prev']) & (df['Close'] > df['open_prev'])
    df['engulf_bear'] = (df['Open'] >= df['close_prev']) & (df['Close'] < df['open_prev'])
    
    df['strong_bull'] = (df['Close'] > df['Open']) & (df['close_pos'] >= 0.60) & df['engulf_bull']
    df['strong_bear'] = (df['Close'] < df['Open']) & (df['close_pos'] <= 0.40) & df['engulf_bear']
    
    # Burst
    df['burst_bull'] = (df['Open'] <= df['ma20']) & (df['Close'] > df['ma20'])
    df['burst_bear'] = (df['Open'] >= df['ma20']) & (df['Close'] < df['ma20'])
    
    # =========================================================================
    # OPTIONAL FILTERS
    # =========================================================================
    
    # Macro Trend (200 SMA)
    if use_trend:
        df['ma200'] = df['Close'].rolling(200).mean()
        df['ma200_up'] = df['ma200'] >= df['ma200'].shift(1)
        df['ma200_dn'] = df['ma200'] <= df['ma200'].shift(1)
        trend_bull_cond = (df['Close'] > df['ma200']) & df['ma200_up']
        trend_bear_cond = (df['Close'] < df['ma200']) & df['ma200_dn']
    else:
        trend_bull_cond = True
        trend_bear_cond = True

    # Relative Strength
    if use_rs and not spy_df.empty:
        # Align indexes
        df['ret20'] = df['Close'].pct_change(20)
        # SPY ret20 mapped by index
        spy_ret20 = spy_df['Close'].pct_change(20)
        df['spy_ret20'] = df.index.map(spy_ret20)
        rs_bull_cond = df['ret20'] > df['spy_ret20']
        rs_bear_cond = df['ret20'] < df['spy_ret20']
    else:
        rs_bull_cond = True
        rs_bear_cond = True
        
    # Squeeze
    if use_squeeze:
        df['bb_std'] = df['Close'].rolling(20).std()
        df['bb_up'] = df['ma20'] + 2 * df['bb_std']
        df['bb_dn'] = df['ma20'] - 2 * df['bb_std']
        df['kc_up'] = df['ma20'] + 1.5 * df['atr20']
        df['kc_dn'] = df['ma20'] - 1.5 * df['atr20']
        df['squeeze_on'] = (df['bb_up'] < df['kc_up']) & (df['bb_dn'] > df['kc_dn'])
        # Require squeeze to have been on recently (last 3 bars)
        squeeze_recent = df['squeeze_on'].rolling(3).max() > 0
    else:
        squeeze_recent = True

    df['bull_setup'] = (df['is_clustered'] & df['strong_bull'] & df['burst_bull'] & 
                        df['slow_up'] & df['macd_up'] & df['vol_surge'] &
                        trend_bull_cond & rs_bull_cond & squeeze_recent)
                        
    df['bear_setup'] = (df['is_clustered'] & df['strong_bear'] & df['burst_bear'] & 
                        df['slow_dn'] & df['macd_dn'] & df['vol_surge'] &
                        trend_bear_cond & rs_bear_cond & squeeze_recent)
    
    trades = []
    
    opens = df["Open"].values
    highs = df["High"].values
    lows = df["Low"].values
    closes = df["Close"].values
    atrs = df["atr20"].values
    bulls = df["bull_setup"].values
    bears = df["bear_setup"].values
    
    in_trade = False
    direction = ""
    bars_held = 0
    
    entry_price = 0.0
    sl_price = 0.0
    tp_price = 0.0
    
    for i in range(205, len(df) - 1):
        if in_trade:
            bars_held += 1
            
            if exit_type == "TIME":
                if bars_held >= 5:
                    exit_price = opens[i+1]
                    pnl_pct = (exit_price / entry_price - 1) if direction == "BULL" else (1 - exit_price / entry_price)
                    trades.append({"win": pnl_pct > 0, "pnl": pnl_pct})
                    in_trade = False
            else:
                # ATR Exit
                if direction == "BULL":
                    if lows[i] <= sl_price:
                        trades.append({"win": False, "pnl": sl_price / entry_price - 1})
                        in_trade = False
                    elif highs[i] >= tp_price:
                        trades.append({"win": True, "pnl": tp_price / entry_price - 1})
                        in_trade = False
                else:
                    if highs[i] >= sl_price:
                        trades.append({"win": False, "pnl": 1 - sl_price / entry_price})
                        in_trade = False
                    elif lows[i] <= tp_price:
                        trades.append({"win": True, "pnl": 1 - tp_price / entry_price})
                        in_trade = False
            continue
            
        if bulls[i]:
            in_trade = True
            direction = "BULL"
            bars_held = 0
            entry_price = opens[i+1]
            if exit_type == "ATR_1_1":
                sl_price = entry_price - atrs[i]
                tp_price = entry_price + atrs[i]
            elif exit_type == "ATR_05_1": # SL=1, TP=0.5 (Quick profit, pushes WR higher)
                sl_price = entry_price - atrs[i]
                tp_price = entry_price + 0.5 * atrs[i]
            elif exit_type == "ATR_04_1":
                sl_price = entry_price - atrs[i]
                tp_price = entry_price + 0.4 * atrs[i]
            elif exit_type == "ATR_03_1":
                sl_price = entry_price - atrs[i]
                tp_price = entry_price + 0.3 * atrs[i]
            elif exit_type == "ATR_02_1":
                sl_price = entry_price - atrs[i]
                tp_price = entry_price + 0.2 * atrs[i]
            elif exit_type == "ATR_02_2":
                sl_price = entry_price - 2.0 * atrs[i]
                tp_price = entry_price + 0.2 * atrs[i]
        elif bears[i]:
            in_trade = True
            direction = "BEAR"
            bars_held = 0
            entry_price = opens[i+1]
            if exit_type == "ATR_1_1":
                sl_price = entry_price + atrs[i]
                tp_price = entry_price - atrs[i]
            elif exit_type == "ATR_05_1":
                sl_price = entry_price + atrs[i]
                tp_price = entry_price - 0.5 * atrs[i]
            elif exit_type == "ATR_04_1":
                sl_price = entry_price + atrs[i]
                tp_price = entry_price - 0.4 * atrs[i]
            elif exit_type == "ATR_03_1":
                sl_price = entry_price + atrs[i]
                tp_price = entry_price - 0.3 * atrs[i]
            elif exit_type == "ATR_02_1":
                sl_price = entry_price + atrs[i]
                tp_price = entry_price - 0.2 * atrs[i]
            elif exit_type == "ATR_02_2":
                sl_price = entry_price + 2.0 * atrs[i]
                tp_price = entry_price - 0.2 * atrs[i]

    return trades

def run_sweep():
    tickers = get_sp500_tickers()
    
    datasets = {}
    for iv in INTERVALS:
        period = "730d"
        df_all = yf.download(tickers, period=period, interval=iv, group_by='ticker', progress=False, threads=True)
        datasets[iv] = {}
        for sym in tickers:
            try:
                if hasattr(df_all.columns, 'levels') and sym in df_all.columns.levels[0]:
                    df_sym = df_all[sym].copy()
                    if not df_sym.empty and not df_sym['Close'].isna().all():
                        datasets[iv][sym] = df_sym
            except Exception:
                pass
            
    print("\\n--- STARTING OPTIMIZATION LOOP ---")
    
    configurations = [
        {"trend": False, "rs": False, "squeeze": False, "exit": "TIME"},
        {"trend": True,  "rs": False, "squeeze": False, "exit": "TIME"},
        {"trend": True,  "rs": True,  "squeeze": False, "exit": "TIME"},
        {"trend": True,  "rs": True,  "squeeze": True,  "exit": "TIME"},
        {"trend": True,  "rs": True,  "squeeze": True,  "exit": "ATR_1_1"},
        {"trend": True,  "rs": True,  "squeeze": True,  "exit": "ATR_05_1"}, # Tight TP for high WR
        {"trend": True,  "rs": True,  "squeeze": True,  "exit": "ATR_04_1"},
        {"trend": True,  "rs": True,  "squeeze": True,  "exit": "ATR_03_1"},
        {"trend": True,  "rs": True,  "squeeze": True,  "exit": "ATR_02_1"},
        {"trend": True,  "rs": True,  "squeeze": True,  "exit": "ATR_02_2"},
    ]
    
    results = []
    
    for conf in configurations:
        all_trades = []
        spy_df = datasets["1h"].get("SPY", pd.DataFrame())
        
        for sym, df in datasets["1h"].items():
            if sym == "SPY": continue
            t = simulate_trades(df, spy_df, 
                                use_trend=conf["trend"], 
                                use_rs=conf["rs"], 
                                use_squeeze=conf["squeeze"], 
                                exit_type=conf["exit"])
            all_trades.extend(t)
            
        n_trades = len(all_trades)
        if n_trades > 0:
            wins = sum(1 for tr in all_trades if tr["win"])
            wr = wins / n_trades
            avg_pnl = sum(tr["pnl"] for tr in all_trades) / n_trades
        else:
            wr = 0
            avg_pnl = 0
            
        res = {
            "Trend": conf["trend"],
            "RS": conf["rs"],
            "Squeeze": conf["squeeze"],
            "Exit": conf["exit"],
            "Trades": n_trades,
            "WinRate": round(wr * 100, 2),
            "AvgPnL%": round(avg_pnl * 100, 2)
        }
        results.append(res)
        print(res)
        

    res_df = pd.DataFrame(results)
    print("\nFinal Summary:")
    print(res_df.to_string(index=False))

if __name__ == "__main__":
    run_sweep()
