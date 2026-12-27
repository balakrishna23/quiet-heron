"""
perp_rs_backtest.py — Walk-forward backtest for the RS perfect-long scanner
across all stock perps on the xyz dex and every enabled timeframe.

Mirrors perp_backtest.py (the FBB backtest) so results are comparable. Uses
the SAME exit logic the live trader runs (perp_rs.exit_signal): initial stop
= max(entry-bar low, entry - 1.5*ATR20), breakeven at +1R, MA20 trail at +2R,
target +3R, regime exit on 2 consecutive closes < MA20, time-stop 50 bars.

Fills at the NEXT bar's open (no lookahead). 4.5bps/side fee. Forced close at
last bar if a position is still open.

CLI:
    python3 -m agents.polymarket.perp_rs_backtest                      # full universe, all TFs
    python3 -m agents.polymarket.perp_rs_backtest --tfs 1h,4h          # subset of TFs
    python3 -m agents.polymarket.perp_rs_backtest --tickers AAPL,NVDA  # subset of tickers
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import sys
from pathlib import Path

import pandas as pd

try:
    from . import perp_hl_client as hl
    from . import perp_rs as rs
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_hl_client as hl
    from agents.polymarket import perp_rs as rs

log = logging.getLogger("perp_rs_backtest")

OUT_DIR = Path(__file__).parent / "data"
TRADES_CSV = OUT_DIR / "perp_rs_backtest_trades.csv"
SUMMARY_JSON = OUT_DIR / "perp_rs_backtest_summary.json"

FEE_BPS = 4.5
WARMUP = 220                   # need MA200 + 20 lookahead


def backtest_one(ticker: str, interval: str, bars: int) -> list[dict]:
    tdf, spy, qqq = rs.fetch_for(ticker, interval, bars)
    if tdf.empty or len(tdf) < WARMUP + 30:
        return []
    df = rs.compute(tdf, spy, qqq)

    o = df["o"].to_numpy(); h = df["h"].to_numpy()
    l = df["l"].to_numpy(); c = df["c"].to_numpy()
    ma20 = df["ma20"].to_numpy()
    atr20 = df["atr20"].to_numpy()
    isEntr = df["isEntr"].to_numpy()
    ts = df.index
    n = len(df)
    fee = FEE_BPS / 1e4

    trades: list[dict] = []
    pos = None
    for i in range(WARMUP, n - 1):
        # Manage open
        if pos is not None:
            pos["bars_in"] += 1
            px = c[i]
            ma = ma20[i] if not pd.isna(ma20[i]) else px
            move = px - pos["entry"]
            r = move / pos["stop_dist"] if pos["stop_dist"] > 0 else 0.0

            # ratchets
            if r >= rs.MATRAIL_TRIGGER_R and ma > pos["stop_px"]:
                pos["stop_px"] = max(pos["stop_px"], ma)
            elif r >= rs.BE_TRIGGER_R and pos["stop_px"] < pos["entry"]:
                pos["stop_px"] = pos["entry"]

            exit_reason = None
            exit_px = None
            # intra-bar stop
            if l[i] <= pos["stop_px"]:
                exit_reason, exit_px = "stop", pos["stop_px"]
            # target
            elif h[i] >= pos["target_px"]:
                exit_reason, exit_px = "target", pos["target_px"]
            else:
                # regime: 2 consecutive closes below MA20
                if px < ma:
                    pos["below"] += 1
                else:
                    pos["below"] = 0
                if pos["below"] >= rs.REGIME_EXIT_BARS:
                    exit_reason, exit_px = "regime_below_ma", px
                elif pos["bars_in"] >= rs.MAX_BARS_HELD:
                    exit_reason, exit_px = "time_stop", px

            if exit_reason:
                ret = (exit_px - pos["entry"]) / pos["entry"] - 2 * fee
                trades.append({
                    "ticker": ticker, "interval": interval,
                    "entry_ts": ts[pos["entry_idx"]].isoformat(),
                    "exit_ts": ts[i].isoformat(),
                    "side": "LONG",
                    "entry": round(pos["entry"], 4),
                    "exit": round(exit_px, 4),
                    "stop": round(pos["stop_px"], 4),
                    "target": round(pos["target_px"], 4),
                    "ret_bps": round(ret * 1e4, 2),
                    "r_mult": round((exit_px - pos["entry"]) / pos["stop_dist"], 3) if pos["stop_dist"] > 0 else None,
                    "hold_bars": pos["bars_in"],
                    "exit_reason": exit_reason,
                })
                pos = None

        if pos is not None:
            continue
        # Look for an entry on bar i; fill at bar i+1 open
        if not bool(isEntr[i]):
            continue
        fill = o[i + 1]
        atr_i = atr20[i]
        if pd.isna(atr_i) or atr_i <= 0:
            continue
        # initial stop = max(low_of_entry_bar, entry - 1.5*ATR)
        stop_floor = max(l[i], fill - rs.STOP_ATR_MULT * atr_i)
        stop_dist = max(fill - stop_floor, atr_i * 0.5)
        if stop_dist <= 0 or stop_dist > fill * 0.10:
            continue
        target_dist = stop_dist * rs.PROFIT_R
        pos = {"entry_idx": i + 1, "entry": fill, "stop_dist": stop_dist,
               "stop_px": fill - stop_dist, "target_px": fill + target_dist,
               "bars_in": 0, "below": 0}

    # force-close any open at last bar
    if pos is not None:
        i = n - 1
        exit_px = c[i]
        ret = (exit_px - pos["entry"]) / pos["entry"] - 2 * fee
        trades.append({
            "ticker": ticker, "interval": interval,
            "entry_ts": ts[pos["entry_idx"]].isoformat(),
            "exit_ts": ts[i].isoformat(),
            "side": "LONG",
            "entry": round(pos["entry"], 4),
            "exit": round(exit_px, 4),
            "stop": round(pos["stop_px"], 4),
            "target": round(pos["target_px"], 4),
            "ret_bps": round(ret * 1e4, 2),
            "r_mult": round((exit_px - pos["entry"]) / pos["stop_dist"], 3) if pos["stop_dist"] > 0 else None,
            "hold_bars": pos["bars_in"],
            "exit_reason": "force_eod",
        })
    return trades


def summarize_by(trades: list[dict], key: str) -> dict:
    if not trades:
        return {}
    df = pd.DataFrame(trades)
    g = df.groupby(key).agg(
        n=("ret_bps", "size"),
        wins=("ret_bps", lambda s: int((s > 0).sum())),
        sum_bps=("ret_bps", "sum"),
        avg_bps=("ret_bps", "mean"),
        med_bps=("ret_bps", "median"),
        avg_hold=("hold_bars", "mean"),
    ).round(2)
    g["wr"] = (g["wins"] / g["n"]).round(4)
    return g.to_dict(orient="index")


def run(tickers: list[str], tfs: list[str], bars: int) -> dict:
    all_trades: list[dict] = []
    for tf in tfs:
        for tkr in tickers:
            try:
                tr = backtest_one(tkr, tf, bars)
            except Exception as e:
                log.warning("%s/%s failed: %s", tkr, tf, e)
                continue
            all_trades.extend(tr)
        n_tf = sum(1 for t in all_trades if t["interval"] == tf)
        log.info("%-4s done — %d trades from this TF (running total %d)",
                 tf, n_tf, len(all_trades))

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if all_trades:
        cols = list(all_trades[0].keys())
        with open(TRADES_CSV, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            w.writerows(all_trades)
        df = pd.DataFrame(all_trades)
        n = len(df)
        wins = int((df["ret_bps"] > 0).sum())
        agg = {
            "trades": n, "wins": wins, "wr": round(wins / n, 4),
            "sum_ret_bps": round(df["ret_bps"].sum(), 2),
            "avg_ret_bps": round(df["ret_bps"].mean(), 2),
            "med_ret_bps": round(df["ret_bps"].median(), 2),
            "expectancy_R": round(df["r_mult"].mean(), 3) if "r_mult" in df else None,
        }
    else:
        agg = {"trades": 0}

    summary = {
        "tfs": tfs, "tickers": tickers, "bars_per_call": bars,
        "fee_bps_per_side": FEE_BPS, "warmup_bars": WARMUP,
        "aggregate": agg,
        "by_tf": summarize_by(all_trades, "interval"),
        "by_exit": summarize_by(all_trades, "exit_reason"),
        "by_ticker_top5": dict(sorted(
            summarize_by(all_trades, "ticker").items(),
            key=lambda kv: -kv[1].get("sum_bps", 0))[:5]),
    }
    SUMMARY_JSON.write_text(json.dumps(summary, indent=2, default=str))
    log.info("wrote %d trades -> %s", len(all_trades), TRADES_CSV)
    log.info("summary -> %s", SUMMARY_JSON)
    return summary


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--tickers", default="")
    ap.add_argument("--tfs", default="20m,1h,2h,4h,1d")
    ap.add_argument("--bars", type=int, default=500)
    args = ap.parse_args()
    tickers = ([t.strip().upper() for t in args.tickers.split(",") if t.strip()]
               if args.tickers else [a["base"] for a in hl.robinhood_agent_stock_universe()])
    tfs = [t.strip() for t in args.tfs.split(",") if t.strip()]
    log.info("RS backtest — %d tickers × %d TFs × %d bars",
             len(tickers), len(tfs), args.bars)
    summary = run(tickers, tfs, args.bars)
    print("\n=== AGGREGATE ===")
    print(json.dumps(summary["aggregate"], indent=2))
    print("\n=== BY TF ===")
    print(json.dumps(summary["by_tf"], indent=2, default=str))
    print("\n=== BY EXIT ===")
    print(json.dumps(summary["by_exit"], indent=2, default=str))


if __name__ == "__main__":
    main()
