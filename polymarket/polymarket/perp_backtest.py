"""
perp_backtest.py — Walk-forward backtest for the FBB stock-perps strategy.

Pulls historical OHLC candles for each stock perp on the xyz dex via the
Hyperliquid info API, computes the FBB indicator across all bars, then walks
forward bar-by-bar:

    enter LONG  on BULL ENTR (open long at next bar's open)
    enter SHORT on BEAR ENTR
    exit  LONG  on stage in {EXTN UPUP, BULL EXST} OR cycleOff OR cat. stop
    exit  SHORT on stage in {EXTN DOWN, BEAR EXST} OR cycleOn  OR cat. stop
    time-stop after MAX_BARS_HELD bars
    one position per ticker at a time

Cat. stop = the FBB stop_dist from signal() — a safety net if a stage-flip
exit never triggers (the original TOS indicator has no stops, but live trading
without one is suicide).

Output: per-ticker rows + aggregate, and a CSV of every closed trade.

CLI:
    python3 -m agents.polymarket.perp_backtest --interval 5m --bars 1000
    python3 -m agents.polymarket.perp_backtest --tickers AAPL,NVDA,TSLA --interval 1m --bars 4000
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
    from . import perp_constants as C
    from . import perp_fbb as fbb
    from . import perp_hl_client as hl
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_constants as C
    from agents.polymarket import perp_fbb as fbb
    from agents.polymarket import perp_hl_client as hl

log = logging.getLogger("perp_backtest")

OUT_DIR = Path(__file__).parent / "data"
TRADES_CSV = OUT_DIR / "perp_backtest_trades.csv"
SUMMARY_JSON = OUT_DIR / "perp_backtest_summary.json"

# Backtest knobs
MAX_BARS_HELD = 200          # time-stop: ~16h on 5m bars; protects from forgotten positions
FEE_BPS = 4.5                # HL taker 4.5bps per side
WARMUP_BARS = 80             # need enough bars for EMA(33) + StdDev + 60-bar swing


def backtest_one(ticker: str, interval: str, bars: int) -> tuple[list[dict], dict]:
    """Run FBB walk-forward on one ticker. Returns (trades, summary)."""
    cs = hl.candles(ticker, interval, bars)
    if len(cs) < WARMUP_BARS + 50:
        return [], {"ticker": ticker, "bars": len(cs), "skip": "insufficient"}
    df = fbb.compute(fbb.candles_to_df(cs))
    if df.empty:
        return [], {"ticker": ticker, "bars": 0, "skip": "empty"}

    trades: list[dict] = []
    pos = None  # {side, entry_idx, entry_px, stop_px, stop_dist}
    fee = FEE_BPS / 1e4

    # Iterate bars; use bar i to fire signals, fill at bar i+1 open (avoid lookahead)
    closes = df["c"].to_numpy()
    opens = df["o"].to_numpy()
    highs = df["h"].to_numpy()
    lows = df["l"].to_numpy()
    stages = df["stage"].to_numpy()
    cycleOn = df["cycleOn"].to_numpy()
    cycleOff = df["cycleOff"].to_numpy()
    lower_618 = df["lower_618"].to_numpy()
    upper_618 = df["upper_618"].to_numpy()
    dev = df["dev"].to_numpy()
    n = len(df)
    ts = df.index

    for i in range(WARMUP_BARS, n - 1):
        # Manage open position with bar i's high/low + close, exit on close basis
        if pos is not None:
            side = pos["side"]
            held_bars = i - pos["entry_idx"]
            exit_reason = None
            exit_px = None

            # 1) intra-bar catastrophic stop
            if side == "LONG" and lows[i] <= pos["stop_px"]:
                exit_reason = "stop"
                exit_px = pos["stop_px"]
            elif side == "SHORT" and highs[i] >= pos["stop_px"]:
                exit_reason = "stop"
                exit_px = pos["stop_px"]

            # 2) stage-based exit (TOS rules) — evaluated at bar close
            if exit_reason is None:
                s = stages[i]
                if side == "LONG":
                    if s in ("EXTN UPUP", "BULL EXST"):
                        exit_reason = f"fbb_{s.lower().replace(' ', '_')}"
                    elif cycleOff[i]:
                        exit_reason = "fbb_cycle_off"
                else:
                    if s in ("EXTN DOWN", "BEAR EXST"):
                        exit_reason = f"fbb_{s.lower().replace(' ', '_')}"
                    elif cycleOn[i]:
                        exit_reason = "fbb_cycle_on"
                if exit_reason:
                    exit_px = closes[i]

            # 3) time-stop
            if exit_reason is None and held_bars >= MAX_BARS_HELD:
                exit_reason = "time_stop"
                exit_px = closes[i]

            if exit_reason is not None:
                diff = (exit_px - pos["entry_px"]) if side == "LONG" else (pos["entry_px"] - exit_px)
                ret = diff / pos["entry_px"]
                ret_net = ret - 2 * fee
                trades.append({
                    "ticker": ticker, "interval": interval,
                    "entry_ts": ts[pos["entry_idx"]].isoformat(),
                    "exit_ts": ts[i].isoformat(),
                    "side": side,
                    "entry": round(pos["entry_px"], 4),
                    "exit": round(exit_px, 4),
                    "stop": round(pos["stop_px"], 4),
                    "ret_bps": round(ret * 1e4, 2),
                    "ret_net_bps": round(ret_net * 1e4, 2),
                    "r_mult": round(diff / pos["stop_dist"], 3) if pos["stop_dist"] > 0 else None,
                    "hold_bars": held_bars,
                    "exit_reason": exit_reason,
                    "entry_stage": pos["entry_stage"],
                })
                pos = None

        if pos is not None:
            continue

        # Look for an entry on bar i; fill at bar i+1 open
        s = stages[i]
        if s == "BULL ENTR":
            fill = opens[i + 1]
            sd = max(fill - lower_618[i], (dev[i] or 0) * 0.5)
            if sd <= 0 or sd > fill * 0.05:    # sanity: stop <5% from fill
                continue
            pos = {"side": "LONG", "entry_idx": i + 1, "entry_px": fill,
                   "stop_px": fill - sd, "stop_dist": sd, "entry_stage": s}
        elif s == "BEAR ENTR":
            fill = opens[i + 1]
            sd = max(upper_618[i] - fill, (dev[i] or 0) * 0.5)
            if sd <= 0 or sd > fill * 0.05:
                continue
            pos = {"side": "SHORT", "entry_idx": i + 1, "entry_px": fill,
                   "stop_px": fill + sd, "stop_dist": sd, "entry_stage": s}

    # Force-close any final open position at last close so it's counted
    if pos is not None:
        i = n - 1
        exit_px = closes[i]
        diff = (exit_px - pos["entry_px"]) if pos["side"] == "LONG" else (pos["entry_px"] - exit_px)
        ret = diff / pos["entry_px"]
        ret_net = ret - 2 * fee
        trades.append({
            "ticker": ticker, "interval": interval,
            "entry_ts": ts[pos["entry_idx"]].isoformat(),
            "exit_ts": ts[i].isoformat(),
            "side": pos["side"],
            "entry": round(pos["entry_px"], 4),
            "exit": round(exit_px, 4),
            "stop": round(pos["stop_px"], 4),
            "ret_bps": round(ret * 1e4, 2),
            "ret_net_bps": round(ret_net * 1e4, 2),
            "r_mult": round(diff / pos["stop_dist"], 3) if pos["stop_dist"] > 0 else None,
            "hold_bars": i - pos["entry_idx"],
            "exit_reason": "force_eod",
            "entry_stage": pos["entry_stage"],
        })

    summary = summarize(ticker, interval, trades, n)
    return trades, summary


def summarize(ticker: str, interval: str, trades: list[dict], bars: int) -> dict:
    if not trades:
        return {"ticker": ticker, "interval": interval, "bars": bars,
                "trades": 0, "wr": None, "avg_ret_bps": 0.0, "sum_ret_bps": 0.0}
    n = len(trades)
    wins = sum(1 for t in trades if t["ret_net_bps"] > 0)
    s = sum(t["ret_net_bps"] for t in trades)
    avg = s / n
    longs = [t for t in trades if t["side"] == "LONG"]
    shorts = [t for t in trades if t["side"] == "SHORT"]
    return {
        "ticker": ticker, "interval": interval, "bars": bars,
        "trades": n, "wins": wins, "wr": round(wins / n, 4),
        "sum_ret_bps": round(s, 2),
        "avg_ret_bps": round(avg, 2),
        "longs": len(longs),
        "long_wr": round(sum(1 for t in longs if t["ret_net_bps"] > 0) / len(longs), 4) if longs else None,
        "shorts": len(shorts),
        "short_wr": round(sum(1 for t in shorts if t["ret_net_bps"] > 0) / len(shorts), 4) if shorts else None,
        "avg_hold_bars": round(sum(t["hold_bars"] for t in trades) / n, 1),
    }


def run(tickers: list[str], interval: str, bars: int) -> dict:
    all_trades: list[dict] = []
    per_ticker: list[dict] = []
    for tkr in tickers:
        try:
            tr, sm = backtest_one(tkr, interval, bars)
        except Exception as e:
            log.warning("%s failed: %s", tkr, e)
            continue
        all_trades.extend(tr)
        per_ticker.append(sm)
        wr = sm.get("wr")
        wr_s = f"{wr*100:.1f}%" if wr is not None else "—"
        log.info("%-7s trades=%-4d wr=%-7s sum_bps=%+8.1f avg=%+6.1fbps",
                 tkr, sm.get("trades", 0), wr_s,
                 sm.get("sum_ret_bps", 0), sm.get("avg_ret_bps", 0))

    # write trades csv
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if all_trades:
        cols = list(all_trades[0].keys())
        with open(TRADES_CSV, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            w.writerows(all_trades)

    # aggregate
    if all_trades:
        n = len(all_trades)
        wins = sum(1 for t in all_trades if t["ret_net_bps"] > 0)
        s = sum(t["ret_net_bps"] for t in all_trades)
        agg = {
            "trades": n, "wins": wins, "wr": round(wins / n, 4),
            "sum_ret_bps": round(s, 2),
            "avg_ret_bps": round(s / n, 2),
        }
    else:
        agg = {"trades": 0}

    summary = {
        "interval": interval, "bars_per_ticker": bars,
        "fee_bps_per_side": FEE_BPS,
        "tickers": tickers, "per_ticker": per_ticker,
        "aggregate": agg,
    }
    SUMMARY_JSON.write_text(json.dumps(summary, indent=2))
    log.info("wrote %d trades -> %s", len(all_trades), TRADES_CSV)
    log.info("summary -> %s", SUMMARY_JSON)
    return summary


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--tickers", default="",
                    help="comma-separated; default = full stock universe")
    ap.add_argument("--interval", default="5m")
    ap.add_argument("--bars", type=int, default=1500)
    ap.add_argument("--top", type=int, default=0,
                    help="limit to first N tickers (after filtering)")
    args = ap.parse_args()

    if args.tickers.strip():
        tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()]
    else:
        tickers = [a["base"] for a in hl.robinhood_agent_stock_universe()]
    if args.top:
        tickers = tickers[: args.top]

    log.info("backtesting %d tickers on %s, %d bars each",
             len(tickers), args.interval, args.bars)
    summary = run(tickers, args.interval, args.bars)
    agg = summary["aggregate"]
    print("\n=== AGGREGATE ===")
    print(json.dumps(agg, indent=2))


if __name__ == "__main__":
    main()
