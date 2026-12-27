"""
perp_research.py — Systematic edge-research harness (the P0 gatekeeper).

No real money is risked on an unvalidated edge. This harness sweeps a strategy
across a parameter grid, interval, and asset set, runs a WALK-FORWARD split
(train on the first TRAIN_FRAC of history, evaluate only on the held-out tail),
and reports out-of-sample metrics. A config only "PASSES" if, on the OOS tail,
it clears MIN_OOS_TRADES and shows positive expectancy + profit factor > 1.

It currently sweeps the FBB engine — the only one with a backtestable sample
(RS fires ~2× over all available HL history → flagged INSUFFICIENT, not a WR).
The FBB indicator math lives in perp_fbb; this harness re-implements the fill
loop so it can vary stop / target / exit params per config without mutating
module globals.

Metrics per config (OOS only):
    trades, wr, avg_bps, expectancy_R, profit_factor, max_dd_bps, sharpe_bar
    verdict ∈ {PASS, FAIL, INSUFFICIENT}

CLI:
    python3 -m agents.polymarket.perp_research                       # default FBB grid
    python3 -m agents.polymarket.perp_research --interval 5m --bars 2000 --top 15
"""

from __future__ import annotations

import argparse
import itertools
import json
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd

try:
    from . import perp_fbb as fbb
    from . import perp_hl_client as hl
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_fbb as fbb
    from agents.polymarket import perp_hl_client as hl

log = logging.getLogger("perp_research")

OUT_DIR = Path(__file__).parent / "data"
RESULTS_JSON = OUT_DIR / "perp_research_results.json"

FEE_BPS = 4.5
TRAIN_FRAC = 0.6          # first 60% = in-sample, last 40% = OOS evaluation
WARMUP = 80
MIN_OOS_TRADES = 30      # below this, WR is noise → INSUFFICIENT


# ─────────────────────────────────────────────────────────────────────────────
# Parametrised FBB fill loop (operates on a precomputed indicator frame)
# ─────────────────────────────────────────────────────────────────────────────
def _simulate(df: pd.DataFrame, start_i: int, end_i: int, *,
              longs_only: bool, no_cycle_exit: bool,
              r_multiple: float, stop_mult: float,
              max_held: int) -> list[dict]:
    """Walk bars [start_i, end_i) on a frame already carrying FBB columns.
    Returns closed-trade dicts with ret_net_bps + r_mult."""
    o = df["o"].to_numpy(); h = df["h"].to_numpy()
    l = df["l"].to_numpy(); c = df["c"].to_numpy()
    stage = df["stage"].to_numpy()
    cycleOn = df["cycleOn"].to_numpy(); cycleOff = df["cycleOff"].to_numpy()
    lower_618 = df["lower_618"].to_numpy(); upper_618 = df["upper_618"].to_numpy()
    dev = df["dev"].to_numpy()
    fee = FEE_BPS / 1e4
    trades: list[dict] = []
    pos = None

    for i in range(start_i, min(end_i, len(df) - 1)):
        if pos is not None:
            side = pos["side"]; held = i - pos["ei"]
            rsn = xpx = None
            if side == "LONG" and l[i] <= pos["sp"]:
                rsn, xpx = "stop", pos["sp"]
            elif side == "SHORT" and h[i] >= pos["sp"]:
                rsn, xpx = "stop", pos["sp"]
            if rsn is None:
                s = stage[i]
                if side == "LONG":
                    if s in ("EXTN UPUP", "BULL EXST"):
                        rsn, xpx = "exst", c[i]
                    elif (not no_cycle_exit) and cycleOff[i]:
                        rsn, xpx = "cyc", c[i]
                    elif c[i] >= pos["tp"]:
                        rsn, xpx = "target", pos["tp"]
                else:
                    if s in ("EXTN DOWN", "BEAR EXST"):
                        rsn, xpx = "exst", c[i]
                    elif (not no_cycle_exit) and cycleOn[i]:
                        rsn, xpx = "cyc", c[i]
                    elif c[i] <= pos["tp"]:
                        rsn, xpx = "target", pos["tp"]
            if rsn is None and held >= max_held:
                rsn, xpx = "time", c[i]
            if rsn:
                diff = (xpx - pos["e"]) if side == "LONG" else (pos["e"] - xpx)
                ret = diff / pos["e"] - 2 * fee
                trades.append({"ret_net_bps": ret * 1e4,
                               "r_mult": diff / pos["sd"] if pos["sd"] > 0 else 0.0,
                               "reason": rsn})
                pos = None
        if pos is not None:
            continue
        s = stage[i]
        if s == "BULL ENTR":
            fill = o[i + 1]
            sd = max(fill - lower_618[i], (dev[i] or 0) * 0.5) * stop_mult
            if 0 < sd <= fill * 0.05:
                pos = {"side": "LONG", "ei": i + 1, "e": fill, "sd": sd,
                       "sp": fill - sd, "tp": fill + sd * r_multiple}
        elif s == "BEAR ENTR" and not longs_only:
            fill = o[i + 1]
            sd = max(upper_618[i] - fill, (dev[i] or 0) * 0.5) * stop_mult
            if 0 < sd <= fill * 0.05:
                pos = {"side": "SHORT", "ei": i + 1, "e": fill, "sd": sd,
                       "sp": fill + sd, "tp": fill - sd * r_multiple}
    return trades


def _metrics(trades: list[dict]) -> dict:
    n = len(trades)
    if n == 0:
        return {"trades": 0, "verdict": "INSUFFICIENT"}
    rets = np.array([t["ret_net_bps"] for t in trades])
    rmul = np.array([t["r_mult"] for t in trades])
    wins = rets[rets > 0]; losses = rets[rets <= 0]
    gross_win = wins.sum() if len(wins) else 0.0
    gross_loss = -losses.sum() if len(losses) else 0.0
    pf = (gross_win / gross_loss) if gross_loss > 0 else (float("inf") if gross_win > 0 else 0.0)
    # max drawdown on the cumulative bps curve
    cum = np.cumsum(rets)
    peak = np.maximum.accumulate(cum)
    max_dd = float((peak - cum).max()) if n else 0.0
    sharpe = float(rets.mean() / rets.std()) if rets.std() > 0 else 0.0
    return {
        "trades": n,
        "wr": round(float((rets > 0).mean()), 4),
        "avg_bps": round(float(rets.mean()), 2),
        "sum_bps": round(float(rets.sum()), 1),
        "expectancy_R": round(float(rmul.mean()), 3),
        "profit_factor": round(pf, 3) if pf != float("inf") else 999.0,
        "max_dd_bps": round(max_dd, 1),
        "sharpe_bar": round(sharpe, 3),
    }


def _verdict(m: dict) -> str:
    if m.get("trades", 0) < MIN_OOS_TRADES:
        return "INSUFFICIENT"
    if m["avg_bps"] > 0 and m["profit_factor"] > 1.0 and m["expectancy_R"] > 0:
        return "PASS"
    return "FAIL"


# ─────────────────────────────────────────────────────────────────────────────
# Sweep
# ─────────────────────────────────────────────────────────────────────────────
def run(tickers: list[str], interval: str, bars: int, grid: dict) -> dict:
    # Pre-fetch + precompute FBB once per ticker (params here don't change the
    # indicator, only the fill/exit logic → big speedup).
    frames = {}
    for tkr in tickers:
        cs = hl.candles(tkr, interval, bars)
        if len(cs) < WARMUP + 60:
            continue
        df = fbb.compute(fbb.candles_to_df(cs))
        if not df.empty:
            frames[tkr] = df
    log.info("loaded %d/%d tickers with usable frames", len(frames), len(tickers))

    keys = list(grid.keys())
    combos = list(itertools.product(*(grid[k] for k in keys)))
    log.info("evaluating %d param combos (walk-forward OOS)", len(combos))

    results = []
    for combo in combos:
        params = dict(zip(keys, combo))
        is_trades, oos_trades = [], []
        for tkr, df in frames.items():
            n = len(df)
            split = int(n * TRAIN_FRAC)
            is_trades += _simulate(df, WARMUP, split, **params)
            oos_trades += _simulate(df, max(split, WARMUP), n, **params)
        m_is = _metrics(is_trades)
        m_oos = _metrics(oos_trades)
        results.append({
            "params": params,
            "in_sample": m_is,
            "oos": m_oos,
            "verdict": _verdict(m_oos),
        })

    # rank: PASS first, then by OOS avg_bps
    rank = {"PASS": 0, "FAIL": 1, "INSUFFICIENT": 2}
    results.sort(key=lambda r: (rank[r["verdict"]], -r["oos"].get("avg_bps", -1e9)))

    summary = {
        "interval": interval, "bars": bars, "tickers": len(frames),
        "train_frac": TRAIN_FRAC, "min_oos_trades": MIN_OOS_TRADES,
        "fee_bps_per_side": FEE_BPS,
        "n_configs": len(results),
        "n_pass": sum(1 for r in results if r["verdict"] == "PASS"),
        "results": results,
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_JSON.write_text(json.dumps(summary, indent=2))
    return summary


DEFAULT_GRID = {
    "longs_only": [True, False],
    "no_cycle_exit": [True, False],
    "r_multiple": [1.5, 2.0, 3.0],
    "stop_mult": [0.7, 1.0, 1.5],
    "max_held": [100, 200],
}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--tickers", default="")
    ap.add_argument("--interval", default="5m")
    ap.add_argument("--bars", type=int, default=2000)
    ap.add_argument("--top", type=int, default=12)
    args = ap.parse_args()
    tickers = ([t.strip().upper() for t in args.tickers.split(",") if t.strip()]
               if args.tickers else [a["base"] for a in hl.robinhood_agent_stock_universe()])
    log.info("research: %d tickers × %s × %d bars", len(tickers), args.interval, args.bars)
    summary = run(tickers, args.interval, args.bars, DEFAULT_GRID)

    print(f"\n=== {summary['n_pass']}/{summary['n_configs']} configs PASS "
          f"(OOS, ≥{MIN_OOS_TRADES} trades, PF>1, +expectancy) ===\n")
    print(f"{'verdict':12s} {'longs':6s} {'noCyc':6s} {'R':4s} {'stopX':6s} "
          f"{'held':5s} | {'OOS_n':6s} {'OOS_wr':7s} {'OOS_avg':8s} {'OOS_PF':7s} {'OOS_exp':8s}")
    for r in summary["results"][:args.top]:
        p = r["params"]; o = r["oos"]
        print(f"{r['verdict']:12s} {str(p['longs_only']):6s} {str(p['no_cycle_exit']):6s} "
              f"{p['r_multiple']:<4} {p['stop_mult']:<6} {p['max_held']:<5} | "
              f"{o.get('trades',0):<6} "
              f"{(str(round(o['wr']*100,1))+'%') if 'wr' in o else '-':7s} "
              f"{o.get('avg_bps','-'):<8} {o.get('profit_factor','-'):<7} "
              f"{o.get('expectancy_R','-'):<8}")


if __name__ == "__main__":
    main()
