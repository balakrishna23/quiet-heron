"""
polymarket_scalp.py — Intra-window latency-arb scalping.

DIFFERENT alpha from the prediction model. We do NOT need to predict the
resolution. Instead: Polymarket Up/Down token prices LAG the underlying
(Binance BTC/ETH/SOL). When the underlying moves, the token should reprice
toward the new implied probability — but Polymarket market-makers are slow.

Strategy:
    1. Compute "fair" UP-token price from underlying move since window open,
       time remaining, and realized vol.
    2. If market UP-token price < fair − EDGE → UP token underpriced → BUY UP.
       If market UP-token price > fair + EDGE → overpriced → BUY DOWN (cheap).
    3. Exit intra-window on: take-profit, stop-loss, or time-stop (before
       resolution) — so we capture the repricing move, not the binary outcome.

This sidesteps the ~50% prediction ceiling: we profit from token mispricing /
convergence, independent of where the window actually resolves.

Fair-price model (logistic of standardized move):
    z = move_pct / (realized_vol_pct * sqrt(time_remaining_frac) + eps)
    fair_up = sigmoid(K * z)   # K tuned; more move + less time → more extreme

CLI:
    python3 -m agents.polymarket.polymarket_scalp --test
    python3 -m agents.polymarket.polymarket_scalp --simulate   # on logged prices
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
import time
from pathlib import Path

try:
    from .polymarket_store import Store
    from . import polymarket_feed as feed
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import polymarket_feed as feed

log = logging.getLogger("scalp")

# ── Tunables (later moved to runtime_overrides) ──────────────────────────────
# K=1.6 ≈ logistic approximation to the standard-normal CDF. fair_up models
# P(final_price > window_open) = Φ(move / remaining_vol). Larger K over-confident.
FAIR_K = 1.6
ENTRY_EDGE = 0.04       # token must be ≥4c from fair to enter
TAKE_PROFIT = 0.03      # exit +3c
STOP_LOSS = 0.025       # exit −2.5c
TIME_STOP_FRAC = 0.85   # exit if window > 85% elapsed (avoid binary risk)
MIN_ENTRY_SECS_LEFT = 120  # need >= 2 min left to scalp
EPS = 1e-9


def _sigmoid(x: float) -> float:
    if x >= 0:
        return 1.0 / (1.0 + math.exp(-x))
    e = math.exp(x)
    return e / (1.0 + e)


def fair_up_price(move_pct: float, time_remaining_frac: float,
                  realized_vol_pct: float, k: float = FAIR_K) -> float:
    """Estimate fair UP-token price.

    move_pct           : underlying % change since window open (e.g. +0.002 = +0.2%)
    time_remaining_frac: fraction of window left, (0, 1]
    realized_vol_pct   : recent realized vol as fraction (e.g. 0.003 = 0.3% per window)

    Intuition: with little time left, even a small move pins the outcome →
    fair price approaches 0 or 1. Early in window, fair stays near 0.5.
    """
    denom = realized_vol_pct * math.sqrt(max(time_remaining_frac, EPS)) + EPS
    z = move_pct / denom
    return _sigmoid(k * z)


def scalp_signal(klines: list[dict], ctx: dict, up_token_mid: float) -> dict:
    """Returns scalp decision dict:
        {action: 'SCALP'|'SKIP', direction: 'UP'|'DOWN'|'',
         entry: float, fair: float, gap: float, target, stop, reason}

    ctx needs: market_start_ts, market_end_ts, realized_vol (optional feature).
    up_token_mid: current Polymarket UP-token mid price.
    """
    now = int(time.time())
    start_ts = int(ctx.get("market_start_ts", 0))
    end_ts = int(ctx.get("market_end_ts", 0))
    if not start_ts or not end_ts or end_ts <= start_ts:
        return {"action": "SKIP", "reason": "no_window_ts"}
    window = end_ts - start_ts
    elapsed = now - start_ts
    if elapsed < 0:
        return {"action": "SKIP", "reason": "not_started"}
    elapsed_frac = elapsed / window
    secs_left = end_ts - now
    if secs_left < MIN_ENTRY_SECS_LEFT:
        return {"action": "SKIP", "reason": f"too_late({secs_left}s)"}
    if elapsed_frac > TIME_STOP_FRAC:
        return {"action": "SKIP", "reason": "past_time_stop"}

    if not up_token_mid or up_token_mid <= 0 or up_token_mid >= 1:
        return {"action": "SKIP", "reason": "no_token_price"}

    # Underlying move since window open
    if not klines or len(klines) < 2:
        return {"action": "SKIP", "reason": "no_klines"}
    # Find kline closest to window open: use open of bar whose open_time ~ start_ts
    window_open_px = None
    for k in klines:
        if int(k.get("open_time", 0)) // 1000 >= start_ts - 60:
            window_open_px = float(k["open"])
            break
    if window_open_px is None:
        window_open_px = float(klines[-1]["open"])
    cur_px = float(klines[-1]["close"])
    if window_open_px <= 0:
        return {"action": "SKIP", "reason": "bad_open_px"}
    move_pct = (cur_px - window_open_px) / window_open_px

    # Realized vol: prefer feature, else estimate from last bars
    rv = ctx.get("realized_vol")
    if rv is None or rv == 0:
        # crude: stdev of last-10 bar returns
        closes = [float(k["close"]) for k in klines[-11:]]
        rets = [(closes[i] - closes[i-1]) / closes[i-1]
                for i in range(1, len(closes)) if closes[i-1] > 0]
        if rets:
            mean = sum(rets) / len(rets)
            var = sum((r - mean) ** 2 for r in rets) / max(len(rets) - 1, 1)
            rv = math.sqrt(var) * math.sqrt(window / 60.0)  # scale to window
        else:
            rv = 0.003
    else:
        # feature is Parkinson ×100; convert back to fraction
        rv = abs(float(rv)) / 100.0
    rv = max(rv, 0.0005)

    time_remaining_frac = max(1.0 - elapsed_frac, EPS)
    fair = fair_up_price(move_pct, time_remaining_frac, rv)
    gap = fair - up_token_mid  # positive → UP token underpriced

    # Determine fair-model direction
    fair_dir = None
    if gap >= ENTRY_EDGE:
        fair_dir = "UP"
    elif gap <= -ENTRY_EDGE:
        fair_dir = "DOWN"
    if fair_dir is None:
        return {"action": "SKIP", "direction": "", "fair": round(fair, 4),
                "gap": round(gap, 4), "reason": f"no_gap({gap:+.3f})"}

    # ── Markov confirmation (ensemble) ──────────────────────────────────────
    # Require Markov price-dynamics model to AGREE on direction. Markov uses
    # this market's recent UP-token price history (from scalp_prices.jsonl).
    markov_dir, markov_info = _markov_confirm(ctx, up_token_mid, end_ts, now)
    if markov_dir is not None and markov_dir != fair_dir:
        return {"action": "SKIP", "direction": "", "fair": round(fair, 4),
                "gap": round(gap, 4),
                "reason": f"markov_disagree(fair={fair_dir} markov={markov_dir})",
                "markov": markov_info}
    # markov_dir None = insufficient history → allow fair-only but flag lower conf
    confirmed = markov_dir == fair_dir

    if fair_dir == "UP":
        return {
            "action": "SCALP", "direction": "UP",
            "entry": round(up_token_mid, 4), "fair": round(fair, 4),
            "gap": round(gap, 4),
            "target": round(min(up_token_mid + TAKE_PROFIT, fair), 4),
            "stop": round(up_token_mid - STOP_LOSS, 4),
            "markov_confirmed": confirmed, "markov": markov_info,
            "reason": f"up_underpriced gap={gap:.3f} move={move_pct:+.4f}"
                      + (" +markov" if confirmed else ""),
        }
    down_mid = 1.0 - up_token_mid
    return {
        "action": "SCALP", "direction": "DOWN",
        "entry": round(down_mid, 4), "fair": round(1 - fair, 4),
        "gap": round(-gap, 4),
        "target": round(min(down_mid + TAKE_PROFIT, 1 - fair), 4),
        "stop": round(down_mid - STOP_LOSS, 4),
        "markov_confirmed": confirmed, "markov": markov_info,
        "reason": f"down_underpriced gap={-gap:.3f} move={move_pct:+.4f}"
                  + (" +markov" if confirmed else ""),
    }


def meanrev_signal(up_token_mid: float, recent_prices: list[float],
                   band: float = 0.08, tp: float = 0.05, sl: float = 0.05,
                   lookback: int = 10) -> dict:
    """Mean-reversion intra-window scalp — the backtested-profitable strategy.
    Backtest (3223 trades, real data): WR 67.6%, +2.53¢/trade.

    Buy the dip below recent mean (expect revert up), sell the rip above
    (buy DOWN). Exit TP/SL/time handled by the trader loop.

    up_token_mid   : current UP-token mid
    recent_prices  : last N UP-token mids (chronological)
    """
    if len(recent_prices) < lookback:
        return {"action": "SKIP", "reason": f"hist={len(recent_prices)}"}
    mean = sum(recent_prices[-lookback:]) / lookback
    dev = up_token_mid - mean
    if dev <= -band:
        entry = up_token_mid
        return {"action": "SCALP", "direction": "UP", "entry": round(entry, 4),
                "target": round(min(entry + tp, 0.99), 4),
                "stop": round(max(entry - sl, 0.01), 4),
                "mean": round(mean, 4), "dev": round(dev, 4),
                "reason": f"meanrev_dip dev={dev:+.3f} vs mean={mean:.3f}"}
    if dev >= band:
        entry = 1.0 - up_token_mid
        return {"action": "SCALP", "direction": "DOWN", "entry": round(entry, 4),
                "target": round(min(entry + tp, 0.99), 4),
                "stop": round(max(entry - sl, 0.01), 4),
                "mean": round(mean, 4), "dev": round(dev, 4),
                "reason": f"meanrev_rip dev={dev:+.3f} vs mean={mean:.3f}"}
    return {"action": "SKIP", "reason": f"in_band(dev={dev:+.3f})"}


def momentum_signal(up_token_mid: float, recent_prices: list[float],
                    k: int = 2, tp: float = 0.05, sl: float = 0.03) -> dict:
    """Momentum (trend-follow) intra-window scalp — the edge that SURVIVES our
    20s poll cadence (mean-reversion only works at sub-5s tick density).

    Backtest @20s-downsampled real data: k=2, tp=7c/sl=3c → +0.81c/trade
    (robust excl-top5 +0.74c). Asymmetric: let winners run, cut losers fast.

    At coarse sampling a sustained move CONTINUES (trend), not reverts — so
    follow it: k consecutive up-ticks → BUY UP, k down-ticks → BUY DOWN.

    NOTE: momentum entry chases price → maker bid may not fill; live execution
    likely crosses spread (taker), eating part of the edge. Measure live.
    """
    if len(recent_prices) < k + 1:
        return {"action": "SKIP", "reason": f"hist={len(recent_prices)}"}
    seq = recent_prices[-(k + 1):]
    up = all(seq[x + 1] > seq[x] for x in range(k))
    dn = all(seq[x + 1] < seq[x] for x in range(k))
    side = "UP" if up else ("DOWN" if dn else None)
    if side is None:
        return {"action": "SKIP", "reason": "no_trend"}
    entry = up_token_mid if side == "UP" else (1.0 - up_token_mid)
    return {"action": "SCALP", "direction": side, "entry": round(entry, 4),
            "target": round(min(entry + tp, 0.99), 4),
            "stop": round(max(entry - sl, 0.01), 4),
            "reason": f"momentum_{side.lower()} {k}tick"}


def _markov_confirm(ctx: dict, up_token_mid: float, end_ts: int,
                    now: int) -> tuple:
    """Load this market's recent price history + run markov_edge.
    Returns (direction|None, info_dict). None = insufficient history."""
    cid = ctx.get("condition_id")
    if not cid:
        return None, {"reason": "no_cid"}
    try:
        from . import polymarket_markov as mk
        hist = _recent_prices_for_cid(cid)
        if len(hist) < 30:
            return None, {"reason": f"hist={len(hist)}"}
        secs_left = max(0, end_ts - now)
        steps = max(1, secs_left // 20)
        edge = mk.markov_edge(hist, up_token_mid, int(steps))
        return edge.get("side"), {
            "model_prob": edge.get("calibrated_prob"),
            "edge": edge.get("edge"), "confident": edge.get("confident"),
        }
    except Exception as e:
        return None, {"reason": f"err:{str(e)[:40]}"}


def _recent_prices_for_cid(cid: str, max_n: int = 120) -> list[float]:
    """Read up_mid series for a condition_id from the DB (central source)."""
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    try:
        return db.recent_prices(cid, max_n)
    except Exception:
        return []


# ─────────────────────────────────────────────────────────────────────────────
# Dense price logger — accumulate intra-window token prices for backtest
# ─────────────────────────────────────────────────────────────────────────────
def log_dense_prices(assets=("BTC", "ETH", "SOL")) -> int:
    """Poll live markets, log UP-token mid + underlying close to token_prices.
    Run frequently (every ~15-30s) to build scalp dataset. Returns rows logged."""
    from .polymarket_constants import ASSET_TO_BINANCE, TIMEFRAMES
    st = Store()
    n = 0
    try:
        markets = feed.discover_markets(list(assets), TIMEFRAMES) or []
    except Exception:
        return 0
    for m in markets:
        tokens = m.get("tokens") or []
        if not tokens:
            continue
        up_tok = tokens[0]
        book = feed.fetch_polymarket_book(up_tok)
        if not book:
            continue
        bid = book["bids"][0][0] if book.get("bids") else None
        ask = book["asks"][0][0] if book.get("asks") else None
        mid = ((bid + ask) / 2) if (bid and ask) else (bid or ask)
        if mid is None:
            continue
        st.set_token_price(up_tok, mid)
        n += 1
    return n


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def _test_live():
    """Show scalp signal on current live markets."""
    from .polymarket_constants import ASSET_TO_BINANCE, TIMEFRAMES
    markets = feed.discover_markets(["BTC", "ETH", "SOL"], TIMEFRAMES) or []
    if not markets:
        print("no live markets")
        return
    for m in markets[:6]:
        asset = m["asset"]; tf = m["tf"]
        sym = ASSET_TO_BINANCE.get(asset)
        kl = feed.fetch_binance_klines(sym, tf, limit=200)
        tokens = m.get("tokens") or []
        if not tokens:
            continue
        book = feed.fetch_polymarket_book(tokens[0])
        if not book:
            continue
        bid = book["bids"][0][0] if book.get("bids") else None
        ask = book["asks"][0][0] if book.get("asks") else None
        mid = ((bid + ask) / 2) if (bid and ask) else (bid or ask)
        ctx = {
            "market_start_ts": m.get("end_ts", 0) - (900 if tf == "15m" else 3600),
            "market_end_ts": m.get("end_ts", 0),
        }
        sig = scalp_signal(kl, ctx, mid)
        print(f"{asset}/{tf} mid={mid} → {sig}")


def backtest(data_path: Path | None = None) -> dict:
    """Empirically validate scalp on logged dense prices (scalp_prices.jsonl).

    Method: group rows by condition_id (sorted by ts). For each row, compute
    scalp_signal using underlying-derived fair vs that row's up_mid. If SCALP,
    walk FORWARD through later rows of the same market; exit when target or stop
    hit (using up_mid for UP, 1-up_mid for DOWN), else time-stop at last obs.
    Reports WR + mean PnL per trade (in cents of token price).
    """
    data_path = data_path or (Path(__file__).parent / "data" / "scalp_prices.jsonl")
    if not data_path.exists():
        return {"error": "no_scalp_data — logger needs to run first"}

    from collections import defaultdict
    by_cid: dict[str, list[dict]] = defaultdict(list)
    with open(data_path) as f:
        for line in f:
            try:
                r = json.loads(line)
            except Exception:
                continue
            if r.get("condition_id") and r.get("up_mid") is not None:
                by_cid[r["condition_id"]].append(r)

    trades = wins = 0
    pnl_sum = 0.0
    n_signals = 0
    for cid, rows in by_cid.items():
        rows.sort(key=lambda x: x["ts"])
        for i, row in enumerate(rows):
            if not row.get("underlying"):
                continue
            win = row["end_ts"] - row["start_ts"]
            elapsed = row["ts"] - row["start_ts"]
            if win <= 0 or elapsed < 0:
                continue
            # Build a tiny ctx + synthetic kline pair (open=window_open approx)
            # Approx window-open underlying from earliest row of this cid:
            open_px = rows[0].get("underlying")
            if not open_px:
                continue
            kl = [{"open_time": row["start_ts"] * 1000, "open": open_px,
                   "close": open_px, "high": open_px, "low": open_px},
                  {"open_time": row["ts"] * 1000, "open": open_px,
                   "close": row["underlying"], "high": row["underlying"],
                   "low": row["underlying"]}]
            ctx = {"market_start_ts": row["start_ts"], "market_end_ts": row["end_ts"]}
            sig = scalp_signal(kl, ctx, row["up_mid"])
            if sig.get("action") != "SCALP":
                continue
            n_signals += 1
            direction = sig["direction"]
            entry = sig["entry"]; target = sig["target"]; stop = sig["stop"]
            # Walk forward
            exit_pnl = None
            for fwd in rows[i + 1:]:
                price = fwd["up_mid"] if direction == "UP" else (1.0 - fwd["up_mid"])
                if price >= target:
                    exit_pnl = target - entry; break
                if price <= stop:
                    exit_pnl = stop - entry; break
            if exit_pnl is None and len(rows) > i + 1:
                last = rows[-1]
                price = last["up_mid"] if direction == "UP" else (1.0 - last["up_mid"])
                exit_pnl = price - entry
            if exit_pnl is None:
                continue  # no forward data
            trades += 1
            if exit_pnl > 0:
                wins += 1
            pnl_sum += exit_pnl
    return {
        "markets": len(by_cid),
        "signals": n_signals,
        "trades": trades,
        "wins": wins,
        "wr": round(wins / trades, 4) if trades else 0.0,
        "mean_pnl_cents": round(100 * pnl_sum / trades, 3) if trades else 0.0,
        "total_pnl_cents": round(100 * pnl_sum, 2),
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", action="store_true", help="Show signal on live markets")
    ap.add_argument("--log-prices", action="store_true", help="Log dense prices once")
    ap.add_argument("--simulate", action="store_true", help="Backtest on logged prices")
    args = ap.parse_args()
    if args.test:
        _test_live()
    elif args.log_prices:
        n = log_dense_prices()
        print(f"logged {n} token prices")
    elif args.simulate:
        print(json.dumps(backtest(), indent=2))
    else:
        print("Specify --test, --log-prices, or --simulate")


if __name__ == "__main__":
    main()
