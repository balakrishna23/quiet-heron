"""
perp_trader.py — Paper execution loop for the stock-perps strategy.

Each cycle:
  1. pull all xyz-dex mids, append to a rolling per-ticker price buffer
  2. manage open positions: mark to mid; close on stop / target / trailing-stop /
     time-stop / session-close flatten
  3. if in regular trading hours and slots free: scan tickers, run perp_strategy
     .signal, risk-size, open paper positions (taker fill via PaperBroker)
  4. persist state (equity), open positions, buffers

Paper only. Equity, realized PnL and every closed trade are recorded so the
fresh strategy can be measured before any real capital is risked.

CLI:
    python3 -m agents.polymarket.perp_trader --once
    python3 -m agents.polymarket.perp_trader --daemon --interval 15
    python3 -m agents.polymarket.perp_trader --stats
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
    _ET = ZoneInfo("America/New_York")
except Exception:
    _ET = timezone.utc

try:
    from . import perp_constants as C
    from . import perp_hl_client as hl
    from . import perp_strategy as strat
    from . import perp_overrides as overrides
    from . import perp_fbb as fbb
    from . import perp_rs as rs
    from . import perp_risk as risk
    from . import perp_reconcile as reconcile
    from . import perp_ops as ops
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_constants as C
    from agents.polymarket import perp_hl_client as hl
    from agents.polymarket import perp_strategy as strat
    from agents.polymarket import perp_overrides as overrides
    from agents.polymarket import perp_fbb as fbb
    from agents.polymarket import perp_rs as rs
    from agents.polymarket import perp_risk as risk
    from agents.polymarket import perp_reconcile as reconcile
    from agents.polymarket import perp_ops as ops

log = logging.getLogger("perp_trader")

DATA = Path(__file__).parent / "data"
TRADES_PATH = DATA / C.TRADES_FILE
OPEN_PATH = DATA / C.OPEN_FILE
STATE_PATH = DATA / C.STATE_FILE
BUF_PATH = DATA / "perp_buffers.json"

BUF_CAP = 60           # mids retained per ticker
MIN_CONF = 0.2         # skip ENTER signals below this confidence
FLATTEN_AT_CLOSE = True

# Strategy dispatch:
#   "momentum" = perp_strategy buf/imbalance gates
#   "fbb"      = ThinkScript FBB stage signals (rare, was first attempt)
#   "rs"       = ThinkScript RS "perfect long" scanner — designer-strict,
#                fires ~1-in-25k bars, does NOT backtest (2 fires/190d).
# ACTIVE = "fbb": only engine with a WALK-FORWARD VALIDATED edge. perp_research
# OOS winner: longs+noCycle, R1.5, stopX1.5, 5m → 658 OOS trades, 63.1% WR,
# +5.95bps/trade, PF 1.26, +0.18R expectancy on held-out data.
ENGINE = "fbb"
FBB_INTERVAL = "5m"
FBB_BARS = 250

# RS engine: scan each ticker on EVERY enabled TF. One position per ticker
# regardless of TF (avoid correlated risk; can be relaxed via override later).
# All NATIVE HL intervals above 10min (no synthetic 20m aggregation).
RS_TIMEFRAMES = ["15m", "30m", "1h", "2h", "4h", "1d"]
RS_BARS = 400          # need >= MA200 + macro lookbacks

# Broker is built per-cycle from current mode so a live/paper flip takes effect
# without restart. Cached inside run_once() so SDK init only fires once per mode.
_BROKER_CACHE: dict = {"mode": None, "broker": None}


def _get_broker(mode: str):
    if _BROKER_CACHE["mode"] == mode and _BROKER_CACHE["broker"] is not None:
        return _BROKER_CACHE["broker"]
    try:
        b = hl.get_broker(mode)
        _BROKER_CACHE.update({"mode": mode, "broker": b})
        log.info("broker switched to %s", mode)
        return b
    except Exception as e:
        log.error("broker init failed for mode=%s: %s — falling back to paper",
                  mode, e)
        b = hl.get_broker("paper")
        _BROKER_CACHE.update({"mode": "paper", "broker": b})
        return b


# ─────────────────────────────────────────────────────────────────────────────
# Persistence
# ─────────────────────────────────────────────────────────────────────────────
def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


def _load_json(path: Path, default):
    """DB-backed: key = filename stem (polymarket.db is central source)."""
    try:
        return _db().kv_get(path.stem, default)
    except Exception:
        return default


def _save_json(path: Path, obj) -> None:
    try:
        _db().kv_set(path.stem, obj)
    except Exception:
        pass


def _state() -> dict:
    return _load_json(STATE_PATH, {
        "equity": C.START_EQUITY_USD, "realized": 0.0,
        "trades": 0, "wins": 0,
    })


def _record(rec: dict) -> None:
    _db().log_add("perp_trades", rec)


# ─────────────────────────────────────────────────────────────────────────────
# Session clock
# ─────────────────────────────────────────────────────────────────────────────
def _now_et() -> datetime:
    return datetime.now(timezone.utc).astimezone(_ET)


def in_rth(dt: datetime | None = None) -> bool:
    dt = dt or _now_et()
    if dt.weekday() >= 5:          # Sat/Sun
        return False
    mins = dt.hour * 60 + dt.minute
    return C.RTH_OPEN_MIN <= mins < C.RTH_CLOSE_MIN


# ─────────────────────────────────────────────────────────────────────────────
# Buffers
# ─────────────────────────────────────────────────────────────────────────────
def _update_buffers(buffers: dict, mids: dict, universe: list[dict]) -> None:
    for a in universe:
        m = mids.get(a["coin"])
        if m is None:
            continue
        buf = buffers.setdefault(a["base"], [])
        buf.append(m)
        if len(buf) > BUF_CAP:
            del buf[:-BUF_CAP]


# ─────────────────────────────────────────────────────────────────────────────
# Manage open positions
# ─────────────────────────────────────────────────────────────────────────────
def _manage(open_pos: list[dict], mids: dict, state: dict,
            rth: bool, broker) -> list[dict]:
    now = int(time.time())
    survivors = []
    for p in open_pos:
        m = mids.get(p["coin"])
        if m is None:
            survivors.append(p)
            continue
        long = p["side"] == "LONG"
        risk_usd = p["stop_dist"] * p["size"]
        unreal = broker.mark(p, m)
        r_now = unreal / risk_usd if risk_usd > 0 else 0.0

        # trailing high-water mark (in R)
        p["hw_r"] = max(p.get("hw_r", 0.0), r_now)
        trail_hit = False
        if p["hw_r"] >= C.TRAIL_ARM_R:
            give = p["hw_r"] - C.TRAIL_GIVEBACK
            if r_now <= give:
                trail_hit = True

        reason = None
        # FBB-engine stage exit (BULL/BEAR EXST + EXTN)
        if p.get("strat") == "fbb":
            try:
                cs = hl.candles(p["ticker"], FBB_INTERVAL, FBB_BARS)
                if cs:
                    df = fbb.compute(fbb.candles_to_df(cs))
                    do_exit, why = fbb.exit_signal(df, p["side"])
                    if do_exit:
                        reason = why
            except Exception as e:
                log.debug("fbb exit check failed %s: %s", p["ticker"], e)
        # RS-engine exit (stop ratchet to BE/MA20, target +3R, regime, time-stop)
        elif p.get("strat") == "rs":
            try:
                iv = p.get("tf") or RS_TIMEFRAMES[0]
                tdf, spy, qqq = rs.fetch_for(p["ticker"], iv, RS_BARS)
                df = rs.compute(tdf, spy, qqq)
                p["bars_in"] = int(p.get("bars_in", 0)) + 1
                do_exit, why, ratchet = rs.exit_signal(df, p)
                # apply non-fatal ratchet to live position state
                if ratchet:
                    if "stop_px" in ratchet:
                        p["stop_px"] = ratchet["stop_px"]
                    if "below_ma_streak" in ratchet:
                        p["below_ma_streak"] = ratchet["below_ma_streak"]
                if do_exit:
                    reason = why
            except Exception as e:
                log.debug("rs exit check failed %s: %s", p["ticker"], e)

        if reason is None:
            if long and m <= p["stop_px"]:
                reason = "stop"
            elif (not long) and m >= p["stop_px"]:
                reason = "stop"
            elif long and m >= p["target_px"]:
                reason = "target"
            elif (not long) and m <= p["target_px"]:
                reason = "target"
            elif trail_hit and ENGINE != "fbb":   # FBB exits on stage, not trail
                reason = "trail"
            elif now - p["open_ts"] >= C.MAX_HOLD_SEC:
                reason = "time_stop"
            elif FLATTEN_AT_CLOSE and not rth:
                reason = "session_close"

        if not reason:
            survivors.append(p)
            continue

        net, exit_px = broker.close(p, m)
        state["equity"] += net
        state["realized"] += net
        state["trades"] += 1
        won = 1 if net > 0 else 0
        state["wins"] += won
        risk.record_close(net)        # feed streak / day-pnl counters
        _record({
            "open_ts": p["open_ts"], "close_ts": now,
            "ticker": p["ticker"], "side": p["side"],
            "entry": round(p["entry"], 4), "exit": round(exit_px, 4),
            "size": round(p["size"], 6), "notional": round(p["notional"], 2),
            "lev": p["lev"], "exit_reason": reason,
            "pnl": round(net, 4), "won": won,
            "r_mult": round(net / risk_usd, 3) if risk_usd > 0 else None,
            "conf": p.get("conf"), "sigma_bps": p.get("sigma_bps"),
            "hold_secs": now - p["open_ts"], "mode": p.get("mode", "paper"),
        })
        log.info("CLOSE %s %s entry=%.3f exit=%.3f %s pnl=$%.2f (eq=$%.2f)",
                 p["ticker"], p["side"], p["entry"], exit_px, reason, net,
                 state["equity"])
    return survivors


# ─────────────────────────────────────────────────────────────────────────────
# Scan for new entries
# ─────────────────────────────────────────────────────────────────────────────
def _size_position(state: dict, entry: float, stop_dist: float) -> tuple[float, int]:
    """Risk-based size. Returns (notional_usd, lev). None notional if too small."""
    risk_usd = state["equity"] * C.RISK_PER_TRADE
    if stop_dist <= 0:
        return 0.0, 0
    size = risk_usd / stop_dist                  # contracts
    notional = size * entry
    cap = state["equity"] * C.MAX_LEVERAGE
    if notional > cap:
        notional = cap
    if notional < C.MIN_NOTIONAL_USD:
        return 0.0, 0
    lev = max(1, min(C.MAX_LEVERAGE, math.ceil(notional / state["equity"])))
    return notional, lev


def _signal_for(tkr: str, buffers: dict, mids: dict,
                interval: str | None = None) -> dict:
    """Dispatch to the active strategy engine. The optional `interval` arg is
    used by multi-TF engines (rs); single-TF engines ignore it.

    Returns a signal dict (action, direction, stop_dist, target_dist, conf,
    sigma_bps, entry_ref, [stage], [tf])."""
    if ENGINE == "fbb":
        cs = hl.candles(tkr, FBB_INTERVAL, FBB_BARS)
        if not cs:
            return {"action": "FLAT", "reason": "no_candles"}
        df = fbb.compute(fbb.candles_to_df(cs))
        return fbb.signal(df)
    if ENGINE == "rs":
        iv = interval or RS_TIMEFRAMES[0]
        tdf, spy, qqq = rs.fetch_for(tkr, iv, RS_BARS)
        if tdf.empty:
            return {"action": "FLAT", "reason": "no_candles", "tf": iv}
        df = rs.compute(tdf, spy, qqq)
        sig = rs.signal(df)
        sig["tf"] = iv
        return sig
    # momentum engine — uses the rolling mids buffer + live book imbalance
    buf = buffers.get(tkr, [])
    if len(buf) < strat.MIN_BARS:
        return {"action": "FLAT", "reason": "no_buf"}
    imb = hl.book_imbalance(tkr)
    return strat.signal(buf, imb)


def _scan(open_pos: list[dict], buffers: dict, mids: dict,
          universe: list[dict], state: dict, broker) -> list[dict]:
    if len(open_pos) >= C.MAX_OPEN:
        return open_pos
    held = {p["ticker"] for p in open_pos}

    # Multi-TF iteration order: longest TF first so daily / 4h fills before 20m
    # (longer TFs are higher-conviction setups; if we hit MAX_OPEN cap we want
    #  to keep the higher-quality entries).
    if ENGINE == "rs":
        tf_iter = list(reversed(RS_TIMEFRAMES))
    else:
        tf_iter = [None]

    for tf in tf_iter:
        for a in universe:
            if len(open_pos) >= C.MAX_OPEN:
                return open_pos
            tkr = a["base"]
            if tkr in held:           # 1-per-ticker cap across TFs
                continue
            sig = _signal_for(tkr, buffers, mids, interval=tf)
            if sig.get("action") != "ENTER":
                continue
            if ENGINE == "momentum" and sig.get("conf", 0) < MIN_CONF:
                continue
            # liquidity guard
            sp = hl.spread_bps(tkr)
            if sp is None or sp > C.MAX_ENTRY_SPREAD_BPS:
                continue
            ref = mids.get(a["coin"]) or sig.get("entry_ref")
            if not ref:
                continue
            notional, lev = _size_position(state, ref, sig["stop_dist"])
            if notional <= 0:
                continue
            # RISK GATE: per-asset + gross-exposure caps
            ok, why = risk.can_open(tkr, notional, open_pos, state["equity"])
            if not ok:
                log.info("RISK-SKIP %s %s", tkr, why)
                continue
            pos = broker.open(tkr, sig["direction"], notional, lev)
            if not pos:
                continue
            entry = pos["entry"]
            long = sig["direction"] == "LONG"
            pos.update({
                "open_ts": int(time.time()),
                "stop_dist": sig["stop_dist"],
                "stop_px": entry - sig["stop_dist"] if long else entry + sig["stop_dist"],
                "target_px": entry + sig["target_dist"] if long else entry - sig["target_dist"],
                "hw_r": 0.0, "conf": sig.get("conf"), "sigma_bps": sig.get("sigma_bps"),
                "strat": ENGINE, "stage": sig.get("stage"),
                "tf": sig.get("tf"), "bars_in": 0, "below_ma_streak": 0,
            })
            open_pos.append(pos)
            held.add(tkr)
            log.info("OPEN  [%s/%s] %s %s entry=%.3f stop=%.3f tgt=%.3f not@$%.0f x%d %s",
                     ENGINE, sig.get("tf") or "-", tkr, sig["direction"],
                     entry, pos["stop_px"], pos["target_px"],
                     notional, lev,
                     sig.get("stage") or f"conf={sig.get('conf'):.2f}")
    return open_pos


# ─────────────────────────────────────────────────────────────────────────────
# Cycle
# ─────────────────────────────────────────────────────────────────────────────
def run_once(broker=None) -> dict:
    # Apply runtime overrides (mode, kill-switch, safe-list params) BEFORE
    # picking a broker — that way a remote `set mode live` flips on this cycle.
    applied = overrides.apply()
    mode = applied.get("mode", "paper")
    halt = bool(applied.get("halt_entries", False))
    broker = broker or _get_broker(mode)

    state = _state()
    open_pos = _load_json(OPEN_PATH, [])
    buffers = _load_json(BUF_PATH, {})

    # ── CRASH RECOVERY + RECONCILIATION ──────────────────────────────────────
    # Validate local JSON integrity; in live mode reconcile vs the HL account
    # (exchange = truth). Ghost positions get recorded as closes; orphans halt.
    rec = reconcile.reconcile(open_pos, mode)
    open_pos = rec["positions"]
    for ghost in rec["must_record_closes"]:
        # position vanished from the exchange — book it flat (PnL unknown here,
        # recorded as 0; real PnL already settled on-chain). Conservative.
        risk.record_close(0.0)
        _record({**ghost, "close_ts": int(time.time()),
                 "exit_reason": "exchange_ghost", "pnl": 0.0, "won": 0,
                 "mode": mode})
    reconcile_halt = rec["halt"]
    if rec["exchange_equity"] is not None:
        state["equity"] = rec["exchange_equity"]   # live: trust the exchange

    universe = hl.robinhood_agent_stock_universe()
    mids = hl.all_mids()
    if not mids:
        log.warning("no mids — skipping cycle")
        return {"open": len(open_pos), "equity": state["equity"], "skipped": True}

    # Overlay fresh WebSocket marks over REST mids (tick-accurate for live-mode
    # stop checks). Falls back silently to REST when the socket is stale/off.
    ws_fresh = 0
    try:
        from . import perp_ws as ws
        wm = ws.feed().all_fresh_mids()
        if wm:
            mids.update(wm)
            ws_fresh = len(wm)
    except Exception:
        pass

    _update_buffers(buffers, mids, universe)
    rth = in_rth()
    open_pos = _manage(open_pos, mids, state, rth, broker)

    # ── RISK CIRCUIT BREAKERS ────────────────────────────────────────────────
    # mark-to-market unrealized for drawdown/daily-loss math
    unreal = 0.0
    for p in open_pos:
        mp = mids.get(p["coin"])
        if mp is None:
            continue
        diff = (mp - p["entry"]) if p["side"] == "LONG" else (p["entry"] - mp)
        unreal += diff * p["size"]
    newest_ts = time.time()   # all_mids is fresh this cycle
    verdict = risk.cycle_check(state["equity"], unreal, newest_ts)

    if verdict.must_flatten and open_pos:
        log.warning("RISK FLATTEN — %s", "; ".join(verdict.reasons))
        ops.alert("risk_flatten", "critical",
                  "risk breaker flatten: " + "; ".join(verdict.reasons),
                  {"equity": round(state["equity"], 2)})
        _save_json(OPEN_PATH, open_pos)
        _save_json(STATE_PATH, state)
        fr = flatten()                       # closes all, records, updates state
        state = _state()                     # reload post-flatten
        open_pos = _load_json(OPEN_PATH, [])

    risk_halt = verdict.halt_entries or reconcile_halt
    if rth and not halt and not risk_halt:
        open_pos = _scan(open_pos, buffers, mids, universe, state, broker)

    _save_json(BUF_PATH, buffers)
    _save_json(OPEN_PATH, open_pos)
    _save_json(STATE_PATH, state)

    result = {"open": len(open_pos), "equity": round(state["equity"], 2),
              "rth": rth, "realized": round(state["realized"], 2),
              "mode": broker.mode, "halt_entries": halt,
              "risk_halt": risk_halt, "risk_reasons": verdict.reasons,
              "unrealized": round(unreal, 2), "engine": ENGINE}
    # HEARTBEAT — prove liveness for the dead-man watchdog
    ops.heartbeat(result)
    return result


def flatten() -> dict:
    """Force-close every open position at current mid. Returns counts."""
    mode = overrides.load().get("mode", "paper")
    broker = _get_broker(mode)
    state = _state()
    open_pos = _load_json(OPEN_PATH, [])
    closed = 0
    pnl = 0.0
    now = int(time.time())
    for p in open_pos:
        m = hl.mid(p["ticker"]) or p["entry"]
        risk_usd = p["stop_dist"] * p["size"]
        net, exit_px = broker.close(p, m)
        state["equity"] += net
        state["realized"] += net
        state["trades"] += 1
        won = 1 if net > 0 else 0
        state["wins"] += won
        pnl += net
        closed += 1
        _record({
            "open_ts": p["open_ts"], "close_ts": now,
            "ticker": p["ticker"], "side": p["side"],
            "entry": round(p["entry"], 4), "exit": round(exit_px, 4),
            "size": round(p["size"], 6), "notional": round(p["notional"], 2),
            "lev": p["lev"], "exit_reason": "manual_flatten",
            "pnl": round(net, 4), "won": won,
            "r_mult": round(net / risk_usd, 3) if risk_usd > 0 else None,
            "conf": p.get("conf"), "sigma_bps": p.get("sigma_bps"),
            "hold_secs": now - p["open_ts"], "mode": p.get("mode", mode),
        })
    _save_json(OPEN_PATH, [])
    _save_json(STATE_PATH, state)
    return {"closed": closed, "pnl": round(pnl, 4),
            "equity": round(state["equity"], 2)}


def status() -> dict:
    """Snapshot for the control plane / dashboard."""
    state = _state()
    open_pos = _load_json(OPEN_PATH, [])
    ovr = overrides.load()
    # mark-to-mid unrealized
    unreal = 0.0
    rows = []
    for p in open_pos:
        m = hl.mid(p["ticker"])
        if m is None:
            m = p["entry"]
        diff = (m - p["entry"]) if p["side"] == "LONG" else (p["entry"] - m)
        u = diff * p["size"]
        unreal += u
        rows.append({
            "ticker": p["ticker"], "side": p["side"],
            "entry": round(p["entry"], 4), "mark": round(m, 4),
            "size": round(p["size"], 6), "notional": round(p["notional"], 2),
            "stop": round(p["stop_px"], 4), "target": round(p["target_px"], 4),
            "unreal": round(u, 4), "hold_sec": int(time.time()) - p["open_ts"],
        })
    return {
        "mode": ovr.get("mode", "paper"),
        "halt_entries": bool(ovr.get("halt_entries", False)),
        "rth": in_rth(),
        "equity": round(state["equity"], 2),
        "realized": round(state["realized"], 2),
        "unrealized": round(unreal, 4),
        "trades": state["trades"], "wins": state["wins"],
        "wr": round(state["wins"] / state["trades"], 4) if state["trades"] else 0.0,
        "open_count": len(open_pos),
        "open": rows,
        "overrides": ovr,
    }


def daemon(interval: int = 15):
    log.info("perp trader daemon — interval %ds", interval)
    # Start the WS feed once so cycles get tick-fresh marks (graceful fallback
    # to REST if the socket can't connect).
    try:
        from . import perp_ws as ws
        ws.start()
        log.info("WS feed started")
    except Exception as e:
        log.warning("WS feed unavailable (%s) — using REST polling", e)
    while True:
        try:
            r = run_once()
            log.info("cycle: mode=%s open=%d eq=$%.2f rth=%s halt=%s",
                     r.get("mode"), r["open"], r["equity"],
                     r.get("rth"), r.get("halt_entries"))
        except Exception as e:
            log.warning("loop error: %s", e)
        time.sleep(interval)


def stats() -> dict:
    state = _state()
    n = wins = 0
    pnl = 0.0
    by_reason: dict[str, int] = {}
    if True:
        if True:
            for r in _db().log_read("perp_trades"):
                n += 1
                wins += r.get("won", 0)
                pnl += r.get("pnl", 0.0)
                by_reason[r.get("exit_reason", "?")] = \
                    by_reason.get(r.get("exit_reason", "?"), 0) + 1
    return {
        "equity": round(state["equity"], 2),
        "realized": round(state["realized"], 2),
        "closed_trades": n, "wins": wins,
        "wr": round(wins / n, 4) if n else 0.0,
        "total_pnl": round(pnl, 2),
        "avg_pnl": round(pnl / n, 4) if n else 0.0,
        "by_exit": by_reason,
        "open": len(_load_json(OPEN_PATH, [])),
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--interval", type=int, default=15)
    args = ap.parse_args()
    if args.daemon:
        daemon(interval=args.interval)
    elif args.once:
        print(json.dumps(run_once(), indent=2))
    elif args.stats:
        print(json.dumps(stats(), indent=2))
    else:
        print("Specify --once, --daemon, or --stats")


if __name__ == "__main__":
    main()
