"""
helper_trading.py — State persistence, outcome resolution, auto-tuning,
Kelly sizing, and regime-based sizing multiplier.

Depends on: helper_config, helper_polymarket
"""

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json, math
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from statistics import mean

from helpers.helper_config import (
    STATE_FILE, JOURNAL_FILE,
    DEFAULT_MIN_CONFIDENCE, DEFAULT_MAX_SPREAD,
    MIN_CONF_FLOOR, MIN_CONF_CEILING,
    WIN_RATE_TARGET, WIN_RATE_LOWER_BOUND, WIN_RATE_UPPER_BOUND,
    MAX_CONSECUTIVE_SKIPS, ROLLING_WINDOW,
    OUTCOME_CHECK_CYCLES, STRATEGY_BLACKLIST_AFTER,
    CONTRARIAN_AFTER, CONTRARIAN_EXPIRY_CYCLES,
    BET_MIN, CONFLUENCE_MULT,
    log, journal_entry,
)
from helpers.helper_polymarket import (
    _try_sell, _try_redeem,
    fetch_market_resolution, fetch_window_candle_ohlc,
)


# ═══════════════════════════════════════════════════════════════════════════════
# STATE PERSISTENCE
# ═══════════════════════════════════════════════════════════════════════════════

def _default_state() -> dict:
    return {
        "trades_today":           0,
        "realized_pnl":           0.0,
        "wins":                   0,
        "losses":                 0,
        "consecutive_skips":      0,
        "last_oi":                0,
        "learned_min_confidence": DEFAULT_MIN_CONFIDENCE,
        "learned_max_spread":     DEFAULT_MAX_SPREAD,
        "pending_outcomes":       [],
        "completed_trades":       [],
        "signal_accuracy":        {},
        "hourly_stats":           {},
        "tune_log":               [],
        "traded_windows":         [],
        "peak_balance":           0.0,
        "per_asset_loss_streak":  {},
    }


def load_state() -> dict:
    try:
        with open(STATE_FILE, "r") as f:
            s = json.load(f)
            default = _default_state()
            for k, v in default.items():
                s.setdefault(k, v)
            return s
    except Exception:
        return _default_state()


def save_state(state: dict):
    """
    Atomic state write: write to .tmp → fsync → os.replace().
    Prevents corruption on crash mid-write.
    """
    try:
        tmp_path = STATE_FILE + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(state, f, indent=2, default=str)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        os.replace(tmp_path, STATE_FILE)
    except Exception as e:
        log.warning(f"save_state: {e}")


# ═══════════════════════════════════════════════════════════════════════════════
# OUTCOME RESOLUTION
# ═══════════════════════════════════════════════════════════════════════════════

def resolve_pending_outcomes(state: dict, current_btc_price: float, client=None):
    """
    For each pending trade, check if enough cycles have passed.
    Priority order for determining outcome:
      1. Polymarket API  — actual market resolution (most accurate)
      2. Binance window candle open vs close
      3. Entry price vs current price — last resort

    On confirmed WIN: immediately attempts CLOB sell → redeem to get USDC back.

    Phase A fires all read-only network calls in parallel.
    Phase B processes results and does settlement sequentially.
    """
    pending = state.get("pending_outcomes", [])
    if not pending:
        return

    for trade in pending:
        trade["cycle_count"] = trade.get("cycle_count", 0) + 1

    def _fetch_trade_data(trade):
        slug           = trade.get("slug", "")
        market_winner  = None
        window_open_p  = None
        window_close_p = None

        if slug and trade["cycle_count"] >= 1:
            market_winner = fetch_market_resolution(slug)

        if not market_winner and trade["cycle_count"] >= trade.get("check_after_cycles", OUTCOME_CHECK_CYCLES):
            if slug:
                try:
                    resolution_ts = int(slug.split("-")[-1])
                    window_open_p, window_close_p = fetch_window_candle_ohlc(
                        resolution_ts,
                        trade.get("interval", "15m"),
                        trade.get("binance_symbol", "BTCUSDT"))
                except Exception:
                    pass

        return market_winner, window_open_p, window_close_p

    with ThreadPoolExecutor(max_workers=min(len(pending), 10)) as pool:
        fetch_futures = [pool.submit(_fetch_trade_data, t) for t in pending]

    still_pending  = []
    resolved_count = 0

    for trade, fut in zip(pending, fetch_futures):
        market_winner, window_open_p, window_close_p = fut.result()

        slug      = trade.get("slug", "")
        direction = trade.get("direction", "")
        signals   = trade.get("signals", [])
        conf      = trade.get("confidence", 0)
        hour      = trade.get("hour", 12)

        can_evaluate = False
        correct      = None
        method       = ""

        if market_winner:
            correct = ((direction == "UP"   and market_winner.lower() in ("up", "yes")) or
                       (direction == "DOWN"  and market_winner.lower() in ("down", "no")))
            method = f"Polymarket resolved={market_winner}"
            can_evaluate = True
        elif trade["cycle_count"] >= trade.get("check_after_cycles", OUTCOME_CHECK_CYCLES):
            if window_open_p and window_close_p:
                window_move      = (window_close_p - window_open_p) / window_open_p * 100
                actual_direction = "UP" if window_close_p > window_open_p else "DOWN"
                correct          = (direction == actual_direction)
                method = (f"BinanceWindow open={window_open_p:.2f} close={window_close_p:.2f} "
                          f"move={window_move:+.3f}% actual={actual_direction}")
            else:
                entry_price      = trade.get("entry_btc", 0)
                price_change_pct = ((current_btc_price - entry_price) / entry_price * 100
                                    if entry_price > 0 and current_btc_price > 0 else 0)
                correct = ((direction == "UP"  and price_change_pct > 0) or
                           (direction == "DOWN" and price_change_pct < 0))
                method = f"EntryProxy change={price_change_pct:+.3f}% (candle unavailable)"
            can_evaluate = True

        if not can_evaluate:
            still_pending.append(trade)
            continue

        outcome_str = "WIN" if correct else "LOSS"
        entry_ask   = trade.get("entry_ask", 0.50)
        amount      = trade.get("amount", 1.00)
        if entry_ask > 0:
            trade_pnl = amount * (1.0 / entry_ask - 1.0) if correct else -amount
        else:
            trade_pnl = amount if correct else -amount
        state["realized_pnl"] = round(state.get("realized_pnl", 0.0) + trade_pnl, 4)

        log.info(f"  [OUTCOME] {trade.get('id','?')} {direction} -> {outcome_str}  "
                 f"pnl={trade_pnl:+.2f}  total={state['realized_pnl']:+.2f}  ({method})")
        journal_entry("OUTCOME",
            f"{outcome_str} | {direction} | pnl={trade_pnl:+.2f} | "
            f"total_pnl={state['realized_pnl']:+.2f} | ask={entry_ask:.3f} | "
            f"conf={conf} | {method} | signals={','.join(signals)}")

        sig_acc = state.setdefault("signal_accuracy", {})
        for sig in signals:
            sig_acc.setdefault(sig, {"wins": 0, "total": 0})
            sig_acc[sig]["total"] += 1
            if correct:
                sig_acc[sig]["wins"] += 1

        hour_key = str(hour)
        hourly   = state.setdefault("hourly_stats", {})
        hourly.setdefault(hour_key, {"wins": 0, "total": 0})
        hourly[hour_key]["total"] += 1
        if correct:
            hourly[hour_key]["wins"] += 1
            state["wins"] = state.get("wins", 0) + 1
            state["consecutive_losses"] = 0
        else:
            state["losses"] = state.get("losses", 0) + 1
            state["consecutive_losses"] = state.get("consecutive_losses", 0) + 1
            state["cycles_since_loss"]  = 0

            _trade_strat  = trade.get("strategy", "unknown")
            _strat_streak = state.setdefault("per_strategy_losses", {})
            _strat_streak[_trade_strat] = _strat_streak.get(_trade_strat, 0) + 1
            if _strat_streak[_trade_strat] >= STRATEGY_BLACKLIST_AFTER:
                _bl = state.setdefault("strategy_blacklist", [])
                if _trade_strat not in _bl:
                    _bl.append(_trade_strat)
                    log.warning(f"  ⚡ BLACKLIST: '{_trade_strat}' disabled after "
                                f"{_strat_streak[_trade_strat]} consecutive losses "
                                f"— forcing recalibration next cycle")
                    try:
                        from helpers.helper_strategy_engine import CACHE_FILE
                        if CACHE_FILE.exists():
                            CACHE_FILE.unlink()
                            log.info("  Strategy cache cleared — will recalibrate next cycle")
                    except Exception:
                        pass

            _global_losses = state.get("consecutive_losses", 0)
            if _global_losses >= CONTRARIAN_AFTER and not state.get("contrarian_mode", False):
                state["contrarian_mode"]          = True
                state["contrarian_since_cycle"]   = state.get("cycles_since_loss", 0)
                log.warning(f"  ⚡ CONTRARIAN MODE ACTIVATED after {_global_losses} consecutive losses — "
                            f"flipping all signal directions for next {CONTRARIAN_EXPIRY_CYCLES} cycles")

        if correct:
            state["per_strategy_losses"] = {}
            if state.get("contrarian_mode", False):
                log.info("  WIN in contrarian mode — deactivating contrarian, back to normal")
                state["contrarian_mode"] = False

        _trade_asset = trade.get("asset", "BTC")
        _streak_map  = state.setdefault("per_asset_loss_streak", {})
        _ast_entry   = _streak_map.setdefault(_trade_asset, {"streak": 0, "cooldown": 0})
        if correct:
            if _ast_entry["streak"] > 0:
                log.info(f"  [ASSET STREAK] {_trade_asset} win — resetting streak "
                         f"(was {_ast_entry['streak']}L)")
            _ast_entry["streak"]   = 0
            _ast_entry["cooldown"] = 0
        else:
            _ast_entry["streak"] += 1
            if _ast_entry["streak"] >= 2:
                _ast_entry["cooldown"] = 3
                log.warning(f"  [ASSET COOLDOWN] {_trade_asset} has {_ast_entry['streak']} "
                            f"consecutive losses — cooldown set to 3 cycles")

        if client and not trade.get("settled"):
            tok_id  = trade.get("token_id", "")
            cond_id = trade.get("condition_id", "")
            shares  = trade.get("shares", 0)
            settled = False

            if correct and tok_id and shares > 0:
                sell_resp = _try_sell(client, tok_id, shares)
                if sell_resp and sell_resp.get("success"):
                    log.info(f"  [SETTLE] Sold {shares:.2f} tokens via CLOB → USDC claimed")
                    journal_entry("SETTLE",
                        f"CLOB SELL WIN | {direction} | shares={shares:.2f} | pnl={trade_pnl:+.2f}")
                    settled = True

            if correct and not settled and cond_id:
                rdm = _try_redeem(client, cond_id)
                if rdm:
                    log.info("  [SETTLE] Redeemed via conditionId → USDC claimed")
                    journal_entry("SETTLE", f"REDEEM WIN | {direction} | pnl={trade_pnl:+.2f}")
                    settled = True

            if correct and not settled:
                log.warning("  [SETTLE] Could not claim USDC — will retry via check_and_sell next cycle")

        completed = state.setdefault("completed_trades", [])
        completed.append({
            "id":          trade.get("id", ""),
            "asset":       trade.get("asset", "BTC"),
            "interval":    trade.get("interval", "15m"),
            "direction":   direction,
            "signals":     signals,
            "confidence":  conf,
            "entry_ask":   trade.get("entry_ask", 0.5),
            "predicted_p": trade.get("predicted_p"),
            "raw_wr":      trade.get("raw_wr"),
            "chop":        trade.get("chop_at_entry", 50.0),
            "strategy":    trade.get("strategy", ""),
            "correct":     correct,
            "method":      method,
        })
        state["completed_trades"] = completed[-100:]
        resolved_count += 1

    state["pending_outcomes"] = still_pending
    if resolved_count:
        log.info(f"  Resolved {resolved_count} pending trade(s).")


# ═══════════════════════════════════════════════════════════════════════════════
# PERFORMANCE METRICS
# ═══════════════════════════════════════════════════════════════════════════════

def rolling_win_rate(state: dict) -> float | None:
    """Compute win rate over last ROLLING_WINDOW completed trades. Returns None if not enough data."""
    completed = state.get("completed_trades", [])
    if len(completed) < 5:
        return None
    window = completed[-ROLLING_WINDOW:]
    wins   = sum(1 for t in window if t.get("correct"))
    return wins / len(window)


def rolling_edge(state: dict) -> float | None:
    """
    Realized edge per trade over last ROLLING_WINDOW completed trades.
    edge = mean(outcome - entry_ask)  where outcome is 1 for WIN, 0 for LOSS.
    Positive edge ⇒ buying below true hit rate. Negative ⇒ overpaying.
    """
    completed = state.get("completed_trades", [])
    if len(completed) < 5:
        return None
    window = completed[-ROLLING_WINDOW:]
    edges  = []
    for t in window:
        ask = t.get("entry_ask")
        if ask is None:
            continue
        outcome = 1.0 if t.get("correct") else 0.0
        edges.append(outcome - float(ask))
    if not edges:
        return None
    return sum(edges) / len(edges)


SETUP_EV_MIN_TRADES = 8


def setup_ev(state: dict, strategy: str, asset: str, interval: str,
             entry_ask: float = 0.46) -> dict | None:
    """
    Per-setup EV: compute WR and expected value for a specific (strategy, asset, interval).
    Returns {"wr", "ev", "n", "skip"} or None if not enough data.
    """
    completed = state.get("completed_trades", [])
    matching  = [t for t in completed
                 if t.get("strategy") == strategy
                 and t.get("asset")    == asset
                 and t.get("interval") == interval]
    n = len(matching)
    if n < SETUP_EV_MIN_TRADES:
        return None

    wins   = sum(1 for t in matching if t.get("correct"))
    wr     = wins / n
    payout = (1.0 / max(entry_ask, 0.01)) - 1.0
    ev     = wr * payout - (1.0 - wr)
    return {"wr": wr, "ev": round(ev, 4), "n": n, "skip": ev < 0}


# ═══════════════════════════════════════════════════════════════════════════════
# AUTO-TUNING
# ═══════════════════════════════════════════════════════════════════════════════

def auto_tune_parameters(state: dict):
    """
    Adjust MIN_CONFIDENCE based on rolling REALIZED EDGE (not raw win rate).
    edge = mean(WIN - entry_ask) across recent trades.
      - edge > +0.03  → loosen filter to get more trades
      - edge < -0.02  → tighten filter (overpaying for win rate)
    Falls back to win-rate tuning if no entry_ask data yet.
    """
    from helpers.helper_calibration import calibrator_info

    edge     = rolling_edge(state)
    wr       = rolling_win_rate(state)
    current_conf      = state.get("learned_min_confidence", DEFAULT_MIN_CONFIDENCE)
    consecutive_skips = state.get("consecutive_skips", 0)
    tune_log          = state.setdefault("tune_log", [])

    ts = datetime.now().strftime("%H:%M")

    _cal_info = calibrator_info(state)
    if _cal_info["active"]:
        log.info(f"  [CALIBRATOR] Active — fit on {_cal_info['fit_n']} trades with logged predicted_p")
    elif _cal_info["sklearn_available"]:
        log.info(f"  [CALIBRATOR] Inactive — need {_cal_info['needs']} more trades with predicted_p "
                 f"(have {_cal_info['eligible_trades']}/{20})")
    else:
        log.info("  [CALIBRATOR] sklearn not installed — using raw WR as probability")

    if edge is not None:
        _wr_str = f"{wr:.1%}" if wr is not None else "n/a"
        log.info(f"  [AUTOTUNE] Rolling edge: {edge:+.3f}  (wr={_wr_str}, target edge ≥ +0.03)")

        if edge < -0.02 and current_conf < MIN_CONF_CEILING:
            state["learned_min_confidence"] = current_conf + 1
            msg = f"{ts} EDGE={edge:+.3f} < -0.02 (wr={_wr_str}) → raised min_conf to {current_conf+1}"
            tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

        elif edge > 0.03 and current_conf > MIN_CONF_FLOOR:
            state["learned_min_confidence"] = current_conf - 1
            msg = f"{ts} EDGE={edge:+.3f} > +0.03 (wr={_wr_str}) → lowered min_conf to {current_conf-1}"
            tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

        else:
            log.info(f"  [AUTOTUNE] Edge in acceptable band — no change (min_conf={current_conf})")

    elif wr is not None:
        log.info(f"  [AUTOTUNE] No entry_ask data — falling back to WR tuning. WR={wr:.1%}")

        if wr < WIN_RATE_LOWER_BOUND and current_conf < MIN_CONF_CEILING:
            state["learned_min_confidence"] = current_conf + 1
            msg = (f"{ts} WIN_RATE={wr:.1%} < {WIN_RATE_LOWER_BOUND:.0%} "
                   f"→ raised min_conf to {current_conf+1} (fallback)")
            tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

        elif wr > WIN_RATE_UPPER_BOUND and current_conf > MIN_CONF_FLOOR:
            state["learned_min_confidence"] = current_conf - 1
            msg = (f"{ts} WIN_RATE={wr:.1%} > {WIN_RATE_UPPER_BOUND:.0%} "
                   f"→ lowered min_conf to {current_conf-1} (fallback)")
            tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

        else:
            log.info(f"  [AUTOTUNE] Win rate in target band — no change (min_conf={current_conf})")

    else:
        log.info("  [AUTOTUNE] Not enough data yet for tuning (need 5+ completed trades)")

    if consecutive_skips >= MAX_CONSECUTIVE_SKIPS and current_conf > MIN_CONF_FLOOR:
        state["learned_min_confidence"] = current_conf - 1
        state["consecutive_skips"] = 0
        msg = (f"{ts} {consecutive_skips} consecutive skips "
               f"→ lowered min_conf to {current_conf-1} (drought breaker)")
        tune_log.append(msg); log.info(f"  [AUTOTUNE] {msg}"); journal_entry("AUTOTUNE", msg)

    state["tune_log"] = tune_log[-50:]


def is_bad_hour(state: dict) -> bool:
    """Return True if current UTC hour has historically poor win rate (< 45% with 5+ trades)."""
    hour_key = str(datetime.now(timezone.utc).hour)
    hourly   = state.get("hourly_stats", {})
    if hour_key not in hourly:
        return False
    h     = hourly[hour_key]
    total = h.get("total", 0)
    wins  = h.get("wins", 0)
    if total < 5:
        return False
    wr = wins / total
    if wr < 0.45:
        log.info(f"  [HOURLY] Hour {hour_key} UTC historically bad: {wr:.1%} ({wins}/{total}) — skipping")
        return True
    return False


# ═══════════════════════════════════════════════════════════════════════════════
# SIZING
# ═══════════════════════════════════════════════════════════════════════════════

def bet_size(balance: float, win_rate: float = 0.55,
             entry_ask: float = 0.50, confluence: bool = False,
             regime_mult: float = 1.0) -> float:
    """
    Fractional Kelly Criterion (15% Kelly for safety).
    f* = (p * payout - (1-p)) / payout   where payout = 1/ask - 1
    Capped at 20% of balance to prevent single-trade blowup.

    regime_mult: sizing multiplier based on live regime × specialist confidence.
    1.0 = neutral, >1 boosts, <1 trims.
    """
    if entry_ask <= 0 or entry_ask >= 1.0:
        return BET_MIN
    payout   = (1.0 / entry_ask) - 1.0
    p        = max(min(win_rate, 0.99), 0.01)
    kelly    = (p * payout - (1.0 - p)) / payout
    kelly    = max(kelly, 0.01)
    fraction = kelly * 0.15
    if confluence:
        fraction *= CONFLUENCE_MULT
    fraction *= max(0.80, min(1.30, regime_mult))
    amount   = round(balance * fraction, 2)
    return min(max(amount, BET_MIN), balance * 0.20)


def _compute_regime_mult(specialist_hit: bool, sniper_hit: bool, chop: float,
                         tf_specialist: dict | None,
                         live_regime: str = "trend") -> float:
    """
    Symmetric regime-conditional sizing multiplier in [0.80, 1.30].

    Rules (symmetric across all three regimes):
      1. Specialist + strong cell_WR (≥70):              1.30x
      2. Specialist + decent cell_WR (≥60):              1.15x
      3. Specialist + weaker cell_WR (<60):              1.00x
      4. Specialist-less live regime (fell through):     0.85x
      5. Everything else (sniper/primary):               1.00x
    """
    if specialist_hit and tf_specialist:
        spec_wr = (tf_specialist.get("_cell_wr")
                   or tf_specialist.get("_chop_wr")
                   or 0.0) or 0.0
        if spec_wr >= 70.0: return 1.30
        if spec_wr >= 60.0: return 1.15
        return 1.00
    if live_regime == "mid":
        return 0.85
    return 1.00
