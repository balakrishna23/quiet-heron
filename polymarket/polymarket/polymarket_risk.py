"""
risk.py — Position sizing & drawdown management.

Pure-ish functions. All take state (dict) explicitly; no globals.

Key functions:
    kelly_size(p_up, ask, balance)       — fractional Kelly @ 10%
    apply_drawdown_breaker(state)        — halt if >20% bankroll lost
    apply_loss_streak(state)             — halt if 3 consecutive losses today
    effective_edge(p_up, ask, slip)      — edge net of cost
    should_halt(state)                   — combined halt check used by main
"""

from __future__ import annotations

import time

KELLY_FRACTION = 0.10          # fractional Kelly multiplier
DRAWDOWN_HALT_PCT = 0.20        # halt if total drawdown >= 20%
DAILY_DRAWDOWN_HALT_PCT = 0.05  # halt if -5% bankroll in single day
FAST_LOSS_STREAK = 5            # 5 losses in FAST_LOSS_WINDOW_SEC → halt
FAST_LOSS_WINDOW_SEC = 90 * 60  # 90 min sliding window
LOSS_STREAK_HALT = 3            # halt after N consecutive losses
SHARPE_HALT_MIN = 0.0           # halt if the last 50 trades lost money on average (per-trade
                                # Sharpe; a real 61% even-money edge scores only about 0.23)
SHARPE_WINDOW = 50              # rolling Sharpe window size
HALT_COOLDOWN_SEC = 6 * 3600    # 6h cooldown after halt
BET_MIN = 1.00                  # Polymarket floor
BET_MAX = 10.00                 # hard per-trade cap
BET_BANKROLL_PCT_MAX = 0.05     # never bet > 5% of bankroll per trade
PER_ASSET_COOLDOWN_AFTER_LOSS = 3 * 60 * 60  # 3h


def kelly_size(p: float, price: float, balance: float,
               fraction: float = KELLY_FRACTION) -> float:
    """
    Fractional Kelly stake (in USD).

    For binary outcome paying $1 if win, with entry price = `price`:
        b = (1 - price) / price       (net odds)
        f* = (b * p - (1 - p)) / b
    Stake = balance * fraction * f*, clamped to [BET_MIN, BET_MAX].

    Returns 0 if no positive edge.
    """
    if price <= 0 or price >= 1 or balance <= 0:
        return 0.0
    b = (1 - price) / price
    f_star = (b * p - (1 - p)) / b
    if f_star <= 0:
        return 0.0
    stake = balance * fraction * f_star
    # Hard bankroll % cap — never risk > BET_BANKROLL_PCT_MAX of bankroll on one trade
    pct_cap = balance * BET_BANKROLL_PCT_MAX
    stake = min(stake, pct_cap)
    if stake < BET_MIN:
        return 0.0
    return min(stake, BET_MAX)


def apply_drawdown_breaker(state: dict) -> bool:
    """True if current drawdown exceeds limit. Caller should halt."""
    bankroll = float(state.get("bankroll", 0.0))
    starting = float(state.get("starting_bankroll", bankroll))
    if starting <= 0:
        return False
    dd = (starting - bankroll) / starting
    return dd >= DRAWDOWN_HALT_PCT


def apply_daily_drawdown(state: dict) -> bool:
    """True if intraday drawdown exceeds DAILY_DRAWDOWN_HALT_PCT.
    Compares current bankroll to day-start bankroll (state['day_open_bankroll'])."""
    bankroll = float(state.get("bankroll", 0.0))
    day_open = float(state.get("day_open_bankroll", bankroll))
    if day_open <= 0:
        return False
    dd = (day_open - bankroll) / day_open
    return dd >= DAILY_DRAWDOWN_HALT_PCT


def apply_loss_streak(state: dict) -> bool:
    """True if loss streak reached limit."""
    return int(state.get("loss_streak", 0)) >= LOSS_STREAK_HALT


def apply_fast_loss_streak(state: dict) -> bool:
    """True if FAST_LOSS_STREAK losses landed within FAST_LOSS_WINDOW_SEC.
    state['recent_loss_ts'] is a list of unix-ts of recent losses."""
    losses = state.get("recent_loss_ts", []) or []
    if len(losses) < FAST_LOSS_STREAK:
        return False
    now = int(time.time())
    recent = [t for t in losses if (now - int(t)) <= FAST_LOSS_WINDOW_SEC]
    return len(recent) >= FAST_LOSS_STREAK


def apply_sharpe_degradation(state: dict) -> bool:
    """True if rolling SHARPE_WINDOW-trade Sharpe drops below SHARPE_HALT_MIN.
    state['recent_pnls'] is list of last N trade PnLs (floats)."""
    pnls = state.get("recent_pnls", []) or []
    if len(pnls) < SHARPE_WINDOW:
        return False
    window = pnls[-SHARPE_WINDOW:]
    n = len(window)
    mean = sum(window) / n
    var = sum((p - mean) ** 2 for p in window) / max(n - 1, 1)
    if var <= 1e-12:
        return False
    sd = var ** 0.5
    sharpe = mean / sd  # per-trade Sharpe (not annualized)
    return sharpe < SHARPE_HALT_MIN


def should_halt(state: dict) -> tuple[bool, str]:
    """Returns (halt, reason). False/empty if all clear.

    Mutates state to set halt_until_ts on first trigger so cooldown applies.
    Otherwise loss_streak halt would deadlock (no wins possible while halted)."""
    now = int(time.time())
    halt_until = int(state.get("halt_until_ts", 0))
    if halt_until > now:
        return True, f"halt_until {halt_until} (cooldown {halt_until - now}s left)"

    # If cooldown expired, clear loss_streak (was the original trigger)
    if halt_until > 0 and halt_until <= now:
        state["loss_streak"] = 0
        state["halt_until_ts"] = 0
        state["recent_loss_ts"] = []
        state["recent_pnls"] = []

    if apply_drawdown_breaker(state):
        return True, f"drawdown >={DRAWDOWN_HALT_PCT*100:.0f}%"
    if apply_daily_drawdown(state):
        state["halt_until_ts"] = now + HALT_COOLDOWN_SEC
        return True, f"daily_drawdown >={DAILY_DRAWDOWN_HALT_PCT*100:.0f}%"
    if apply_loss_streak(state):
        state["halt_until_ts"] = now + HALT_COOLDOWN_SEC
        return True, f"loss_streak >= {LOSS_STREAK_HALT}"
    if apply_fast_loss_streak(state):
        state["halt_until_ts"] = now + HALT_COOLDOWN_SEC
        return True, f"fast_loss_streak >= {FAST_LOSS_STREAK} in {FAST_LOSS_WINDOW_SEC//60}m"
    if apply_sharpe_degradation(state):
        state["halt_until_ts"] = now + HALT_COOLDOWN_SEC
        return True, f"sharpe < {SHARPE_HALT_MIN}"
    return False, ""


def asset_cooldown_active(state: dict, asset: str) -> bool:
    """3h cooldown per-asset after a loss."""
    last_losses = state.get("last_loss_ts_by_asset", {}) or {}
    last = int(last_losses.get(asset, 0))
    if last <= 0:
        return False
    return (int(time.time()) - last) < PER_ASSET_COOLDOWN_AFTER_LOSS


def on_loss(state: dict, asset: str) -> dict:
    """Record a loss in state — increments streak, sets per-asset cooldown,
    and appends to recent_loss_ts (fast-loss-streak halt)."""
    now = int(time.time())
    state["loss_streak"] = int(state.get("loss_streak", 0)) + 1
    last = state.get("last_loss_ts_by_asset", {}) or {}
    last[asset] = now
    state["last_loss_ts_by_asset"] = last
    losses = state.get("recent_loss_ts", []) or []
    losses.append(now)
    # Drop entries older than fast window
    losses = [t for t in losses if (now - int(t)) <= FAST_LOSS_WINDOW_SEC]
    state["recent_loss_ts"] = losses[-50:]  # cap
    return state


def on_win(state: dict) -> dict:
    state["loss_streak"] = 0
    return state


def record_pnl(state: dict, pnl: float) -> dict:
    """Append trade PnL to rolling window for Sharpe halt."""
    pnls = state.get("recent_pnls", []) or []
    pnls.append(float(pnl))
    state["recent_pnls"] = pnls[-SHARPE_WINDOW * 2:]  # keep 2× window for headroom
    return state
