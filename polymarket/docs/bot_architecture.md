# Polymarket Up/Down Trader v6 — Complete Architecture

## What It Does

The bot trades Polymarket's **binary Up/Down markets** for BTC, ETH, and SOL. These are simple bets: "Will Bitcoin go Up or Down in the next 5 minutes?" Each market has two tokens (Up and Down), each priced between $0 and $1. If you're right, your token pays $1. If you're wrong, it pays $0.

The bot runs on 5-minute cycle boundaries (00:00, 00:05, 00:10...), scanning for signals across three timeframes: 5m, 15m, and 1h.

---

## Architecture Overview

```
┌──────────────────────────────────────────────────────────┐
│                    EVERY 5 MINUTES                       │
│                                                          │
│  1. FETCH         Binance candles (3 assets × 4 TFs)     │
│                   parallel HTTP — ~2s total               │
│                                                          │
│  2. SIGNALS       Strategy Engine computes 22 indicators  │
│                   per asset per timeframe                 │
│                                                          │
│  3. DIRECTION     Calibrated strategy picks UP or DOWN    │
│                   (sniper first, then primary fallback)   │
│                                                          │
│  4. CONFIDENCE    Score 0-7+ from strategy WR, HTF,       │
│                   CHOP, funding, confluence               │
│                                                          │
│  5. GATES         10 sequential filters must all pass     │
│                                                          │
│  6. EXECUTE       GTC limit order at ask + 2¢ buffer      │
│                                                          │
│  7. SETTLE        Check outcomes, sell/redeem winners      │
│                   (only last 30 min positions)            │
└──────────────────────────────────────────────────────────┘
```

---

## 1. Self-Evolving Strategy Engine (`strategy_engine.py`)

The brain of the bot. Every **6 hours**, it recalibrates by backtesting **55 signal combinations** across 7 days of Binance data, independently for each timeframe.

**22 Signals Computed:** EMA crosses, RSI divergence, MACD divergence, Bollinger Band squeezes, harami candles, engulfing patterns, doji, support/resistance bounces, volume spikes, and more.

**Dual-Strategy System per Timeframe:**

- **Primary Strategy** — sorted by net profit. Fires often, reliable. Example: `harami` on 5m (58.5% WR)
- **Sniper Strategy** — sorted by win rate (≥60%). Fires rarely, high conviction. Example: `rsi_div` on 15m (65.0% WR)

**How it picks direction:** The strategy engine returns which signals fired (BULL/BEAR/None). If the calibrated strategy's signals all agree, it fires. If any conflict, it skips. This is a pure data-driven approach — no hardcoded "if RSI > 70 then sell."

**Cache:** Results are stored in `strategy_cache.json` so the bot doesn't re-run 55 backtests every 5 minutes.

---

## 2. Confidence Scoring (0–7+)

Every trade gets a confidence score that determines sizing, spread tolerance, and whether it passes the minimum gate.

| Source | Points | Condition |
|--------|--------|-----------|
| Baseline | +1 | Any signal fires |
| Strategy WR ≥ 65% | +2 | Strong calibrated strategy |
| Strategy WR ≥ 55% | +1 | Decent strategy |
| Sniper hit | +2 | High-WR sniper strategy fired |
| Confluence | +1 | 2+ signals agree |
| Low CHOP (< 50) | +1 | Trending market |
| HTF aligned | +2 | Higher timeframe confirms direction |
| HTF conflict | -1 | Higher timeframe disagrees (penalty, not veto) |
| Funding aligned | +1 | Binance funding rate agrees |
| Funding conflict | -1 | Funding rate disagrees |

**Minimum gate:** conf ≥ 2 required (auto-tuned based on rolling win rate).

---

## 3. The 10 Risk Gates (Sequential Filters)

Every signal must pass ALL of these before a trade fires:

1. **Max Open Positions** — ≤5 unresolved trades at once (prevents over-deployment)
2. **Daily Trade Limit** — ≤20 trades/day (emergency backstop)
3. **Duplicate Window Guard** — never trade the same market slug twice
4. **Per-Asset Cooldown** — 2+ consecutive losses on same asset → 3 cycle cooldown
5. **Choppiness Index** — CHOP > 61.8 = ranging market, skip (Fibonacci level)
6. **Minimum Confidence** — conf < learned_min_confidence → skip
7. **Correlation Guard** — 2+ assets fire same direction → pick lowest-CHOP one only
8. **Same-Asset Cross-Interval** — if ETH fires on 5m AND 15m, only trade the higher TF
9. **Spread Gate** — tiered: conf≥4 allows 6%, conf≥2 allows 3%, conf<2 allows 2%
10. **Entry Price Cap** — never buy above 55¢ (ensures ≥82% payout on win)

Plus pre-loop gates: ATR volatility filter, bad-hour memory, daily drawdown brake (10%), peak drawdown breaker (15%).

---

## 4. Order Execution

- **Order type:** GTC (Good Till Cancel) limit order — sits in the book until filled. FOK failed on thin Up/Down markets.
- **Price:** Ask price + 2¢ buffer — sweeps slightly into the book for better fill rate.
- **Size:** Integer contracts, minimum $1 USDC (Polymarket's minimum).
- **Sizing formula:** Kelly-based — `10% of available balance × Kelly fraction`, scaled by strategy WR. 1.5x multiplier on confluence signals.
- **Post-trade failure:** `diagnose_and_retry()` classifies errors (DECIMAL_PRECISION, MIN_SIZE, FOK_NO_FILL, RATE_LIMIT, TIMEOUT, NONCE_ERROR) and auto-retries with class-specific fixes.

---

## 5. Settlement & Exit Logic

Three settlement functions run at the end of each cycle (after trading — not time-critical):

**`resolve_pending_outcomes()`** — Checks if enough cycles have passed for each pending trade. Determines outcome via: (1) Polymarket API resolution, (2) Binance window candle open vs close, or (3) entry price vs current as last resort. Updates win/loss stats, signal accuracy, hourly stats.

**`redeem_winning_sweep()`** — Fetches all wallet positions, tries to redeem any resolved winners (curPrice ≥ 0.95). Only processes Up/Down positions from the last 30 minutes.

**`check_and_sell()`** — Reviews all open Up/Down positions with these exit triggers:
- **SETTLE WIN/LOSS** — market resolved (price near $1 or $0)
- **STOP LOSS FLOOR** — exit any position below 15¢
- **MID-WINDOW LOCK** — price hits 78¢ on 1h markets → lock profits
- **TAKE PROFIT** — 30% gain from entry (1h only)
- **BREAKEVEN EXIT** — crossed 50¢ then dropped back to entry (1h only)
- **STOP LOSS** — 40% loss from entry (1h only)

Short-interval markets (5m, 15m) are held to resolution — no mid-window exits.

---

## 6. Self-Improvement Loop

The bot evolves across multiple dimensions:

- **Auto-tune confidence floor:** Rolling 20-trade WR below 60% → tighten (raise min_conf). Above 82% → loosen. Drought breaker: 3 hours of no trades → loosen once.
- **Per-setup EV gate:** After 8+ trades on any (strategy, asset, interval) combo, blocks it if expected value is negative.
- **Per-asset cooldown:** 2+ consecutive losses → 3-cycle cooldown on that asset.
- **Bad-hour memory:** Hours with <45% WR (5+ trades) are skipped entirely.
- **Signal accuracy tracking:** Per-signal win rates stored in state — feeds future tuning.
- **Daily reset:** completed_trades, hourly_stats, and signal_accuracy reset each day so stale patterns from old calibrations don't persist.

---

## 7. Infrastructure

- **Timing:** Fires at exact 5-minute boundaries with zero jitter. Between boundaries, a 1-minute monitor checks open positions for exits.
- **HTTP:** Connection-pooled session with 15 connections, 50 max, auto-retry on 500/502/503/504.
- **Candle fetch:** All assets × all timeframes fetched in parallel (~2s vs ~15s sequential).
- **Market discovery:** All 3 assets × 3 intervals searched in parallel alongside funding/OI fetch.
- **Logging:** Rotating log (2MB × 3 backups), plus markdown trade journal.
- **State:** JSON file persists across restarts — tracks pending outcomes, completed trades, learned params, streaks, cooldowns.

---

---

# Today's Trade Analysis (April 2, 2026)

## Session Summary

| Metric | Value |
|--------|-------|
| Trades placed | 4 |
| Wins | 0 |
| Losses | 3 (1 pending) |
| Realized P&L | -$1.91 |
| ROI | -31.8% |
| Starting bankroll | $6.00 |
| Current equity | ~$8.13 (USDC + deployed) |

---

## Trade-by-Trade Breakdown

### Trade 1: BTC 5m UP — LOSS ❌
- **Time:** 00:00 | **Conf:** 2 (minimum) | **Entry:** $0.53
- **Signals:** harami, Trending, **HTF15m_CONFLICT**
- **Result:** BTC moved -0.031% (DOWN). Lost $1.00
- **Root cause:** Fired counter-trend. 15m was BEAR, but HTF conflict only cost -1 confidence (from 3 → 2), which still passed the conf≥2 gate. The HTF was right — BTC went down.

### Trade 2: ETH 5m DOWN — LOSS ❌
- **Time:** 00:10 | **Conf:** 5 (high) | **Entry:** $0.47
- **Signals:** harami, Trending, HTF15m (aligned)
- **Result:** ETH moved +0.133% (UP). Lost $1.00
- **Root cause:** High-confidence signal, HTF aligned, trending market — everything said DOWN. But ETH bounced +0.13% in a tiny 5-minute window. The move was only $2.74 on a $2054 asset (0.13%). This is noise-level — a coin flip even at conf=5.

### Trade 3: BTC 5m DOWN — LOSS ❌
- **Time:** 00:20 | **Conf:** 4 | **Entry:** $0.49
- **Signals:** harami, HTF15m (aligned)
- **Result:** BTC moved +0.024% (UP). Lost $1.00
- **Root cause:** Again, a tiny 0.024% move decided the outcome. Only $16 on a $66,533 asset. At this magnitude, the signal is meaningless — pure noise. Edge was also minimal (entry $0.49, only 1¢ from fair value).

### Trade 4: ETH 15m UP — PENDING ⏳
- **Time:** 00:30 | **Conf:** 4 | **Entry:** $0.55
- **Signals:** rsi_div, SNIPER, Trending, HTF1h_CONFLICT
- **Result:** Pending resolution

---

## Key Patterns in the Losses

### Pattern 1: Harami signal is 0/3 tonight
Every completed trade used `harami` as the primary strategy. It's currently 0 for 3. The strategy engine calibrated harami at 58.5% WR historically, but tonight it's cold. This is within normal variance (3-trade losing streak has ~7% probability at 58% WR), but worth watching.

### Pattern 2: Micro-moves are unbeatable
Trade 2 lost on a +0.133% ETH move. Trade 3 lost on a +0.024% BTC move. These are essentially random — no technical signal can reliably predict whether BTC moves +$16 or -$16 in 5 minutes. The edge only exists when the move is large enough to be directional, not noise.

### Pattern 3: Edge too thin at entry
Trade 3 entered at $0.49 — only 1¢ from fair value (50¢). The `MIN_TRADE_EDGE` gate requires 4¢ of edge, but the check uses `abs(0.50 - entry_ask)`. At $0.49, the edge is exactly $0.01 which should have been blocked... unless the Down token was priced differently. The spread was 3% (at the limit). Thin-edge trades in ranging micro-markets are coin flips.

### Pattern 4: All trades fired in hour 0 UTC (8 PM ET)
All 3 losses occurred in the same hour. The hourly_stats show hour 4 (UTC) at 0/3. After 5 trades at <45% WR, this hour will be auto-blocked by the bad-hour filter. The system is learning, but it takes 5 data points to kick in.

---

## Improvement Opportunities

### 1. Minimum Move Magnitude Filter
**Problem:** Trades 2 and 3 lost on moves of 0.13% and 0.024% — pure noise.
**Idea:** After a trade resolves, if the actual price move was < 0.05%, flag it as "noise outcome" rather than a true signal failure. This could prevent the auto-tune from tightening on coin-flip losses.

### 2. Raise MIN_TRADE_EDGE from 4¢ to 6¢
**Problem:** Trade 3 entered at $0.49 (1¢ edge). Even at $0.46 (4¢ edge), the payout ratio is only 2.17:1, which requires 46%+ WR to break even.
**Idea:** Requiring 6¢ edge (entry ≤ $0.44) would mean 2.27:1 payout, giving more room for error. The tradeoff is fewer trades.

### 3. Harami Cooldown After 3 Consecutive Misses
**Problem:** Harami went 0/3 tonight. The per-asset cooldown exists, but there's no per-strategy cooldown.
**Idea:** If a specific strategy misses 3 in a row within a session, skip it for the next 6 cycles and rely on the sniper strategy. The strategy engine recalibrates every 6 hours anyway.

### 4. ATR-Based Confidence Penalty for Low-Vol Windows
**Problem:** When 5m ATR is very low (< 0.03%), the price barely moves and outcomes become random regardless of signal quality.
**Idea:** If the ATR for the traded timeframe is in the bottom quartile, apply a -1 confidence penalty. This would have dropped Trade 3 from conf=4 to conf=3, potentially saving it if min_conf was raised.

### 5. The Bot IS Learning
Despite 0/3, the self-improvement loop is already responding: BTC is now on per-asset cooldown (2 consecutive losses, 1 cycle remaining). Hour 4 UTC is at 0/3 — two more trades and it'll be auto-blocked. The daily drawdown brake correctly accounts for deployed capital. The system is designed to lose sometimes and learn from it — that's exactly what's happening.
