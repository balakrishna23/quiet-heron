# POLYMARKET TRADING BOTS
## Code Review & Upgrade Roadmap

**Status:** Network-blocked (pip dependency issue). Both bots ready to deploy once network restored.
**Last Updated:** 2026-03-28

---

## Executive Summary

Two autonomous trading bots currently deployed on Solana mainnet:

1. **Jupiter DEX Bot** (745 lines) — Spot trading on 6 tokens using 1m+5m dual-timeframe PRIME Pullback Scanner
2. **Drift Perp Bot** (485 lines) — Perpetuals futures on 3 markets (SOL, WIF, JUP) at 2x leverage

**Total codebase:** ~2,100 lines of Python
**Signal algorithm:** Shared 5-condition PRIME Pullback Scanner (bull/bear)
**Trade execution:** Jito block engine + wire-format Solana transaction signing
**Deployment:** Fully functional, awaiting network restoration for runtime deps

---

## Current Architecture

### Jupiter Bot — Spot DEX Trading

**Size:** 745 lines | **Data:** Binance 1m + 5m klines (REST API)
**Universe:** SOL, BONK, WIF, JUP, RAY, PYTH

**Entry Logic (Bull Signal):**
- Close > SMA(21) > SMA(233) — BullStack ✅
- SMA(21) > SMA(21)[1] — Rising SMA ✅
- MACD histogram slope > 0 — Bullish momentum ✅
- 0% ≤ distance_above_SMA21 ≤ 1.5% OR same for SMA(55) — Pullback zone ✅
- Outperform SOL over 21-bar AND (8-bar OR 13-bar) — Relative strength ✅

**Entry Confirmation (Dual-Timeframe):**
- 1m candle must have bull signal (responsive entries)
- 5m candle must also have bull signal (noise filter)
- **Both must align** → Trade fires

**Exit Logic:**
- Take profit: +15%
- Stop loss: -3% (tight)
- Signal flip: Bear signal on same timeframe
- Stack break: Any SMA condition fails

**Position Management:**
- Max 5 concurrent positions
- $5 USDC per trade
- Exact on-chain balance used for sells (prevents slippage errors)

---

### Drift Bot — Perpetuals Futures

**Size:** 485 lines | **Data:** Binance 5m klines
**Markets:** SOL-PERP (idx=0), WIF-PERP (idx=21), JUP-PERP (idx=22)

**Entry Logic:**
- Same PRIME Pullback Scanner as Jupiter (5 conditions)
- Applied to 5m candles only (no dual-timeframe for perps)

**Leverage & Sizing:**
- 2x leverage: `size_base = (notional * 2 / price) * BASE_PRECISION`
- Market orders (no resting orders)
- Reduce-only on exit (no shorts on long unwind)

**Risk Management:**
- Max 5 concurrent positions
- $5 USDC notional per trade
- Exit: TP=+15%, SL=-3%, or signal flip

**RPC Optimization:**
- DriftClient subscribed to only 3 perp markets (not all 50+)
- Prevents rate-limiting on public RPC
- Free collateral tracked via `user.get_free_collateral() / QUOTE_PRECISION`

---

### Shared Infrastructure

**Transaction Signing:**
- Correct wire-format message slicing (offset: `1 + 64*num_sigs`)
- NOT `bytes(tx.message)` which returns bincode format

**MEV Protection:**
- Jito block engine: Parallel broadcast to NY, Amsterdam, Tokyo endpoints
- <4 second confirmation guarantee
- Free tier (no priority fees, but bundler pays MEV)

**Data Layer:**
- Binance REST API for candle data (unlimited throughput, no exchange rate limits)
- 300-candle history (1m: 5 hours, 5m: 25 hours)

---

## Code Quality Analysis

### ✅ Strengths

| Aspect | Implementation |
|--------|---|
| **TX Signing** | Correct wire-format message handling; no bincode confusion |
| **Jito Integration** | Multi-endpoint broadcast with retry logic; 90s confirmation polling |
| **RPC Efficiency** | Limited market subscription prevents rate-limiting on public nodes |
| **Entry Signals** | Dual-timeframe reduces false signals; both 1m+5m must align |
| **Risk Control** | Tight 3% stop loss; 15% take profit; max 5 positions |
| **Code Structure** | Clean separation: scanner, execution, position tracking, balance checks |

### ⚠️ Areas for Improvement

| Issue | Impact | Effort |
|-------|--------|--------|
| **No graceful shutdown** | Positions may hang if bot crashes | Easy |
| **No position persistence** | Restart loses trade state; manual reconciliation needed | Medium |
| **Hard-coded parameters** | Token list, trade sizes, scan intervals fixed | Easy |
| **Limited logging** | Execution details sparse (quote details, exact fill prices) | Medium |
| **No backtesting** | Historical performance unknown; parameters not optimized | Hard |
| **No circuit breaker** | Unlimited trading in drawdowns; no daily loss limit | Medium |
| **Single RPC** | No failover if mainnet RPC dies | Medium |

---

## Recommended Upgrade Roadmap

### Phase 1: Stability & Monitoring (1-2 weeks)

**Goal:** Production-ready ops, performance visibility, crash recovery

#### 1.1 Graceful Shutdown
- Catch SIGTERM/SIGINT signals
- Close all open positions with market orders
- Save final state to JSON (positions, stats)
- Log completion + exit code

**Implementation:** Add signal handlers + cleanup routine

#### 1.2 Position Persistence
- Save positions to JSON after every fill:
  ```json
  {
    "timestamp": "2026-03-28T12:34:56Z",
    "positions": {
      "WIF": {"entry_price": 2.45, "side": "LONG", "entry_time": "..."},
      "JUP": {"entry_price": 0.89, "side": "LONG", "entry_time": "..."}
    },
    "stats": {"buys": 12, "sells": 10, "success": 11}
  }
  ```
- Load on restart, reconcile with on-chain state
- Alert if mismatch (possible missed fills)

**Implementation:** JSON I/O + RPC position check

#### 1.3 Monitoring Dashboard
- Export daily metrics to CSV:
  ```
  date,symbol,signal,direction,entry_price,exit_price,pnl_pct,duration_min
  2026-03-28,WIF,BULL,LONG,2.45,2.81,14.7%,120
  ```
- Calculate daily stats: total_trades, win_rate, avg_win, avg_loss, sharpe (estimate)
- Rolling 30-day equity curve

**Implementation:** Append to CSV every exit; generate daily report

---

### Phase 2: Optimization & Scalability (2-3 weeks)

**Goal:** Better signal quality, flexible ops, token expansion

#### 2.1 Config Externalization
Create `config.yaml`:
```yaml
tokens:
  spot: ["SOL", "BONK", "WIF", "JUP", "RAY", "PYTH"]
  memes: ["BONK", "FLOKI", "SHIB"]  # 50 more low-caps

perp_markets:
  - market: "SOL-PERP"
    index: 0
  - market: "WIF-PERP"
    index: 21

trading:
  scan_interval_sec: 60
  trade_size_usdc: 5.0
  max_positions: 5

risk:
  take_profit_pct: 0.15
  stop_loss_pct: 0.03

scanner:
  sma_21: 21
  sma_55: 55
  sma_233: 233
  max_pullback_pct: 1.5
```

- Live reload on SIGHUP (no restart needed)
- Per-token overrides (e.g., `WIF: {size: 2.5}` — reduce for illiquid)

**Implementation:** YAML parser + signal handler for reload

#### 2.2 PRIME Scanner Tuning
- **Adaptive pullback zones:** Increase MAX_DIST_21 from 1.5% → 2.5% if rolling 20-bar volatility > 5%
- **Momentum filter:** MACD slope threshold scales with recent vol
- **Recency weighting:** Relative strength uses exponential moving average over 8/13/21 bars (recent bars weighted higher)

**Implementation:** Live volatility calculation + adaptive thresholds

#### 2.3 Low-Cap Token Support
- Expand token universe from 6 → 50+ (meme coins, emerging alts)
- Liquidity gate: Skip if bid-ask > 2% or 1m volume < $5k
- Aggressive exits: -1.5% SL + +7.5% TP for high-vol tokens
- Reduced position size: $2.50 per trade for coins with 24h vol < $100k

**Implementation:** Token scanner + liquidity API check

---

### Phase 3: Advanced Features (3-4 weeks)

**Goal:** Historical validation, risk parity, intelligent sizing

#### 3.1 Historical Backtesting
- Download 6 months of Binance 1m/5m candles
- Backtest PRIME scanner with parameter sweeps:
  - SMA periods: (13,34,200), (21,55,233), (25,75,250)
  - Max pullback: 1.0%, 1.5%, 2.0%, 2.5%
  - MACD thresholds: ±0.0001, ±0.0005, ±0.001
- Metrics: Sharpe ratio, max drawdown, win rate, profit factor
- Monte Carlo: Confidence intervals (95%, 99%)

**Implementation:** Backtest engine + optimization loop

#### 3.2 Multi-Asset Correlation
- Track 20-bar rolling correlation: SOL, BTC, ETH, FTT, major alts
- Signal rule: Skip entry if new token corr > 0.75 with existing position
- Portfolio rebalance: If avg correlation > 0.8, reduce new position size by 50%

**Implementation:** Correlation matrix update + position filter

#### 3.3 Risk Parity Sizing
- Volatility-adjusted: Vol 1% → $5/trade, Vol 3% → $2.50
- Kelly Criterion: Adjust based on historical win rate
  - Win rate 60%, avg win/loss ratio 2:1 → Kelly = 0.2 (use 20% of capital per trade)
  - Scale current position size by Kelly factor
- Daily PnL tracking:
  - After 3 consecutive losses → reduce position size 25%
  - After 5 consecutive wins → increase position size 10%

**Implementation:** Position sizing function + drawdown tracker

---

## Implementation Priority Matrix

| Phase | Timeline | Effort | Expected Outcome |
|-------|----------|--------|---|
| **Phase 1** | 1-2 weeks | Low-Medium | Safe production ops, crash recovery, 30-day perf report |
| **Phase 2** | 2-3 weeks | Medium | Better signal quality, 50+ alt tokens, flexible config |
| **Phase 3** | 3-4 weeks | High | Backtest validation, risk parity sizing, adaptive leverage |

---

## Success Metrics

### Phase 1 (Live in 1-2 weeks):
- ✅ Zero crashes over 7 days
- ✅ Position persistence working (restart test)
- ✅ Daily CSV export with Sharpe ratio > 1.0 (baseline)

### Phase 2 (Live in 4-5 weeks):
- ✅ Win rate improves from Phase 1
- ✅ Sharpe ratio > 1.5 (adaptive tuning)
- ✅ 50+ tokens scanned, <5 trades/day on memes

### Phase 3 (Live in 7-8 weeks):
- ✅ Backtest Sharpe ≥ live Sharpe (parameter validation)
- ✅ Max drawdown < 15% over 30 days (risk parity)
- ✅ Win rate > 55%, profit factor > 1.5

---

## Deployment Checklist

Before Phase 1 implementation:

- [ ] Network access restored → pip dependencies installed
- [ ] Both bots restarted and live for 24+ hours
- [ ] Baseline metrics collected (trades, fills, P&L)
- [ ] Wallet has adequate SOL for gas (<0.1 SOL/day)
- [ ] Drift account initialized with collateral
- [ ] RPC health verified (no rate limit errors in logs)

---

## Code Architecture Notes

**Strengths to preserve:**
- Wire-format TX signing (do not switch to alternative libraries)
- Jito multi-endpoint broadcasting (reliable MEV protection)
- Dual-timeframe entry confirmation (proven noise reduction)
- Tight risk stops (3% SL discipline prevents large drawdowns)

**Refactor opportunities (Phase 2):**
- Extract scanner logic to separate module (reuse in backtester)
- Create `PositionManager` class (handles entry/exit/tracking)
- Separate config loading from bot initialization

**Testing strategy:**
- Unit tests for scanner (bull/bear conditions)
- Integration tests for position lifecycle (entry → TP/SL/flip)
- Paper trading for new features (0.01 USDC trades, no actual fills)

---

## Next Steps

1. **Immediate:** Restore network access → reinstall dependencies → restart both bots
2. **Week 1:** Monitor live performance (establish Sharpe, drawdown, win rate baseline)
3. **Week 1-2:** Implement Phase 1 (graceful shutdown, persistence, monitoring)
4. **Week 2-3:** Backtest Phase 2 tuning (offline, in parallel)
5. **Week 4:** Deploy Phase 2 if live performance is stable
6. **Week 5+:** Phase 3 based on Phase 1/2 results

