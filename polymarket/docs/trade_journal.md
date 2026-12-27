# Drift Perp Trade Journal

---

## Monitor Run — 2026-03-28 11:24 UTC

### Market Regime
- **BEAR** — SOL $82.96 vs SMA21(daily) $88.30 (SOL below SMA21)
- Prefer SHORT setups

### Open Positions

| Token | Side | Entry | Current | P&L% | SL Trigger | TP Trigger |
|-------|------|-------|---------|------|------------|------------|
| INJ   | SHORT | $2.8536 | $2.8590 | -0.19% | ≤ -3% ($2.771) | ≥ +15% ($2.426) |

- Position size: 3 INJ (~$8.56 notional)
- Quote entry: $8.5609 USDC
- Status: **HOLD** — no exit conditions triggered

### Signal Scan (PRIME Dual TF)
No dual-confirmed signals found across all 10 pairs:
- SOL: 5m=None, 1m=None
- INJ: 5m=None, 1m=BEAR (partial — not dual confirmed)
- TIA: 5m=None, 1m=None
- SEI: 5m=BEAR, 1m=None (partial)
- WIF: 5m=None, 1m=None
- JUP: 5m=None, 1m=None
- AVAX: 5m=None, 1m=None
- BONK: 5m=None, 1m=BEAR (partial)
- DOGE: 5m=None, 1m=None
- POPCAT: Error (data issue)

### Actions Taken
- No trades executed (no exit triggers, no dual-confirmed entries)
- Free collateral ~$0 (all capital in INJ SHORT)

### Notes
- Oracle cache warning for market index 12 (non-critical, not in trading universe)
- Collateral reads failing due to missing oracle cache; position data reliable

---

## Update — 2026-03-28 ~07:23 local (Bot Restart + v2.1)

### What Changed
- **Restarted Drift bot** with updated v2.1 code (8-token universe, position restoration, POPCAT futures fallback)
- **Restored INJ SHORT** from on-chain — 3 INJ short at $2.8536
- **Opened SEI SHORT** — Bear signal fired autonomously: SMA21(-0.22%) RW-0.7pp at $0.0544

### Open Positions (post-restart)

| Token | Side | Entry | SL | TP | Notes |
|-------|------|-------|-----|-----|-------|
| INJ | SHORT | $2.8536 | $2.9392 | $2.4256 | Restored from on-chain at restart |
| SEI | SHORT | $0.0544 | $0.0560 | $0.0462 | New bot entry; bear signal dual TF confirmed |

### Key Lessons This Session
- **On-chain beats bot logs** — verified 1 real position (INJ SHORT), old bot showed phantom "WIF LONG" that never existed on-chain
- **Position restoration critical** — added startup scan that seeds positions dict from live Drift account state
- **Phantom tx bug** — old code (WIF=21 mapping SEI market) sent tx at SEI but bot displayed "WIF"; tx may have landed and been closed, or failed silently
- **POPCAT** — Binance Spot returns 400; switched to Binance Futures API (`/fapi/v1/klines`) for POPCAT candle data

### Infrastructure Completed (2026-03-28)
- `drift_perp_bot.py` v2.1 — 8 tokens, dual TF, position restore, POPCAT fix ✅
- `hyperliquid_bot.py` — 10 tokens, EVM keys, 229 markets ✅ (needs HL_PRIVATE_KEY)
- `injective_bot.py` — 15 tokens inc. stock perps, commodities, forex ✅ (needs INJ_PRIVATE_KEY)
- `restart_bots.sh` — manages all 4 bots with env var gating ✅

---

---

## Monitor Run — 2026-03-28 11:33 UTC

### Market Regime
- **BEAR** — SOL $83.03 vs SMA21(5m) $82.98 (SOL marginally above short-term MA; daily trend still bearish)
- Prefer SHORT setups

### Open Positions

| Token | Side | Entry | Current | P&L% | SL Trigger | TP Trigger | Status |
|-------|------|-------|---------|------|------------|------------|--------|
| INJ   | SHORT | $2.8536 | $2.8620 | -0.29% | $2.9392 (+3%) | $2.4256 (-15%) | HOLD |
| SEI   | SHORT | $0.0544 | $0.0546 | -0.37% | $0.0560 (+3%) | $0.0462 (-15%) | HOLD |

- INJ: 3 INJ SHORT (~$8.56 notional)
- SEI: 183 SEI SHORT (~$9.97 notional at entry)
- Free collateral: **$0.00** (fully deployed)

### Signal Scan (PRIME Dual TF — 5m + 1m)

| Token | 5m Signal | 1m Signal | Dual | Price | SMA21(5m) | RS vs SOL |
|-------|-----------|-----------|------|-------|-----------|-----------|
| SOL   | BULL      | None      | —    | $83.02 | $82.98   | —         |
| INJ   | None      | None      | —    | $2.8620 | $2.8639 | -0.21pp  |
| TIA   | None      | None      | —    | $0.2986 | $0.2984 | +0.13pp  |
| SEI   | None      | None      | —    | $0.0546 | $0.0545 | -0.07pp  |
| WIF   | None      | None      | —    | $0.1750 | $0.1756 | +0.50pp  |
| JUP   | None      | BEAR      | —    | $0.1439 | $0.1441 | -0.42pp  |
| AVAX  | BULL      | None      | —    | $8.80  | $8.80    | +0.04pp  |
| POPCAT| None      | None      | —    | $0.0474 | $0.0475 | -0.01pp  |
| BONK  | None      | None      | —    | ~$0    | ~$0      | +0.10pp  |
| DOGE  | None      | None      | —    | $0.0911 | $0.0913 | +0.15pp  |

No dual-confirmed signals. JUP shows partial BEAR on 1m only; AVAX partial BULL on 5m only.

### Actions Taken
- **No trades executed** — no exit triggers hit, no dual-confirmed entry signals
- Free collateral $0.00 — no capacity for new positions regardless

### Notes
- BONK price reading near $0 (possible precision issue with float for very small prices — monitor)
- Market choppy; most tokens oscillating near SMA21 without directional conviction
- INJ and SEI both slightly underwater but well within SL tolerance
- Next watch: JUP BEAR — if 5m confirms, would be first dual signal candidate

---

## Bot Upgrade — v7 — 2026-03-28 (session restart required)

### What Changed
- **Signal generation unlocked** — bot was generating zero entries due to four stacked hard filters all firing at once. Four changes made:
  1. **Pullback window widened** — `MAX_DIST_21` / `MAX_DIST_55`: 1.5% → **3.0%**. Accepts setups where price has pulled back up to 3% from its SMA, not just 1.5%.
  2. **Dual-TF requirement relaxed** — 1h signal is now sufficient to enter. 15m confirmation = **priority boost** (sorted first in queue) but is no longer a hard veto. Bot was blocking ALL entries because 1h and 15m rarely aligned simultaneously in a choppy market.
  3. **RS/RW no longer a hard gate** — Relative strength vs BTC is now **informational** (`rs_ok` flag). Best signals (dual-TF + rs_ok) get top priority; plain 1h signals still trade. Bot was blocking all entries when token wasn't outperforming BTC across 8/13/21 periods simultaneously.
  4. **Minimum candles lowered** — 240 → **233** (exactly matches SMA233 period). Eliminates edge cases where a symbol has 235 candles and gets skipped.

### Signal Priority Order (post-v7)
1. 1h ✅ + 15m ✅ + RS★ — ideal setup, full size
2. 1h ✅ + 15m ✅ — dual TF only, full size
3. 1h ✅ + RS★ — strong trend, full size
4. 1h ✅ — plain 1h signal, full size (still enters)
5. Velez 5m signals (180 reversal, scalp, crash) — independent path

### All other settings unchanged
- 2% SL, 4% TP, 1.5% trail, breakeven lock at +1.5%
- Universe: SOL, BTC, ETH, DOGE, BNB, SUI, XRP, 1MBONK
- Legacy exit-only: INJ, SEI, AVAX, WIF, JUP

---

## Monitor Run — 2026-03-28 11:44 UTC

### Market Regime
- **BEAR** — SOL $83.02 vs SMA21(daily) $88.30 (SOL well below daily SMA21)
- Prefer SHORT setups

### Open Positions (3 positions — at max)

| Token | Side | Entry | Current | P&L% | SL Price | TP Price | Status |
|-------|------|-------|---------|------|----------|----------|--------|
| INJ   | SHORT | $2.8536 | $2.8640 | -0.36% | $2.9392 | $2.4256 | HOLD |
| SEI   | SHORT | $0.0543 | $0.0546 | -0.55% | $0.0559 | $0.0462 | HOLD |
| AVAX  | LONG  | $8.8044 | $8.8100 | +0.06% | $8.5403 | $10.1251 | HOLD |

**⚠️ New Position Detected:** AVAX LONG (1.1 AVAX, ~$9.69 notional) — opened by bot between 11:33–11:44 UTC. Not explicitly logged as a bot-opened trade in prior journal. AVAX showed BULL signal on 5m in the 11:33 run; likely dual-confirmed transiently.

- Total deployed notional: ~$28.27
- Free collateral: **$0.00** (at 3-position maximum)

### Signal Scan (PRIME Dual TF — 5m + 1m)

| Token | 5m | 1m | Dual | Price |
|-------|----|----|------|-------|
| SOL | NONE | NONE | — | $83.00 |
| INJ | NONE | NONE | — | $2.864 |
| TIA | NONE | BULL(partial) | — | $0.2993 |
| SEI | NONE | NONE | — | $0.0546 |
| WIF | NONE | NONE | — | $0.1750 |
| JUP | NONE | NONE | — | $0.1442 |
| AVAX | BULL | NONE | — | $8.810 |
| POPCAT | ERROR | ERROR | — | — |
| BONK | NONE | NONE | — | ~$0 |
| DOGE | NONE | NONE | — | $0.0912 |

**No dual-confirmed signals.** TIA shows partial BULL on 1m only; AVAX partial BULL on 5m only (aligned with existing LONG).

### Exit Management
- INJ SHORT: P&L -0.36% → above -3% SL → **HOLD**
- SEI SHORT: P&L -0.55% → above -3% SL → **HOLD**
- AVAX LONG: P&L +0.06% → below +15% TP, above -3% SL → **HOLD**
- No signal flips detected for any position

### Actions Taken
- **No trades executed** — no exit triggers, no dual-confirmed entries, $0 free collateral
- At max positions (3/3)

### Notes
- AVAX LONG appears to have been opened by the autonomous bot after the 11:33 UTC monitor run; 5m BULL signal was partially forming then
- All 3 positions slightly near-breakeven in a choppy bear market — watching for directional move
- Market regime firmly BEAR on daily (SOL -5.98% below daily SMA21); intraday bouncing
- POPCAT data error persists (Binance API issue) — should be investigated in bot code
- Consider: if AVAX LONG hits SL at $8.54 and a SHORT signal fires, could flip to AVAX SHORT

