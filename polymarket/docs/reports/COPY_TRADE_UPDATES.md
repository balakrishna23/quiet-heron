# Copy-Trade Bot — Update Log
**Date:** 2026-04-07
**File:** `agents/agent_copy_trade.py`

---

## What Was Broken

During quiet hours (e.g. 4 AM ET), the bot was running full scans every 2 minutes and finding **zero trades to copy**. The live scanner only evaluates wallets present in the most recent ~3,500 Polymarket transactions. When proven wallets (4fee-s3, 0x0d16879780, rfet, etc.) are not actively trading in that window, they are invisible to the scanner — even though their full track records are saved in `wallet_history.json`. The watchlist would empty out, and the bot would idle for hours with no signals.

---

## Changes Made

### 1. Persistent Watchlist (main fix)

**Location:** Main loop, after the Demotion Pass (~line 2536)

After every scan, the bot now reads `wallet_history.json` and injects any wallet that passes the quality gate but was not found in the live scan window:

- **Quality gate (entry):** `cum_resolved ≥ 32`, `win_rate ≥ 70%`, cumulative Wilson ≥ 0.53
- **Rank key:** decayed Wilson (`_wallet_wilson_decayed`) — same scoring as live-scan wallets
- **Cap enforcement:** after merging live + history wallets, the list is sorted by decayed Wilson and trimmed to `TOP_N_WALLETS`. A new wallet only displaces a proven one if it genuinely scores higher.

**Result:** The watchlist is never empty during quiet hours. Proven wallets are always watched; fresh live-scan wallets naturally outrank them when they are actively trading.

Log signature:
```
📌 Persistent history wallets added (17): 4fee-s3 W=0.938→decay=0.094, 0x0d16879780 W=0.963→decay=0.863, ...
✂ Cap trim (TOP_N=15), dropped lowest-ranked: ...
📊 Final wallet list (15 total):
```

---

### 2. Scoring: Decayed Wilson as Rank Key

The bot always had two Wilson variants — they now each play a distinct role:

| Metric | Purpose | Used where |
|---|---|---|
| **Cumulative Wilson** | Quality gate — has this wallet proven itself over time? | Persistent watchlist entry filter |
| **6h Rolling Wilson** | Current form — how good are their *recent* picks? | Input to decayed Wilson |
| **Decayed Wilson** | Rank key — how fresh is that recent form? (`score × 0.5^(hours_dormant / 2)`) | Sorting all wallets; live scanner output |

The persistent pass previously used raw cumulative Wilson as the sort key, meaning a dormant 4fee-s3 (cum=0.938) would outrank a freshly active wallet (decayed=0.80). Fixed: persistent wallets now store decayed Wilson as `wilson_score` so the final sort is apples-to-apples across all sources.

---

### 3. Config Changes

| Parameter | Before | After | Reason |
|---|---|---|---|
| `TOP_N_WALLETS` | 8 | **15** | Larger watchlist catches more signals during active hours |
| `WILSON_TOP_N_LEADERS` | 3 | **5** | Copy from more leaders per cycle when multiple fire simultaneously |

---

### 4. Code Cleanup

Removed historical "F2 FIX / F4 FIX" narrative comments — these described bugs that were fixed in earlier sessions and are no longer relevant context. Replaced with concise current-state comments. Also cleaned up inline parentheticals like `(relaxed from 40)` and `(was 300s)` from config lines.

Updated the module docstring to accurately describe the current architecture: live scanner + persistent watchlist + decayed Wilson ranking + copy cap.

---

## Scoring Stack (Full Reference)

```
1. Cumulative Wilson     — lifetime wins/resolved, 95% CI lower bound
                           Gate: proves wallet has a real edge over time

2. 6h Rolling Wilson     — Wilson on outcomes from the last 6 hours only
                           Signal: reflects current form, not historical reputation
                           Hard-zeros wallets on 3+ consecutive loss streak

3. Decayed Wilson        — 6h_wilson × 0.5^(hours_since_last_seen / 2.0)
                           Rank: penalises dormant wallets; active wallets keep full score
                           Half-life = 2h (dormant 2h → score halved, 4h → quarter)

4. Expectancy            — win_rate − avg_entry_price ≥ 0.02
                           Filter: removes wallets who win often but buy at bad prices
                           (live scan only — requires avg_entry_price from trade feed)
```

---

## Current Config Snapshot

```python
TOP_N_WALLETS           = 15    # wallets in watchlist
WILSON_TOP_N_LEADERS    = 5     # max leaders copied per cycle
MIN_WIN_RATE            = 0.70  # 70% win rate floor
MIN_RESOLVED_POLY       = 32    # minimum resolved positions
MIN_WILSON_SCORE        = 0.53  # decayed Wilson floor
MIN_EXPECTANCY          = 0.02  # min edge after entry price
WILSON_DECAY_HALF_LIFE_HOURS = 2.0
SCAN_INTERVAL           = 120   # rescan every 2 min
POLY_DEFAULT_SIZE       = $1.00 per trade
MAX_DAILY_LOSS_USDC     = $25.00
```
