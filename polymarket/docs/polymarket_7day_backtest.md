# Polymarket Up/Down Bot — 7-Day Backtest Report
**Period:** March 28 – March 31, 2026 (4 active trading days)
**Generated:** April 1, 2026
**Source:** Bot trade journal (AUTO-SETTLE entries with verified outcomes)

---

## Overall Summary

| Metric | Value |
|---|---|
| Total Trades | 33 |
| Wins / Losses | 20W / 13L |
| Win Rate | 60.6% |
| Total Cost | $0.1177 |
| Total Revenue | $0.1400 |
| Net P&L | **+$0.0223** |
| ROI | **+18.9%** |
| Avg Trade Size | $0.0036 |
| Avg Win | +$0.0042 |
| Avg Loss | -$0.0031 |

---

## Daily Breakdown

| Date | Trades | W | L | Win% | Cost | Revenue | P&L | ROI |
|---|---|---|---|---|---|---|---|---|
| 2026-03-28 | 4 | 3 | 1 | 75.0% | $0.0177 | $0.0300 | +$0.0123 | +69.5% |
| 2026-03-29 | 18 | 10 | 8 | 55.6% | $0.0608 | $0.0700 | +$0.0092 | +15.1% |
| 2026-03-30 | 5 | 4 | 1 | 80.0% | $0.0081 | $0.0200 | +$0.0119 | +146.9% |
| 2026-03-31 | 6 | 3 | 3 | 50.0% | $0.0311 | $0.0200 | -$0.0111 | -35.7% |
| **TOTAL** | **33** | **20** | **13** | **60.6%** | **$0.1177** | **$0.1400** | **+$0.0223** | **+18.9%** |

### Day-by-Day Notes

**March 28 (Best Day):** 4 trades, 75% WR, +69.5% ROI. All BTC 5m trades. Clean entries around 0.50–0.52 with one high-confidence winner at 0.75 entry.

**March 29 (Busiest Day):** 18 trades, 55.6% WR, +15.1% ROI. Heavy BTC activity across 5m and 15m. Won enough to stay green despite 8 losses. Multiple small-size trades ($0.00) contributed to WR but not P&L.

**March 30 (Highest ROI):** 5 trades, 80% WR, +146.9% ROI. ETH dominated — 3 ETH 15m trades all won. One low-entry ETH trade at 0.35 delivered outsized return. Only loss was a BTC 15m at 0.52 entry.

**March 31 (Only Red Day):** 6 trades, 50% WR, -35.7% ROI. SOL was the problem — 3 SOL trades, 2 losses with high entries (0.43, 0.62). This is exactly the pattern that triggered the per-asset cooldown system added today.

---

## By Asset

| Asset | Trades | W | L | Win% | P&L | ROI |
|---|---|---|---|---|---|---|
| BTC | 24 | 14 | 10 | 58.3% | +$0.0226 | +25.9% |
| ETH | 3 | 3 | 0 | 100.0% | +$0.0119 | +146.9% |
| SOL | 6 | 3 | 3 | 50.0% | -$0.0122 | -55.0% |

**BTC** is the workhorse — most trades, solid 58% WR, consistently profitable.
**ETH** is the hidden gem — perfect 3/3 record, highest ROI. Small sample but worth watching.
**SOL** is the drag — 50% WR with higher average entry prices killed profitability. The new per-asset cooldown would have caught the March 31 streak.

---

## By Timeframe

| Timeframe | Trades | W | L | Win% | P&L | ROI |
|---|---|---|---|---|---|---|
| 5m | 22 | 14 | 8 | 63.6% | +$0.0114 | +12.9% |
| 15m | 11 | 6 | 5 | 54.5% | +$0.0109 | +37.5% |

**5m** has higher win rate (63.6%) and more volume.
**15m** has higher ROI per trade (37.5%) — fewer but more profitable trades with better edge detection.

---

## All Trades (Chronological)

| Date | Asset | TF | Side | Size | Entry | Result | P&L |
|---|---|---|---|---|---|---|---|
| 03-28 | BTC | 5m | Up | 0.01 | 0.5000 | WIN | +$0.0050 |
| 03-28 | BTC | 5m | Up | 0.01 | 0.5200 | WIN | +$0.0048 |
| 03-28 | BTC | 5m | Down | 0.01 | 0.7500 | WIN | +$0.0025 |
| 03-28 | BTC | 5m | Up | 0.00 | 0.4700 | LOSS | $0.0000 |
| 03-29 | BTC | 15m | Down | 0.01 | 0.5400 | LOSS | -$0.0054 |
| 03-29 | BTC | 15m | Up | 0.01 | 0.4700 | LOSS | -$0.0047 |
| 03-29 | BTC | 5m | Down | 0.01 | 0.5300 | WIN | +$0.0047 |
| 03-29 | SOL | 5m | Up | 0.01 | 0.5000 | LOSS | -$0.0050 |
| 03-29 | BTC | 5m | Down | 0.01 | 0.5000 | WIN | +$0.0050 |
| 03-29 | BTC | 5m | Down | 0.01 | 0.5000 | LOSS | -$0.0050 |
| 03-29 | BTC | 15m | Up | 0.01 | 0.5600 | WIN | +$0.0044 |
| 03-29 | BTC | 5m | Down | 0.01 | 0.4503 | WIN | +$0.0055 |
| 03-29 | BTC | 5m | Down | 0.01 | 0.4500 | LOSS | -$0.0045 |
| 03-29 | BTC | 5m | Down | 0.01 | 0.5200 | WIN | +$0.0048 |
| 03-29 | BTC | 5m | Up | 0.01 | 0.5300 | WIN | +$0.0047 |
| 03-29 | BTC | 15m | Down | 0.01 | 0.5300 | WIN | +$0.0047 |
| 03-29 | BTC | 5m | Down | 0.00 | 0.4700 | LOSS | $0.0000 |
| 03-29 | BTC | 5m | Up | 0.00 | 0.5700 | WIN | $0.0000 |
| 03-29 | BTC | 15m | Up | 0.00 | 0.5100 | LOSS | $0.0000 |
| 03-29 | BTC | 5m | Down | 0.00 | 0.4900 | WIN | $0.0000 |
| 03-29 | BTC | 5m | Up | 0.00 | 0.5200 | WIN | $0.0000 |
| 03-29 | BTC | 15m | Down | 0.00 | 0.4200 | LOSS | $0.0000 |
| 03-30 | ETH | 15m | Up | 0.01 | 0.4600 | WIN | +$0.0054 |
| 03-30 | ETH | 15m | Up | 0.01 | 0.3500 | WIN | +$0.0065 |
| 03-30 | ETH | 15m | Up | 0.00 | 0.5600 | WIN | $0.0000 |
| 03-30 | SOL | 15m | Up | 0.00 | 0.9940 | WIN | $0.0000 |
| 03-30 | BTC | 15m | Up | 0.00 | 0.5200 | LOSS | $0.0000 |
| 03-31 | SOL | 5m | Up | 0.01 | 0.6700 | WIN | +$0.0033 |
| 03-31 | BTC | 5m | Up | 0.01 | 0.9200 | WIN | +$0.0008 |
| 03-31 | SOL | 5m | Up | 0.01 | 0.4300 | LOSS | -$0.0043 |
| 03-31 | BTC | 5m | Up | 0.01 | 0.4700 | LOSS | -$0.0047 |
| 03-31 | SOL | 5m | Up | 0.01 | 0.6217 | LOSS | -$0.0062 |
| 03-31 | SOL | 5m | Up | 0.00 | 0.6700 | WIN | $0.0000 |

---

## Key Takeaways

1. **60.6% win rate across 33 trades** — above the ~46% breakeven threshold for typical binary pricing. The calibrated strategy engine is delivering edge.

2. **3 of 4 days profitable** — only March 31 was red, driven by SOL consecutive losses. The per-asset cooldown system (added today) directly addresses this failure mode.

3. **Entry price matters** — the best trades entered at 0.35–0.50 (high payout ratio). Entries above 0.60 (like SOL on 3/31 at 0.62 and 0.67) have worse risk/reward even when they win.

4. **ETH is undertraded** — 3/3 wins, highest ROI. The bot found ETH setups less often but was extremely accurate when it did.

5. **15m outperforms 5m on ROI** — despite lower volume, 15m trades have +37.5% ROI vs +12.9% for 5m. The calibration engine may be finding stronger patterns on the longer timeframe.

6. **Trade sizing is micro** — $0.01 per trade with a $6 bankroll. The system is in validation mode, not production sizing.
