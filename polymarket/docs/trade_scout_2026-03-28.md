# Solana Daily Trade Scout Report
**Date:** 2026-03-28 09:05 UTC
**Bot:** jupiter_bot.py
**Wallet:** 77vthcpMqy3W6CgvgRdfSdb2BD4BDwzzYzSj6eVctvg3

---

## ⚠️ Data Refresh Status

**fetch_token_data.py: FAILED**
- Error: DexScreener API blocked by sandbox proxy (403 Forbidden)
- All live token scores below are based on **static spreadsheet data** (last updated prior to this run)
- Scores should be treated as stale estimates, not live market data

---

## Step 1: Live Data Fetch

| Status | Detail |
|--------|--------|
| ❌ Failed | DexScreener API: 403 Proxy Forbidden |
| ℹ️ Fallback | Using existing Solana_Token_Opportunities.xlsx data |
| Tokens attempted | 11 (SOL, BONK, WIF, JUP, RAY, PYTH, MAGIC, MNDE, ORCA, SRM, DRIFT) |
| Tokens updated | 0 |

---

## Step 2: Candidate Identification (Score ≥ 8.5)

Scoring formula: `ROUND(Liquidity×0.4 + Volatility×0.3 + min(Vol24h/50×10, 10)×0.3, 1)`

### Tokens Under Evaluation / Watch (Excluded: SOL, BONK, WIF, JUP, RAY, PYTH)

| Symbol | Status | Liq | Vol | 24h Vol $M | Score | Pass (≥8.5)? |
|--------|--------|-----|-----|-----------|-------|-------------|
| MAGIC | Evaluate | 7 | 8 | $25M | 6.7 | ❌ |
| MNDE | Evaluate | 6 | 6 | $15M | 5.1 | ❌ |
| ORCA | Evaluate | 7 | 7 | $20M | 6.1 | ❌ |
| PHANTOM | Evaluate | 8 | 8 | $30M | 7.4 | ❌ |
| SRM | Evaluate | 5 | 6 | $10M | 4.4 | ❌ |
| MNGO | Evaluate | 4 | 7 | $8M | 4.2 | ❌ |
| DRIFT | Evaluate | 6 | 8 | $12M | 5.5 | ❌ |
| MOAX | Evaluate | 4 | 9 | $5M | 4.6 | ❌ |
| SANCTUM | Evaluate | 3 | 8 | $3M | 3.8 | ❌ |
| mSOL | Evaluate | 7 | 5 | $40M | 6.7 | ❌ |
| SLERF | Watch | 7 | 10 | $15M | 6.7 | ❌ |
| BOME | Watch | 8 | 10 | $20M | 7.4 | ❌ |
| POPCAT | Watch | 8 | 9 | $25M | 7.4 | ❌ |
| FWOG | Watch | 6 | 9 | $10M | 5.7 | ❌ |
| PONKE | Watch | 7 | 10 | $12M | 6.5 | ❌ |

**→ Candidates passing Score ≥ 8.5: NONE**

Highest scores: PHANTOM (7.4), BOME (7.4), POPCAT (7.4) — all below threshold.

---

## Step 3: Backtest

**→ Skipped: No candidates passed the Score ≥ 8.5 filter.**
Backtest (quick_backtest.py) requires both: Score ≥ 8.5 AND Sharpe ≥ 1.2 AND Win Rate ≥ 60%.
No tokens qualify for entry.

---

## Step 4: Bot Changes

**→ No tokens added.**
Constraint: Only add tokens with BOTH Score ≥ 8.5 AND Sharpe ≥ 1.2. Zero candidates qualified.

### Current Bot Positions (jupiter_bot.py lines 84–89)

| Symbol | Score | Status |
|--------|-------|--------|
| SOL | 8.8 | ✅ KEEP |
| BONK | 8.6 | ✅ KEEP |
| WIF | 9.3 | ✅ KEEP |
| JUP | 7.7 | ✅ KEEP |
| RAY | 6.7 | ✅ KEEP |
| PYTH | **5.4** | ⚠️ BELOW 6.0 THRESHOLD |

Total positions: **6 / 8 max** (2 slots available for new entries)

---

## 🚨 Action Required: PYTH Removal Candidate

**PYTH scored 5.4** on static data — below the 6.0 removal threshold.

**Recommended manual action:**
```python
# Remove from jupiter_bot.py TOKENS dict:
# "PYTH": ("PYTHUSDT", "HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3", 6),
```

⚠️ **Note:** Since live data refresh failed, this score is based on stale spreadsheet values.
Verify current PYTH market conditions before removing. If live liquidity score ≤ 5 and volume remains ~$20M, removal is warranted.

---

## Summary

| Metric | Value |
|--------|-------|
| Candidates evaluated | 15 |
| Passed Score ≥ 8.5 | **0** |
| Passed backtest (Sharpe ≥ 1.2) | **0** |
| Newly added to bot | **0** |
| Bot restarted | No (no changes) |
| Live data refresh | ❌ Failed (API proxy blocked) |
| Removal alerts | PYTH (score 5.4, manual review needed) |
| Next scan | 2026-03-29 09:00 UTC |

---

## Fix Required: Stale Session Paths

`fetch_token_data.py` and `quick_backtest.py` contained a hardcoded path to an old session (`/sessions/relaxed-bold-cerf/`).
`fetch_token_data.py` has been auto-patched to the current session path.
The DexScreener API proxy block is a sandbox networking restriction — this will need to be run in a live environment or via the Desktop Commander's process runner for full live data access.
