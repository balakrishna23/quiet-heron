# binarytrade_v2

Clean re-engineered Polymarket binary trading bot. Replaces v1's 7000-line
tangle (`agents/binarytrade/`) with ~3000 LOC across 8 single-responsibility
modules.

## Why a rewrite

v1 has:
- 51% walk-forward win rate, 0/10 live trades won
- 7000 lines in one file
- 62 signals (mostly redundant noise)
- Critical XGB label bug: trained on `correct` (did we win our bet?) instead of
  `actual_up` (did the market resolve Up?)
- Backfill uses Binance close, not Polymarket oracle

v2 fixes all of the above.

## Architecture

```
binarytrade_v2/
├── __init__.py
├── feed.py        # data ingestion (Binance + Polymarket)
├── features.py    # exactly 15 signals
├── model.py       # single XGB (asset+TF as features)
├── strategy.py    # decision pipeline + gates
├── execution.py   # CLOB v2 orders
├── risk.py        # Kelly + drawdown + streak
├── store.py       # SQLite (single source of truth)
├── main.py        # orchestrator
├── cli.py         # validate / paper / live / train / stats
└── tests/
```

## CLI

```bash
python -m agents.binarytrade_v2.cli validate   # walk-forward on historical
python -m agents.binarytrade_v2.cli paper       # paper-trade live
python -m agents.binarytrade_v2.cli live        # real money (needs env vars)
python -m agents.binarytrade_v2.cli train       # retrain XGB
python -m agents.binarytrade_v2.cli stats       # WR/PnL by version
```

Live mode requires `POLYMARKET_PRIVATE_KEY` and `POLYMARKET_FUNDER` env vars.

## The 15 features

1. `rsi_div`        — RSI divergence
2. `macd_div`       — MACD histogram divergence
3. `vwap_fade`      — distance from VWAP / ATR
4. `bb_revert`      — Bollinger band reversion
5. `obv_div`        — OBV vs price divergence
6. `cvd_div`        — Cumulative volume delta divergence
7. `book_imbalance` — Binance L2 imbalance
8. `poly_velocity`  — Polymarket price velocity (bps/min)
9. `smart_money`    — top-wallet convergence (BULL/BEAR/None)
10. `funding_extreme` — funding rate Z-score
11. `news_blackout` — high-impact news in window
12. `liq_cluster`   — liquidation map proximity (stub)
13. `htf_align`     — higher-TF trend agreement
14. `regime`        — flat/chop/mid/trend
15. `time_elapsed_pct` — fraction of binary window elapsed

Plus asset/tf one-hots + hour_utc injected as model features.

## Gates (strategy.decide)

In order, fail-fast:
- `news_blackout`
- `daily_cap` (30 decisions/day)
- `asset_cooldown` (3h after a loss)
- `correlation` (max 3 open, max 2 same-direction)
- `spread` (skip if > 5c)
- `edge` (require |p_up-0.5| > 0.04)
- `conformal` (if width available, skip if > 0.30)
- `regime` (block 'flat')

## Versioning

Every trade is tagged with `model_version` (sha256 of params+feature list) and
`config_version`. `stats` subcommand breaks WR/PnL down by version.

## Testing

```bash
cd agents/binarytrade_v2 && python -m pytest tests/ -v
```

## Migration notes

KEPT from v1:
- Polymarket CLOB v2 client integration patterns
- Smart money logic (reads from `copytrade/data/copytrade.db`)
- Polymarket book/price helpers (rewritten in `feed.py`)

REWRITTEN:
- Backfill (now uses Polymarket oracle, not Binance close)
- Feature computation (15 not 62)
- Model (single XGB, not 9)
- Decision pipeline (linear, not nested)
- Storage (SQLite-only, no JSON dual-write)

EXPLICITLY REMOVED:
- Probabilistic forecast module
- Conformal prediction (re-introduce later as optional)
- A/B framework
- OOD detection
- LLM judge (reintroduce as env-gated optional)
- Brain Wilson scoring
- Online LR
- Thompson bandit
- Q-exit
- Theta decay (replaced by `time_elapsed_pct` feature)
- Multi-TF ensemble (asset+TF in model)
- Pair divergence
- News continuous scoring (blackout only)
- Reflection/lessons
- 5m and 4h trading (only 15m + 1h)
- 47 of the 62 signals
