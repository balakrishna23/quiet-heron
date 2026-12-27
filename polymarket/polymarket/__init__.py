"""
polymarket — Clean re-engineered Polymarket binary trading bot.

Architecture (16 modules, ~5000 LOC):
    constants.py            — Shared constants (assets, TFs, hosts)
    feed.py                 — Market data ingestion (Binance + Polymarket)
    features.py             — 28 signals, each a pure function
    whale_tracker.py        — Polymarket whale flow signal (data-api/trades)
    model.py                — XGBoost regime-specialist models + isotonic calibration
    strategy.py             — Decision pipeline + gates
    execution.py            — Polymarket CLOB v2 order placement + resolutions
    risk.py                 — Kelly sizing + drawdown breakers
    store.py                — SQLite store (single source of truth)
    main.py                 — Orchestration loop
    cli.py                  — validate / paper / live / train / stats
    walkforward.py          — Walk-forward validation + isotonic calibration
    historical_backfill.py  — Polymarket resolutions → training data
    import_v1.py            — Legacy v1 SQLite import (DB only, JSONL leaky path removed)
    analysis_export.py      — Snapshot WR/importances/gates → JSON
    analysis_qwen.py        — Local Qwen3 analysis → ranked action items

Design rules:
    1. DB only — no JSON dual-write
    2. Pure functions where possible
    3. Regime-specialist XGBoost models with global fallback
    4. Polymarket oracle for backfill, not Binance close
    5. Slippage-aware: record book depth + spread + time-elapsed at decision
    6. Single source of truth for constants (constants.py)
"""

__version__ = "2.1.0"
VERSION = __version__
