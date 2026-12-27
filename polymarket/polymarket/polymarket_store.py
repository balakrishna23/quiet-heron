"""
store.py — SQLite persistence layer.

Single source of truth. Tables:
    decisions    — every model decision (whether traded or skipped)
    trades       — placed orders
    outcomes     — resolved trades (from Polymarket oracle)
    feature_log  — features at decision time (JSON blob, for retraining)
    state        — k/v store for daily counts, loss streak, learned params

All access goes through the `Store` class. NO raw SQL outside this module.
"""

from __future__ import annotations

import json
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

DB_PATH = Path(__file__).parent / "data" / "polymarket.db"


# ─────────────────────────────────────────────────────────────────────────────
# Dataclasses (typed rows)
# ─────────────────────────────────────────────────────────────────────────────
@dataclass
class Decision:
    ts: int
    asset: str
    tf: str
    condition_id: str
    p_up: float
    edge: float
    action: str  # "TRADE" | "SKIP"
    direction: str  # "UP" | "DOWN" | ""
    reason: str
    gates_passed: str  # comma-separated
    gates_failed: str
    model_version: str
    config_version: str


@dataclass
class Trade:
    ts: int
    decision_id: int
    asset: str
    tf: str
    condition_id: str
    token_id: str
    direction: str
    entry_price: float
    size_usd: float
    status: str  # "OPEN" | "FILLED" | "FAILED" | "CLOSED"
    order_id: str = ""
    model_version: str = ""
    config_version: str = ""


@dataclass
class Outcome:
    trade_id: int
    won: int  # 0 or 1
    pnl: float
    exit_price: float
    resolved_ts: int
    source: str  # "oracle" | "manual" | "timeout"


# ─────────────────────────────────────────────────────────────────────────────
# Schema
# ─────────────────────────────────────────────────────────────────────────────
SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS decisions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts INTEGER NOT NULL,
        asset TEXT NOT NULL,
        tf TEXT NOT NULL,
        condition_id TEXT NOT NULL,
        p_up REAL NOT NULL,
        edge REAL NOT NULL,
        action TEXT NOT NULL,
        direction TEXT NOT NULL,
        reason TEXT NOT NULL,
        gates_passed TEXT NOT NULL,
        gates_failed TEXT NOT NULL,
        model_version TEXT NOT NULL,
        config_version TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS trades (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts INTEGER NOT NULL,
        decision_id INTEGER NOT NULL,
        asset TEXT NOT NULL,
        tf TEXT NOT NULL,
        condition_id TEXT NOT NULL,
        token_id TEXT NOT NULL,
        direction TEXT NOT NULL,
        entry_price REAL NOT NULL,
        size_usd REAL NOT NULL,
        status TEXT NOT NULL,
        order_id TEXT,
        model_version TEXT,
        config_version TEXT,
        FOREIGN KEY (decision_id) REFERENCES decisions (id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS outcomes (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        trade_id INTEGER NOT NULL UNIQUE,
        won INTEGER NOT NULL,
        pnl REAL NOT NULL,
        exit_price REAL NOT NULL,
        resolved_ts INTEGER NOT NULL,
        source TEXT NOT NULL,
        FOREIGN KEY (trade_id) REFERENCES trades (id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS feature_log (
        decision_id INTEGER PRIMARY KEY,
        features_json TEXT NOT NULL,
        context_json TEXT NOT NULL,
        FOREIGN KEY (decision_id) REFERENCES decisions (id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS state (
        k TEXT PRIMARY KEY,
        v TEXT NOT NULL,
        updated_ts INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS token_prices (
        token_id TEXT NOT NULL,
        ts INTEGER NOT NULL,
        price REAL NOT NULL,
        PRIMARY KEY (token_id, ts)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_token_prices_token_ts ON token_prices (token_id, ts DESC)",
    "CREATE INDEX IF NOT EXISTS idx_decisions_ts ON decisions (ts)",
    "CREATE INDEX IF NOT EXISTS idx_decisions_asset_tf ON decisions (asset, tf)",
    "CREATE INDEX IF NOT EXISTS idx_trades_ts ON trades (ts)",
    "CREATE INDEX IF NOT EXISTS idx_trades_status ON trades (status)",
    "CREATE INDEX IF NOT EXISTS idx_outcomes_resolved_ts ON outcomes (resolved_ts)",
]


class Store:
    """SQLite-backed store. All queries are typed methods."""

    def __init__(self, path: Path | str | None = None):
        self.path = Path(path) if path else DB_PATH
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn() as cx:
            for stmt in SCHEMA:
                cx.execute(stmt)

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        cx = sqlite3.connect(self.path, timeout=10.0)
        cx.row_factory = sqlite3.Row
        try:
            cx.execute("PRAGMA journal_mode=WAL")
            cx.execute("PRAGMA synchronous=NORMAL")
            cx.execute("PRAGMA cache_size=-8000")  # 8MB page cache
            with cx:  # auto-commit / rollback transaction
                yield cx
        finally:
            cx.close()

    # ── Decisions ────────────────────────────────────────────────────────────
    def log_decision(self, d: Decision, features: dict | None = None,
                     context: dict | None = None) -> int:
        with self._conn() as cx:
            cur = cx.execute(
                """INSERT INTO decisions (ts, asset, tf, condition_id, p_up, edge,
                   action, direction, reason, gates_passed, gates_failed,
                   model_version, config_version)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (d.ts, d.asset, d.tf, d.condition_id, d.p_up, d.edge,
                 d.action, d.direction, d.reason, d.gates_passed,
                 d.gates_failed, d.model_version, d.config_version)
            )
            decision_id = cur.lastrowid
            if features is not None:
                cx.execute(
                    "INSERT INTO feature_log (decision_id, features_json, context_json) VALUES (?,?,?)",
                    (decision_id, json.dumps(features), json.dumps(context or {}))
                )
            return decision_id

    def recent_decisions(self, limit: int = 100) -> list[dict]:
        with self._conn() as cx:
            rows = cx.execute(
                "SELECT * FROM decisions ORDER BY ts DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def decisions_for_training(self, since_ts: int = 0) -> list[dict]:
        """Returns decisions joined with their feature blobs and outcomes (for retraining).
        Includes condition_id so callers can filter by source (histback_/v1_/jsonl_/live)."""
        with self._conn() as cx:
            rows = cx.execute(
                """SELECT d.id as decision_id, d.ts, d.asset, d.tf, d.p_up,
                          d.direction, d.action, d.condition_id,
                          f.features_json, f.context_json,
                          t.id as trade_id, o.won, o.pnl
                   FROM decisions d
                   LEFT JOIN feature_log f ON f.decision_id = d.id
                   LEFT JOIN trades t ON t.decision_id = d.id
                   LEFT JOIN outcomes o ON o.trade_id = t.id
                   WHERE d.ts >= ?
                   ORDER BY d.ts""",
                (since_ts,)
            ).fetchall()
            return [dict(r) for r in rows]

    # ── Trades ───────────────────────────────────────────────────────────────
    def log_trade(self, t: Trade) -> int:
        with self._conn() as cx:
            cur = cx.execute(
                """INSERT INTO trades (ts, decision_id, asset, tf, condition_id,
                   token_id, direction, entry_price, size_usd, status,
                   order_id, model_version, config_version)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (t.ts, t.decision_id, t.asset, t.tf, t.condition_id, t.token_id,
                 t.direction, t.entry_price, t.size_usd, t.status,
                 t.order_id, t.model_version, t.config_version)
            )
            return cur.lastrowid

    def update_trade_status(self, trade_id: int, status: str,
                            order_id: str | None = None) -> None:
        with self._conn() as cx:
            if order_id is not None:
                cx.execute("UPDATE trades SET status=?, order_id=? WHERE id=?",
                           (status, order_id, trade_id))
            else:
                cx.execute("UPDATE trades SET status=? WHERE id=?",
                           (status, trade_id))

    def open_trades(self) -> list[dict]:
        with self._conn() as cx:
            rows = cx.execute(
                "SELECT * FROM trades WHERE status IN ('OPEN','FILLED') ORDER BY ts"
            ).fetchall()
            return [dict(r) for r in rows]

    def unresolved_trades(self) -> list[dict]:
        with self._conn() as cx:
            rows = cx.execute(
                """SELECT t.* FROM trades t
                   LEFT JOIN outcomes o ON o.trade_id = t.id
                   WHERE o.trade_id IS NULL AND t.status != 'FAILED'
                   ORDER BY t.ts"""
            ).fetchall()
            return [dict(r) for r in rows]

    # ── Outcomes ─────────────────────────────────────────────────────────────
    def log_outcome(self, o: Outcome) -> None:
        with self._conn() as cx:
            cx.execute(
                """INSERT OR REPLACE INTO outcomes
                   (trade_id, won, pnl, exit_price, resolved_ts, source)
                   VALUES (?,?,?,?,?,?)""",
                (o.trade_id, o.won, o.pnl, o.exit_price, o.resolved_ts, o.source)
            )

    def outcomes_since(self, ts: int) -> list[dict]:
        with self._conn() as cx:
            rows = cx.execute(
                """SELECT o.*, t.asset, t.tf, t.direction, t.model_version
                   FROM outcomes o JOIN trades t ON t.id = o.trade_id
                   WHERE o.resolved_ts >= ?
                   ORDER BY o.resolved_ts""",
                (ts,)
            ).fetchall()
            return [dict(r) for r in rows]

    # ── State k/v ────────────────────────────────────────────────────────────
    def get_state(self, key: str, default: Any = None) -> Any:
        with self._conn() as cx:
            row = cx.execute("SELECT v FROM state WHERE k=?", (key,)).fetchone()
            if not row:
                return default
            try:
                return json.loads(row["v"])
            except Exception:
                return row["v"]

    def set_state(self, key: str, value: Any) -> None:
        with self._conn() as cx:
            cx.execute(
                """INSERT INTO state (k, v, updated_ts) VALUES (?,?,?)
                   ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_ts=excluded.updated_ts""",
                (key, json.dumps(value), int(time.time()))
            )

    def load_state(self) -> dict:
        """Load common state keys used by main / risk."""
        return {
            "daily_trade_count": self.get_state("daily_trade_count", 0),
            "daily_pnl": self.get_state("daily_pnl", 0.0),
            "loss_streak": self.get_state("loss_streak", 0),
            "bankroll": self.get_state("bankroll", 6.00),
            "halt_until_ts": self.get_state("halt_until_ts", 0),
            "last_loss_ts_by_asset": self.get_state("last_loss_ts_by_asset", {}),
        }

    def save_state(self, state: dict) -> None:
        """Persist all state keys in a single transaction."""
        now = int(time.time())
        with self._conn() as cx:
            for k, v in state.items():
                cx.execute(
                    """INSERT INTO state (k, v, updated_ts) VALUES (?,?,?)
                       ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_ts=excluded.updated_ts""",
                    (k, json.dumps(v), now)
                )

    # ── Token prices (for poly_velocity) ─────────────────────────────────────
    def set_token_price(self, token_id: str, price: float,
                        ts: int | None = None) -> None:
        """Upsert latest token price for velocity computation."""
        if not token_id or price is None:
            return
        ts = int(ts) if ts is not None else int(time.time())
        with self._conn() as cx:
            cx.execute(
                "INSERT OR REPLACE INTO token_prices (token_id, ts, price) VALUES (?,?,?)",
                (token_id, ts, float(price))
            )

    def prune_token_prices(self, max_age_sec: int = 3600) -> None:
        """Delete token price rows older than max_age_sec (default 1h)."""
        cutoff = int(time.time()) - max_age_sec
        with self._conn() as cx:
            cx.execute("DELETE FROM token_prices WHERE ts < ?", (cutoff,))

    def get_token_price_prev(self, token_id: str,
                             max_age_sec: int = 300) -> tuple[float, int] | None:
        """Return (price, age_sec) of most recent stored price for token, or None."""
        if not token_id:
            return None
        with self._conn() as cx:
            row = cx.execute(
                "SELECT ts, price FROM token_prices WHERE token_id=? "
                "ORDER BY ts DESC LIMIT 1",
                (token_id,)
            ).fetchone()
            if not row:
                return None
            now = int(time.time())
            age = now - int(row["ts"])
            if age > max_age_sec:
                return None
            return float(row["price"]), age

    # ── Auto-retrain helpers ─────────────────────────────────────────────────
    def new_outcomes_since(self, since_ts: int) -> int:
        """Count resolved outcomes since since_ts. Used to trigger auto-retrain."""
        with self._conn() as cx:
            row = cx.execute(
                "SELECT COUNT(*) as n FROM outcomes WHERE resolved_ts >= ?",
                (since_ts,)
            ).fetchone()
            return int(row["n"]) if row else 0

    def count_training_rows(self) -> int:
        """Count decisions with features + resolved outcomes available for training."""
        with self._conn() as cx:
            row = cx.execute(
                """SELECT COUNT(*) as n FROM decisions d
                   JOIN feature_log f ON f.decision_id = d.id
                   JOIN trades t ON t.decision_id = d.id
                   JOIN outcomes o ON o.trade_id = t.id""",
            ).fetchone()
            return int(row["n"]) if row else 0

    # ── Stats / reporting ────────────────────────────────────────────────────
    def stats_by_version(self) -> list[dict]:
        with self._conn() as cx:
            rows = cx.execute(
                """SELECT t.model_version,
                          COUNT(*) as n,
                          SUM(o.won) as wins,
                          SUM(o.pnl) as total_pnl
                   FROM trades t JOIN outcomes o ON o.trade_id = t.id
                   GROUP BY t.model_version
                   ORDER BY n DESC"""
            ).fetchall()
            return [dict(r) for r in rows]

    def stats_summary(self) -> dict:
        with self._conn() as cx:
            tot = cx.execute(
                """SELECT COUNT(*) as n, SUM(won) as wins, SUM(pnl) as pnl
                   FROM outcomes"""
            ).fetchone()
            n = tot["n"] or 0
            wins = tot["wins"] or 0
            pnl = tot["pnl"] or 0.0
            return {
                "trades_resolved": n,
                "wins": wins,
                "wr": (wins / n) if n else 0.0,
                "pnl": pnl,
            }
