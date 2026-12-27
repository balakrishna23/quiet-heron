"""
Shared trades.db access for chain-ingest writer + wilson scorer reader.

Schema:
  trades (ts, block, tx_hash, log_index, wallet, condition_id, token_id,
          price, shares, size_usdc, fee_usdc, side, role, is_neg_risk)
  PK: (tx_hash, log_index)  — dedupes retries / reorgs

Single writer (chain-ingest), many readers (scorer, dashboard). WAL mode
lets readers query without blocking the writer.
"""
from __future__ import annotations

import os
import sqlite3
import threading
import time
from pathlib import Path

# __file__-relative so writer + readers (scorer/dashboard) always agree on the
# CANONICAL db location regardless of cwd. Was hardcoded to the Claude/ stale-stub
# path, so chain-ingest wrote there while the scorer read AIProjects/ → trades.db
# "froze" for the scorer and no wallet could ever be labeled/qualified.
DATA = Path(__file__).resolve().parents[1] / "data"
DB_PATH = DATA / "trades.db"

_PRAGMAS_WRITER = (
    "PRAGMA journal_mode=WAL",
    "PRAGMA synchronous=NORMAL",
    "PRAGMA temp_store=MEMORY",
    "PRAGMA cache_size=-32768",     # 32 MB — reduced from 128 MB (16 GB RAM constraint)
    "PRAGMA mmap_size=134217728",   # 128 MB mmap — shared by kernel across processes
    "PRAGMA busy_timeout=10000",
    "PRAGMA wal_autocheckpoint=1000",   # checkpoint every 1K pages (~4MB)
)

_PRAGMAS_READER = (
    "PRAGMA mmap_size=134217728",   # 128 MB mmap (shared physical pages via kernel)
    "PRAGMA cache_size=-16384",     # 16 MB private cache — reduced from 64 MB
    "PRAGMA temp_store=MEMORY",
    "PRAGMA busy_timeout=5000",
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS trades (
    ts REAL NOT NULL,
    block INTEGER,
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    wallet TEXT NOT NULL,
    condition_id TEXT,
    token_id TEXT,
    price REAL,
    shares REAL,
    size_usdc REAL,
    fee_usdc REAL,
    side TEXT,
    role TEXT NOT NULL DEFAULT 'maker',
    is_neg_risk INTEGER DEFAULT 0,
    PRIMARY KEY (tx_hash, log_index, wallet)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_trades_wallet_ts       ON trades(wallet, ts DESC);
CREATE INDEX IF NOT EXISTS idx_trades_cid_ts           ON trades(condition_id, ts);
CREATE INDEX IF NOT EXISTS idx_trades_ts               ON trades(ts);
CREATE INDEX IF NOT EXISTS idx_trades_wallet_cid       ON trades(wallet, condition_id);
CREATE INDEX IF NOT EXISTS idx_trades_lower_wallet_ts  ON trades(LOWER(wallet), ts DESC);
"""

# ── Writer (single connection, reused for batch inserts) ───────────────────
_writer_lock = threading.Lock()
_writer_conn: sqlite3.Connection | None = None
_writer_batch: list[tuple] = []
_BATCH_MAX = 200
_batch_last_flush = 0.0
_FLUSH_INTERVAL = 2.0    # seconds


def _get_writer() -> sqlite3.Connection:
    global _writer_conn
    if _writer_conn is None:
        DATA.mkdir(parents=True, exist_ok=True)
        _writer_conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
        for p in _PRAGMAS_WRITER:
            _writer_conn.execute(p)
        _writer_conn.executescript(_SCHEMA)
    return _writer_conn


def insert_trade(
    *, ts: float, tx_hash: str, log_index: int, wallet: str,
    condition_id: str, token_id: str, price: float, shares: float,
    size_usdc: float, fee_usdc: float, side: str, role: str,
    is_neg_risk: bool, block: int | None = None,
) -> None:
    """Queue a trade for batch insert. Safe to call from WS thread."""
    global _batch_last_flush
    row = (
        float(ts), block, str(tx_hash), int(log_index), wallet.lower(),
        condition_id or "", token_id or "",
        float(price or 0), float(shares or 0), float(size_usdc or 0),
        float(fee_usdc or 0), side or "", role or "",
        1 if is_neg_risk else 0,
    )
    with _writer_lock:
        _writer_batch.append(row)
        now = time.monotonic()
        if len(_writer_batch) >= _BATCH_MAX or (now - _batch_last_flush) >= _FLUSH_INTERVAL:
            _flush_batch_locked()
            _batch_last_flush = now


def flush():
    """Force flush pending batch. Call before exit."""
    with _writer_lock:
        _flush_batch_locked()


_last_maintenance = 0.0
_last_vacuum = 0.0
_MAINTENANCE_EVERY = 3600.0        # prune + analyze hourly
_VACUUM_EVERY = 30 * 86400.0       # reclaim freed space monthly
_RETENTION_HOURS = float(os.getenv("TRADES_RETENTION_HOURS", "72"))


def _flush_batch_locked():
    global _writer_batch, _last_maintenance, _last_vacuum
    if _writer_batch:
        try:
            conn = _get_writer()
            conn.executemany(
                "INSERT OR IGNORE INTO trades "
                "(ts, block, tx_hash, log_index, wallet, condition_id, token_id, "
                "price, shares, size_usdc, fee_usdc, side, role, is_neg_risk) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                _writer_batch,
            )
            _writer_batch = []
        except Exception as e:
            # Keep batch; next flush retries. Log but don't block caller.
            import logging
            logging.getLogger("trades_db").warning("flush failed: %s", e)

    # Hourly maintenance — prune, ANALYZE, checkpoint
    now = time.monotonic()
    if (now - _last_maintenance) >= _MAINTENANCE_EVERY:
        try:
            conn = _get_writer()
            cutoff = time.time() - _RETENTION_HOURS * 3600
            cur = conn.execute("DELETE FROM trades WHERE ts < ?", (cutoff,))
            if cur.rowcount > 0:
                import logging
                logging.getLogger("trades_db").info(
                    "pruned %d trades older than %.0fh", cur.rowcount, _RETENTION_HOURS
                )
            conn.execute("ANALYZE trades")
            # RESTART: waits until no readers reference old WAL frames, then
            # resets write position to start of WAL (effectively recycles it).
            # Unlike PASSIVE (which gives up if readers block), RESTART
            # keeps retrying. Unlike TRUNCATE (needs exclusive lock), RESTART
            # works with concurrent readers present.
            conn.execute("PRAGMA wal_checkpoint(RESTART)")
        except Exception as e:
            import logging
            logging.getLogger("trades_db").warning("maintenance failed: %s", e)
        _last_maintenance = now

    # Monthly VACUUM — reclaim space from deleted rows (DELETE doesn't free pages)
    if (now - _last_vacuum) >= _VACUUM_EVERY:
        try:
            conn = _get_writer()
            conn.execute("VACUUM")
            import logging
            logging.getLogger("trades_db").info("VACUUM complete")
        except Exception as e:
            import logging
            logging.getLogger("trades_db").warning("VACUUM failed: %s", e)
        _last_vacuum = now


# ── Reader (per-call connection, WAL allows concurrent) ────────────────────
def open_reader() -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=10)
    for p in _PRAGMAS_READER:
        conn.execute(p)
    return conn


def load_trades_since(cutoff_ts: float):
    """Yield (wallet, trade_dict) tuples for all trades since cutoff.

    Memory-friendly for scorer — fetches in chunks via indexed range scan.
    """
    conn = open_reader()
    try:
        cur = conn.execute(
            "SELECT ts, tx_hash, log_index, wallet, condition_id, token_id, "
            "price, shares, size_usdc, fee_usdc, side, role, is_neg_risk "
            "FROM trades WHERE ts >= ? ORDER BY ts",
            (cutoff_ts,),
        )
        for r in cur:
            yield r[3], {
                "ts": r[0],
                "tx_hash": r[1],
                "log_index": r[2],
                "wallet": r[3],
                "condition_id": r[4],
                "token_id": r[5],
                "price": r[6],
                "shares": r[7],
                "size_usdc": r[8],
                "fee_usdc": r[9],
                "side": r[10],
                "role": r[11],
                "is_neg_risk": bool(r[12]),
            }
    finally:
        conn.close()


def prune_older_than(cutoff_ts: float) -> int:
    """Delete trades older than cutoff. Returns rows deleted."""
    with _writer_lock:
        conn = _get_writer()
        cur = conn.execute("DELETE FROM trades WHERE ts < ?", (cutoff_ts,))
        return cur.rowcount


def stats() -> dict:
    conn = open_reader()
    try:
        row = conn.execute("SELECT COUNT(*), MIN(ts), MAX(ts) FROM trades").fetchone()
        wallets = conn.execute("SELECT COUNT(DISTINCT wallet) FROM trades").fetchone()[0]
        return {"count": row[0], "min_ts": row[1], "max_ts": row[2], "wallets": wallets}
    finally:
        conn.close()
