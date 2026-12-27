"""
polymarket_scalp_db.py — Single source of truth for scalp data: polymarket.db.

Tables (in data/polymarket.db):
    scalp_trades(ts, json)        — resolved trade records (append)
    scalp_plans(ts, json)         — per-trade brain plans (append)
    scalp_prices(ts, cid, up_mid, json)  — logger tick series (append, indexed)
    scalp_state(key PRIMARY, json)— open/pending/health/caches/reviews (upsert)

WAL mode. Singleton connection (check_same_thread=False) to avoid FD leak.
"""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path

import threading

DB_PATH = Path(__file__).parent / "data" / "polymarket.db"
_INIT = False
# ONE shared connection (no FD leak) + a lock serializing every access. Required
# because ThreadingHTTPServer (dashboard) and the MAS run many threads: a bare
# shared sqlite connection races on cursor state ("recursive use of cursors").
# A single connection + lock is simplest correct option; throughput is ample here.
_CONN: sqlite3.Connection | None = None
_LOCK = threading.RLock()


def conn() -> sqlite3.Connection:
    global _CONN
    if _CONN is None:
        # isolation_level=None = autocommit (no implicit BEGIN). Must be in connect(),
        # not set afterward — assigning it post-connect can corrupt cursor state.
        _CONN = sqlite3.connect(DB_PATH, timeout=10, check_same_thread=False,
                                isolation_level=None)
        _CONN.execute("PRAGMA journal_mode=WAL")
        _CONN.execute("PRAGMA busy_timeout=5000")
    return _CONN


def _ex(sql: str, params=()):
    """Execute SQL under the global lock; return a detached list-backed cursor.
    Fetch eagerly inside the lock so callers can iterate after release."""
    with _LOCK:
        cur = conn().execute(sql, params)
        rows = cur.fetchall()
    return _Result(rows)


def _exmany(sql: str, seq):
    with _LOCK:
        conn().executemany(sql, seq)


class _Result:
    """Holds eagerly-fetched rows so .fetchall()/.fetchone() work post-lock."""
    __slots__ = ("_rows",)
    def __init__(self, rows):
        self._rows = rows
    def fetchall(self):
        return self._rows
    def fetchone(self):
        return self._rows[0] if self._rows else None


def init() -> None:
    global _INIT
    if _INIT:
        return
    with _LOCK:
        if _INIT:
            return
        c = conn()
        c.execute("CREATE TABLE IF NOT EXISTS scalp_trades(ts REAL, json TEXT)")
        c.execute("CREATE TABLE IF NOT EXISTS scalp_plans(ts REAL, json TEXT)")
        c.execute("CREATE TABLE IF NOT EXISTS scalp_prices("
                  "ts REAL, cid TEXT, up_mid REAL, json TEXT)")
        c.execute("CREATE INDEX IF NOT EXISTS ix_prices_cid ON scalp_prices(cid, ts)")
        c.execute("CREATE INDEX IF NOT EXISTS ix_prices_ts ON scalp_prices(ts)")
        c.execute("CREATE INDEX IF NOT EXISTS ix_trades_ts ON scalp_trades(ts)")
        c.execute("CREATE TABLE IF NOT EXISTS scalp_state("
                  "key TEXT PRIMARY KEY, json TEXT, ts REAL)")
        c.execute("CREATE TABLE IF NOT EXISTS scalp_series("
                  "cid TEXT PRIMARY KEY, json TEXT)")
        _INIT = True


def set_series(series: dict) -> None:
    init()
    _exmany("INSERT INTO scalp_series(cid,json) VALUES(?,?) "
            "ON CONFLICT(cid) DO UPDATE SET json=excluded.json",
            [(cid, json.dumps(pts)) for cid, pts in series.items()])


def get_series() -> dict:
    init()
    rows = _ex("SELECT cid, json FROM scalp_series").fetchall()
    return {cid: json.loads(j) for cid, j in rows}


# ── append-style logs ────────────────────────────────────────────────────────
def add_trade(rec: dict) -> None:
    init()
    _ex("INSERT INTO scalp_trades(ts, json) VALUES(?,?)",
        (rec.get("exit_ts") or rec.get("closed_ts") or time.time(),
         json.dumps(rec)))


def trades(limit: int = 100000) -> list[dict]:
    init()
    rows = _ex("SELECT json FROM scalp_trades ORDER BY ts LIMIT ?", (limit,)).fetchall()
    return [json.loads(r[0]) for r in rows]


def add_plan(rec: dict) -> None:
    init()
    _ex("INSERT INTO scalp_plans(ts, json) VALUES(?,?)",
        (rec.get("ts") or time.time(), json.dumps(rec)))


def plans(limit: int = 200) -> list[dict]:
    init()
    rows = _ex("SELECT json FROM scalp_plans ORDER BY ts DESC LIMIT ?", (limit,)).fetchall()
    return [json.loads(r[0]) for r in rows][::-1]


def add_price(rec: dict) -> None:
    init()
    _ex("INSERT INTO scalp_prices(ts, cid, up_mid, json) VALUES(?,?,?,?)",
        (rec.get("ts"), rec.get("condition_id") or rec.get("cid"),
         rec.get("up_mid"), json.dumps(rec)))


def recent_prices(cid: str, max_n: int = 120) -> list[float]:
    """Latest up_mid series for a cid, chronological (oldest→newest)."""
    init()
    rows = _ex("SELECT up_mid FROM scalp_prices WHERE cid=? AND up_mid IS NOT NULL "
               "ORDER BY ts DESC LIMIT ?", (cid, max_n)).fetchall()
    return [r[0] for r in rows][::-1]


def newest_price_age() -> float | None:
    """Seconds since the newest logged tick (for the watchdog)."""
    init()
    r = _ex("SELECT MAX(ts) FROM scalp_prices").fetchone()
    return (time.time() - r[0]) if r and r[0] else None


def price_rows(since_ts: float = 0.0, limit: int = 200000) -> list[dict]:
    init()
    rows = _ex("SELECT json FROM scalp_prices WHERE ts>=? ORDER BY ts LIMIT ?",
               (since_ts, limit)).fetchall()
    return [json.loads(r[0]) for r in rows]


# ── key/value state (open, pending, health, caches, reviews) ─────────────────
def set_state(key: str, obj) -> None:
    init()
    _ex("INSERT INTO scalp_state(key, json, ts) VALUES(?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET json=excluded.json, ts=excluded.ts",
        (key, json.dumps(obj), time.time()))


def get_state(key: str, default=None):
    init()
    r = _ex("SELECT json FROM scalp_state WHERE key=?", (key,)).fetchone()
    return json.loads(r[0]) if r else default


# ── generic kv + append-log (shared by perp/main-bot) ────────────────────────
kv_set = set_state
kv_get = get_state


def _ensure_logs():
    init()
    _ex("CREATE TABLE IF NOT EXISTS logs(stream TEXT, ts REAL, json TEXT)")
    _ex("CREATE INDEX IF NOT EXISTS ix_logs ON logs(stream, ts)")


def log_add(stream: str, rec: dict) -> None:
    _ensure_logs()
    _ex("INSERT INTO logs(stream, ts, json) VALUES(?,?,?)",
        (stream, rec.get("ts") or time.time(), json.dumps(rec)))


def log_read(stream: str, limit: int = 100000) -> list[dict]:
    """Newest `limit` rows, returned chronological (oldest→newest). NOTE: was
    `ORDER BY ts LIMIT` = oldest N, which made tailers go blind once a stream
    exceeded `limit` rows. Now newest N via DESC then reverse."""
    _ensure_logs()
    rows = _ex("SELECT json FROM logs WHERE stream=? ORDER BY ts DESC LIMIT ?",
               (stream, limit)).fetchall()
    return [json.loads(r[0]) for r in rows][::-1]


def log_since(stream: str, since_ts: float, limit: int = 5000) -> list[dict]:
    """All rows with ts > since_ts, chronological. Indexed on (stream, ts) — the
    correct primitive for tailing a growing stream (no oldest-N blind spot)."""
    _ensure_logs()
    rows = _ex("SELECT json FROM logs WHERE stream=? AND ts>? ORDER BY ts LIMIT ?",
               (stream, since_ts, limit)).fetchall()
    return [json.loads(r[0]) for r in rows]


def log_prune(stream: str, keep: int = 3000) -> int:
    """Trim a stream to its newest `keep` rows. Returns rows deleted."""
    _ensure_logs()
    with _LOCK:
        c = conn()
        cut = c.execute("SELECT ts FROM logs WHERE stream=? ORDER BY ts DESC "
                        "LIMIT 1 OFFSET ?", (stream, keep)).fetchone()
        if not cut:
            return 0
        cur = c.execute("DELETE FROM logs WHERE stream=? AND ts<?", (stream, cut[0]))
        return cur.rowcount or 0


# ── migration from legacy files ──────────────────────────────────────────────
def migrate() -> dict:
    """One-time load of legacy scalp files into the DB. Idempotent-ish."""
    init()
    D = DB_PATH.parent
    out = {}

    def _jsonl(p):
        if not p.exists():
            return []
        return [json.loads(l) for l in p.read_text().splitlines() if l.strip()]

    c = conn()
    # trades
    if c.execute("SELECT COUNT(*) FROM scalp_trades").fetchone()[0] == 0:
        recs = _jsonl(D / "scalp_trades.jsonl")
        c.executemany("INSERT INTO scalp_trades(ts,json) VALUES(?,?)",
                      [(r.get("exit_ts") or r.get("closed_ts") or 0, json.dumps(r))
                       for r in recs])
        out["trades"] = len(recs)
    # plans
    if c.execute("SELECT COUNT(*) FROM scalp_plans").fetchone()[0] == 0:
        recs = _jsonl(D / "scalp_plans.jsonl")
        c.executemany("INSERT INTO scalp_plans(ts,json) VALUES(?,?)",
                      [(r.get("ts") or 0, json.dumps(r)) for r in recs])
        out["plans"] = len(recs)
    # prices (big — 217MB; stream)
    if c.execute("SELECT COUNT(*) FROM scalp_prices").fetchone()[0] == 0:
        p = D / "scalp_prices.jsonl"
        n = 0
        if p.exists():
            with open(p) as f:
                batch = []
                for ln in f:
                    try:
                        r = json.loads(ln)
                    except Exception:
                        continue
                    batch.append((r.get("ts"),
                                  r.get("condition_id") or r.get("cid"),
                                  r.get("up_mid"), ln.strip()))
                    if len(batch) >= 5000:
                        c.executemany("INSERT INTO scalp_prices(ts,cid,up_mid,json) "
                                      "VALUES(?,?,?,?)", batch)
                        n += len(batch); batch = []
                if batch:
                    c.executemany("INSERT INTO scalp_prices(ts,cid,up_mid,json) "
                                  "VALUES(?,?,?,?)", batch)
                    n += len(batch)
        out["prices"] = n
    # state files → scalp_state keys
    for key, fname in [("open", "scalp_open.json"),
                       ("pending", "scalp_pending.json"),
                       ("health", "scalp_health.json"),
                       ("gamma_health", "scalp_gamma_health.json"),
                       ("universe", "scalp_universe.json"),
                       ("markets_cache", "scalp_markets_cache.json"),
                       ("strategy_review", "scalp_strategy_review.json")]:
        fp = D / fname
        exists = c.execute("SELECT 1 FROM scalp_state WHERE key=?", (key,)).fetchone()
        if fp.exists() and not exists:
            try:
                c.execute("INSERT INTO scalp_state(key,json,ts) VALUES(?,?,?)",
                          (key, fp.read_text(), time.time()))
                out[f"state:{key}"] = 1
            except Exception:
                pass
    return out


if __name__ == "__main__":
    print(json.dumps(migrate(), indent=2))
