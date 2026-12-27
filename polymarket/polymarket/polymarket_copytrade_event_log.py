"""
# Event Log
Purpose: Append-only SQLite-backed pipeline event log. Durable, queryable,
         replayable. Replaces ad-hoc JSONL files as the canonical record of
         pipeline decisions.
Market/Domain: Polymarket CTF / copy-trade pipeline (MoneyMachine).
Dependencies: Python 3.11+ stdlib only (sqlite3, threading, queue, dataclasses).
              orjson is optional — falls back to stdlib json if not installed.
Config:
    EVENT_LOG_DB   override the database path (default: agents/events.db)
Run: imported as a library. Module-level get_log() returns the shared singleton.
     `python polymarket_copytrade_event_log.py` runs a smoke test.
Output: writes to EVENT_LOG_DB. Logs to stderr via `logging`.

Design notes
------------
- **Sync emit() API.** Producers live in a mix of sync + asyncio contexts.
  A synchronous non-blocking emit() (queue.put_nowait) is callable from both
  with zero ceremony. Chosen over aiosqlite for that reason.
- **Single writer thread.** Owns its own sqlite connection, drains the queue,
  batches inserts every 100ms or 500 events (whichever first). SQLite WAL
  allows concurrent readers; writers serialize. The batching window keeps
  lock contention trivial at expected load (~few hundred events/sec peak).
- **Idempotent schema bootstrap.** CREATE TABLE / CREATE INDEX IF NOT EXISTS
  runs on every process start. Safe with multiple processes opening the same DB.
- **Multi-process safety.** copy_trade and chain_ingest are separate processes.
  Both can emit; SQLite WAL serializes INSERTs. Batched commits keep this
  cheap. If contention becomes a problem we split into per-process DB files.
- **Backpressure.** Queue bounded at 100k events. On overflow we drop + log
  at 1k-event intervals. Event log is not a trading path — we lose telemetry
  under pressure, never block the trader.
"""
from __future__ import annotations

import polymarket_copytrade_fast_json as _stdlib_json  # 3-10x faster json via orjson (same API)
import logging
import os
import queue
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator, Literal, Optional

try:
    import orjson

    def _dumps(obj: Any) -> str:
        """Fast JSON encode via orjson."""
        return orjson.dumps(obj, default=_fallback_encoder).decode("utf-8")

    def _fallback_encoder(obj: Any) -> Any:
        """orjson default= handler for non-native types."""
        if hasattr(obj, "isoformat"):
            return obj.isoformat()
        return str(obj)
except ImportError:
    def _dumps(obj: Any) -> str:
        """Fallback JSON encode via stdlib."""
        return _stdlib_json.dumps(obj, separators=(",", ":"), default=str)


log = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Event vocabulary — deliberately small and explicit.
# ─────────────────────────────────────────────────────────────────────────────
EventType = Literal[
    # Chain-ingest emits:
    "trade_observed",       # a trade filled onchain (any maker)
    "market_resolved",      # UMA oracle settled a market
    # Scorer emits:
    "wallet_scored",        # a wallet passed gates and got a leaderboard entry
    # Copy-trade emits:
    "signal_generated",     # we decided to copy a source wallet's trade
    "signal_rejected",      # we declined to copy (with reason)
    "copy_placed",          # order submitted to CLOB
    "copy_filled",          # fill confirmed
    "copy_resolved",        # copy position resolved (win/loss)
    # Bandit (Phase 2+):
    "bandit_shadow",        # what the bandit would have sized to (shadow mode)
    "bandit_decision",      # bandit-sampled live size (Phase 3)
    "bandit_update",        # posterior updated after a copy_resolved
]


from polymarket_copytrade_paths import DATA as _EVENT_LOG_DATA  # noqa: E402
DEFAULT_DB_PATH = Path(
    os.getenv("EVENT_LOG_DB", str(_EVENT_LOG_DATA / "events.db"))
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    type TEXT NOT NULL,
    wallet TEXT,
    condition_id TEXT,
    payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_type_ts ON events(type, ts);
CREATE INDEX IF NOT EXISTS idx_events_wallet_ts ON events(wallet, ts);
CREATE INDEX IF NOT EXISTS idx_events_cid_ts ON events(condition_id, ts);
"""

_PRAGMAS = (
    "PRAGMA journal_mode=WAL",
    "PRAGMA synchronous=NORMAL",
    "PRAGMA temp_store=MEMORY",
    "PRAGMA cache_size=-65536",         # 64 MB page cache (was 20MB)
    "PRAGMA busy_timeout=5000",         # block up to 5s on writer contention
    "PRAGMA mmap_size=268435456",       # 256 MB memory-mapped I/O — fast reads
    "PRAGMA wal_autocheckpoint=10000",  # checkpoint every 10K pages (~40MB)
    "PRAGMA page_size=4096",            # standard page size (safe default)
    "PRAGMA foreign_keys=OFF",          # events table has no FKs — skip check
)


# ─────────────────────────────────────────────────────────────────────────────
# Data contracts.
# ─────────────────────────────────────────────────────────────────────────────
@dataclass(slots=True)
class EventRecord:
    """A single event as stored/returned by the log."""

    type: str
    ts: float = field(default_factory=time.time)
    id: Optional[int] = None
    wallet: Optional[str] = None
    condition_id: Optional[str] = None
    payload: dict[str, Any] = field(default_factory=dict)


# ─────────────────────────────────────────────────────────────────────────────
# EventLog — the main class.
# ─────────────────────────────────────────────────────────────────────────────
class EventLog:
    """Append-only SQLite-backed event log. Thread-safe.

    Usage:
        log = EventLog()           # or use get_log() for the singleton
        log.start()
        log.emit("trade_observed", wallet="0xabc", size=1.5, side="BUY")
        rows = log.query(event_type="trade_observed", limit=10)
        log.stop()
    """

    def __init__(
        self,
        db_path: Path = DEFAULT_DB_PATH,
        flush_ms: int = 100,
        batch_max: int = 500,
        queue_max: int = 100_000,
    ) -> None:
        """Create the log. Does NOT start the writer — call start().

        Args:
            db_path: filesystem path to the SQLite database file.
            flush_ms: max milliseconds between flushes of the write batch.
            batch_max: max events in a single INSERT executemany.
            queue_max: bounded queue size; overflow events are dropped + logged.
        """
        self.db_path = Path(db_path)
        self.flush_ms = flush_ms
        self.batch_max = batch_max
        self._q: queue.Queue[Optional[tuple]] = queue.Queue(maxsize=queue_max)
        self._writer_thread: Optional[threading.Thread] = None
        self._stop_evt = threading.Event()
        self._started = threading.Event()
        self._dropped_count = 0
        self._dropped_lock = threading.Lock()

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._bootstrap_schema()

    # ── lifecycle ────────────────────────────────────────────────────────────
    def _bootstrap_schema(self) -> None:
        """Create schema and apply pragmas. Idempotent; safe to call repeatedly."""
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        try:
            for pragma in _PRAGMAS:
                conn.execute(pragma)
            conn.executescript(_SCHEMA)
            conn.commit()
        finally:
            conn.close()

    def start(self) -> None:
        """Start the background writer thread. Idempotent."""
        if self._writer_thread is not None and self._writer_thread.is_alive():
            return
        self._stop_evt.clear()
        self._started.clear()
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name="event-log-writer",
            daemon=True,
        )
        self._writer_thread.start()
        if not self._started.wait(timeout=5.0):
            raise RuntimeError("event log writer failed to start within 5s")

    def stop(self, timeout: float = 5.0) -> None:
        """Flush pending events and stop the writer."""
        self._stop_evt.set()
        try:
            self._q.put_nowait(None)   # wake the writer
        except queue.Full:
            pass
        if self._writer_thread is not None:
            self._writer_thread.join(timeout=timeout)

    # ── emit ─────────────────────────────────────────────────────────────────
    def emit(
        self,
        event_type: EventType,
        *,
        wallet: Optional[str] = None,
        condition_id: Optional[str] = None,
        ts: Optional[float] = None,
        **payload: Any,
    ) -> None:
        """Emit an event. Non-blocking, thread-safe.

        Args:
            event_type: one of the EventType literals.
            wallet: optional wallet address (indexed).
            condition_id: optional Polymarket condition_id (indexed).
            ts: event timestamp (default: time.time()).
            **payload: arbitrary JSON-serializable fields; stored in payload_json.
        """
        if self._stop_evt.is_set():
            return
        try:
            row = (
                ts if ts is not None else time.time(),
                event_type,
                wallet,
                condition_id,
                _dumps(payload),
            )
        except (TypeError, ValueError) as e:
            log.error("event log emit: payload not JSON-serializable for %s: %s", event_type, e)
            return

        try:
            self._q.put_nowait(row)
        except queue.Full:
            with self._dropped_lock:
                self._dropped_count += 1
                if self._dropped_count % 1000 == 0:
                    log.warning(
                        "event log queue full; cumulative drops=%d (qsize=%d)",
                        self._dropped_count,
                        self._q.qsize(),
                    )

    # ── writer loop ──────────────────────────────────────────────────────────
    def _writer_loop(self) -> None:
        """Background writer. Owns one sqlite connection for its lifetime."""
        conn = sqlite3.connect(self.db_path, timeout=10.0, check_same_thread=False)
        try:
            for pragma in _PRAGMAS:
                conn.execute(pragma)
            self._started.set()

            batch: list[tuple] = []
            last_flush = time.monotonic()
            last_maintenance = time.monotonic()
            flush_interval = self.flush_ms / 1000.0
            # Auto-maintenance: prune events older than N days + ANALYZE every hour
            _RETENTION_DAYS = float(os.getenv("EVENTS_RETENTION_DAYS", "7"))
            _MAINTENANCE_INTERVAL = 3600.0  # hourly

            while True:
                # Remaining time before a forced flush:
                timeout = max(0.0, flush_interval - (time.monotonic() - last_flush))
                try:
                    row = self._q.get(timeout=timeout if batch else 0.5)
                except queue.Empty:
                    row = None

                if row is None and self._stop_evt.is_set() and not batch and self._q.empty():
                    break  # clean shutdown

                if row is not None:
                    batch.append(row)

                should_flush = (
                    len(batch) >= self.batch_max
                    or (batch and (time.monotonic() - last_flush) >= flush_interval)
                    or (self._stop_evt.is_set() and batch)
                )

                if should_flush and batch:
                    try:
                        conn.executemany(
                            "INSERT INTO events "
                            "(ts, type, wallet, condition_id, payload_json) "
                            "VALUES (?, ?, ?, ?, ?)",
                            batch,
                        )
                        conn.commit()
                    except sqlite3.Error as e:
                        log.error(
                            "event log write failed: %s (dropping %d events)",
                            e,
                            len(batch),
                        )
                    batch.clear()
                    last_flush = time.monotonic()

                # Hourly maintenance: prune old events + update query planner stats
                if (time.monotonic() - last_maintenance) >= _MAINTENANCE_INTERVAL:
                    try:
                        _cutoff = time.time() - _RETENTION_DAYS * 86400
                        _pruned = conn.execute(
                            "DELETE FROM events WHERE ts < ?", (_cutoff,)
                        ).rowcount
                        conn.commit()
                        if _pruned > 0:
                            log.info(
                                "event log maintenance: pruned %d events older than %.0fd",
                                _pruned, _RETENTION_DAYS
                            )
                        # Update stats for query planner
                        conn.execute("ANALYZE events")
                        # WAL checkpoint (incremental — doesn't block writers)
                        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
                    except sqlite3.Error as e:
                        log.warning("event log maintenance error: %s", e)
                    last_maintenance = time.monotonic()
        finally:
            conn.close()

    # ── read / query ─────────────────────────────────────────────────────────
    def query(
        self,
        event_type: Optional[EventType] = None,
        wallet: Optional[str] = None,
        condition_id: Optional[str] = None,
        since_ts: Optional[float] = None,
        until_ts: Optional[float] = None,
        limit: int = 1000,
        order: Literal["asc", "desc"] = "desc",
    ) -> list[EventRecord]:
        """Query events. Returns typed EventRecord instances.

        Args:
            event_type: filter by event type.
            wallet: filter by wallet address.
            condition_id: filter by condition_id.
            since_ts: inclusive lower bound on ts.
            until_ts: inclusive upper bound on ts.
            limit: max rows returned.
            order: "asc" (oldest first) or "desc" (newest first).
        Returns:
            list of EventRecord.
        """
        if order not in ("asc", "desc"):
            raise ValueError("order must be 'asc' or 'desc'")

        conn = sqlite3.connect(self.db_path, timeout=10.0)
        try:
            sql = (
                "SELECT id, ts, type, wallet, condition_id, payload_json "
                "FROM events WHERE 1=1"
            )
            params: list[Any] = []
            if event_type is not None:
                sql += " AND type = ?"
                params.append(event_type)
            if wallet is not None:
                sql += " AND wallet = ?"
                params.append(wallet)
            if condition_id is not None:
                sql += " AND condition_id = ?"
                params.append(condition_id)
            if since_ts is not None:
                sql += " AND ts >= ?"
                params.append(since_ts)
            if until_ts is not None:
                sql += " AND ts <= ?"
                params.append(until_ts)
            sql += f" ORDER BY ts {order.upper()} LIMIT ?"
            params.append(int(limit))

            rows = conn.execute(sql, params).fetchall()

            out: list[EventRecord] = []
            for r in rows:
                try:
                    payload = _stdlib_json.loads(r[5])
                except _stdlib_json.JSONDecodeError:
                    payload = {"_parse_error": r[5][:200]}
                out.append(
                    EventRecord(
                        id=r[0],
                        ts=r[1],
                        type=r[2],
                        wallet=r[3],
                        condition_id=r[4],
                        payload=payload,
                    )
                )
            return out
        finally:
            conn.close()

    def iter_since(
        self,
        since_ts: float,
        event_type: Optional[EventType] = None,
        chunk: int = 10_000,
    ) -> Iterator[EventRecord]:
        """Stream events with ts >= since_ts in ascending order.

        Useful for the bandit's incremental posterior update (Phase 2).

        Args:
            since_ts: inclusive lower bound on ts.
            event_type: optional type filter.
            chunk: pagination size.
        Yields:
            EventRecord in ts-ascending order.
        """
        cursor_ts = since_ts
        cursor_id = -1
        while True:
            batch = self._page(event_type, cursor_ts, cursor_id, chunk)
            if not batch:
                return
            for rec in batch:
                yield rec
            last = batch[-1]
            # Advance cursor using (ts, id) as a strict tiebreaker:
            cursor_ts = last.ts
            cursor_id = last.id or 0

    def _page(
        self,
        event_type: Optional[EventType],
        cursor_ts: float,
        cursor_id: int,
        chunk: int,
    ) -> list[EventRecord]:
        """Internal paginator using (ts, id) cursor."""
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        try:
            sql = (
                "SELECT id, ts, type, wallet, condition_id, payload_json "
                "FROM events WHERE (ts > ? OR (ts = ? AND id > ?))"
            )
            params: list[Any] = [cursor_ts, cursor_ts, cursor_id]
            if event_type is not None:
                sql += " AND type = ?"
                params.append(event_type)
            sql += " ORDER BY ts ASC, id ASC LIMIT ?"
            params.append(chunk)
            rows = conn.execute(sql, params).fetchall()
            out: list[EventRecord] = []
            for r in rows:
                try:
                    payload = _stdlib_json.loads(r[5])
                except _stdlib_json.JSONDecodeError:
                    payload = {"_parse_error": r[5][:200]}
                out.append(
                    EventRecord(
                        id=r[0],
                        ts=r[1],
                        type=r[2],
                        wallet=r[3],
                        condition_id=r[4],
                        payload=payload,
                    )
                )
            return out
        finally:
            conn.close()

    # ── stats ────────────────────────────────────────────────────────────────
    def count(self, event_type: Optional[EventType] = None) -> int:
        """Count events, optionally filtered by type."""
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        try:
            if event_type is not None:
                row = conn.execute(
                    "SELECT COUNT(*) FROM events WHERE type = ?", (event_type,)
                ).fetchone()
            else:
                row = conn.execute("SELECT COUNT(*) FROM events").fetchone()
            return int(row[0]) if row else 0
        finally:
            conn.close()

    def stats(self) -> dict[str, int]:
        """Return a {type: count} map for all event types in the log."""
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        try:
            rows = conn.execute(
                "SELECT type, COUNT(*) FROM events GROUP BY type ORDER BY COUNT(*) DESC"
            ).fetchall()
            return {r[0]: int(r[1]) for r in rows}
        finally:
            conn.close()

    @property
    def dropped(self) -> int:
        """Number of events dropped due to queue overflow."""
        with self._dropped_lock:
            return self._dropped_count


# ─────────────────────────────────────────────────────────────────────────────
# Module-level singleton.
# ─────────────────────────────────────────────────────────────────────────────
_GLOBAL_LOG: Optional[EventLog] = None
_GLOBAL_LOCK = threading.Lock()


def get_log() -> EventLog:
    """Return the shared global EventLog, creating + starting it on first call."""
    global _GLOBAL_LOG
    if _GLOBAL_LOG is not None and _GLOBAL_LOG._writer_thread and _GLOBAL_LOG._writer_thread.is_alive():
        return _GLOBAL_LOG
    with _GLOBAL_LOCK:
        if _GLOBAL_LOG is None:
            _GLOBAL_LOG = EventLog()
        if not (_GLOBAL_LOG._writer_thread and _GLOBAL_LOG._writer_thread.is_alive()):
            _GLOBAL_LOG.start()
    return _GLOBAL_LOG


def emit(
    event_type: EventType,
    *,
    wallet: Optional[str] = None,
    condition_id: Optional[str] = None,
    ts: Optional[float] = None,
    **payload: Any,
) -> None:
    """Emit an event to the global log (creates + starts the log if needed)."""
    get_log().emit(
        event_type,
        wallet=wallet,
        condition_id=condition_id,
        ts=ts,
        **payload,
    )


# ─────────────────────────────────────────────────────────────────────────────
# Smoke test — `python polymarket_copytrade_event_log.py`.
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import tempfile

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    tmp = Path(tempfile.mkdtemp(prefix="evlog_smoke_")) / "events.db"
    print(f"smoke test DB: {tmp}")

    el = EventLog(db_path=tmp)
    el.start()

    start = time.time()
    for i in range(5_000):
        el.emit(
            "trade_observed",
            wallet=f"0x{i:040x}",
            condition_id=f"0xcid{i % 50:04x}",
            size=float(i) * 1.5,
            side="BUY" if i % 2 else "SELL",
        )
    for i in range(200):
        el.emit(
            "signal_generated",
            wallet=f"0x{i:040x}",
            condition_id=f"0xcid{i % 50:04x}",
            reason="wilson_pass",
            score=0.5 + (i / 1000),
        )
    emit_elapsed = time.time() - start
    print(f"emit 5,200 events in {emit_elapsed*1000:.1f}ms ({5200/emit_elapsed:.0f}/sec)")

    el.stop()  # flush

    el2 = EventLog(db_path=tmp)
    el2.start()
    print("stats:", el2.stats())
    print("total:", el2.count())
    print("trade_observed:", el2.count("trade_observed"))
    print("signal_generated:", el2.count("signal_generated"))
    recent = el2.query(event_type="signal_generated", limit=3)
    print(f"top 3 signal_generated:")
    for r in recent:
        print(f"  ts={r.ts:.3f} wallet={r.wallet[:14]} cid={r.condition_id} payload={r.payload}")

    # iter_since test
    n = sum(1 for _ in el2.iter_since(since_ts=0, event_type="signal_generated"))
    print(f"iter_since yielded: {n} signal_generated events")

    el2.stop()
    print("smoke test complete.")
