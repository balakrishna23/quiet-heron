#!/usr/bin/env python3
"""
polymarket_copytrade_event_query.py — Ad-hoc inspection CLI for the Phase 1 event log.

Read-only access to the SQLite WAL events.db produced by polymarket_copytrade_event_log.py.
Stdlib-only (argparse + sqlite3) so it runs anywhere the agents run.

USAGE
    evq recent [-n N] [--type T] [--wallet W] [--cid C]
    evq wallet <wallet_addr> [--hours H]
    evq cid <condition_id>
    evq funnel [--hours H]
    evq rejections [--hours H]
    evq outcomes [--hours H]
    evq stats

Examples
    python3 polymarket_copytrade_event_query.py recent -n 20
    python3 polymarket_copytrade_event_query.py wallet 0x4e30401826 --hours 6
    python3 polymarket_copytrade_event_query.py funnel --hours 24
    python3 polymarket_copytrade_event_query.py rejections
    python3 polymarket_copytrade_event_query.py outcomes --hours 48

Output
    Pretty ASCII tables (no rich/tabulate dependency).
    All timestamps shown in local time.
"""
from __future__ import annotations

import argparse
import polymarket_copytrade_fast_json as json  # 3-10x faster json via orjson (stdlib fallback)
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence

DEFAULT_DB_PATH = os.environ.get(
    "EVENT_LOG_DB",
    str(__import__('polymarket_copytrade_paths').DATA / "events.db"),
)


# ────────────────────────── helpers ──────────────────────────

def _connect(db_path: str) -> sqlite3.Connection:
    """Open events.db read-only with WAL-friendly settings."""
    if not Path(db_path).exists():
        sys.exit(f"events.db not found at {db_path} — has the event log been started?")
    # uri=True + mode=ro → read-only; safe alongside live writers
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


def _fmt_ts(ts: float) -> str:
    """Unix epoch → local 'YYYY-MM-DD HH:MM:SS'."""
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")


def _short(s: str | None, n: int = 12) -> str:
    if s is None:
        return ""
    return s if len(s) <= n else s[:n] + "…"


def _table(rows: Sequence[Sequence[Any]], headers: Sequence[str]) -> str:
    """Render a list of rows as an ASCII table (no external deps)."""
    if not rows:
        return "(no rows)"
    cols = list(zip(*([headers] + [tuple(str(c) if c is not None else "" for c in r) for r in rows])))
    widths = [max(len(c) for c in col) for col in cols]
    line = "  ".join(h.ljust(w) for h, w in zip(headers, widths))
    sep = "  ".join("-" * w for w in widths)
    body = "\n".join(
        "  ".join(str(c if c is not None else "").ljust(w) for c, w in zip(r, widths))
        for r in rows
    )
    return f"{line}\n{sep}\n{body}"


def _hours_clause(hours: float | None) -> tuple[str, list[Any]]:
    if hours is None:
        return "", []
    cutoff = time.time() - hours * 3600
    return " AND ts >= ?", [cutoff]


def _payload(row: sqlite3.Row) -> dict[str, Any]:
    try:
        return json.loads(row["payload_json"])
    except Exception:
        return {}


# ────────────────────────── subcommands ──────────────────────────

def cmd_recent(args: argparse.Namespace) -> None:
    conn = _connect(args.db)
    sql = "SELECT id, ts, type, wallet, condition_id, payload_json FROM events WHERE 1=1"
    params: list[Any] = []
    if args.type:
        sql += " AND type = ?"; params.append(args.type)
    if args.wallet:
        sql += " AND wallet = ?"; params.append(args.wallet)
    if args.cid:
        sql += " AND condition_id = ?"; params.append(args.cid)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(args.n)
    rows = conn.execute(sql, params).fetchall()
    table = [
        (r["id"], _fmt_ts(r["ts"]), r["type"], _short(r["wallet"], 14),
         _short(r["condition_id"], 18), _short(r["payload_json"], 60))
        for r in rows
    ]
    print(_table(table, ["id", "ts", "type", "wallet", "cid", "payload"]))


def cmd_wallet(args: argparse.Namespace) -> None:
    conn = _connect(args.db)
    where, params = _hours_clause(args.hours)
    sql = f"SELECT id, ts, type, condition_id, payload_json FROM events WHERE wallet = ?{where} ORDER BY id DESC LIMIT ?"
    rows = conn.execute(sql, [args.wallet] + params + [args.n]).fetchall()
    table = [
        (r["id"], _fmt_ts(r["ts"]), r["type"], _short(r["condition_id"], 18),
         _short(r["payload_json"], 70))
        for r in rows
    ]
    print(f"wallet={args.wallet}  hours={args.hours}  rows={len(rows)}")
    print(_table(table, ["id", "ts", "type", "cid", "payload"]))


def cmd_cid(args: argparse.Namespace) -> None:
    conn = _connect(args.db)
    rows = conn.execute(
        "SELECT id, ts, type, wallet, payload_json FROM events WHERE condition_id = ? ORDER BY id ASC",
        [args.cid],
    ).fetchall()
    table = [
        (r["id"], _fmt_ts(r["ts"]), r["type"], _short(r["wallet"], 14),
         _short(r["payload_json"], 70))
        for r in rows
    ]
    print(f"cid={args.cid}  rows={len(rows)}")
    print(_table(table, ["id", "ts", "type", "wallet", "payload"]))


def cmd_funnel(args: argparse.Namespace) -> None:
    conn = _connect(args.db)
    where, params = _hours_clause(args.hours)
    rows = conn.execute(
        f"SELECT type, COUNT(*) AS n FROM events WHERE 1=1{where} GROUP BY type ORDER BY n DESC",
        params,
    ).fetchall()
    table = [(r["type"], r["n"]) for r in rows]
    total = sum(r["n"] for r in rows)
    print(f"window={args.hours}h  total={total}")
    print(_table(table, ["type", "count"]))


def cmd_rejections(args: argparse.Namespace) -> None:
    conn = _connect(args.db)
    where, params = _hours_clause(args.hours)
    sql = f"SELECT payload_json FROM events WHERE type='signal_rejected'{where}"
    rows = conn.execute(sql, params).fetchall()
    counts: dict[str, int] = {}
    for r in rows:
        reason = _payload(r).get("reason", "(unknown)")
        counts[reason] = counts.get(reason, 0) + 1
    table = sorted(counts.items(), key=lambda kv: -kv[1])
    print(f"signal_rejected  window={args.hours}h  total={sum(counts.values())}")
    print(_table(table, ["reason", "count"]))


def cmd_outcomes(args: argparse.Namespace) -> None:
    conn = _connect(args.db)
    where, params = _hours_clause(args.hours)
    sql = f"SELECT wallet, payload_json FROM events WHERE type='copy_resolved'{where}"
    rows = conn.execute(sql, params).fetchall()
    if not rows:
        print(f"no copy_resolved events in window={args.hours}h"); return
    by_wallet: dict[str, dict[str, float]] = {}
    for r in rows:
        p = _payload(r)
        pnl = float(p.get("realized_pnl_usdc", 0.0))
        w = r["wallet"] or "(none)"
        d = by_wallet.setdefault(w, {"n": 0, "pnl": 0.0, "wins": 0})
        d["n"] += 1
        d["pnl"] += pnl
        if pnl > 0:
            d["wins"] += 1
    table = []
    for w, d in sorted(by_wallet.items(), key=lambda kv: -kv[1]["pnl"]):
        wr = (d["wins"] / d["n"] * 100.0) if d["n"] else 0.0
        table.append((_short(w, 14), int(d["n"]), f"{d['pnl']:+.2f}", f"{wr:.0f}%"))
    total_n = sum(d["n"] for d in by_wallet.values())
    total_pnl = sum(d["pnl"] for d in by_wallet.values())
    print(f"copy_resolved  window={args.hours}h  copies={total_n}  pnl=${total_pnl:+.2f}")
    print(_table(table, ["wallet", "n", "pnl_usdc", "wr"]))


def cmd_stats(args: argparse.Namespace) -> None:
    conn = _connect(args.db)
    total = conn.execute("SELECT COUNT(*) AS n FROM events").fetchone()["n"]
    span = conn.execute("SELECT MIN(ts) AS lo, MAX(ts) AS hi FROM events").fetchone()
    by_type = conn.execute("SELECT type, COUNT(*) AS n FROM events GROUP BY type ORDER BY n DESC").fetchall()
    db_size = Path(args.db).stat().st_size / 1024.0 / 1024.0
    print(f"db          = {args.db}")
    print(f"size        = {db_size:.2f} MiB")
    print(f"total       = {total} events")
    if span["lo"]:
        print(f"earliest    = {_fmt_ts(span['lo'])}")
        print(f"latest      = {_fmt_ts(span['hi'])}")
        print(f"span_hours  = {(span['hi'] - span['lo']) / 3600:.2f}")
    print()
    print(_table([(r["type"], r["n"]) for r in by_type], ["type", "count"]))


# ────────────────────────── argparse ──────────────────────────

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="evq",
        description="Inspect the Phase 1 event log (events.db).",
    )
    p.add_argument("--db", default=DEFAULT_DB_PATH, help=f"path to events.db (default: {DEFAULT_DB_PATH})")
    sub = p.add_subparsers(dest="cmd", required=True)

    q = sub.add_parser("recent", help="last N events with optional filters")
    q.add_argument("-n", type=int, default=20)
    q.add_argument("--type")
    q.add_argument("--wallet")
    q.add_argument("--cid")
    q.set_defaults(func=cmd_recent)

    q = sub.add_parser("wallet", help="all events for a wallet")
    q.add_argument("wallet")
    q.add_argument("--hours", type=float, default=None)
    q.add_argument("-n", type=int, default=200)
    q.set_defaults(func=cmd_wallet)

    q = sub.add_parser("cid", help="all events for a market (condition_id)")
    q.add_argument("cid")
    q.set_defaults(func=cmd_cid)

    q = sub.add_parser("funnel", help="counts by event type in a time window")
    q.add_argument("--hours", type=float, default=24.0)
    q.set_defaults(func=cmd_funnel)

    q = sub.add_parser("rejections", help="signal_rejected grouped by reason")
    q.add_argument("--hours", type=float, default=24.0)
    q.set_defaults(func=cmd_rejections)

    q = sub.add_parser("outcomes", help="copy_resolved pnl + wr by wallet")
    q.add_argument("--hours", type=float, default=168.0)
    q.set_defaults(func=cmd_outcomes)

    q = sub.add_parser("stats", help="db size, span, totals")
    q.set_defaults(func=cmd_stats)

    return p


def main(argv: Iterable[str] | None = None) -> None:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    args.func(args)


if __name__ == "__main__":
    main()
