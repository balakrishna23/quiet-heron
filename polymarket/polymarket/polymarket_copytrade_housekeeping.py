"""
Housekeeping helpers — disk-hygiene passes that run during dashboard renders
(R17 Surgery 3).

Scope:
  1. prune_logs_dir() — decimate the dashboard HTML archive so `logs/` doesn't
     grow without bound. Keep every hourly snapshot within the last 24h, one
     per-day snapshot for days 2-7, then delete.
  2. (chain_trades rotation is handled inside chain_ingest.py — see
     _rotate_chain_trades_if_needed + _prune_chain_trades_archives there.)

Design:
  - Purely read-only on the copy_trade state tree. The dashboard writes to
    logs/ directly, so we can safely prune from within its render cycle.
  - Stateless: called every render, but the work is trivial when there's
    nothing to delete. No background thread, no cron — launchd is the cron.
  - Defensive: all prune calls wrapped in try/except. A failure never aborts
    the dashboard render.

Usage (from dashboard.py):
    from polymarket_copytrade_housekeeping import prune_logs_dir
    prune_logs_dir(BASE / ".." / "logs")  # called once per render
"""
from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

log = logging.getLogger("housekeeping")

# Pattern for dashboard snapshot filenames we own: dashboard_YYYYMMDD_HHMM.html
# Anything else in logs/ (copytrade.log, _audit_*.log, etc.) is left untouched
# — those are owned by the agents.
_DASHBOARD_RE = re.compile(r"^dashboard_(\d{8})_(\d{4})\.html$")

# Retention policy for dashboard snapshots:
#   < 24 h old  → keep ALL (they are hourly at most, small).
#   1-7 d old   → keep one per day (the first snapshot of the UTC day).
#   > 7 d old   → delete.
RETENTION_RECENT_HOURS = 24
RETENTION_MAX_DAYS = 7


def _parse_snapshot_ts(name: str) -> datetime | None:
    """Extract the UTC timestamp embedded in a dashboard_YYYYMMDD_HHMM.html name."""
    m = _DASHBOARD_RE.match(name)
    if not m:
        return None
    try:
        return datetime.strptime(
            f"{m.group(1)}_{m.group(2)}", "%Y%m%d_%H%M"
        ).replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def prune_logs_dir(logs_path: Path | str, now: datetime | None = None) -> dict:
    """
    Apply the retention policy to dashboard snapshots inside logs_path.

    Returns a {"kept": int, "deleted": int, "bytes_freed": int} summary. Never
    raises — catches and logs all errors internally. The caller can log the
    summary but shouldn't treat it as a failure signal.
    """
    logs_path = Path(logs_path)
    summary = {"kept": 0, "deleted": 0, "bytes_freed": 0}
    if not logs_path.is_dir():
        return summary

    now = now or datetime.now(timezone.utc)
    recent_cutoff = now - timedelta(hours=RETENTION_RECENT_HOURS)
    hard_cutoff = now - timedelta(days=RETENTION_MAX_DAYS)

    # Group snapshot files by UTC date; we need day-buckets to apply the
    # "one-per-day" rule in the 1-7d window.
    by_day: dict[str, list[tuple[datetime, Path]]] = {}
    untracked: list[Path] = []
    for entry in _iter_files(logs_path):
        ts = _parse_snapshot_ts(entry.name)
        if ts is None:
            untracked.append(entry)
            continue
        by_day.setdefault(ts.strftime("%Y%m%d"), []).append((ts, entry))

    # Process each day bucket
    for _day_key, items in by_day.items():
        items.sort()  # ascending by ts
        for i, (ts, path) in enumerate(items):
            try:
                if ts < hard_cutoff:
                    _delete(path, summary)
                elif ts < recent_cutoff:
                    # Keep the EARLIEST snapshot of the day, delete the rest.
                    if i == 0:
                        summary["kept"] += 1
                    else:
                        _delete(path, summary)
                else:
                    summary["kept"] += 1  # within 24h → always keep
            except Exception as e:  # noqa: BLE001
                log.warning(f"housekeeping: failed to process {path.name}: {e}")

    # NOTE: we DON'T touch untracked files (copytrade.log, agent logs, audits).
    # Those have their own lifecycle (copytrade.log rotates by rsyslog or via
    # launchd's stdout redirection). Our mandate is just dashboard snapshots.
    _ = untracked

    return summary


def _iter_files(path: Path) -> Iterable[Path]:
    """Yield file entries in path. Defensive against races — skips vanished."""
    try:
        yield from (p for p in path.iterdir() if p.is_file())
    except FileNotFoundError:
        return


def _delete(path: Path, summary: dict) -> None:
    """Delete a file and update the summary counters. Errors are swallowed.

    Perm/IO errors are aggregated into summary["errors"] rather than logged
    per-file — otherwise a permission mismatch (common during sandbox testing)
    floods stderr with thousands of lines.
    """
    try:
        size = path.stat().st_size
    except OSError:
        size = 0
    try:
        path.unlink()
    except FileNotFoundError:
        return
    except OSError as e:
        summary.setdefault("errors", 0)
        summary["errors"] += 1
        summary.setdefault("first_error", f"{path.name}: {e}")
        return
    summary["deleted"] += 1
    summary["bytes_freed"] += size


if __name__ == "__main__":
    # Standalone invocation: python3 polymarket_copytrade_housekeeping.py [logs_path]
    import sys
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    target = sys.argv[1] if len(sys.argv) > 1 else "./logs"
    result = prune_logs_dir(target)
    log.info(
        "prune_logs_dir(%s): kept=%d deleted=%d freed=%.1f MB",
        target, result["kept"], result["deleted"], result["bytes_freed"] / 1e6,
    )
