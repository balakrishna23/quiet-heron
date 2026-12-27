#!/usr/bin/env python3
"""
Watchdog Agent — health monitor for all Paisal agents.

Runs every ~120s via launchd StartInterval.
Reads each agent's heartbeat (status JSON), detects stuck/dead processes,
kills hung agents, cleans stale lock files, and lets launchd KeepAlive
restart them automatically.

Defence layers:
    1. launchd KeepAlive  → restarts crashed processes
    2. Smart lock files   → PID-aware, stale detection on startup
    3. THIS watchdog      → detects "alive but stuck" and force-kills

Status file: watchdog_status.json (read by dashboard)
Log: stdout via launchd → /tmp/paisal_watchdog.log
"""

from __future__ import annotations

import polymarket_copytrade_fast_json as json  # 3-10x faster json via orjson (stdlib fallback)
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# P5: psutil gives us cmdline + create_time so we can tell "same PID" from
# "same process". os.kill(pid, 0) returns True for any reused PID — which on
# macOS (pid_max=99999) wraps fast enough during day-long launchd cycles.
try:
    import psutil  # type: ignore
    _HAVE_PSUTIL = True
except ImportError:
    psutil = None  # type: ignore[assignment]
    _HAVE_PSUTIL = False

# ── Config ──────────────────────────────────────────────────────────────────
from polymarket_copytrade_paths import DATA as _SCRIPT_DIR, LOGS as _LOG_DIR  # noqa: E402
_STATUS_FILE = _SCRIPT_DIR / "watchdog_status.json"

# Agent definitions: each entry describes one monitored agent.
#   name:            human-readable name
#   status_file:     path to the agent's heartbeat JSON
#   lock_file:       path to the agent's PID lock
#   launchd_label:   launchd service label (for bootout/bootstrap)
#   stale_secs:      seconds after which a heartbeat is considered stale
#   kill_after_secs: seconds after which a stale agent gets SIGKILL'd
#   depends_on:      list of agent names that must start before this one
AGENTS = [
    {
        "name": "wilson_chain_ingest",
        "status_file": _SCRIPT_DIR / "wilson_chain_ingest_status.json",
        "lock_file": Path("/tmp/polymarket_copytrade_chain_ingest.lock"),
        "launchd_label": "com.paisal.wilson-chain-ingest",
        "cmdline_match": "polymarket_copytrade_chain_ingest",  # P5 PID-reuse guard
        "stale_secs": 180,       # writes every 60s; stale after 3 missed
        "kill_after_secs": 600,  # 10 min with no heartbeat → kill
        "depends_on": [],
    },
    {
        "name": "wilson_scorer",
        "status_file": _SCRIPT_DIR / "wilson_scorer_status.json",
        "lock_file": Path("/tmp/polymarket_copytrade_scorer.lock"),
        "launchd_label": "com.paisal.wilson-scorer",
        "cmdline_match": "polymarket_copytrade_scorer.py",
        "stale_secs": 900,       # writes every ~300s; stale after 3 missed (15 min)
        "kill_after_secs": 3600, # 60 min — cold start can take 45 min
        "depends_on": ["wilson_chain_ingest"],
    },
    {
        "name": "copy_trade",
        "status_file": _SCRIPT_DIR / "agent_status.json",
        "lock_file": Path("/tmp/agent_copytrade.lock"),
        "launchd_label": "com.paisal.copy-trade",
        "cmdline_match": "polymarket_copytrade_main",
        "stale_secs": 60,        # writes every 10s; stale after 6 missed
        "kill_after_secs": 300,  # 5 min with no heartbeat → kill
        "depends_on": [],
    },
    {
        "name": "dashboard_server",
        "status_file": None,  # no heartbeat — just check process alive
        "lock_file": None,
        "launchd_label": "com.paisal.dashboard-server",
        "cmdline_match": "dashboard_server",
        "stale_secs": None,
        "kill_after_secs": None,
        "depends_on": [],
    },
]


def _log(msg: str) -> None:
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"{ts}  WATCHDOG  {msg}", flush=True)


def _read_heartbeat(status_file: Path) -> dict | None:
    """Read and parse an agent's status JSON. Returns None on any failure."""
    try:
        data = json.loads(status_file.read_text())
        return data
    except Exception:
        return None


def _heartbeat_age_secs(heartbeat: dict | None) -> float | None:
    """
    Seconds since the heartbeat was written. None if no valid heartbeat.

    P10: require tz-aware (UTC) timestamps. All agents now write
    `datetime.now(timezone.utc).isoformat()`, so a naive timestamp means
    either a stale agent version or a corrupt status file. Silently
    falling back to `datetime.now()` (local time) was masking up to a
    full timezone offset in the age — enough to skip stale detection
    on a producer writing UTC from a host running in PST/PDT.

    A naive timestamp now returns None → the caller treats it as
    "no valid heartbeat" and takes the same recovery path it would
    for a missing file (clean lock, let launchd restart).
    """
    if not heartbeat or "ts" not in heartbeat:
        return None
    ts_str = heartbeat["ts"]
    if not isinstance(ts_str, str) or not ts_str:
        return None
    try:
        # Normalise trailing Z → +00:00 for fromisoformat.
        if ts_str.endswith("Z"):
            ts_str = ts_str[:-1] + "+00:00"
        beat_ts = datetime.fromisoformat(ts_str)
    except ValueError:
        return None

    if beat_ts.tzinfo is None:
        # Naive timestamp — can't trust it. See docstring.
        _log(f"  ⚠️  Heartbeat timestamp is tz-naive ({heartbeat['ts']!r}); treating as invalid")
        return None

    now = datetime.now(timezone.utc)
    return (now - beat_ts).total_seconds()


def _get_pid_from_lock(lock_file: Path) -> int | None:
    """Read PID from lock file. Handles both old (plain PID) and new (PID|ts|name) formats."""
    try:
        data = lock_file.read_text().strip()
        return int(data.split("|")[0])
    except Exception:
        return None


def _get_pid_from_heartbeat(heartbeat: dict | None) -> int | None:
    """Extract PID from heartbeat JSON."""
    if heartbeat and "pid" in heartbeat:
        return heartbeat["pid"]
    return None


def _is_pid_alive(pid: int) -> bool:
    """Check if a PID is alive (no identity check).

    Prefer _is_correct_process_alive() when you have the agent context —
    this function can't tell a PID-reused unrelated process from the real
    agent and should therefore only be used for pre-kill/post-kill probes.
    """
    try:
        os.kill(pid, 0)
        return True
    except (ProcessLookupError, PermissionError, OSError):
        return False


def _is_correct_process_alive(pid: int | None, cmdline_match: str | None) -> bool:
    """P5: alive AND identity check combined.

    Returns True only when:
      1. The PID exists;
      2. Reading its cmdline confirms it belongs to the expected agent
         (case-insensitive substring match against cmdline_match).

    Falls back to _is_pid_alive when psutil is missing or the pid is None /
    the caller didn't specify a pattern — degrading gracefully.
    """
    if pid is None or pid <= 0:
        return False
    if not (_HAVE_PSUTIL and cmdline_match):
        return _is_pid_alive(pid)
    try:
        proc = psutil.Process(pid)  # type: ignore[union-attr]
        if proc.status() == psutil.STATUS_ZOMBIE:  # type: ignore[union-attr]
            return False
        needle = cmdline_match.lower()
        cmdline_str = " ".join(proc.cmdline()).lower()
        return needle in cmdline_str
    except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):  # type: ignore[union-attr]
        return False
    except Exception as e:
        _log(f"  ⚠️  psutil check failed for pid={pid}: {type(e).__name__}: {e}")
        # Fall back to liveness-only so we don't wrongly nuke a healthy process
        return _is_pid_alive(pid)


def _kill_process(pid: int, agent_name: str) -> bool:
    """Send SIGTERM, wait 5s, then SIGKILL if still alive."""
    _log(f"  ⚠️  Sending SIGTERM to {agent_name} (PID {pid})")
    try:
        os.kill(pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        return False

    # Wait up to 5s for graceful shutdown
    for _ in range(10):
        time.sleep(0.5)
        if not _is_pid_alive(pid):
            _log(f"  ✅ {agent_name} (PID {pid}) terminated gracefully")
            return True

    # Force kill
    _log(f"  🔴 SIGKILL → {agent_name} (PID {pid})")
    try:
        os.kill(pid, signal.SIGKILL)
        time.sleep(1)
    except (ProcessLookupError, PermissionError):
        pass
    return True


def _clean_lock(lock_file: Path | None, agent_name: str) -> None:
    """Remove lock file if it exists."""
    if lock_file and lock_file.exists():
        try:
            lock_file.unlink()
            _log(f"  🧹 Cleaned lock file for {agent_name}")
        except Exception as e:
            _log(f"  ⚠️  Failed to clean lock for {agent_name}: {e}")


def _is_launchd_registered(label: str) -> bool:
    """Check if a launchd job is registered."""
    result = subprocess.run(
        ["launchctl", "list"],
        capture_output=True, text=True, timeout=10,
    )
    return label in result.stdout


def _check_agent(agent: dict) -> dict:
    """
    Check one agent's health. Returns a status dict:
        status:  HEALTHY | STALE | HUNG | DEAD | NO_HEARTBEAT | RECOVERED
        action:  none | killed | cleaned
    """
    name = agent["name"]
    status_file = agent["status_file"]
    lock_file = agent["lock_file"]
    label = agent["launchd_label"]
    stale_secs = agent["stale_secs"]
    kill_after = agent["kill_after_secs"]
    cmdline_match = agent.get("cmdline_match")  # P5: for PID-reuse-safe checks

    result = {"name": name, "status": "UNKNOWN", "action": "none", "pid": None, "age": None}

    # ── No heartbeat file configured (dashboard-server etc.) ─────────
    if status_file is None:
        registered = _is_launchd_registered(label)
        result["status"] = "HEALTHY" if registered else "DEAD"
        if not registered:
            _log(f"  🔴 {name}: not registered in launchd")
        return result

    # ── Read heartbeat ───────────────────────────────────────────────
    heartbeat = _read_heartbeat(status_file) if status_file.exists() else None
    age = _heartbeat_age_secs(heartbeat)
    pid = _get_pid_from_heartbeat(heartbeat) or (
        _get_pid_from_lock(lock_file) if lock_file else None
    )
    result["pid"] = pid
    result["age"] = round(age, 1) if age is not None else None

    # ── No heartbeat file at all ─────────────────────────────────────
    if heartbeat is None:
        if pid and _is_correct_process_alive(pid, cmdline_match):
            # Process alive but never wrote heartbeat — might be cold-starting
            result["status"] = "STARTING"
            _log(f"  🟡 {name}: no heartbeat yet, PID {pid} alive (cold start?)")
        else:
            result["status"] = "DEAD"
            _log(f"  🔴 {name}: no heartbeat, no live process")
            _clean_lock(lock_file, name)
            result["action"] = "cleaned"
        return result

    # ── Heartbeat exists — check freshness ───────────────────────────
    if age is None:
        result["status"] = "UNKNOWN"
        return result

    # P5: reject the lock if the PID now belongs to a different process.
    alive = _is_correct_process_alive(pid, cmdline_match) if pid else False

    if age <= stale_secs:
        result["status"] = "HEALTHY"
        return result

    # ── Stale heartbeat ──────────────────────────────────────────────
    if age <= kill_after:
        if alive:
            result["status"] = "STALE"
            _log(f"  🟡 {name}: heartbeat stale ({age:.0f}s > {stale_secs}s) but PID {pid} alive")
        else:
            result["status"] = "DEAD"
            _log(f"  🔴 {name}: heartbeat stale ({age:.0f}s) and PID {pid} is dead")
            _clean_lock(lock_file, name)
            result["action"] = "cleaned"
        return result

    # ── Kill threshold exceeded ──────────────────────────────────────
    if alive and pid:
        result["status"] = "HUNG"
        _log(f"  🔴 {name}: heartbeat stale ({age:.0f}s > {kill_after}s) — killing PID {pid}")
        _kill_process(pid, name)
        _clean_lock(lock_file, name)
        result["action"] = "killed"
    else:
        result["status"] = "DEAD"
        _log(f"  🔴 {name}: heartbeat stale ({age:.0f}s) and PID dead — cleaning up")
        _clean_lock(lock_file, name)
        result["action"] = "cleaned"

    return result


def main() -> None:
    _log("=" * 60)
    _log("Watchdog sweep starting")

    results = []
    actions_taken = 0

    for agent in AGENTS:
        r = _check_agent(agent)
        results.append(r)
        if r["action"] != "none":
            actions_taken += 1

    # ── Summary ──────────────────────────────────────────────────────
    healthy = sum(1 for r in results if r["status"] in ("HEALTHY", "STARTING"))
    unhealthy = len(results) - healthy
    _log(f"Sweep complete: {healthy}/{len(results)} healthy, {actions_taken} actions taken")

    for r in results:
        icon = "✅" if r["status"] in ("HEALTHY", "STARTING") else "⚠️"
        pid_str = f" PID={r['pid']}" if r['pid'] else ""
        age_str = f" age={r['age']}s" if r['age'] is not None else ""
        _log(f"  {icon} {r['name']:30s} {r['status']:12s}{pid_str}{age_str}")

    # ── Write watchdog status for dashboard ──────────────────────────
    watchdog_status = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "pid": os.getpid(),
        "agents": {r["name"]: r["status"] for r in results},
        "actions_taken": actions_taken,
        "healthy": healthy,
        "total": len(results),
    }
    try:
        _STATUS_FILE.write_text(json.dumps(watchdog_status))
    except Exception:
        pass

    _log("=" * 60)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        _log(f"FATAL: {type(e).__name__}: {e}")
        sys.exit(1)
