#!/usr/bin/env python3
"""
polymarket_copytrade_kill.py — Emergency kill switch.

Usage:
    python3 polymarket_copytrade_kill.py              # full clean shutdown
    python3 polymarket_copytrade_kill.py --no-cancel  # skip CLOB cancel, only stop daemons
    python3 polymarket_copytrade_kill.py --status     # show running state, do nothing

What it does (in order):
  1. Cancel all open CLOB orders for our wallet
  2. Write KILL_FLAG file (daemons check this and self-shutdown)
  3. Unload launchd plists so KeepAlive doesn't respawn them
  4. Send SIGTERM to all paisal/copytrade Python processes
  5. Dump final state snapshot to data/kill_snapshot_<ts>.json
"""
from __future__ import annotations

import os
import sys
import json
import time
import signal
import subprocess
from pathlib import Path

_PROJ_ROOT = Path(__file__).resolve().parent.parent
_DATA_DIR  = _PROJ_ROOT / "data"
_KILL_FLAG = _DATA_DIR / "KILL_FLAG"

_PLISTS = [
    "com.paisal.copy-trade-main",
    "com.paisal.copy-trade-ml-scorer",
    "com.paisal.copy-trade-scorer",
    "com.paisal.copy-trade-chain-discover",
    "com.paisal.copy-trade-chain-ingest",
    "com.paisal.copy-trade-dashboard",
    "com.paisal.copy-trade-dashboard-server",
    "com.paisal.copy-trade-watchdog",
    "com.paisal.copy-trade-gate-controller",
]
_PROC_PATTERNS = ["agent_copy_trade", "paisal_"]


def _list_procs():
    try:
        r = subprocess.run(["ps", "axo", "pid,comm,args"], capture_output=True, text=True, timeout=5)
        lines = r.stdout.splitlines()
    except Exception:
        return []
    out = []
    for ln in lines:
        if any(p in ln for p in _PROC_PATTERNS):
            parts = ln.strip().split(None, 2)
            if len(parts) >= 3:
                out.append({"pid": int(parts[0]), "cmd": parts[2][:120]})
    return out


def status():
    procs = _list_procs()
    print(f"Running paisal/copytrade processes: {len(procs)}")
    for p in procs:
        print(f"  PID {p['pid']:>6}  {p['cmd']}")
    print()
    print(f"KILL_FLAG exists: {_KILL_FLAG.exists()}")
    bal = _balance_now()
    print(f"Current USDC balance: ${bal:.2f}" if bal is not None else "Balance fetch failed")


def _balance_now() -> float | None:
    try:
        from dotenv import load_dotenv
        load_dotenv(os.path.expanduser("~/.config/paisal/agents.env"))
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from polymarket_copytrade_poly_adapter import build_adapter
        adapter = build_adapter(
            host="https://clob.polymarket.com",
            private_key=os.getenv("POLYMARKET_PRIVATE_KEY"),
            chain_id=137,
            funder=os.getenv("POLYMARKET_FUNDER"),
        )
        if adapter:
            return adapter.get_balance()
    except Exception as e:
        print(f"balance err: {e}", file=sys.stderr)
    return None


def cancel_all_clob_orders() -> int:
    try:
        from dotenv import load_dotenv
        load_dotenv(os.path.expanduser("~/.config/paisal/agents.env"))
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from polymarket_copytrade_poly_adapter import build_adapter
        adapter = build_adapter(
            host="https://clob.polymarket.com",
            private_key=os.getenv("POLYMARKET_PRIVATE_KEY"),
            chain_id=137,
            funder=os.getenv("POLYMARKET_FUNDER"),
        )
        if not adapter:
            print("  ❌ adapter init failed — skipping cancel")
            return 0
        n = adapter.cancel_all()
        print(f"  ✅ Cancelled {n} CLOB orders")
        return n
    except Exception as e:
        print(f"  ❌ cancel_all failed: {e}")
        return 0


def write_kill_flag():
    try:
        _KILL_FLAG.parent.mkdir(parents=True, exist_ok=True)
        _KILL_FLAG.write_text(json.dumps({
            "killed_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
            "reason": "manual_kill_via_polymarket_copytrade_kill",
        }))
        print(f"  ✅ KILL_FLAG written → {_KILL_FLAG}")
    except Exception as e:
        print(f"  ❌ KILL_FLAG write failed: {e}")


def unload_plists() -> int:
    uid = os.getuid()
    unloaded = 0
    for label in _PLISTS:
        try:
            r = subprocess.run(
                ["launchctl", "bootout", f"gui/{uid}/{label}"],
                capture_output=True, text=True, timeout=10
            )
            if r.returncode == 0:
                print(f"  ✅ bootout {label}")
                unloaded += 1
            else:
                # bootout fails if not loaded — that's fine, count as ok
                msg = (r.stderr or "").strip()
                if "could not find specified service" in msg.lower():
                    pass  # already gone
                else:
                    print(f"  ⚠️  bootout {label}: {msg[:80]}")
        except subprocess.TimeoutExpired:
            print(f"  ⚠️  bootout {label}: timeout")
        except Exception as e:
            print(f"  ⚠️  bootout {label}: {e}")
    print(f"  ✅ Unloaded {unloaded} launchd plists")
    return unloaded


def sigterm_procs() -> int:
    procs = _list_procs()
    killed = 0
    for p in procs:
        # Skip ourselves
        if p["pid"] == os.getpid():
            continue
        try:
            os.kill(p["pid"], signal.SIGTERM)
            killed += 1
            print(f"  ✅ SIGTERM → PID {p['pid']}  ({p['cmd'][:60]})")
        except ProcessLookupError:
            pass
        except Exception as e:
            print(f"  ⚠️  SIGTERM PID {p['pid']}: {e}")
    return killed


def dump_snapshot():
    try:
        snap = {
            "killed_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
            "balance_usdc": _balance_now(),
            "procs_before_kill": _list_procs(),
            "files_present": {
                "ai_leaderboard.json":   (_DATA_DIR / "ai_leaderboard.json").exists(),
                "wilson_leader.json":    (_DATA_DIR / "wilson_leader.json").exists(),
                "events.db":             (_DATA_DIR / "events.db").exists(),
                "trades.db":             (_DATA_DIR / "trades.db").exists(),
                "copy_scores.json":      (_DATA_DIR / "copy_scores.json").exists(),
            },
        }
        path = _DATA_DIR / f"kill_snapshot_{int(time.time())}.json"
        path.write_text(json.dumps(snap, indent=2))
        print(f"  ✅ Snapshot → {path.name}")
    except Exception as e:
        print(f"  ⚠️  Snapshot failed: {e}")


def main():
    args = sys.argv[1:]
    if "--status" in args:
        status()
        return
    print("=" * 60)
    print("  polymarket_copytrade_kill — emergency shutdown")
    print("=" * 60)
    status()
    print()
    if "--no-cancel" not in args:
        print("STEP 1/5: Cancelling all CLOB orders...")
        cancel_all_clob_orders()
    else:
        print("STEP 1/5: --no-cancel — skipping CLOB cancel")
    print()
    print("STEP 2/5: Writing KILL_FLAG...")
    write_kill_flag()
    print()
    print("STEP 3/5: Unloading launchd plists...")
    unload_plists()
    print()
    print("STEP 4/5: SIGTERM to remaining procs...")
    sigterm_procs()
    print()
    print("STEP 5/5: State snapshot...")
    dump_snapshot()
    print()
    print("✅ Kill complete.")
    print("   To restart: launchctl load ~/Library/LaunchAgents/com.paisal.copy-trade-*.plist")
    print("   To clear flag: rm", _KILL_FLAG)


if __name__ == "__main__":
    main()
