#!/usr/bin/env python3
"""
Paisal DLQ Replay Tool

Reads ingest_dlq.jsonl (dead-letter queue of block ranges that failed during
chain-ingest reconcile) and triggers a replay of those blocks via getLogs.

Usage:
  python3 polymarket_copytrade_dlq_replay.py              # list DLQ entries
  python3 polymarket_copytrade_dlq_replay.py --replay     # re-process all DLQ blocks
  python3 polymarket_copytrade_dlq_replay.py --drop       # drop DLQ entries older than 7d
  python3 polymarket_copytrade_dlq_replay.py --clear      # clear all DLQ entries (after confirm)
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

DATA = Path("/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/copytrade/data")
DLQ  = DATA / "ingest_dlq.jsonl"


def _read_dlq() -> list[dict]:
    if not DLQ.exists():
        return []
    out = []
    with open(DLQ) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                pass
    return out


def _write_dlq(entries: list[dict]):
    tmp = str(DLQ) + ".tmp"
    with open(tmp, "w") as f:
        for e in entries:
            f.write(json.dumps(e) + "\n")
    os.replace(tmp, str(DLQ))


def cmd_list():
    entries = _read_dlq()
    if not entries:
        print("DLQ empty.")
        return
    print(f"DLQ has {len(entries)} entries:\n")
    print(f"  {'age':>10s}  {'block_start':>12s}  {'block_end':>12s}  fails  reason")
    print(f"  {'-'*10}  {'-'*12}  {'-'*12}  {'-'*5}  {'-'*30}")
    now = time.time()
    total_blocks = 0
    for e in entries:
        age_h = (now - float(e.get("ts", 0))) / 3600
        bs = int(e.get("block_start", 0))
        be = int(e.get("block_end", 0))
        fails = e.get("consecutive_failures", "?")
        blocks = be - bs + 1
        total_blocks += blocks
        print(f"  {age_h:>8.1f}h  {bs:>12d}  {be:>12d}  {fails:>5}  {blocks} blocks")
    print(f"\nTotal blocks awaiting replay: {total_blocks:,}")


def cmd_drop(older_than_days: float = 7.0):
    entries = _read_dlq()
    if not entries:
        print("DLQ empty.")
        return
    cutoff = time.time() - older_than_days * 86400
    kept = [e for e in entries if float(e.get("ts", 0)) >= cutoff]
    dropped = len(entries) - len(kept)
    _write_dlq(kept)
    print(f"Dropped {dropped} entries older than {older_than_days} days. Kept {len(kept)}.")


def cmd_clear():
    entries = _read_dlq()
    if not entries:
        print("DLQ empty.")
        return
    reply = input(f"Clear all {len(entries)} DLQ entries? [y/N]: ").strip().lower()
    if reply != "y":
        print("Aborted.")
        return
    _write_dlq([])
    print(f"Cleared {len(entries)} entries.")


def cmd_replay():
    """Re-enqueue DLQ block ranges for next reconcile cycle.

    Implementation: write ranges to a hints file the chain_ingest picks up.
    For now: print manual instructions (full replay requires RPC wiring).
    """
    entries = _read_dlq()
    if not entries:
        print("DLQ empty.")
        return
    print(f"Manual replay instructions for {len(entries)} DLQ ranges:")
    print()
    print("Chain-ingest currently doesn't auto-replay DLQ. Options:")
    print("  1. Reset chain cursor to earliest DLQ block_start and restart:")
    min_bs = min(int(e["block_start"]) for e in entries)
    print(f"     echo '{min_bs}' > {DATA}/chain_last_block.txt")
    print("     launchctl kickstart -k gui/501/com.paisal.wilson-chain-ingest")
    print()
    print(f"  2. Clear DLQ manually:  python3 {sys.argv[0]} --clear")
    print()
    print("  Earliest DLQ block:", min_bs)


def main():
    ap = argparse.ArgumentParser(description="Paisal DLQ replay / manage")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--replay", action="store_true", help="manual replay instructions")
    g.add_argument("--drop",   action="store_true", help="drop entries older than 7 days")
    g.add_argument("--clear",  action="store_true", help="clear all entries")
    ap.add_argument("--days",  type=float, default=7.0, help="age threshold for --drop")
    args = ap.parse_args()

    if args.replay:
        cmd_replay()
    elif args.drop:
        cmd_drop(args.days)
    elif args.clear:
        cmd_clear()
    else:
        cmd_list()


if __name__ == "__main__":
    main()
