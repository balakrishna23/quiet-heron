#!/usr/bin/env python3
"""
polymarket_copytrade_status.py — One-shot status of paper-trade copy agent.
Run anytime: python3 polymarket_copytrade_status.py
"""
from __future__ import annotations
import os
import sys
import json
import time
import subprocess
from pathlib import Path
from collections import defaultdict, Counter

_PROJ_ROOT = Path(__file__).resolve().parent.parent
_DATA = _PROJ_ROOT / "data"
_SIM_JOURNAL = _DATA / "sim_trades.jsonl"
_AI_LEADERBOARD = _DATA / "ai_leaderboard.json"
_AGENT_STATUS = _DATA / "agent_status.json"
_RECONCILE = _DATA / "reconcile_report.json"


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out = []
    with open(path) as f:
        for ln in f:
            try:
                out.append(json.loads(ln.strip()))
            except Exception:
                pass
    return out


def _read_json(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        return json.load(open(path))
    except Exception:
        return {}


def main():
    print("=" * 70)
    print("  PAPER TRADE STATUS")
    print("=" * 70)
    print(f"  Time: {time.strftime('%Y-%m-%d %H:%M:%S %Z')}")

    # Daemons
    try:
        r = subprocess.run(
            ["pgrep", "-fl", "polymarket_copytrade_\\|dashboard_server"],
            capture_output=True, text=True, timeout=3
        )
        running = [ln for ln in r.stdout.splitlines() if ln.strip()]
    except Exception:
        running = []

    print(f"\nDAEMONS ({len(running)} running):")
    for ln in running:
        parts = ln.split(None, 1)
        if len(parts) == 2:
            pid, cmd = parts
            # Extract just the .py filename
            for token in cmd.split():
                if token.endswith(".py"):
                    print(f"  ✓ {token.split('/')[-1]:40} PID={pid}")
                    break

    # Sim trades
    sim_records = _read_jsonl(_SIM_JOURNAL)
    print(f"\nSIM JOURNAL ({len(sim_records)} entries):")
    by_event = Counter(r.get("event", "?") for r in sim_records)
    for ev, n in sorted(by_event.items(), key=lambda x: -x[1]):
        print(f"  {ev:20}  {n}")

    # Portfolio
    def _cost(r):
        # Existing DRY_RUN writer uses size_usdc; adapter sim uses usdc_value
        return float(r.get("size_usdc") or r.get("usdc_value") or 0)
    def _price(r):
        return r.get("sim_entry") or r.get("whale_price") or r.get("price") or "?"
    def _shares(r):
        return r.get("shares") or r.get("size_shares") or "?"
    buys = [r for r in sim_records if r.get("event") == "SIM_BUY"]
    sells = [r for r in sim_records if r.get("event") == "SIM_SELL"]
    resolves = [r for r in sim_records if r.get("event") == "SIM_RESOLVE"]
    cost_total = sum(_cost(r) for r in buys)
    sell_total = sum(_cost(r) for r in sells)
    pnl_total  = sum(float(r.get("pnl_usdc") or 0) for r in resolves)
    wins = sum(1 for r in resolves if r.get("won"))
    losses = sum(1 for r in resolves if not r.get("won"))

    start = float(os.getenv("SIM_START_BALANCE_USDC", "100.0"))
    realized_pnl = pnl_total
    total = start + realized_pnl

    print(f"\nPORTFOLIO:")
    print(f"  Starting balance:  ${start:.2f}")
    print(f"  Realized PnL:      ${realized_pnl:+.2f}")
    print(f"  Open positions:    {len(buys) - len(resolves) - len(sells)} (cost ${cost_total - sell_total - sum(float(r.get('cost_usdc') or 0) for r in resolves):.2f})")
    print(f"  TOTAL portfolio:   ${total:.2f}")

    print(f"\nRESOLVED TRADES:")
    print(f"  Wins:    {wins}")
    print(f"  Losses:  {losses}")
    print(f"  WR:      {wins/(wins+losses)*100 if (wins+losses) else 0:.1f}%")
    print(f"  PnL:     ${pnl_total:+.2f}")

    # Recent activity
    print(f"\nRECENT ACTIVITY (last 5):")
    for r in sim_records[-5:]:
        ts = r.get("ts_iso", r.get("ts", ""))
        ev = r.get("event", "?")
        if ev in ("SIM_BUY", "SIM_SELL"):
            print(f"  {ts[-13:]}  {ev:14} price={_price(r):>6}  shares={_shares(r):>8}  cost=${_cost(r):.2f}  cid={(r.get('condition_id') or r.get('token_id') or '')[:14]}")
        elif ev == "SIM_RESOLVE":
            mark = "🟢 WIN" if r.get("won") else "🔴 LOSS"
            print(f"  {ts[-13:]}  {ev:14} {mark}  pnl=${r.get('pnl_usdc',0):+.4f}  token={r.get('token_id','')[:14]}")
        else:
            print(f"  {ts[-13:]}  {ev}")

    # ML Leaderboard
    aleader = _read_json(_AI_LEADERBOARD)
    if aleader:
        print(f"\nAI LEADERBOARD ({aleader.get('_stats',{}).get('qualified',0)} qualified, generated {aleader.get('generated_at','?')}):")
        for i, r in enumerate(aleader.get("ranked", [])[:5], 1):
            print(f"  {i}. {r['addr'][:14]}  score={r['ml_score']:+.3f}  pred={r['predicted_pnl_pct']:+.2f}  backtest={r['backtest_n']}@{r['backtest_wr']:.0%}  arch={r['archetype_label']}")

    # Reconcile
    rec = _read_json(_RECONCILE)
    if rec:
        print(f"\nRECONCILE ({rec.get('generated_at','?')}):")
        print(f"  Real balance: ${rec.get('balance_usdc', '?')}  (untouched)")
        if rec.get('alerts'):
            print(f"  Alerts:")
            for a in rec['alerts']:
                print(f"    ⚠  {a}")

    # Recent log tail
    log_path = _PROJ_ROOT / "logs" / "copytrade.log"
    if log_path.exists():
        print(f"\nLAST 5 SIGNAL EVENTS (from log):")
        try:
            r = subprocess.run(
                ["tail", "-300", str(log_path)],
                capture_output=True, text=True, timeout=3
            )
            interesting = [
                ln for ln in r.stdout.splitlines()
                if any(k in ln for k in ("INSTANT chain signal", "PAPER place", "GTD limit", "PAPER HARVEST", "PAPER:"))
            ]
            for ln in interesting[-5:]:
                print(f"  {ln[:140]}")
        except Exception:
            pass

    print()


if __name__ == "__main__":
    main()
