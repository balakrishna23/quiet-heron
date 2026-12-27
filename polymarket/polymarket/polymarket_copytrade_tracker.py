#!/usr/bin/env python3
"""
Paisal Trade Tracker — append-only audit log of every trade + portfolio snapshot.

Runs every 5 minutes (cron/loop). Reads:
  - copy_trade_journal.jsonl      → new WIN/LOSS/COPY events since last run
  - agent_status.json             → current portfolio / deployed

Writes:
  - trade_tracker.jsonl           → one line per cycle
  - trade_tracker_report.md       → human-readable rolling summary

Goal: track whether each trade was profitable, accumulate delta over time,
surface which wallets are winning/losing in the live session.
"""
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

DATA    = Path("/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/copytrade/data")
JOURNAL = DATA / "copy_trade_journal.jsonl"
STATUS  = DATA / "agent_status.json"
TRACKER = DATA / "trade_tracker.jsonl"
REPORT  = DATA / "trade_tracker_report.md"
CURSOR  = DATA / ".trade_tracker_cursor"


def _load_journal_after(cursor_line: int) -> list:
    """Read journal from byte offset 0 (simple), return entries after cursor_line index."""
    out = []
    try:
        with open(JOURNAL) as f:
            for i, line in enumerate(f):
                if i < cursor_line:
                    continue
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
    except FileNotFoundError:
        pass
    return out


def _cursor_read() -> int:
    try:
        return int(CURSOR.read_text().strip() or 0)
    except Exception:
        return 0


def _cursor_write(n: int):
    try:
        CURSOR.write_text(str(n))
    except Exception:
        pass


def _journal_line_count() -> int:
    try:
        with open(JOURNAL) as f:
            return sum(1 for _ in f)
    except FileNotFoundError:
        return 0


def _load_status() -> dict:
    try:
        return json.loads(STATUS.read_text())
    except Exception:
        return {}


_LAST_PORTFOLIO_CACHE = DATA / ".trade_tracker_portfolio_cache.json"

def run():
    # Race fix: capture total_lines BEFORE reading, not after.
    # If journal rotates/truncates between read and write, cursor would
    # point past the new file's end → miss all entries next run.
    # Now: read up to current line count. If file rotated, cursor aligns.
    total_lines = _journal_line_count()
    cur = _cursor_read()
    # If cursor > current line count, file was rotated/truncated → reset.
    if cur > total_lines:
        cur = 0
    new_entries = _load_journal_after(cur)
    _cursor_write(total_lines)

    status = _load_status()
    # Parse portfolio total from log tail (status.json doesn't store cash).
    # Retry subprocess on timeout; fall back to cached last-known if all fail.
    import subprocess, re
    _last = None
    for _attempt in range(2):
        try:
            _tail = subprocess.run(
                ["tail", "-200", "/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/copytrade/logs/copytrade.log"],
                capture_output=True, text=True, timeout=5,
            )
            for _ln in _tail.stdout.splitlines():
                _m = re.search(r"USDC cash:\s*\$([\d.]+)\s*\|\s*Total:\s*\$([\d.]+)", _ln)
                if _m:
                    _last = _m
            break
        except (subprocess.TimeoutExpired, OSError):
            continue

    if _last:
        cash_usdc = float(_last.group(1))
        total_portfolio = float(_last.group(2))
        try:
            with open(_LAST_PORTFOLIO_CACHE, "w") as f:
                json.dump({"cash": cash_usdc, "total": total_portfolio, "ts": time.time()}, f)
        except Exception:
            pass
    else:
        # Fallback to last cached snapshot instead of showing $0 (misleading)
        try:
            _cache = json.load(open(_LAST_PORTFOLIO_CACHE))
            cash_usdc = float(_cache.get("cash", 0.0))
            total_portfolio = float(_cache.get("total", 0.0))
        except Exception:
            cash_usdc = 0.0
            total_portfolio = 0.0
    budget = total_portfolio
    deployed = float(status.get("stats", {}).get("deployed_usdc", 0) or 0)
    copies = int(status.get("stats", {}).get("copies", 0) or 0)
    fills = int(status.get("stats", {}).get("fills", 0) or 0)

    # Compute delta P&L from new resolved entries
    wins = [e for e in new_entries if e.get("event") == "WIN"]
    losses = [e for e in new_entries if e.get("event") == "LOSS"]
    new_copies = [e for e in new_entries if e.get("event") == "COPY"]
    win_pnl = sum(float(e.get("pnl", 0) or 0) for e in wins)
    loss_pnl = sum(float(e.get("pnl", 0) or 0) for e in losses)
    net_delta = win_pnl + loss_pnl

    snapshot = {
        "ts":            datetime.now(timezone.utc).isoformat(),
        "budget":        budget,
        "deployed":      deployed,
        "total_copies":  copies,
        "total_fills":   fills,
        "cycle_new":     {
            "copies": len(new_copies),
            "wins":   len(wins),
            "losses": len(losses),
            "win_pnl": round(win_pnl, 3),
            "loss_pnl": round(loss_pnl, 3),
            "net_delta": round(net_delta, 3),
        },
        "new_entries":   [
            {
                "event": e.get("event"),
                "wallet": (e.get("source_wallet") or e.get("wallet_addr") or "")[:14],
                "market": (e.get("market") or e.get("question") or "")[:60],
                "direction": e.get("direction", ""),
                "entry_price": e.get("entry_price", e.get("price", 0)),
                "entry_usdc": e.get("entry_usdc", e.get("size_usdc", 0)),
                "exit_value": e.get("exit_value", 0),
                "pnl": e.get("pnl", 0),
            } for e in new_entries if e.get("event") in ("WIN", "LOSS", "COPY")
        ],
    }

    # Append snapshot
    with open(TRACKER, "a") as f:
        f.write(json.dumps(snapshot) + "\n")

    # Rewrite summary report (cumulative, human-readable)
    _write_report()


def _write_report():
    """Build rolling summary from full journal."""
    entries = []
    try:
        with open(JOURNAL) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try: entries.append(json.loads(line))
                except: pass
    except FileNotFoundError:
        return

    wins = [e for e in entries if e.get("event") == "WIN"]
    losses = [e for e in entries if e.get("event") == "LOSS"]
    copies = [e for e in entries if e.get("event") == "COPY"]
    total_win = sum(float(e.get("pnl", 0) or 0) for e in wins)
    total_loss = sum(float(e.get("pnl", 0) or 0) for e in losses)
    total_resolved = len(wins) + len(losses)
    wr = len(wins) / total_resolved * 100 if total_resolved else 0

    # Per-wallet P&L
    from collections import defaultdict
    per_wallet = defaultdict(lambda: {"w": 0, "l": 0, "pnl": 0.0, "ep": []})
    for e in wins + losses:
        addr = (e.get("source_wallet", "") or "")[:14]
        per_wallet[addr]["pnl"] += float(e.get("pnl", 0) or 0)
        per_wallet[addr]["ep"].append(float(e.get("entry_price", 0) or 0))
        if e.get("event") == "WIN":
            per_wallet[addr]["w"] += 1
        else:
            per_wallet[addr]["l"] += 1

    # Sort by P&L
    sorted_sig = sorted(
        [(k, d) for k, d in per_wallet.items() if (d["w"] + d["l"]) >= 3],
        key=lambda x: -x[1]["pnl"],
    )

    status = _load_status()
    import subprocess, re as _re
    _tail = subprocess.run(
        ["tail", "-200", "/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/copytrade/logs/copytrade.log"],
        capture_output=True, text=True, timeout=3,
    )
    _last = None
    for _ln in _tail.stdout.splitlines():
        _m = _re.search(r"USDC cash:\s*\$([\d.]+)\s*\|\s*Total:\s*\$([\d.]+)", _ln)
        if _m: _last = _m
    cash_usdc = float(_last.group(1)) if _last else 0.0
    total_portfolio = float(_last.group(2)) if _last else 0.0
    lines = [
        f"# Paisal Trade Tracker — {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
        "",
        "## Portfolio",
        f"- Cash USDC:    ${cash_usdc:.2f}",
        f"- Total:        ${total_portfolio:.2f}",
        f"- Deployed:     ${float(status.get('stats', {}).get('deployed_usdc', 0) or 0):.2f}",
        f"- Total copies: {status.get('stats', {}).get('copies', 0)}",
        f"- Total fills:  {status.get('stats', {}).get('fills', 0)}",
        "",
        "## Lifetime realized P&L",
        f"- Wins:   {len(wins)} × avg ${(total_win/len(wins) if wins else 0):+.3f} = ${total_win:+.2f}",
        f"- Losses: {len(losses)} × avg ${(total_loss/len(losses) if losses else 0):+.3f} = ${total_loss:+.2f}",
        f"- **Net:   ${total_win + total_loss:+.2f}**",
        f"- Win rate: {wr:.1f}% ({total_resolved} resolved)",
        "",
        "## Per-wallet (≥3 copies)",
        "",
        "| Wallet | W/L | WR | avg_ep | P&L |",
        "|---|---|---|---|---|",
    ]
    for addr, d in sorted_sig:
        n = d["w"] + d["l"]
        wr_w = d["w"] / n * 100
        avg_ep = sum(d["ep"]) / len(d["ep"]) if d["ep"] else 0
        emoji = "🟢" if d["pnl"] > 0.5 else ("🔴" if d["pnl"] < -0.5 else "⚪")
        lines.append(f"| {emoji} `{addr}` | {d['w']}/{d['l']} | {wr_w:.0f}% | {avg_ep:.2f} | ${d['pnl']:+.2f} |")

    REPORT.write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    run()
    print(f"tracker wrote snapshot to {TRACKER.name}, report to {REPORT.name}")
