---
name: polymarket-8h-report
description: Every 6 hours: All-agents performance report (Up/Down Bot + Copy Trade Bot + Signal Scanner + wallet P&L)
---

Generate a 6-hour performance report covering ALL running trading agents. The user is not present — execute autonomously and produce a clean report.

## Active Agents to Monitor
1. **Up/Down Bot v7** — `python -m polymarket.bot_polymarket_updown` — BTC/ETH/SOL Up/Down binary trades
2. **Copy Trade Bot** — `copy_trade_bot.py` — mirrors top Polymarket + Solana wallets
3. **Signal Scanner** — `signal_scanner.py --lookahead 12` — generates LONG/SHORT signals

## Wallets
- POLYMARKET FUNDER = `0x715Bb0c1cB384FE1fBc504aDa526691c4881d937`
- SOLANA WALLET = `77vthcpMqy3W6CgvgRdfSdb2BD4BDwzzYzSj6eVctvg3`

## Key Paths (on user's Mac)
- Up/Down bot logs: `~/Documents/Claude/Projects/PolymarketTrader/polymarket/logs/bot.log`
- Up/Down trade journal: `~/Documents/Claude/Projects/PolymarketTrader/polymarket/logs/btc_trade_journal.md`
- Up/Down learn stats: `~/Documents/Claude/Projects/PolymarketTrader/polymarket/learn_stats.json`
- Copy trade logs: `/tmp/copytrade_*.log` (use most recent by mtime)
- Signal scanner logs: `~/Documents/Claude/Projects/PolymarketTrader/scanners/signal_scanner_*.log` (use most recent)

## Step 1 — Check which bots are alive
Use `mcp__Desktop_Commander__start_process` on user's LOCAL machine:

```bash
echo "=== PROCESSES ===" && ps aux | grep -E '(copy_trade_bot|bot_polymarket_updown|signal_scanner|jupiter_bot|drift_perp)' | grep -v grep
```

## Step 2 — Fetch all data via Desktop Commander
Run this Python script on the user's LOCAL machine (NOT in the sandbox — APIs are blocked there):

```python
import urllib.request, json, datetime, sys, glob, re, os
from collections import defaultdict

FUNDER = '0x715Bb0c1cB384FE1fBc504aDa526691c4881d937'

def fetch(url):
    req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read())
    except Exception as e:
        print(f"FETCH_ERROR: {url} -> {e}")
        return []

now_ts = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
six_ago = now_ts - 21600
now_str = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
start_str = datetime.datetime.fromtimestamp(six_ago, tz=datetime.timezone.utc).strftime('%Y-%m-%d %H:%M UTC')

print(f'REPORT_START={start_str}')
print(f'REPORT_END={now_str}')

# ── A: Polymarket wallet activity (covers Up/Down bot + Copy bot + manual) ──
print('---POLY_ACTIVITY---')
activity = fetch(f'https://data-api.polymarket.com/activity?user={FUNDER}&limit=200')
positions = fetch(f'https://data-api.polymarket.com/positions?user={FUNDER}')

if isinstance(activity, list):
    recent = [t for t in activity if t.get('timestamp', 0) >= six_ago]
    by_slug = defaultdict(list)
    for t in recent:
        by_slug[t.get('slug','unknown')].append(t)

    total_spent = total_recv = wins = losses = 0
    for slug, trades in sorted(by_slug.items(), key=lambda x: min(t['timestamp'] for t in x[1])):
        buys = [t for t in trades if t.get('side') == 'BUY']
        sells = [t for t in trades if t.get('side') == 'SELL']
        empties = [t for t in trades if not t.get('side')]

        spent = sum(t.get('usdcSize', 0) for t in buys)
        received = sum(t.get('usdcSize', 0) for t in sells)
        pnl = received - spent

        buy_price = buys[0]['price'] if buys else 0
        sell_price = sells[0]['price'] if sells else (0 if empties else None)

        earliest_ts = min(t['timestamp'] for t in trades)
        dt = datetime.datetime.fromtimestamp(earliest_ts, tz=datetime.timezone.utc)
        title = trades[0].get('title', slug)[:55]
        is_updown = 'updown' in slug
        source = 'UPDOWN' if is_updown else 'COPY/MAN'

        if not sells and not empties:
            result = 'OPEN'
        elif pnl > 0.05:
            result = 'WIN'; wins += 1
        elif empties and received == 0:
            result = 'LOSS'; losses += 1
        elif pnl <= 0.05 and sells:
            result = 'LOSS'; losses += 1
        else:
            result = '???'

        total_spent += spent
        total_recv += received
        sp_str = f'{sell_price:.2f}' if sell_price is not None else '?'
        print(f'TRADE|{dt.strftime("%H:%M")}|{source}|{title}|{buy_price:.2f}|{sp_str}|{spent:.2f}|{received:.2f}|{pnl:+.2f}|{result}')

    total_pnl = total_recv - total_spent
    closed = wins + losses
    wr = (wins / closed * 100) if closed > 0 else 0
    print(f'POLY_SUMMARY|trades={closed}|wins={wins}|losses={losses}|wr={wr:.1f}|spent={total_spent:.2f}|recv={total_recv:.2f}|pnl={total_pnl:+.2f}')

print('---POLY_POSITIONS---')
if isinstance(positions, list):
    for p in positions:
        print(f'POS|{p.get("title","?")[:55]}|size={p.get("size",0):.2f}|avg={p.get("avgPrice",0):.4f}|cur={p.get("curPrice",0):.4f}|pnl={p.get("cashPnl",0):+.3f}')

# ── B: Up/Down Bot trade journal (last 6h entries) ──
print('---UPDOWN_JOURNAL---')
journal_path = os.path.expanduser('~/Documents/Claude/Projects/PolymarketTrader/polymarket/logs/btc_trade_journal.md')
if os.path.exists(journal_path):
    with open(journal_path) as f:
        lines = f.readlines()
    cutoff = datetime.datetime.fromtimestamp(six_ago, tz=datetime.timezone.utc).strftime('%Y-%m-%d')
    cutoff_time = datetime.datetime.fromtimestamp(six_ago, tz=datetime.timezone.utc)
    for line in lines:
        line = line.strip()
        if not line or not line.startswith('|'):
            continue
        # Extract timestamp from journal line
        m = re.search(r'(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})', line)
        if m:
            try:
                ts = datetime.datetime.strptime(m.group(1), '%Y-%m-%d %H:%M:%S').replace(tzinfo=datetime.timezone.utc)
                if ts >= cutoff_time:
                    # Filter to meaningful events (not auto-settle spam)
                    if 'AUTO-SETTLE' not in line:
                        print(f'JOURNAL|{line[:200]}')
            except:
                pass

# ── C: Up/Down Bot latest log tail ──
print('---UPDOWN_LOG---')
bot_log = os.path.expanduser('~/Documents/Claude/Projects/PolymarketTrader/polymarket/logs/bot.log')
if os.path.exists(bot_log):
    with open(bot_log) as f:
        tail = f.readlines()[-15:]
    for l in tail:
        print(f'BOTLOG|{l.strip()[:150]}')

# ── D: Up/Down learn stats ──
print('---UPDOWN_STATS---')
stats_path = os.path.expanduser('~/Documents/Claude/Projects/PolymarketTrader/polymarket/learn_stats.json')
if os.path.exists(stats_path):
    with open(stats_path) as f:
        print(f'LEARN|{f.read().strip()}')

# ── E: Copy Trade Bot logs ──
print('---COPYTRADE_LOG---')
log_files = sorted(glob.glob('/tmp/copytrade_*.log'), key=os.path.getmtime, reverse=True)
if log_files:
    latest_log = log_files[0]
    print(f'LOG_FILE={latest_log}')
    with open(latest_log) as f:
        lines = f.readlines()
    # Latest stats line
    stats_lines = [l for l in lines if 'Stats:' in l]
    if stats_lines:
        print(f'COPY_STATS|{stats_lines[-1].strip()[:150]}')
    # Copy/fill/error events
    for l in lines:
        l = l.strip()
        if any(k in l for k in ['COPY', 'FILL', 'mirror', 'SUCCESS', 'failed', 'balance', 'ERROR']):
            print(f'COPY_EVENT|{l[:150]}')
    # Tracked wallets
    wallet_lines = [l for l in lines if 'WR=' in l and any(c in l for c in ['✅', '🔵', '🟣'])]
    for l in wallet_lines[:10]:
        print(f'TRACKED|{l.strip()[:120]}')
else:
    print('LOG_FILE=none')

# ── F: Signal Scanner latest signals ──
print('---SCANNER_LOG---')
scanner_logs = sorted(glob.glob(os.path.expanduser('~/Documents/Claude/Projects/PolymarketTrader/scanners/signal_scanner_*.log')), key=os.path.getmtime, reverse=True)
if scanner_logs:
    with open(scanner_logs[0]) as f:
        lines = f.readlines()
    # Get last N signal boxes
    signal_lines = [l for l in lines[-100:] if any(k in l for k in ['LONG', 'SHORT', 'Entry:', 'Stop:', 'Target:', 'Backtest:', 'Next scan'])]
    for l in signal_lines[-20:]:
        print(f'SIGNAL|{l.strip()[:120]}')

# ── G: Process health ──
print('---PROCESS_HEALTH---')
import subprocess
result = subprocess.run(['ps', 'aux'], capture_output=True, text=True)
for line in result.stdout.split('\n'):
    if any(b in line for b in ['copy_trade_bot', 'bot_polymarket_updown', 'signal_scanner', 'jupiter_bot', 'drift_perp']):
        if 'grep' not in line:
            parts = line.split()
            pid = parts[1]; cpu = parts[2]; mem = parts[3]
            uptime = parts[9] if len(parts) > 9 else '?'
            cmd_parts = parts[10:] if len(parts) > 10 else ['?']
            # Extract just the script name
            cmd = [p for p in cmd_parts if '.py' in p or 'polymarket' in p]
            cmd_str = ' '.join(cmd)[:60] if cmd else ' '.join(cmd_parts)[:60]
            print(f'PROC|pid={pid}|cpu={cpu}%|mem={mem}%|time={uptime}|cmd={cmd_str}')

print('---END---')
```

## Step 3 — Parse output and render the comprehensive report

Parse all sections and produce this report format:

```
╔══════════════════════════════════════════════════════════════╗
║          TRADING AGENTS — 6-HOUR REPORT                      ║
╚══════════════════════════════════════════════════════════════╝

Period : {REPORT_START} → {REPORT_END}

AGENT STATUS
─────────────────────────────────────────────────────────────
  For each of: Up/Down Bot, Copy Trade Bot, Signal Scanner
  Show: ✅ RUNNING (PID, CPU%, uptime) or ❌ NOT RUNNING

UP/DOWN BOT — TRADE JOURNAL (last 6h)
─────────────────────────────────────────────────────────────
  List each BUY, OUTCOME (WIN/LOSS), SKIP, and AUTOTUNE from journal
  Show: timestamp | action | details | P&L if applicable
  Show current total_pnl from journal
  Show current balance from bot.log
  Flag: "Balance too low to trade" if balance < $1.00
  Flag: consecutive SKIPs (ATR too low = low volatility period)

COPY TRADE BOT — SESSION STATS
─────────────────────────────────────────────────────────────
  Scans: N | Signals: N | Copies: N | Fills: N | Daily: N/20
  Tracked wallets (top 5 with WR%)
  Errors: list any copy failures, balance errors

SIGNAL SCANNER — LATEST SIGNALS
─────────────────────────────────────────────────────────────
  List recent LONG/SHORT signals with entry/stop/target/backtest accuracy

POLYMARKET WALLET — ALL TRADES (last 6h)
─────────────────────────────────────────────────────────────
  Time   Source     Market                      Entry→Exit  Spent  Recv'd   P&L    Result
  HH:MM  UPDOWN    {title}                     X.XX→X.XX  $X.XX  $X.XX  ±$X.XX  WIN/LOSS
  HH:MM  COPY/MAN  {title}                     X.XX→X.XX  $X.XX  $X.XX  ±$X.XX  WIN/LOSS

WALLET SUMMARY
─────────────────────────────────────────────────────────────
  Closed Trades : N  (W wins / L losses)
  Win Rate      : XX.X%  [breakeven = 46%]  [ABOVE/BELOW]
  USDC In       : $XX.XX
  USDC Out      : $XX.XX
  Net P&L       : ±$XX.XX
  Balance       : $X.XX USDC

OPEN POSITIONS
─────────────────────────────────────────────────────────────
  {title}   size=X.XX  avg=X.XXXX  cur=X.XXXX  P&L=±$X.XX

HEALTH CHECKS
─────────────────────────────────────────────────────────────
  ⚠️ Flag if any agent process is NOT running
  ⚠️ Flag if Up/Down bot balance < $1.00 (can't place trades)
  ⚠️ Flag if 3+ consecutive losses
  ⚠️ Flag if any single trade lost > $1.50 ("blowup risk")
  ⚠️ Flag if copy bot has 0 fills despite running for hours
  ⚠️ Flag if Up/Down bot has many consecutive SKIPs (low vol)
  ⚠️ Flag any balance/allowance errors in copy bot

VERDICT
─────────────────────────────────────────────────────────────
  2-3 sentence summary: which agents are healthy, which need attention,
  overall P&L direction, and one concrete action item.
```

## Constraints
- ALWAYS run data fetch on user's local machine via Desktop Commander (never in sandbox)
- Polymarket wallet: 0x715Bb0c1cB384FE1fBc504aDa526691c4881d937
- Solana wallet: 77vthcpMqy3W6CgvgRdfSdb2BD4BDwzzYzSj6eVctvg3
- Win rate breakeven = 46% for Polymarket trades
- Flag any single loss > $1.50 as "blowup risk"
- If any agent process is NOT running, flag as CRITICAL
- If balance < $1.00, flag as "FUNDING NEEDED"
- Filter out AUTO-SETTLE spam from journal (only show BUY, OUTCOME, SKIP, AUTOTUNE, STOP LOSS)
- Report on ALL agents found, categorize trades by source (UPDOWN vs COPY/MAN)