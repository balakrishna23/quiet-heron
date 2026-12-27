"""
polymarket_live_dashboard.py — Live visual dashboard for the polymarket agent.

Shows the full pipeline: Data → Signal → Risk → Trade for all three engines
(scalp, copy-mirror, perp) plus system health and active market universe.

Serves on port 7773 (or --port N).
Polls /api/live every 5s for fresh state.

CLI:
    python3 -m agents.polymarket.polymarket_live_dashboard
    python3 -m agents.polymarket.polymarket_live_dashboard --port 7773
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from pathlib import Path

try:
    from . import polymarket_scalp_db as db
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_scalp_db as db

log = logging.getLogger("live_dashboard")
DB_PATH = Path(__file__).parent / "data" / "polymarket.db"
TRADER_LOG = Path("/tmp/scalp_trader.err")
LOGGER_LOG = Path("/tmp/scalp_logger.err")
MOM_K = 2
MOMENTUM_CATEGORIES = {"esports", "tweet"}


def _tail_log(path: Path, n: int = 40) -> list[str]:
    """Last n lines from a log file."""
    try:
        size = path.stat().st_size
        with open(path, "rb") as f:
            if size > 32768:
                f.seek(size - 32768)
                f.readline()
            return f.read().decode("utf-8", "ignore").splitlines()[-n:]
    except Exception:
        return []


def _momentum_k(prices: list[float], k: int = 2) -> str | None:
    """UP/DOWN/None from last k consecutive same-direction ticks."""
    if len(prices) < k + 1:
        return None
    deltas = [prices[i] - prices[i-1] for i in range(1, len(prices))]
    last_k = deltas[-k:]
    if all(d > 0 for d in last_k):
        return "UP"
    if all(d < 0 for d in last_k):
        return "DOWN"
    return None


def _categorize(title: str) -> str:
    """Quick category from market title."""
    t = title.lower()
    if any(x in t for x in ["league of legends", "lol", "dota", "cs2", "csgo",
                              "valorant", "esport", "esports", "gaming", "overwatch",
                              "rainbow", "rocket league", "starcraft"]):
        return "esports"
    if any(x in t for x in ["tweet", "elon", "musk", "post", "twitter", "x.com"]):
        return "tweet"
    if any(x in t for x in ["btc", "eth", "sol", "bitcoin", "ethereum", "solana",
                              "crypto", "xrp", "doge", "bnb"]):
        return "crypto"
    if any(x in t for x in ["nfl", "nba", "mlb", "nhl", "soccer", "football",
                              "basketball", "baseball", "tennis", "golf", "sports",
                              "win", "match", "game", "score", "champion"]):
        return "sports"
    return "other"


def _signal_scan(markets: list[dict]) -> list[dict]:
    """Compute current momentum signal for each market from recent DB prices."""
    now = time.time()
    try:
        con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=2)
        # Pull recent prices for all market cids in one query
        cids = [m.get("condition_id", "") for m in markets if m.get("condition_id")]
        if not cids:
            con.close()
            return []
        placeholders = ",".join("?" * len(cids))
        rows = con.execute(
            f"SELECT cid, up_mid, ts FROM scalp_prices "
            f"WHERE cid IN ({placeholders}) AND ts >= ? ORDER BY cid, ts",
            cids + [now - 600]
        ).fetchall()
        con.close()
    except Exception:
        return []

    # Group by cid
    by_cid: dict[str, list] = {}
    for cid, mid, ts in rows:
        by_cid.setdefault(cid, []).append((ts, mid))

    result = []
    for m in markets:
        cid = m.get("condition_id", "")
        title = m.get("title") or m.get("asset") or ""
        category = _categorize(title)
        pts = by_cid.get(cid, [])
        n_ticks = len(pts)
        prices = [mid for _, mid in pts]
        last_mid = prices[-1] if prices else None
        tick_age = int(now - pts[-1][0]) if pts else None

        # Skip reasons (in priority order)
        skip = None
        signal = None
        if category not in MOMENTUM_CATEGORIES:
            skip = f"category:{category}"
        elif n_ticks < MOM_K + 1:
            skip = f"ticks:{n_ticks}<{MOM_K+1}"
        else:
            signal = _momentum_k(prices, k=MOM_K)
            if signal is None:
                skip = "no_momentum"

        result.append({
            "title": title[:45],
            "category": category,
            "n_ticks": n_ticks,
            "last_mid": last_mid,
            "tick_age": tick_age,
            "signal": signal,
            "skip": skip,
            "tradeable": skip is None and signal is not None,
        })

    # Sort: tradeable first, then by category
    result.sort(key=lambda x: (0 if x["tradeable"] else 1, x["category"]))
    return result


# ── data collectors ───────────────────────────────────────────────────────────

def _ago(ts) -> str:
    if not ts:
        return "never"
    s = int(time.time() - float(ts))
    if s < 60:
        return f"{s}s ago"
    if s < 3600:
        return f"{s//60}m ago"
    return f"{s//3600}h ago"


def _collect() -> dict:
    now = time.time()

    # ── system health ─────────────────────────────────────────────────────────
    health = db.kv_get("health") or {}
    gamma_health = db.kv_get("gamma_health") or {}

    # daemon liveness via launchd pids (rough: check if key is fresh)
    perp_hb = db.kv_get("perp_heartbeat") or {}
    perp_hb_age = now - float(perp_hb.get("ts") or 0)

    # ── scalp engine ─────────────────────────────────────────────────────────
    scalp_trades = db.trades(limit=200)
    scalp_open   = db.kv_get("open") or []
    scalp_pending = db.kv_get("pending") or []
    strategy_review = db.kv_get("strategy_review") or {}

    # PnL
    day_start = now - (now % 86400)
    day_trades  = [t for t in scalp_trades if (t.get("exit_ts") or t.get("ts") or 0) >= day_start]
    day_pnl     = round(sum(t.get("pnl", 0) for t in day_trades), 4)
    total_pnl   = round(sum(t.get("pnl", 0) for t in scalp_trades), 4)
    wins        = sum(1 for t in scalp_trades if t.get("won"))
    wr          = round(wins / len(scalp_trades), 3) if scalp_trades else 0.0

    # recent trades (last 10 closed)
    closed = sorted([t for t in scalp_trades if t.get("exit_ts")],
                    key=lambda x: x.get("exit_ts", 0), reverse=True)[:10]

    # cumulative PnL curve (all closed, sorted by exit_ts)
    curve_trades = sorted([t for t in scalp_trades if t.get("exit_ts")],
                          key=lambda x: x.get("exit_ts", 0))
    curve = []
    running = 0.0
    for t in curve_trades[-100:]:
        running += t.get("pnl", 0)
        curve.append([int(t.get("exit_ts", 0)), round(running, 4)])

    # ── active markets (universe) ─────────────────────────────────────────────
    universe_data = db.kv_get("universe") or {}
    markets = universe_data.get("markets", [])
    universe_ts = universe_data.get("ts", 0)

    # recent price ticks per market (last mid price)
    try:
        con = sqlite3.connect(str(DB_PATH))
        price_rows = con.execute(
            "SELECT cid, up_mid, ts FROM scalp_prices "
            "WHERE ts >= ? ORDER BY ts DESC",
            (now - 1800,)
        ).fetchall()
        con.close()
    except Exception:
        price_rows = []

    latest_px = {}
    for cid, mid, ts in price_rows:
        if cid not in latest_px:
            latest_px[cid] = {"mid": mid, "ts": ts}

    # build market list
    market_list = []
    for m in markets[:30]:
        cid = m.get("condition_id", "")
        px = latest_px.get(cid, {})
        market_list.append({
            "title": (m.get("title") or m.get("asset") or "")[:45],
            "tf": m.get("tf", "mkt"),
            "spread": m.get("spread"),
            "vol24": m.get("vol24"),
            "mid": px.get("mid"),
            "tick_age": int(now - px["ts"]) if px else None,
            "ends_in": int(m.get("end_ts", 0) - now) if m.get("end_ts") else None,
        })

    # ── copy-mirror engine ────────────────────────────────────────────────────
    qualified_data = db.kv_get("copy_qualified_wallets") or {}
    qualified_wallets = qualified_data.get("wallets", [])
    flow_data = db.kv_get("copy_recent_flow") or {}
    flow_tokens = len(flow_data.get("by_token", {}))
    flow_ts = flow_data.get("ts", 0)

    cm_trades = db.log_read("copymirror_trades", 200)
    cm_open   = db.kv_get("copymirror_open") or []
    cm_wins   = sum(1 for t in cm_trades if t.get("won"))
    cm_wr     = round(cm_wins / len(cm_trades), 3) if cm_trades else 0.0
    cm_pnl    = round(sum(t.get("pnl", 0) for t in cm_trades), 4)

    wallet_trades = db.log_read("copy_wallet_trades", 20)

    # ── perp engine ──────────────────────────────────────────────────────────
    perp_risk  = db.kv_get("perp_risk") or {}
    perp_open  = db.kv_get("perp_open") or []
    perp_trades = db.log_read("perp_trades", 100)
    perp_alerts = db.log_read("perp_alerts", 5)

    # ── main bot (updown) ────────────────────────────────────────────────────
    overrides  = db.kv_get("runtime_overrides") or {}
    params     = overrides.get("params", {})
    evo_best   = db.kv_get("evolution_best") or {}
    winning_rules = db.kv_get("winning_rules") or {}

    # scalp plans (last 5)
    plans = db.plans(limit=5)

    # ── chain ingest freshness ────────────────────────────────────────────────
    CHAIN_FILE = Path(__file__).parent.parent / "copytrade" / "data" / "chain_trades.jsonl"
    chain_age = None
    chain_size_mb = None
    if CHAIN_FILE.exists():
        st = CHAIN_FILE.stat()
        chain_age = int(now - st.st_mtime)
        chain_size_mb = round(st.st_size / 1e6, 1)

    # ── signal scan (compute live momentum per market from DB) ───────────────
    signal_scan = _signal_scan(markets)

    # ── live log tails ───────────────────────────────────────────────────────
    trader_log = _tail_log(TRADER_LOG, 30)
    logger_log  = _tail_log(LOGGER_LOG, 15)

    return {
        "ts": int(now),
        "health": {
            "logger_alive": health.get("logger_alive", False),
            "trader_alive": health.get("trader_alive", False),
            "pm_reachable": health.get("pm_reachable", False),
            "healthy": health.get("healthy", False),
            "last_tick_age": health.get("last_tick_age"),
            "health_ts": health.get("ts", 0),
            "gamma_ok": gamma_health.get("ok", False),
            "perp_alive": perp_hb_age < 120,
            "perp_hb_age": int(perp_hb_age),
            "chain_age": chain_age,
            "chain_size_mb": chain_size_mb,
        },
        "scalp": {
            "n_trades": len(scalp_trades),
            "n_open": len(scalp_open) if isinstance(scalp_open, list) else 0,
            "n_pending": len(scalp_pending) if isinstance(scalp_pending, list) else 0,
            "day_pnl": day_pnl,
            "total_pnl": total_pnl,
            "wr": wr,
            "curve": curve,
            "recent_trades": closed,
            "strategy_review": {
                "status": strategy_review.get("status"),
                "n_trades": strategy_review.get("n_trades", 0),
                "ts": strategy_review.get("ts", 0),
            },
            "plans": plans,
        },
        "copymirror": {
            "n_qualified": len(qualified_wallets),
            "qualified_ts": qualified_data.get("ts", 0),
            "flow_tokens": flow_tokens,
            "flow_ts": flow_ts,
            "n_open": len(cm_open) if isinstance(cm_open, list) else 0,
            "n_trades": len(cm_trades),
            "wr": cm_wr,
            "pnl": cm_pnl,
            "wallets": qualified_wallets[:5],
            "recent_wallet_fills": wallet_trades[-5:],
            "open_positions": cm_open if isinstance(cm_open, list) else [],
        },
        "perp": {
            "mode": perp_hb.get("mode", "paper"),
            "equity": perp_hb.get("equity", 1000),
            "open": len(perp_open) if isinstance(perp_open, list) else 0,
            "realized": perp_risk.get("day_realized", 0),
            "halt_entries": perp_hb.get("halt_entries", False),
            "n_trades": len(perp_trades),
            "hb_age": int(perp_hb_age),
            "alerts": perp_alerts[-3:],
        },
        "universe": {
            "n": len(markets),
            "ts": universe_ts,
            "markets": market_list,
        },
        "signals": signal_scan,
        "logs": {
            "trader": trader_log,
            "logger": logger_log,
        },
        "agent_registry": db.kv_get("agent_registry") or {},
        "mas_teams": db.kv_get("mas_teams") or {},
        "mas_health": db.kv_get("mas_health") or {},
        "mas_risk": db.kv_get("mas_risk") or {},
        "bot": {
            "edge_threshold": params.get("EDGE_THRESHOLD"),
            "kelly_fraction": params.get("KELLY_FRACTION"),
            "max_open": params.get("MAX_OPEN_POSITIONS"),
            "daily_cap": params.get("DAILY_TRADE_CAP"),
            "require_conviction": params.get("require_conviction"),
            "evo_wr": evo_best.get("wr"),
            "evo_n": evo_best.get("n"),
            "n_winning_rules": winning_rules.get("n_winners", 0),
            "n_rules_eval": winning_rules.get("n_evaluated", 0),
        },
    }


# ── HTML ──────────────────────────────────────────────────────────────────────

def _render_html() -> str:
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>BinaryTrade — Live Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<style>
  :root {
    --bg: #0d0f14; --bg2: #141720; --bg3: #1c2030;
    --border: #2a2f45; --text: #c8d0e0; --dim: #6b7394;
    --green: #3ddc84; --red: #ff4d6d; --yellow: #f0a500;
    --blue: #4d9fff; --purple: #9d78ff; --teal: #2fd4c8;
    --font: 'JetBrains Mono', 'Fira Code', 'Consolas', monospace;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { background: var(--bg); color: var(--text); font-family: var(--font);
         font-size: 12px; line-height: 1.5; }
  header { padding: 12px 20px; border-bottom: 1px solid var(--border);
            display: flex; align-items: center; gap: 16px; background: var(--bg2); }
  header h1 { font-size: 14px; font-weight: 700; color: #fff; letter-spacing: 0.05em; }
  #clock { margin-left: auto; color: var(--dim); font-size: 11px; }
  #pulse { width: 8px; height: 8px; border-radius: 50%; background: var(--green);
            animation: pulse 2s infinite; }
  @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.3} }

  .grid { display: grid; gap: 12px; padding: 12px; }
  .g3 { grid-template-columns: repeat(3, 1fr); }
  .g4 { grid-template-columns: repeat(4, 1fr); }
  .g2 { grid-template-columns: 1fr 1fr; }
  .g12 { grid-template-columns: 1fr 2fr; }
  .g21 { grid-template-columns: 2fr 1fr; }

  .card { background: var(--bg2); border: 1px solid var(--border);
           border-radius: 8px; padding: 12px; overflow: hidden; }
  .card h2 { font-size: 10px; text-transform: uppercase; letter-spacing: 0.1em;
              color: var(--dim); margin-bottom: 10px; display: flex; align-items:center; gap:6px; }
  .card h2 .badge { font-size: 9px; padding: 1px 6px; border-radius: 10px;
                     background: var(--bg3); color: var(--text); }

  /* health chips */
  .chips { display: flex; flex-wrap: wrap; gap: 6px; }
  .chip { display: flex; align-items: center; gap: 5px; padding: 4px 10px;
           border-radius: 20px; font-size: 11px; font-weight: 600;
           background: var(--bg3); border: 1px solid var(--border); }
  .chip.ok   { border-color: var(--green); color: var(--green); }
  .chip.warn { border-color: var(--yellow); color: var(--yellow); }
  .chip.dead { border-color: var(--red); color: var(--red); }
  .chip .dot { width: 6px; height: 6px; border-radius: 50%; background: currentColor; }

  /* stats row */
  .stats { display: flex; gap: 16px; flex-wrap: wrap; margin-bottom: 8px; }
  .stat { display: flex; flex-direction: column; }
  .stat .lbl { font-size: 9px; text-transform: uppercase; color: var(--dim); letter-spacing:.08em; }
  .stat .val { font-size: 18px; font-weight: 700; }
  .stat .val.green { color: var(--green); }
  .stat .val.red   { color: var(--red); }
  .stat .val.blue  { color: var(--blue); }
  .stat .val.yellow{ color: var(--yellow); }
  .stat .val.dim   { color: var(--dim); font-size: 13px; }

  /* pipeline */
  .pipeline { display: flex; align-items: center; gap: 0; overflow-x: auto; padding: 4px 0; }
  .pipe-node { display: flex; flex-direction: column; align-items: center;
                min-width: 80px; }
  .pipe-node .box { padding: 5px 10px; border-radius: 6px; font-size: 10px;
                     font-weight: 700; text-align: center; border: 1px solid;
                     white-space: nowrap; }
  .pipe-node .sub { font-size: 9px; color: var(--dim); margin-top: 3px; text-align: center; }
  .pipe-arr { color: var(--dim); font-size: 16px; margin: 0 2px; padding-bottom: 16px; }
  .pipe-node .box.ok   { border-color: var(--green); color: var(--green); background: #0d2e1a; }
  .pipe-node .box.warn { border-color: var(--yellow); color: var(--yellow); background: #2e2200; }
  .pipe-node .box.dead { border-color: var(--red); color: var(--red); background: #2e0d0d; }
  .pipe-node .box.idle { border-color: var(--dim); color: var(--dim); background: var(--bg3); }
  .pipe-node .box.blue { border-color: var(--blue); color: var(--blue); background: #0d1e35; }

  /* table */
  table { width: 100%; border-collapse: collapse; }
  th { font-size: 9px; text-transform: uppercase; color: var(--dim); padding: 4px 6px;
        text-align: left; letter-spacing:.08em; border-bottom: 1px solid var(--border); }
  td { font-size: 10px; padding: 4px 6px; border-bottom: 1px solid #1a1e2a; }
  tr:last-child td { border-bottom: none; }
  td.green { color: var(--green); }
  td.red   { color: var(--red); }
  td.dim   { color: var(--dim); }
  td.blue  { color: var(--blue); }
  td.yellow{ color: var(--yellow); }

  /* canvas charts */
  .chart-wrap { position: relative; height: 120px; }

  /* param pill */
  .params { display: flex; flex-wrap: wrap; gap: 5px; }
  .param  { font-size: 10px; padding: 2px 8px; border-radius: 4px;
             background: var(--bg3); border: 1px solid var(--border);
             color: var(--text); }
  .param span { color: var(--blue); }

  .section-label { font-size: 9px; text-transform: uppercase; color: var(--dim);
                    letter-spacing: .1em; padding: 4px 0 2px; border-bottom: 1px solid var(--border);
                    margin-bottom: 6px; }
  .empty { color: var(--dim); font-size: 11px; text-align: center; padding: 16px; }
  .ago { color: var(--dim); font-size: 9px; }
</style>
</head>
<body>
<header>
  <div id="pulse"></div>
  <h1>⬡ BinaryTrade — Live Agent Dashboard</h1>
  <div id="clock"></div>
</header>

<!-- ROW 1: health chips + pipeline -->
<div class="grid g2" style="grid-template-columns:300px 1fr">
  <div class="card">
    <h2>System Health</h2>
    <div class="chips" id="chips"></div>
  </div>
  <div class="card">
    <h2>Data → Signal Pipeline</h2>
    <div class="pipeline" id="pipeline"></div>
  </div>
</div>

<!-- ROW 2: three engine stat cards -->
<div class="grid g3">
  <div class="card" id="scalp-card">
    <h2>📈 Scalp Engine <span class="badge" id="scalp-badge">—</span></h2>
    <div class="stats" id="scalp-stats"></div>
    <div class="chart-wrap"><canvas id="scalp-chart"></canvas></div>
  </div>
  <div class="card" id="cm-card">
    <h2>🪞 Copy-Mirror Engine <span class="badge" id="cm-badge">—</span></h2>
    <div class="stats" id="cm-stats"></div>
    <div id="cm-body"></div>
  </div>
  <div class="card" id="perp-card">
    <h2>⚡ Perp Engine <span class="badge" id="perp-badge">paper</span></h2>
    <div class="stats" id="perp-stats"></div>
    <div id="perp-alerts-body"></div>
  </div>
</div>

<!-- ROW 3: active markets + recent scalp trades -->
<div class="grid g12">
  <div class="card">
    <h2>Active Markets <span class="badge" id="universe-badge">—</span></h2>
    <div id="markets-table"></div>
  </div>
  <div class="card">
    <h2>Recent Scalp Trades</h2>
    <div id="scalp-trades-table"></div>
  </div>
</div>

<!-- ROW 4: signal scan (the key visibility row) -->
<div class="grid" style="grid-template-columns:1fr 1fr">
  <div class="card">
    <h2>📡 Signal Scan — Current Market Evaluation <span class="badge" id="sig-badge">—</span></h2>
    <div id="signal-table"></div>
  </div>
  <div class="card" style="overflow:hidden">
    <h2>📋 Live Trader Log</h2>
    <div id="trader-log" style="font-size:10px;font-family:monospace;height:200px;overflow-y:auto;background:var(--bg3);padding:8px;border-radius:4px;color:var(--text)"></div>
  </div>
</div>

<!-- ROW 5: bot params + copy flow + plans -->
<div class="grid g3">
  <div class="card">
    <h2>Bot Parameters (live overrides)</h2>
    <div class="params" id="params-body"></div>
    <div style="margin-top:10px">
      <div class="section-label">Hypothesis Engine</div>
      <div id="rules-body"></div>
    </div>
  </div>
  <div class="card">
    <h2>Copy-Mirror Flow</h2>
    <div id="cm-flow-body"></div>
    <div style="margin-top:8px">
      <div class="section-label">Recent Wallet Fills</div>
      <div id="wallet-fills-body"></div>
    </div>
  </div>
  <div class="card">
    <h2>Scalp Brain — Last Plans</h2>
    <div id="plans-body"></div>
  </div>
</div>

<script>
let scalp_chart = null;

function ago(ts) {
  if (!ts) return 'never';
  const s = Math.floor(Date.now()/1000 - ts);
  if (s < 60) return s + 's ago';
  if (s < 3600) return Math.floor(s/60) + 'm ago';
  return Math.floor(s/3600) + 'h ago';
}

function fmt_pnl(v) {
  const s = (v >= 0 ? '+' : '') + v.toFixed(4);
  return `<span class="${v >= 0 ? 'green' : 'red'}">${s}</span>`;
}

function chip(label, status, sub) {
  const cls = status === 'ok' ? 'ok' : status === 'warn' ? 'warn' : 'dead';
  return `<div class="chip ${cls}"><div class="dot"></div>${label}${sub ? '<span style="font-size:9px;opacity:.7;margin-left:3px">'+sub+'</span>' : ''}</div>`;
}

function pipe_node(label, status, sub) {
  return `<div class="pipe-node"><div class="box ${status}">${label}</div><div class="sub">${sub||''}</div></div>`;
}

function render(data) {
  // clock
  document.getElementById('clock').textContent =
    new Date().toLocaleTimeString('en-US', {hour12:false}) + ' local';

  const h = data.health;

  // ── health chips ──
  document.getElementById('chips').innerHTML = [
    chip('Logger',  h.logger_alive ? 'ok' : 'dead', h.last_tick_age != null ? h.last_tick_age+'s' : ''),
    chip('Trader',  h.trader_alive ? 'ok' : 'dead', ''),
    chip('Polymarket', h.pm_reachable ? 'ok' : 'dead', ''),
    chip('Gamma', h.gamma_ok ? 'ok' : 'warn', ''),
    chip('Perp', h.perp_alive ? 'ok' : 'warn', h.perp_hb_age+'s'),
    chip('Chain', h.chain_age != null ? (h.chain_age < 60 ? 'ok' : h.chain_age < 300 ? 'warn' : 'dead') : 'dead',
         h.chain_age != null ? h.chain_age+'s' : 'no file'),
  ].join('');

  // ── pipeline ──
  const sc = data.scalp; const cm = data.copymirror;
  document.getElementById('pipeline').innerHTML = [
    pipe_node('Polymarket', h.pm_reachable ? 'ok' : 'dead', 'CLOB/Gamma'),
    '<div class="pipe-arr">→</div>',
    pipe_node('Logger', h.logger_alive ? 'ok' : 'dead', `${data.universe.n} mkts`),
    '<div class="pipe-arr">→</div>',
    pipe_node('DB', 'blue', 'polymarket.db'),
    '<div class="pipe-arr">→</div>',
    pipe_node('Signal Brain', 'blue', 'plan.py'),
    '<div class="pipe-arr">→</div>',
    pipe_node('Risk Gates', 'blue', '10 checks'),
    '<div class="pipe-arr">→</div>',
    pipe_node('Scalp Trader', h.trader_alive ? 'ok' : 'dead', `${sc.n_open} open`),
    '<div style="margin:0 12px;color:var(--border)">|</div>',
    pipe_node('Chain Ingest', h.chain_age != null && h.chain_age < 60 ? 'ok' : 'warn',
              h.chain_age != null ? h.chain_age+'s old' : 'stale'),
    '<div class="pipe-arr">→</div>',
    pipe_node('Bridge', cm.flow_tokens > 0 ? 'ok' : 'idle', `${cm.flow_tokens} tokens`),
    '<div class="pipe-arr">→</div>',
    pipe_node('Copy Mirror', cm.n_qualified > 0 ? 'ok' : 'idle',
              cm.n_qualified > 0 ? cm.n_qualified+' wallets' : 'waiting'),
  ].join('');

  // ── scalp card ──
  document.getElementById('scalp-badge').textContent =
    `${sc.n_trades} trades`;
  document.getElementById('scalp-stats').innerHTML = `
    <div class="stat"><div class="lbl">Win Rate</div><div class="val ${sc.wr > 0.5 ? 'green' : 'red'}">${(sc.wr*100).toFixed(1)}%</div></div>
    <div class="stat"><div class="lbl">Total PnL</div><div class="val ${sc.total_pnl >= 0 ? 'green' : 'red'}">${sc.total_pnl >= 0 ? '+' : ''}$${sc.total_pnl.toFixed(2)}</div></div>
    <div class="stat"><div class="lbl">Today PnL</div><div class="val ${sc.day_pnl >= 0 ? 'green' : 'red'}">${sc.day_pnl >= 0 ? '+' : ''}$${sc.day_pnl.toFixed(2)}</div></div>
    <div class="stat"><div class="lbl">Open</div><div class="val blue">${sc.n_open}</div></div>
    <div class="stat"><div class="lbl">Pending</div><div class="val dim">${sc.n_pending}</div></div>
  `;

  // scalp PnL chart
  const labels = sc.curve.map(p => new Date(p[0]*1000).toLocaleTimeString('en-US',{hour12:false}));
  const vals   = sc.curve.map(p => p[1]);
  if (!scalp_chart) {
    scalp_chart = new Chart(document.getElementById('scalp-chart'), {
      type: 'line',
      data: { labels, datasets: [{
        data: vals, borderColor: vals.length && vals[vals.length-1] >= 0 ? '#3ddc84' : '#ff4d6d',
        backgroundColor: 'rgba(61,220,132,0.05)',
        fill: true, tension: 0.3, pointRadius: 0, borderWidth: 1.5
      }]},
      options: { animation: false, plugins: { legend: { display: false } },
                  scales: { x: { display: false }, y: { display: true, grid: { color: '#1c2030' },
                  ticks: { color: '#6b7394', font: { size: 9 }, callback: v => '$'+v.toFixed(2) } } } }
    });
  } else {
    scalp_chart.data.labels = labels;
    scalp_chart.data.datasets[0].data = vals;
    scalp_chart.data.datasets[0].borderColor = vals.length && vals[vals.length-1] >= 0 ? '#3ddc84' : '#ff4d6d';
    scalp_chart.update('none');
  }

  // ── copy-mirror card ──
  document.getElementById('cm-badge').textContent = `${cm.n_trades} trades`;
  document.getElementById('cm-stats').innerHTML = `
    <div class="stat"><div class="lbl">Qualified</div><div class="val ${cm.n_qualified > 0 ? 'green' : 'yellow'}">${cm.n_qualified}</div></div>
    <div class="stat"><div class="lbl">Flow Tokens</div><div class="val blue">${cm.flow_tokens}</div></div>
    <div class="stat"><div class="lbl">Open Mirrors</div><div class="val blue">${cm.n_open}</div></div>
    <div class="stat"><div class="lbl">Total PnL</div><div class="val ${cm.pnl >= 0 ? 'green' : 'red'}">${cm.pnl >= 0 ? '+' : ''}$${cm.pnl.toFixed(2)}</div></div>
    <div class="stat"><div class="lbl">WR</div><div class="val dim">${cm.n_trades > 0 ? (cm.wr*100).toFixed(0)+'%' : '—'}</div></div>
  `;
  const cm_body_el = document.getElementById('cm-body');
  if (cm.n_qualified === 0) {
    cm_body_el.innerHTML = `<div class="empty">⏳ Window filling post-revival<br><span class="ago">Flow: ${ago(cm.flow_tokens > 0 ? data.ts : 0)}</span></div>`;
  } else {
    const rows = cm.wallets.map(w =>
      `<tr><td class="blue">${w.addr.slice(0,10)}…</td><td>${((w.own_wr||0)*100).toFixed(0)}%</td><td>${(w.own_pnl||0).toFixed(0)}</td></tr>`
    ).join('');
    cm_body_el.innerHTML = `<table><thead><tr><th>Wallet</th><th>WR</th><th>PnL $</th></tr></thead><tbody>${rows}</tbody></table>`;
  }

  // ── perp card ──
  const p = data.perp;
  document.getElementById('perp-badge').textContent = p.mode;
  document.getElementById('perp-stats').innerHTML = `
    <div class="stat"><div class="lbl">Equity</div><div class="val blue">$${(p.equity||0).toFixed(0)}</div></div>
    <div class="stat"><div class="lbl">Day PnL</div><div class="val ${p.realized >= 0 ? 'green' : 'red'}">${p.realized >= 0 ? '+' : ''}$${(p.realized||0).toFixed(2)}</div></div>
    <div class="stat"><div class="lbl">Open</div><div class="val dim">${p.open}</div></div>
    <div class="stat"><div class="lbl">Trades</div><div class="val dim">${p.n_trades}</div></div>
    <div class="stat"><div class="lbl">HB</div><div class="val ${p.hb_age < 120 ? 'green' : 'yellow'} dim">${p.hb_age}s</div></div>
  `;
  const al = (p.alerts || []).slice(-3).reverse();
  document.getElementById('perp-alerts-body').innerHTML = al.length
    ? al.map(a => `<div style="font-size:10px;padding:3px 0;border-bottom:1px solid #1a1e2a;color:var(--${a.level==='warn'?'yellow':'dim'})">
        <span style="color:var(--dim)">${ago(a.ts)}</span> ${a.msg}</div>`).join('')
    : `<div class="empty">No recent alerts</div>`;

  // ── universe / markets ──
  const u = data.universe;
  document.getElementById('universe-badge').textContent = `${u.n} markets · ${ago(u.ts)}`;
  const mrows = (u.markets || []).slice(0, 20).map(m => {
    const mid_c = m.mid != null ? (m.mid > 0.6 ? 'green' : m.mid < 0.4 ? 'red' : 'text') : 'dim';
    const tick_ok = m.tick_age != null && m.tick_age < 300;
    const ends = m.ends_in != null ? (m.ends_in < 3600 ? Math.floor(m.ends_in/60)+'m' : Math.floor(m.ends_in/3600)+'h') : '—';
    return `<tr>
      <td style="max-width:180px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${m.title}</td>
      <td class="dim">${m.tf}</td>
      <td class="${mid_c}">${m.mid != null ? m.mid.toFixed(3) : '—'}</td>
      <td class="dim">${m.spread != null ? (m.spread*100).toFixed(1)+'¢' : '—'}</td>
      <td class="${tick_ok ? 'green' : 'yellow'}">${m.tick_age != null ? m.tick_age+'s' : '—'}</td>
      <td class="dim">${ends}</td>
    </tr>`;
  }).join('');
  document.getElementById('markets-table').innerHTML =
    `<table><thead><tr><th>Market</th><th>TF</th><th>Mid</th><th>Spread</th><th>Tick</th><th>Ends</th></tr></thead><tbody>${mrows}</tbody></table>`;

  // ── recent scalp trades ──
  const trows = (sc.recent_trades || []).slice(0,8).map(t => {
    const pnl = t.pnl || 0;
    return `<tr>
      <td class="dim">${ago(t.exit_ts)}</td>
      <td class="${t.strat||'dim'}">${(t.strat||'—').slice(0,8)}</td>
      <td class="${t.direction==='UP'?'green':'red'}">${t.direction||'—'}</td>
      <td class="${t.won ? 'green':'red'}">${t.won ? 'WIN':'LOSS'}</td>
      <td class="${pnl>=0?'green':'red'}">${pnl>=0?'+':''}$${pnl.toFixed(4)}</td>
      <td class="dim">${t.exit_reason||'—'}</td>
    </tr>`;
  }).join('');
  document.getElementById('scalp-trades-table').innerHTML = trows
    ? `<table><thead><tr><th>When</th><th>Strat</th><th>Dir</th><th>Result</th><th>PnL</th><th>Exit</th></tr></thead><tbody>${trows}</tbody></table>`
    : `<div class="empty">No closed scalp trades yet</div>`;

  // ── bot params ──
  const b = data.bot;
  document.getElementById('params-body').innerHTML = [
    b.edge_threshold != null ? `<div class="param">EDGE <span>${b.edge_threshold.toFixed(4)}</span></div>` : '',
    b.kelly_fraction != null ? `<div class="param">KELLY <span>${b.kelly_fraction.toFixed(4)}</span></div>` : '',
    b.max_open != null ? `<div class="param">MAX_OPEN <span>${b.max_open}</span></div>` : '',
    b.daily_cap != null ? `<div class="param">DAILY_CAP <span>${b.daily_cap}</span></div>` : '',
    b.require_conviction ? `<div class="param">CONVICTION <span>REQ</span></div>` : '',
  ].join('');
  document.getElementById('rules-body').innerHTML =
    `<div style="color:var(--dim);font-size:10px">Evaluated <span style="color:var(--blue)">${(b.n_rules_eval||0).toLocaleString()}</span> rules · <span style="color:var(--green)">${b.n_winning_rules||0}</span> winners</div>` +
    (b.evo_wr ? `<div style="margin-top:4px;font-size:10px">Best evo: <span style="color:var(--blue)">${(b.evo_wr*100).toFixed(1)}%</span> WR on <span style="color:var(--blue)">${b.evo_n}</span> trades</div>` : '');

  // ── copy flow ──
  document.getElementById('cm-flow-body').innerHTML = `
    <div class="stats" style="gap:12px">
      <div class="stat"><div class="lbl">Chain Feed</div><div class="val ${data.health.chain_age != null && data.health.chain_age < 60 ? 'green' : 'yellow'}">${data.health.chain_age != null ? data.health.chain_age+'s' : '—'}</div></div>
      <div class="stat"><div class="lbl">Bridge Tokens</div><div class="val blue">${data.copymirror.flow_tokens}</div></div>
      <div class="stat"><div class="lbl">Qualified</div><div class="val ${data.copymirror.n_qualified > 0 ? 'green' : 'yellow'}">${data.copymirror.n_qualified}</div></div>
      <div class="stat"><div class="lbl">Flow</div><div class="val dim">${ago(data.copymirror.flow_ts)}</div></div>
    </div>
  `;

  const wf = data.copymirror.recent_wallet_fills || [];
  document.getElementById('wallet-fills-body').innerHTML = wf.length
    ? wf.slice(-5).reverse().map(f =>
        `<div style="font-size:10px;padding:3px 0;border-bottom:1px solid #1a1e2a">
          <span class="${f.side==='BUY'?'green':'red'}">${f.side}</span>
          <span style="color:var(--blue);margin:0 4px">${(f.wallet||'').slice(0,10)}…</span>
          <span style="color:var(--dim)">@ ${(f.price||0).toFixed(3)} · ${ago(f.ts)}</span>
        </div>`).join('')
    : `<div class="empty">No qualified wallet fills yet</div>`;

  // ── signal scan ──
  const sigs = data.signals || [];
  const tradeable = sigs.filter(s => s.tradeable);
  const with_sig  = sigs.filter(s => s.signal && !s.tradeable);
  document.getElementById('sig-badge').textContent =
    `${sigs.length} markets · ${tradeable.length} signal${tradeable.length!==1?'s':''} · ${sigs.filter(s=>s.skip&&s.skip.startsWith('category')).length} filtered`;
  const sig_rows = sigs.slice(0, 25).map(s => {
    const cat_c = s.category === 'esports' ? 'green' : s.category === 'tweet' ? 'blue' : 'dim';
    const sig_c = s.signal === 'UP' ? 'green' : s.signal === 'DOWN' ? 'red' : 'dim';
    const mid_c = s.last_mid != null ? (s.last_mid > 0.6 ? 'green' : s.last_mid < 0.4 ? 'red' : '') : 'dim';
    const tick_c = s.tick_age != null && s.tick_age < 60 ? 'green' : s.tick_age != null && s.tick_age < 300 ? 'yellow' : 'dim';
    return `<tr style="${s.tradeable ? 'background:#0d2e1a' : ''}">
      <td style="max-width:160px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${s.title}</td>
      <td class="${cat_c}">${s.category}</td>
      <td class="${mid_c}">${s.last_mid != null ? s.last_mid.toFixed(3) : '—'}</td>
      <td class="${tick_c}">${s.tick_age != null ? s.tick_age+'s' : '—'}</td>
      <td class="dim">${s.n_ticks}</td>
      <td class="${sig_c}" style="font-weight:${s.tradeable?'700':'400'}">${s.signal || '—'}</td>
      <td class="${s.tradeable ? 'green' : 'dim'}" style="font-size:9px">${s.tradeable ? '✅ ENTER' : (s.skip || '—')}</td>
    </tr>`;
  }).join('');
  document.getElementById('signal-table').innerHTML = sig_rows
    ? `<table><thead><tr><th>Market</th><th>Cat</th><th>Mid</th><th>Tick</th><th>N</th><th>Signal</th><th>Decision</th></tr></thead><tbody>${sig_rows}</tbody></table>`
    : '<div class="empty">No markets in scan yet</div>';

  // ── trader log ──
  const tlog = (data.logs && data.logs.trader) || [];
  const log_el = document.getElementById('trader-log');
  if (log_el) {
    const colored = tlog.map(line => {
      let c = 'var(--dim)';
      if (line.includes('PLAN ENTER') || line.includes('PEND '))   c = 'var(--green)';
      else if (line.includes('loop error') || line.includes('ERROR')) c = 'var(--red)';
      else if (line.includes('SKIP') || line.includes('RISK'))     c = 'var(--yellow)';
      else if (line.includes('EXIT') || line.includes('WIN') || line.includes('LOSS')) c = 'var(--blue)';
      else if (line.includes('scalp trader daemon'))               c = 'var(--purple)';
      return `<div style="color:${c}">${line}</div>`;
    }).join('');
    log_el.innerHTML = colored;
    log_el.scrollTop = log_el.scrollHeight;
  }

  // ── scalp plans ──
  const pl = (sc.plans || []).slice(-5).reverse();
  document.getElementById('plans-body').innerHTML = pl.length
    ? pl.map(p => {
        const conv = (p.conviction != null) ? (p.conviction*100).toFixed(0)+'%' : '—';
        const dec  = p.decision || '—';
        const dec_c = dec === 'ENTER' ? 'green' : dec === 'SKIP' ? 'dim' : 'yellow';
        return `<div style="padding:5px 0;border-bottom:1px solid #1a1e2a">
          <div style="display:flex;align-items:center;gap:8px">
            <span class="${dec_c}" style="font-weight:700">${dec}</span>
            <span style="color:var(--dim);font-size:9px">${ago(p.ts)}</span>
            ${conv !== '—' ? `<span style="margin-left:auto;color:var(--blue);font-size:10px">conv:${conv}</span>` : ''}
          </div>
          ${p.rationale ? `<div style="color:var(--dim);font-size:9px;margin-top:2px">${p.rationale}</div>` : ''}
        </div>`;
      }).join('')
    : `<div class="empty">No plans logged yet</div>`;
}

async function poll() {
  try {
    const r = await fetch('/api/live');
    const data = await r.json();
    render(data);
  } catch(e) {
    console.error('poll error', e);
  }
}

poll();
setInterval(poll, 5000);
setInterval(() => {
  const el = document.getElementById('clock');
  if (el) el.textContent = new Date().toLocaleTimeString('en-US', {hour12:false}) + ' local';
}, 1000);
</script>
</body>
</html>"""
