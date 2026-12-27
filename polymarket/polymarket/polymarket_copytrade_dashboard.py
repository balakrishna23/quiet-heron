#!/usr/bin/env python3
"""
polymarket_copytrade_dashboard.py — Lean audit dashboard for paper-trade copy agent.

Serves a single HTML page at http://localhost:7772 with:
  • Portfolio (start/realized/cash/total + drawdown)
  • Paper trades (open positions, recent buys/sells/resolves)
  • AI leaderboard top 30 with tier coloring + scores
  • Wins/Losses + WR
  • Daemons health
  • Reconcile drift + real balance (untouched)
  • Recent skip reasons (signal_rejected breakdown)
  • Config snapshot

Auto-refreshes every 5s. Single file. No deps beyond stdlib.
"""
from __future__ import annotations
import os, sys, json, time, subprocess, sqlite3
from pathlib import Path
from collections import Counter, defaultdict
from http.server import BaseHTTPRequestHandler, HTTPServer

_PORT = int(os.getenv("DASHBOARD_PORT", "7771"))
_PROJ = Path(__file__).resolve().parent.parent
_DATA = _PROJ / "data"
_LOGS = _PROJ / "logs"
# Binary trade paths (sibling agent)
_BT_ROOT_V1 = _PROJ.parent / "binarytrade"
_BT_ROOT_V2 = _PROJ.parent / "binarytrade_v2"
_BT_STATUS_V1 = _BT_ROOT_V1 / "data" / "binarytrade_status.json"
_BT_DB_V1     = _BT_ROOT_V1 / "data" / "polymarket.db"
_BT_DB_V2     = _BT_ROOT_V2 / "data" / "binarytrade_v2.db"
_BT_ANALYSIS_V2 = _BT_ROOT_V2 / "data" / "analysis_snapshot.json"


def _rj(name: str) -> dict | list:
    try:
        return json.load(open(_DATA / name))
    except Exception:
        return {}


def _read_sim() -> list[dict]:
    p = _DATA / "sim_trades.jsonl"
    if not p.exists():
        return []
    out = []
    with open(p) as f:
        for ln in f:
            try:
                out.append(json.loads(ln.strip()))
            except Exception:
                pass
    return out


def _portfolio_from_sim(sim: list[dict]) -> dict:
    start = float(os.getenv("SIM_START_BALANCE_USDC", "100.0"))
    positions: dict[str, dict] = {}
    closed: set[str] = set()
    resolved_pnl = 0.0
    sells_pnl = 0.0
    wins = losses = 0
    for r in sim:
        ev = r.get("event", "")
        tid = r.get("token_id", "")
        if not tid:
            continue
        if ev == "SIM_BUY":
            cost = float(r.get("size_usdc") or r.get("usdc_value") or 0)
            sh   = float(r.get("shares")    or r.get("size_shares") or 0)
            price = float(r.get("sim_entry") or r.get("whale_price") or r.get("price") or 0)
            positions.setdefault(tid, {
                "shares": 0, "cost": 0, "entry": price, "cid": r.get("condition_id",""),
                "market": r.get("question") or r.get("market","")[:80],
                "src":    r.get("source_wallet","")[:14],
                "ts":     r.get("ts_iso", r.get("ts","")),
            })
            positions[tid]["shares"] += sh
            positions[tid]["cost"]   += cost
        elif ev == "SIM_SELL":
            closed.add(tid)
            sells_pnl += float(r.get("pnl_usdc") or 0)
        elif ev == "SIM_RESOLVE":
            closed.add(tid)
            resolved_pnl += float(r.get("pnl_usdc") or 0)
            if r.get("won"): wins += 1
            else: losses += 1

    open_positions = {tid: p for tid, p in positions.items() if tid not in closed and p["shares"] > 0}
    deployed = sum(p["cost"] for p in open_positions.values())
    total_pnl = resolved_pnl + sells_pnl
    cash = start + total_pnl - deployed
    total = start + total_pnl

    return {
        "start": start,
        "deployed": deployed,
        "cash": cash,
        "realized_pnl": total_pnl,
        "total": total,
        "drawdown_pct": -total_pnl / start * 100 if total_pnl < 0 else 0,
        "open_count": len(open_positions),
        "open_positions": open_positions,
        "wins": wins,
        "losses": losses,
        "wr": wins / (wins+losses) if (wins+losses) else 0,
    }


def _daemons() -> list[dict]:
    try:
        r = subprocess.run(["ps", "axo", "pid,etime,rss,comm,args"],
                           capture_output=True, text=True, timeout=3)
    except Exception:
        return []
    out = []
    for ln in r.stdout.splitlines():
        if "polymarket_copytrade_" not in ln and "paisal_" not in ln:
            continue
        parts = ln.split(None, 4)
        if len(parts) < 5:
            continue
        pid, etime, rss, _, args = parts
        # Extract script name
        py = ""
        for tok in args.split():
            if tok.endswith(".py"):
                py = tok.split("/")[-1]
                break
        if not py:
            continue
        out.append({"pid": pid, "etime": etime, "rss_kb": rss, "name": py})
    return out


def _signal_rejected_breakdown() -> list[tuple]:
    """Top reject reasons from events.db last 1h."""
    p = _DATA / "events.db"
    if not p.exists():
        return []
    try:
        c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=5).cursor()
        c.execute("""
            SELECT payload_json FROM events
            WHERE type='signal_rejected' AND ts >= ?
        """, (time.time() - 3600,))
        cnt: Counter = Counter()
        for (pj,) in c.fetchall():
            try:
                p2 = json.loads(pj)
                reason = (p2.get("reason") or "").split(":")[0]
                cnt[reason] += 1
            except Exception:
                pass
        return cnt.most_common(15)
    except Exception:
        return []


def _config() -> dict:
    keys = ["DRY_RUN", "SIM_START_BALANCE_USDC", "POLY_SIZE_PCT", "MAX_TRADE_PCT",
            "MAX_MARKET_PCT", "MAX_WALLET_PCT", "MAX_CATEGORY_PCT",
            "MAX_RESOLVE_SECS", "MIN_RESOLVE_SECS", "MIN_POLY_PRICE",
            "MAX_COPY_ENTRY_PRICE", "TOP_N_WALLETS", "AI_LEADERBOARD_ENABLED",
            "BANDIT_PHASE", "ML_SCORE_INTERVAL_SEC", "ML_SKIP_MM", "ML_SKIP_SYBIL",
            "STOP_LOSS_THRESHOLD", "PROFIT_TAKE_THRESHOLD",
            "MAX_DRAWDOWN_24H_PCT", "MAX_DRAWDOWN_7D_PCT"]
    env_path = os.path.expanduser("~/.config/paisal/agents.env")
    out = {}
    try:
        for ln in open(env_path):
            ln = ln.strip()
            if not ln or ln.startswith("#") or "=" not in ln:
                continue
            k, _, v = ln.partition("=")
            if k.strip() in keys:
                out[k.strip()] = v.strip()
    except Exception:
        pass
    return out


def _binary_v1_state() -> dict:
    """Read binarytrade v1 status + recent trades."""
    out: dict = {"present": False, "status": {}, "recent_trades": [], "open_positions": []}
    if not _BT_STATUS_V1.exists():
        return out
    try:
        out["status"] = json.load(open(_BT_STATUS_V1))
        out["present"] = True
    except Exception:
        return out
    # Recent trades from db
    if _BT_DB_V1.exists():
        try:
            c = sqlite3.connect(f"file:{_BT_DB_V1}?mode=ro", uri=True, timeout=3).cursor()
            c.execute("PRAGMA table_info(trades)")
            cols = [r[1] for r in c.fetchall()]
            c.execute("SELECT * FROM trades ORDER BY ts DESC LIMIT 10")
            for row in c.fetchall():
                out["recent_trades"].append(dict(zip(cols, row)))
            # Open positions
            c.execute("SELECT * FROM open_positions LIMIT 20")
            op_cols = [d[0] for d in c.description]
            for row in c.fetchall():
                out["open_positions"].append(dict(zip(op_cols, row)))
        except Exception:
            pass
    return out


def _binary_v2_state() -> dict:
    """Read binarytrade v2: recent decisions/outcomes from db + analysis snapshot."""
    out: dict = {"present": False, "recent": [], "stats": {}, "model": {}}
    if not _BT_DB_V2.exists():
        return out
    out["present"] = True
    try:
        c = sqlite3.connect(f"file:{_BT_DB_V2}?mode=ro", uri=True, timeout=3).cursor()
        # Recent trades (non-histback)
        c.execute("""
            SELECT ts, asset, tf, direction, entry_price, size_usd, status, model_version
            FROM trades
            WHERE model_version != 'histback'
            ORDER BY ts DESC LIMIT 10
        """)
        out["recent"] = [dict(zip(
            ["ts","asset","tf","direction","entry","size","status","model"], r
        )) for r in c.fetchall()]
        # Stats
        c.execute("""
            SELECT
              COUNT(*) AS total,
              SUM(CASE WHEN status='WIN' THEN 1 ELSE 0 END) AS wins,
              SUM(CASE WHEN status='LOSS' THEN 1 ELSE 0 END) AS losses,
              SUM(CASE WHEN status IN ('OPEN','PENDING') THEN 1 ELSE 0 END) AS open_n
            FROM trades WHERE model_version != 'histback'
        """)
        row = c.fetchone()
        if row:
            total, wins, losses, open_n = row
            out["stats"] = {
                "total": total or 0, "wins": wins or 0,
                "losses": losses or 0, "open": open_n or 0,
                "wr": (wins / (wins+losses) * 100) if (wins and (wins+losses)) else 0
            }
        # Outcomes pnl
        c.execute("PRAGMA table_info(outcomes)")
        oc = [r[1] for r in c.fetchall()]
        if "pnl_usd" in oc:
            c.execute("SELECT SUM(pnl_usd) FROM outcomes WHERE pnl_usd IS NOT NULL")
            v = c.fetchone()
            out["stats"]["pnl_usd"] = float(v[0] or 0) if v else 0
    except Exception:
        pass
    # Analysis snapshot
    if _BT_ANALYSIS_V2.exists():
        try:
            d = json.load(open(_BT_ANALYSIS_V2))
            out["model"] = {
                "generated_at": d.get("generated_at"),
                "top_features": sorted(
                    (d.get("feature_importances", {}).get("global", {}).items()),
                    key=lambda kv: -kv[1],
                )[:6],
            }
        except Exception:
            pass
    return out


def _tier(rank: int) -> str:
    if rank <= 5:  return "T1"
    if rank <= 15: return "T2"
    return "T3"


def _tier_color(rank: int) -> str:
    if rank <= 5:  return "#16a34a"   # green
    if rank <= 15: return "#eab308"   # yellow
    return "#94a3b8"                   # gray


def render_html() -> str:
    sim = _read_sim()
    pf = _portfolio_from_sim(sim)
    leader = _rj("ai_leaderboard.json")
    daemons = _daemons()
    rejects = _signal_rejected_breakdown()
    reconcile = _rj("reconcile_report.json")
    cfg = _config()
    bt_v1 = _binary_v1_state()
    bt_v2 = _binary_v2_state()
    analyzer = _rj("self_analyzer_report.json")
    bayes_opt = _rj("ml_optimized_gates.json")

    # Sort recent sim activity (last 15)
    recent = sim[-15:][::-1]

    # ── Daemon role descriptions (used in pipeline tab) ─────────────
    _daemon_roles = {
        "polymarket_copytrade_main.py":              "signal validation + paper trades",
        "polymarket_copytrade_chain_ingest.py":      "Polygon WS → trades.db",
        "polymarket_copytrade_ml_scorer.py":         "feature engine + XGBoost → ai_leaderboard.json",
        "polymarket_copytrade_self_analyzer.py":     "30min recursive learning + auto-bans",
        "polymarket_copytrade_streaming_scorer.py":  "online learner (River HoeffdingAdaptiveTree)",
        "polymarket_copytrade_reconcile.py":         "real-wallet ↔ internal-state audit",
        "polymarket_copytrade_ab_shadow.py":         "3 parallel paper strategies (LIVE/TIGHTER/LOOSER)",
        "polymarket_copytrade_chain_watcher.py":     "trade-time MM signal blocker",
        "polymarket_copytrade_calibrator.py":        "isotonic calibration",
        "polymarket_copytrade_reflection.py":        "LLM post-mortem reflection",
        "polymarket_copytrade_regime.py":            "market regime detection",
        "polymarket_copytrade_anomaly.py":           "anomaly detector",
        "polymarket_copytrade_market_scout.py":      "new market discovery",
        "polymarket_copytrade_profiler.py":          "wallet archetype profiling",
        "polymarket_copytrade_leaderboard_judge.py": "LLM leaderboard judge",
        "polymarket_copytrade_reject_miner.py":      "reject-class learning",
        "polymarket_copytrade_watchdog.py":          "process supervisor",
        "polymarket_copytrade_gate_controller.py":   "gate auto-tuner",
        "polymarket_copytrade_dashboard.py":         "this dashboard",
        "polymarket_copytrade_whale_discovery.py":   "new whale discovery",
    }
    daemon_pipe_rows = "".join(
        f'<tr><td>{d["name"]}</td><td>{d["pid"]}</td><td>{d["etime"]}</td>'
        f'<td>{(int(d["rss_kb"]) / 1024 if d["rss_kb"].isdigit() else 0):.0f} MB</td>'
        f'<td>{_daemon_roles.get(d["name"], "?")}</td></tr>'
        for d in daemons
    )

    # ── Pipeline tab stats ──────────────────────────────────────────
    mm_bl = _rj("mm_blacklist.json")
    analyzer_bl = _rj("analyzer_blacklists.json")
    leader_stats = leader.get("_stats", {}) if isinstance(leader, dict) else {}
    pipe = {
        "trades_loaded":   leader_stats.get("trades_loaded", "?"),
        "wallets_total":   leader_stats.get("wallets_featured", "?"),
        "wallets_labeled": leader_stats.get("wallets_with_labels", "?"),
        "mm_banned":       len(mm_bl.get("mm", [])) if isinstance(mm_bl, dict) else 0,
        "sybil_banned":    len(mm_bl.get("sybil", [])) if isinstance(mm_bl, dict) else 0,
        "ml_qualified":    leader_stats.get("qualified", "?"),
        "ml_ranked":       len(leader.get("ranked", [])) if isinstance(leader, dict) else 0,
        "analyzer_banned": len(analyzer_bl.get("wallets", [])) if isinstance(analyzer_bl, dict) else 0,
        "banned_cats":     ", ".join(analyzer_bl.get("categories", [])) if isinstance(analyzer_bl, dict) else "",
        "banned_bands":    ", ".join(analyzer_bl.get("bands", [])) if isinstance(analyzer_bl, dict) else "",
        "open_count":      pf["open_count"],
        "resolved":        pf["wins"] + pf["losses"],
        "wins":            pf["wins"],
        "losses":          pf["losses"],
        "last_event_ts":   (recent[0].get("ts_iso", "")[-8:].split(".")[0] if recent else "?"),
        "last_event_type": recent[0].get("event", "") if recent else "?",
    }

    # Open positions list
    opens = sorted(pf["open_positions"].items(),
                   key=lambda kv: -kv[1]["cost"])[:15]

    rank_rows = ""
    for i, r in enumerate(leader.get("ranked", [])[:30], 1):
        color = _tier_color(i)
        tier  = _tier(i)
        ml = r.get("ml_score", 0)
        pred = r.get("predicted_pnl_pct", 0)
        bn = r.get("backtest_n", 0)
        bwr = r.get("backtest_wr", 0)
        arch = r.get("archetype_label", "")
        mm = r.get("mm_flag", 0)
        spread_bet = r.get("spread_bet_pct", 0)
        real_cp = r.get("real_copies", 0)
        real_pnl = r.get("real_pnl_usdc", 0)
        active = r.get("recent_trades_active", "?")
        age_h = r.get("last_trade_age_h", "?")
        try:
            age_str = f"{float(age_h):.0f}h" if age_h != "?" else "?"
        except (TypeError, ValueError):
            age_str = "?"
        rank_rows += (
            f'<tr style="border-left: 3px solid {color}">'
            f'<td>{i}</td>'
            f'<td><b>{tier}</b></td>'
            f'<td style="font-family:monospace">{r["addr"][:14]}</td>'
            f'<td>{ml:+.3f}</td>'
            f'<td>{pred*100:+.2f}%</td>'
            f'<td>{bn}@{bwr*100:.0f}%</td>'
            f'<td>{active}</td>'
            f'<td>{age_str}</td>'
            f'<td>{arch[:14]}</td>'
            f'<td>{"⚠" if mm else "✓"}</td>'
            f'<td>{real_cp}</td>'
            f'<td>${real_pnl:+.2f}</td>'
            '</tr>'
        )

    pos_rows = ""
    for tid, p in opens:
        pos_rows += (
            f'<tr><td style="font-family:monospace">{tid[:14]}</td>'
            f'<td>{p["entry"]:.3f}</td>'
            f'<td>{p["shares"]:.2f}</td>'
            f'<td>${p["cost"]:.2f}</td>'
            f'<td style="font-family:monospace">{p["src"]}</td>'
            f'<td>{p["market"][:50]}</td></tr>'
        )

    activity_rows = ""
    for r in recent:
        ev = r.get("event", "")
        ts = (r.get("ts_iso", "") or "")[-8:].split(".")[0] if "T" in str(r.get("ts_iso","")) else ""
        token = r.get("token_id","")[:12]
        cost = r.get("size_usdc") or r.get("usdc_value") or r.get("payout_usdc") or 0
        pnl = r.get("pnl_usdc")
        emoji = {"SIM_BUY":"🟦","SIM_SELL":"🟧","SIM_RESOLVE":("🟢" if r.get("won") else "🔴"),
                 "SIM_CANCEL":"❌","SIM_BUY_META":"🔹","SIM_SELL_META":"🔹"}.get(ev,"·")
        pnl_str = f" pnl=${float(pnl):+.2f}" if pnl is not None else ""
        activity_rows += (
            f'<tr><td>{ts}</td><td>{emoji} {ev}</td>'
            f'<td style="font-family:monospace">{token}</td>'
            f'<td>${float(cost):.2f}</td>'
            f'<td>{pnl_str}</td></tr>'
        )

    daemon_rows = ""
    for d in daemons:
        rss_mb = int(d["rss_kb"]) / 1024 if d["rss_kb"].isdigit() else 0
        daemon_rows += f'<tr><td>{d["name"]}</td><td>{d["pid"]}</td><td>{d["etime"]}</td><td>{rss_mb:.0f} MB</td></tr>'

    reject_rows = "".join(
        f'<tr><td>{reason or "(empty)"}</td><td style="text-align:right">{n}</td></tr>'
        for reason, n in rejects
    )

    cfg_rows = "".join(
        f'<tr><td style="font-family:monospace">{k}</td><td style="font-family:monospace">{v}</td></tr>'
        for k, v in sorted(cfg.items())
    )

    pnl_color = "#16a34a" if pf["realized_pnl"] >= 0 else "#dc2626"
    pnl_sign = "+" if pf["realized_pnl"] >= 0 else ""

    return f"""<!DOCTYPE html>
<html>
<head>
<title>Paisal Copy-Trade — Paper Audit</title>
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<style>
body {{ font-family: -apple-system, monospace; padding: 18px; background:#0f172a; color:#e2e8f0; margin:0 }}
h1 {{ margin: 0; font-size: 22px; }}
h2 {{ font-size: 14px; margin: 20px 0 6px 0; color:#94a3b8; text-transform:uppercase; letter-spacing:1px; border-bottom: 1px solid #334155; padding-bottom:4px }}
.kpi-row {{ display: flex; gap: 12px; margin: 12px 0; flex-wrap: wrap }}
.kpi {{ background:#1e293b; padding:12px 18px; border-radius:8px; min-width: 140px }}
.kpi .label {{ font-size: 11px; color:#94a3b8; text-transform:uppercase }}
.kpi .val {{ font-size: 24px; font-weight: bold; margin-top: 4px }}
table {{ width: 100%; border-collapse: collapse; font-size: 12px; margin-top:4px }}
th, td {{ padding: 5px 8px; text-align: left }}
th {{ background:#1e293b; color:#94a3b8; font-weight: 600; text-transform:uppercase; font-size:10px; letter-spacing:.5px }}
tr {{ border-bottom: 1px solid #1e293b }}
tr:hover {{ background:#1e293b }}
.col-2 {{ display: grid; grid-template-columns: 1fr 1fr; gap: 24px; }}
.col-3 {{ display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 24px; }}
.banner-warn {{ background:#fbbf24; color:#000; padding: 8px 12px; border-radius:6px; margin: 8px 0; font-size:12px }}
.banner-ok {{ background:#16a34a; color:#fff; padding: 8px 12px; border-radius:6px; margin: 8px 0; font-size:12px }}
small {{ color:#64748b; font-size:10px }}

/* === Tab nav === */
.tab-nav {{ display:flex; gap:4px; margin:14px 0 18px 0; border-bottom:2px solid #334155 }}
.tab-btn {{ background:#1e293b; color:#94a3b8; border:none; padding:10px 18px; cursor:pointer; font-size:13px; font-weight:600; border-radius:6px 6px 0 0; transition:all .15s }}
.tab-btn:hover {{ background:#334155; color:#e2e8f0 }}
.tab-btn.active {{ background:#3b82f6; color:#fff }}
.tab-pane {{ display:none }}
.tab-pane.active {{ display:block }}

/* === Pipeline tab === */
.pipe-flow {{ display:flex; flex-direction:column; gap:14px; margin-top:18px }}
.pipe-row {{ display:flex; align-items:center; gap:10px; justify-content:center; flex-wrap:wrap }}
.pipe-stage {{ background:#1e293b; border:2px solid #334155; border-radius:10px; padding:14px 18px; min-width:170px; cursor:pointer; transition:all .2s; position:relative }}
.pipe-stage:hover {{ border-color:#3b82f6; transform:translateY(-2px) }}
.pipe-stage.live {{ border-color:#16a34a; box-shadow:0 0 12px rgba(22,163,74,.4); animation:pulse 2s ease-in-out infinite }}
.pipe-stage.warn {{ border-color:#fbbf24 }}
.pipe-stage.err  {{ border-color:#dc2626 }}
.pipe-stage .stage-label {{ font-size:10px; color:#94a3b8; text-transform:uppercase; letter-spacing:.8px; margin-bottom:4px }}
.pipe-stage .stage-val   {{ font-size:20px; font-weight:bold; color:#e2e8f0 }}
.pipe-stage .stage-sub   {{ font-size:10px; color:#64748b; margin-top:3px }}
.pipe-arrow {{ font-size:22px; color:#64748b; user-select:none }}
@keyframes pulse {{ 0%,100% {{ opacity:1 }} 50% {{ opacity:.65 }} }}
.pipe-legend {{ background:#1e293b; padding:14px; border-radius:8px; margin-top:18px; font-size:11px; line-height:1.7 }}
.pipe-legend code {{ background:#0f172a; padding:2px 6px; border-radius:3px; color:#fbbf24 }}
.pipe-ticker {{ background:#0f172a; border:1px solid #334155; border-radius:6px; padding:10px 14px; margin-top:14px; font-family:monospace; font-size:11px; height:110px; overflow-y:auto }}
.pipe-ticker .row {{ padding:2px 0; border-bottom:1px dotted #1e293b }}
</style>
<script>
function showTab(id) {{
  document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('tab-' + id).classList.add('active');
  document.getElementById('btn-' + id).classList.add('active');
  try {{ localStorage.setItem('paisal_tab', id); }} catch (e) {{}}
}}
document.addEventListener('DOMContentLoaded', () => {{
  let saved = 'overview';
  try {{ saved = localStorage.getItem('paisal_tab') || 'overview'; }} catch (e) {{}}
  if (document.getElementById('tab-' + saved)) showTab(saved);
}});
</script>
</head>
<body>
<h1>Paisal Copy-Trade · Paper Audit
  <small style="margin-left:14px">{time.strftime("%Y-%m-%d %H:%M:%S")}</small>
  <small style="margin-left:8px">↻ auto-refresh 5s</small>
</h1>

{"<div class='banner-warn'>⚠️ DRY_RUN paper mode active — no real money at risk</div>" if cfg.get("DRY_RUN") == "1" else "<div class='banner-warn' style='background:#dc2626;color:#fff'>🔴 LIVE MODE — real orders being placed</div>"}

<div class="tab-nav">
  <button id="btn-overview" class="tab-btn active" onclick="showTab('overview')">📊 Overview</button>
  <button id="btn-pipeline" class="tab-btn" onclick="showTab('pipeline')">⚙️ Pipeline · How it works</button>
</div>

<div id="tab-overview" class="tab-pane active">

<div class="kpi-row">
  <div class="kpi"><div class="label">Portfolio</div><div class="val">${pf["total"]:.2f}</div><small>start ${pf["start"]:.2f}</small></div>
  <div class="kpi"><div class="label">Realized PnL</div><div class="val" style="color:{pnl_color}">{pnl_sign}${pf["realized_pnl"]:.2f}</div></div>
  <div class="kpi"><div class="label">Cash</div><div class="val">${pf["cash"]:.2f}</div></div>
  <div class="kpi"><div class="label">Deployed</div><div class="val">${pf["deployed"]:.2f}</div><small>{pf["open_count"]} open</small></div>
  <div class="kpi"><div class="label">Win Rate</div><div class="val">{pf["wr"]*100:.0f}%</div><small>{pf["wins"]}W / {pf["losses"]}L</small></div>
  <div class="kpi"><div class="label">Drawdown</div><div class="val" style="color:{pnl_color}">{pf["drawdown_pct"]:.1f}%</div></div>
</div>

<div class="col-2">
<div>
  <h2>AI Leaderboard · Top 30 (tier-based sizing)</h2>
  <table>
    <tr><th>#</th><th>T</th><th>Wallet</th><th>ML</th><th>Pred PnL</th><th>Backtest</th><th>Act 12h</th><th>Last</th><th>Archetype</th><th>Non-MM</th><th>Real#</th><th>Real PnL</th></tr>
    {rank_rows or '<tr><td colspan="11">(no leaderboard yet)</td></tr>'}
  </table>
  <small>T1 (rank 1-5) → 1.0× size · T2 (6-15) → 0.75× · T3 (16-30) → 0.50×</small>
</div>
<div>
  <h2>Open Paper Positions ({pf["open_count"]})</h2>
  <table>
    <tr><th>Token</th><th>Entry</th><th>Shares</th><th>Cost</th><th>Source</th><th>Market</th></tr>
    {pos_rows or '<tr><td colspan="6">(no open positions)</td></tr>'}
  </table>

  <h2>Recent Sim Activity (last 15)</h2>
  <table>
    <tr><th>Time</th><th>Event</th><th>Token</th><th>$</th><th>PnL</th></tr>
    {activity_rows or '<tr><td colspan="5">(no activity yet)</td></tr>'}
  </table>
</div>
</div>

<div class="col-3">
<div>
  <h2>Daemons</h2>
  <table>
    <tr><th>Process</th><th>PID</th><th>Uptime</th><th>RSS</th></tr>
    {daemon_rows or '<tr><td colspan="4">(none running)</td></tr>'}
  </table>
</div>
<div>
  <h2>Signal Rejects (last 1h)</h2>
  <table>
    <tr><th>Reason</th><th style="text-align:right">Count</th></tr>
    {reject_rows or '<tr><td colspan="2">(none)</td></tr>'}
  </table>
</div>
<div>
  <h2>Reconcile (Real Account)</h2>
  <table>
    <tr><th>Field</th><th>Value</th></tr>
    <tr><td>Real balance</td><td>${reconcile.get("balance_usdc", "?")}</td></tr>
    <tr><td>CLOB open</td><td>{reconcile.get("clob_open_count", "?")}</td></tr>
    <tr><td>Internal open</td><td>{reconcile.get("internal_open_count", "?")}</td></tr>
    <tr><td>Phantom</td><td>{len(reconcile.get("phantom_internal", []))}</td></tr>
    <tr><td>Missing</td><td>{len(reconcile.get("missing_internal", []))}</td></tr>
    <tr><td>Generated</td><td>{reconcile.get("generated_at", "?")[:19]}</td></tr>
  </table>
</div>
</div>

<h2>Self-Analyzer (hourly recursive ML learning)</h2>
{"<div class='banner-warn'>no cycles yet</div>" if not analyzer else f'''
<div class="kpi-row">
  <div class="kpi"><div class="label">Cycle PnL</div><div class="val" style="color:{"#16a34a" if analyzer["cycle"]["cycle_pnl"]>=0 else "#dc2626"}">${analyzer["cycle"]["cycle_pnl"]:+.2f}</div><small>{analyzer["cycle"]["n_resolved"]} resolved this cycle</small></div>
  <div class="kpi"><div class="label">Cycle WR</div><div class="val">{analyzer["cycle"]["cycle_wr"]*100:.0f}%</div><small>{analyzer["cycle"]["n_wins"]}W / {analyzer["cycle"]["n_losses"]}L</small></div>
  <div class="kpi"><div class="label">Lifetime PnL</div><div class="val" style="color:{"#16a34a" if analyzer["lifetime"]["lifetime_pnl"]>=0 else "#dc2626"}">${analyzer["lifetime"]["lifetime_pnl"]:+.2f}</div><small>{analyzer["lifetime"]["n_resolved"]} total resolved</small></div>
  <div class="kpi"><div class="label">Drift</div><div class="val" style="font-size:14px">{analyzer["drift"]}</div><small>cycle vs lifetime WR</small></div>
  <div class="kpi"><div class="label">CQL States</div><div class="val">{analyzer["cql_states_explored"]}</div><small>exit Q-table coverage</small></div>
</div>
<div class="col-2">
<div>
  <h3 style="margin:8px 0;font-size:13px;color:#94a3b8">Bandit arm stats</h3>
  <table>
    <tr><th>Arm</th><th>Pulls</th><th>Avg reward</th></tr>
    {"".join(f"<tr><td>{a}</td><td>{s.get('pulls',0)}</td><td>${s.get('avg_reward',0):+.4f}</td></tr>" for a,s in analyzer.get("bandit_stats",{}).items())}
  </table>
</div>
<div>
  <h3 style="margin:8px 0;font-size:13px;color:#94a3b8">Recommendations</h3>
  {"<small>(none this cycle)</small>" if not analyzer.get("recommendations") else "".join(f"<div style='padding:6px;background:#1e293b;margin-bottom:4px;font-size:11px'><b>{r['param']}</b> → {r['direction']}<br><small>{r['reason']}</small></div>" for r in analyzer["recommendations"])}
  <h3 style="margin:12px 0 6px 0;font-size:13px;color:#94a3b8">Top winners / losers (last cycle)</h3>
  <table style="font-size:11px">
    <tr><th>Winners</th><th>$</th><th>Losers</th><th>$</th></tr>
    {"".join(f"<tr><td style='font-family:monospace'>{w.get('addr','')[:14]}</td><td>${w.get('pnl',0):+.2f}</td><td style='font-family:monospace'>{l.get('addr','')[:14]}</td><td>${l.get('pnl',0):+.2f}</td></tr>" for w,l in zip(analyzer.get("top_winners",[])[:5], analyzer.get("top_losers",[])[:5]))}
  </table>
</div>
</div>
<small style="display:block;margin-top:6px">last cycle: {analyzer.get("generated_at","?")[:19]} · interval {analyzer.get("interval_sec",3600)}s</small>'''}

{"<h2>Bayesian Gate Optimizer</h2>" if bayes_opt else ""}
{f'''<table>
<tr><th>Param</th><th>Current</th><th>Optimal</th></tr>
{"".join(f"<tr><td>{k}</td><td>{bayes_opt['current_defaults'].get(k,'?')}</td><td>{v:.4f}</td></tr>" for k,v in bayes_opt.get("best_params",{}).items())}
</table>
<small>obj={bayes_opt.get("objective","?")} value={bayes_opt.get("best_value","?"):.4f}  · backtest: PnL=${bayes_opt.get("best_backtest",{}).get("pnl",0):+.2f} on {bayes_opt.get("best_backtest",{}).get("n_trades",0)} trades</small>''' if bayes_opt else ""}

<h2>Binary Trade · BTC/ETH Up-Down</h2>
<div class="col-2">
<div>
  <h3 style="margin:8px 0;font-size:13px;color:#94a3b8">v1 (live agent)</h3>
  {"<div class='banner-warn'>not running</div>" if not bt_v1["present"] else f'''
  <div class="kpi-row">
    <div class="kpi"><div class="label">Balance</div><div class="val">${bt_v1["status"]["stats"]["balance_usdc"]:.2f}</div></div>
    <div class="kpi"><div class="label">Realized PnL</div><div class="val" style="color:{"#16a34a" if bt_v1["status"]["stats"]["realized_pnl"] >= 0 else "#dc2626"}">${bt_v1["status"]["stats"]["realized_pnl"]:+.2f}</div></div>
    <div class="kpi"><div class="label">WR</div><div class="val">{bt_v1["status"]["stats"]["wr"]:.0f}%</div><small>{bt_v1["status"]["stats"]["wins"]}W / {bt_v1["status"]["stats"]["losses"]}L</small></div>
    <div class="kpi"><div class="label">Phase</div><div class="val" style="font-size:14px">{bt_v1["status"]["phase"]}</div><small>cycle #{bt_v1["status"]["cycle"]}</small></div>
  </div>
  <small>{bt_v1["status"]["stats"].get("last_proba_summary","")}  ·  open {bt_v1["status"]["stats"]["open_positions"]}  ·  consec_losses {bt_v1["status"]["stats"]["consecutive_losses"]}</small>
  <table style="margin-top:8px">
    <tr><th>Time</th><th>Asset</th><th>TF</th><th>Dir</th><th>Status</th><th>PnL</th></tr>
    {"".join(f"<tr><td>{time.strftime('%H:%M:%S', time.gmtime(t.get('ts', 0)))}</td><td>{t.get('asset','?')}</td><td>{t.get('tf','?')}</td><td>{t.get('direction','?')}</td><td>{t.get('status','?')}</td><td>{t.get('pnl_usd','-') if t.get('pnl_usd') is not None else '-'}</td></tr>" for t in bt_v1["recent_trades"][:8])}
  </table>'''}
</div>
<div>
  <h3 style="margin:8px 0;font-size:13px;color:#94a3b8">v2 (paper / newer)</h3>
  {"<div class='banner-warn'>not running</div>" if not bt_v2["present"] else f'''
  <div class="kpi-row">
    <div class="kpi"><div class="label">Trades</div><div class="val">{bt_v2["stats"].get("total", 0)}</div><small>non-histback</small></div>
    <div class="kpi"><div class="label">WR</div><div class="val">{bt_v2["stats"].get("wr", 0):.0f}%</div><small>{bt_v2["stats"].get("wins",0)}W / {bt_v2["stats"].get("losses",0)}L</small></div>
    <div class="kpi"><div class="label">Open</div><div class="val">{bt_v2["stats"].get("open", 0)}</div></div>
    <div class="kpi"><div class="label">PnL</div><div class="val" style="color:{"#16a34a" if bt_v2["stats"].get("pnl_usd", 0) >= 0 else "#dc2626"}">${bt_v2["stats"].get("pnl_usd", 0):+.2f}</div></div>
  </div>
  <table style="margin-top:8px">
    <tr><th>Time</th><th>Asset</th><th>TF</th><th>Dir</th><th>Entry</th><th>Size</th><th>Status</th></tr>
    {"".join(f"<tr><td>{time.strftime('%H:%M:%S', time.gmtime(t['ts']))}</td><td>{t['asset']}</td><td>{t['tf']}</td><td>{t['direction']}</td><td>{t.get('entry', 0):.4f}</td><td>${t.get('size', 0):.2f}</td><td>{t.get('status','?')}</td></tr>" for t in bt_v2["recent"][:8]) or "<tr><td colspan='7'>(no recent non-histback trades)</td></tr>"}
  </table>
  {f'<small style="display:block;margin-top:8px"><b>Top model features:</b> {", ".join(f"{k}={v:.3f}" for k,v in bt_v2["model"].get("top_features", []))}</small>' if bt_v2["model"].get("top_features") else ""}'''}
</div>
</div>

<h2>Config Snapshot</h2>
<table>
  <tr><th>Key</th><th>Value</th></tr>
  {cfg_rows}
</table>

</div><!-- /tab-overview -->

<div id="tab-pipeline" class="tab-pane">
  <h2 style="margin-top:8px">Live Pipeline · Click any stage to learn more</h2>
  <small>Watched-wallet trade flow from on-chain event → ML scoring → signal validation → paper fill → resolution. Auto-refreshes every 5s.</small>

  <div class="pipe-flow">
    <!-- Row 1: Chain ingest → Trades DB -->
    <div class="pipe-row">
      <div class="pipe-stage live" title="Polygon WebSocket subscribed to OrderFilled events. MM/Sybil filter applied at ingest.">
        <div class="stage-label">① Chain Ingest</div>
        <div class="stage-val">🟢 Live</div>
        <div class="stage-sub">Polygon WS · OrderFilled</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" title="SQLite trades.db rolling 14d window. Source of truth for wallet behavior.">
        <div class="stage-label">② Trades DB</div>
        <div class="stage-val">{pipe["trades_loaded"]:,}</div>
        <div class="stage-sub">events · 14d window</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage warn" title="MM + Sybil wallets dropped at ingest. 38K+ filtered.">
        <div class="stage-label">③ MM/Sybil Filter</div>
        <div class="stage-val">{pipe["mm_banned"] + pipe["sybil_banned"]:,}</div>
        <div class="stage-sub">MM:{pipe["mm_banned"]:,} · Sybil:{pipe["sybil_banned"]:,}</div>
      </div>
    </div>

    <!-- Row 2: ML scorer pipeline -->
    <div class="pipe-row">
      <div class="pipe-stage" title="All wallets with sufficient trade history featurized: archetype, MM-flags, own-PnL features.">
        <div class="stage-label">④ Featurized</div>
        <div class="stage-val">{pipe["wallets_total"]:,}</div>
        <div class="stage-sub">wallets in scope</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" title="Wallets with resolved positions in resolved_markets.json. Labels for XGBoost.">
        <div class="stage-label">⑤ Labeled</div>
        <div class="stage-val">{pipe["wallets_labeled"]:,}</div>
        <div class="stage-sub">with resolved trades</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage live" title="Path A (own_pnl>$5, own_wr>55%, own_n>=3) OR Path B (backtest edge) OR Path C (real copy wins).">
        <div class="stage-label">⑥ ML Qualified</div>
        <div class="stage-val">{pipe["ml_qualified"]}</div>
        <div class="stage-sub">Path A/B/C pass</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" title="Top N written to ai_leaderboard.json. Tier sizing applied (T1 1.0× / T2 0.75× / T3 0.5×).">
        <div class="stage-label">⑦ Ranked</div>
        <div class="stage-val">{pipe["ml_ranked"]}</div>
        <div class="stage-sub">→ ai_leaderboard.json</div>
      </div>
    </div>

    <!-- Row 3: Live trade flow -->
    <div class="pipe-row">
      <div class="pipe-stage err" title="Wallets auto-banned after a losing copy resolution (BLACKLIST_MIN_COPIES=1, PNL_MAX=-1).">
        <div class="stage-label">⑧ Analyzer Bans</div>
        <div class="stage-val">{pipe["analyzer_banned"]}</div>
        <div class="stage-sub">post-loss exclusions</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" title="Validate buy signal: entry price gate, spread gate, RT MM detector, MM blacklist, ranked check, p10 quantile veto, category/band/archetype ban.">
        <div class="stage-label">⑨ Validate Signal</div>
        <div class="stage-val">⛔↔✓</div>
        <div class="stage-sub">11 gates · see rejects</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage {"live" if pipe["open_count"] > 0 else ""}" title="DRY_RUN=1: sim journal SIM_BUY append. Live mode: CLOB GTC limit order.">
        <div class="stage-label">⑩ Paper Buy</div>
        <div class="stage-val">{pipe["open_count"]}</div>
        <div class="stage-sub">open positions</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage {("live" if pipe["wins"] > 0 else "err") if pipe["resolved"] > 0 else ""}" title="Market resolves on-chain. Cron-style harvester walks resolved_markets.json daily.">
        <div class="stage-label">⑪ Resolve</div>
        <div class="stage-val">{pipe["wins"]}W / {pipe["losses"]}L</div>
        <div class="stage-sub">{pipe["resolved"]} resolved</div>
      </div>
    </div>

    <!-- Row 4: Feedback loop -->
    <div class="pipe-row" style="margin-top:10px">
      <div class="pipe-stage" style="background:#1e293b;border-style:dashed" title="Self-analyzer cycle (30min): reads sim_trades.jsonl outcomes, applies BLACKLIST rules, emits cycle_for_claude.json + analyzer_blacklists.json. Feeds back into stage ⑧.">
        <div class="stage-label">⑫ Self-Analyzer Feedback Loop</div>
        <div class="stage-val">↺ 30min</div>
        <div class="stage-sub">{pipe["last_event_type"]} @ {pipe["last_event_ts"]}</div>
      </div>
    </div>
  </div>

  <div class="pipe-legend">
    <b style="color:#3b82f6">Stage detail:</b><br>
    <b>① Chain Ingest</b> — <code>polymarket_copytrade_chain_ingest.py</code>. WebSocket subscribed to Polygon CTF Exchange OrderFilled events. Decodes BUY/SELL maker+taker, hot-reloads MM blacklist.<br>
    <b>② Trades DB</b> — <code>data/trades.db</code> SQLite, 14d rolling, retention {cfg.get("TRADES_RETENTION_HOURS","96")}h.<br>
    <b>③ MM/Sybil Filter</b> — <code>data/mm_blacklist.json</code>. Built each ML cycle from spread_bet_pct, hedge_quick_pct, maker_ratio, coordination clusters.<br>
    <b>④–⑦ ML Scorer</b> — <code>polymarket_copytrade_ml_scorer.py</code>. Every {cfg.get("ML_SCORE_INTERVAL_SEC","180")}s: load trades, compute features, train XGBoost regressor + KMeans archetypes + IsolationForest, backtest replay, filter Path A (own_n≥{cfg.get("ML_PROFIT_MIN_OWN_N","3")}, own_wr&gt;{cfg.get("ML_PROFIT_MIN_OWN_WR","0.55")}, own_pnl&gt;${cfg.get("ML_PROFIT_MIN_OWN_PNL","5")}), drop banned, write top {cfg.get("ML_TOP_N","50")}.<br>
    <b>⑧ Analyzer Bans</b> — <code>data/analyzer_blacklists.json</code>. Wallets banned post-loss. Categories banned: <code>{pipe["banned_cats"] or "none"}</code>. Bands banned: <code>{pipe["banned_bands"] or "none"}</code>.<br>
    <b>⑨ Validate Signal</b> — <code>polymarket_copytrade_main.py:validate_buy_signal()</code>. Gates: ranked-only, MM blacklist, RT MM detector, entry price ∈ [<code>{cfg.get("MIN_POLY_PRICE","?")}</code>, <code>{cfg.get("MAX_COPY_ENTRY_PRICE","?")}</code>], spread ≤ <code>{cfg.get("POLY_MAX_SPREAD","0.06")}</code>, liq trap gap, time-to-resolve, wallet/market/category caps.<br>
    <b>⑩ Paper Buy</b> — DRY_RUN=<code>{cfg.get("DRY_RUN","?")}</code>. Sim journal at <code>sim_trades.jsonl</code>. Size = portfolio × <code>{cfg.get("POLY_SIZE_PCT","?")}</code> × tier_mult × bandit_mult.<br>
    <b>⑪ Resolve</b> — Static SL/PT (SL @ <code>{cfg.get("STOP_LOSS_THRESHOLD","?")}×entry</code>, PT @ <code>{cfg.get("PROFIT_TAKE_THRESHOLD","?")}</code>) or market resolution at end. ⚠ Binary instant-resolve markets bypass SL/PT.<br>
    <b>⑫ Self-Analyzer</b> — <code>polymarket_copytrade_self_analyzer.py</code> every {cfg.get("SELF_ANALYZER_INTERVAL_SEC","1800")}s. Auto-bans losing wallets, writes <code>cycle_for_claude.json</code> for Claude/LLM recommendation pass.
  </div>

  <h2 style="margin-top:24px">Live Event Ticker</h2>
  <div class="pipe-ticker" id="ticker">
    {"".join(f'<div class="row">[{(r.get("ts_iso","") or "")[-8:].split(".")[0]}] <b>{r.get("event","?")}</b> token={r.get("token_id","")[:14]} ${r.get("size_usdc") or r.get("usdc_value") or r.get("payout_usdc") or 0:.2f}' + (f' pnl=${float(r.get("pnl_usdc",0)):+.2f}' if r.get("pnl_usdc") is not None else "") + (f' src={r.get("source_wallet","")[:12]}' if r.get("source_wallet") else "") + '</div>' for r in recent[:15]) or '<div class="row">(no recent events)</div>'}
  </div>

  <h2 style="margin-top:24px">Daemon Health (system processes)</h2>
  <table>
    <tr><th>Process</th><th>PID</th><th>Uptime</th><th>RSS</th><th>Role</th></tr>
    {daemon_pipe_rows}
  </table>

</div><!-- /tab-pipeline -->

<p><small>polymarket_copytrade_dashboard · {_DATA}</small></p>
</body>
</html>"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_a):
        pass

    def do_GET(self):
        if self.path != "/" and self.path != "/index.html":
            self.send_error(404)
            return
        try:
            body = render_html().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)
        except Exception as e:
            self.send_error(500, str(e))


def main():
    server = HTTPServer(("0.0.0.0", _PORT), Handler)
    print(f"📊 Paisal audit dashboard → http://0.0.0.0:{_PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
