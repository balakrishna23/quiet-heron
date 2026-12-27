#!/usr/bin/env python3
"""
copy_trade_dashboard.py — Lean audit dashboard for paper-trade copy agent.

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
# Ensure project root on path so `agents.polymarket.*` imports resolve
if str(_PROJ) not in sys.path:
    sys.path.insert(0, str(_PROJ))
# Data lives under agents/copytrade/data — agents/data was stale legacy path
_DATA = Path(__file__).resolve().parent / "copytrade" / "data"
if not _DATA.exists():
    _DATA = _PROJ / "data"   # fallback for older layouts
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
        if "copy_trade_" not in ln and "paisal_" not in ln:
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


def _build_pipeline_state() -> dict:
    """Build live pipeline state for /api/state JSON polling endpoint."""
    sim    = _read_sim()
    pf     = _portfolio_from_sim(sim)
    leader = _rj("ai_leaderboard.json")
    mm_bl  = _rj("mm_blacklist.json")
    ana_bl = _rj("analyzer_blacklists.json")
    cfg    = _config()
    daemons = _daemons()
    ls = leader.get("_stats", {}) if isinstance(leader, dict) else {}

    recent_evts = sim[-30:][::-1]
    ticker = []
    for r in recent_evts[:30]:
        ev   = r.get("event", "")
        ts   = (r.get("ts_iso", "") or "")
        ts   = ts[-8:].split(".")[0] if "T" in ts else ts
        pnl  = r.get("pnl_usdc")
        ticker.append({
            "ts": ts, "event": ev,
            "token":  (r.get("token_id", "") or "")[:14],
            "src":    (r.get("source_wallet", "") or "")[:14],
            "size":   float(r.get("size_usdc") or r.get("usdc_value") or r.get("payout_usdc") or 0),
            "pnl":    float(pnl) if pnl is not None else None,
            "market": (r.get("question") or r.get("market", ""))[:80],
            "won":    r.get("won"),
        })

    # Stage activity flags — pulse if event happened in last 60s
    now = time.time()
    last_buy_age = last_sell_age = last_resolve_age = 9999
    for r in sim[::-1]:
        try:
            t_ev = r.get("ts") or 0
            t_ev = float(t_ev) if t_ev else 0
        except (TypeError, ValueError):
            t_ev = 0
        if not t_ev:
            continue
        ev = r.get("event", "")
        age = now - t_ev
        if ev == "SIM_BUY"     and age < last_buy_age:     last_buy_age = age
        if ev == "SIM_SELL"    and age < last_sell_age:    last_sell_age = age
        if ev == "SIM_RESOLVE" and age < last_resolve_age: last_resolve_age = age
        if last_buy_age < 9999 and last_sell_age < 9999 and last_resolve_age < 9999:
            break

    # Top 10 ranked wallets — clickable detail
    ranked = leader.get("ranked", []) if isinstance(leader, dict) else []
    top10 = []
    for i, r in enumerate(ranked[:10], 1):
        med_hold = float(r.get("median_hold_seconds", 0) or 0)
        if med_hold >= 999000:
            hold_str = "buyhold"
        elif med_hold < 600 and med_hold > 0:
            hold_str = f"SCALP {med_hold:.0f}s"
        elif med_hold == 0:
            hold_str = "—"
        elif med_hold < 3600:
            hold_str = f"{med_hold:.0f}s"
        else:
            hold_str = f"{med_hold/3600:.1f}h"
        top10.append({
            "rank":    i,
            "addr":    r.get("addr", "")[:42],
            "ml":      round(float(r.get("ml_score", 0) or 0), 3),
            "own_n":   int(r.get("own_n_resolved", 0) or 0),
            "own_wr":  round(float(r.get("own_win_rate", 0) or 0), 3),
            "own_pnl": round(float(r.get("own_realized_pnl_usdc", 0) or 0), 2),
            "active":  r.get("recent_trades_active", 0),
            "age_h":   r.get("last_trade_age_h", "?"),
            "arch":    (r.get("archetype_label", "") or "")[:18],
            "hold":    hold_str,
            "scalper": bool(r.get("scalper_flag", 0)),
        })

    return {
        "ts": int(now),
        "ts_iso": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now)),
        "dry_run": cfg.get("DRY_RUN") == "1",
        "stages": {
            "trades_loaded":   ls.get("trades_loaded", 0),
            "wallets_total":   ls.get("wallets_featured", 0),
            "wallets_labeled": ls.get("wallets_with_labels", 0),
            "mm_banned":       len(mm_bl.get("mm", [])) if isinstance(mm_bl, dict) else 0,
            "sybil_banned":    len(mm_bl.get("sybil", [])) if isinstance(mm_bl, dict) else 0,
            "ml_qualified":    ls.get("qualified", 0),
            "ml_ranked":       len(ranked),
            "analyzer_banned": len(ana_bl.get("wallets", [])) if isinstance(ana_bl, dict) else 0,
            "banned_cats":     ana_bl.get("categories", []) if isinstance(ana_bl, dict) else [],
            "banned_bands":    ana_bl.get("bands", []) if isinstance(ana_bl, dict) else [],
            "open_count":      pf["open_count"],
            "resolved":        pf["wins"] + pf["losses"],
            "wins":            pf["wins"],
            "losses":          pf["losses"],
            "cycle_seconds":   ls.get("cycle_seconds", 0),
        },
        "activity": {
            "buy_age_s":     int(last_buy_age)     if last_buy_age     < 9999 else None,
            "sell_age_s":    int(last_sell_age)    if last_sell_age    < 9999 else None,
            "resolve_age_s": int(last_resolve_age) if last_resolve_age < 9999 else None,
        },
        "portfolio": {
            "start":        pf["start"],
            "total":        round(pf["total"], 2),
            "cash":         round(pf["cash"], 2),
            "deployed":     round(pf["deployed"], 2),
            "realized_pnl": round(pf["realized_pnl"], 2),
            "drawdown_pct": round(pf["drawdown_pct"], 2),
            "wr":           round(pf["wr"] * 100, 1),
        },
        "ticker": ticker,
        "top10":  top10,
        "daemons": [
            {"name": d["name"], "pid": d["pid"], "etime": d["etime"],
             "rss_mb": int(d["rss_kb"]) // 1024 if d["rss_kb"].isdigit() else 0}
            for d in daemons
        ],
        "cfg": {k: cfg.get(k, "") for k in (
            "DRY_RUN","POLY_SIZE_PCT","MIN_POLY_PRICE","MAX_COPY_ENTRY_PRICE",
            "STOP_LOSS_THRESHOLD","PROFIT_TAKE_THRESHOLD",
            "ML_PROFIT_MIN_OWN_PNL","ML_PROFIT_MIN_OWN_WR","ML_PROFIT_MIN_OWN_N",
            "ML_SCORE_INTERVAL_SEC","SELF_ANALYZER_INTERVAL_SEC","TOP_N_WALLETS",
            "MAX_TRADE_PCT","MAX_MARKET_PCT","TRADES_RETENTION_HOURS",
        )},
    }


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
        "copy_trade_main.py":              "signal validation + paper trades",
        "copy_trade_chain_ingest.py":      "Polygon WS → trades.db",
        "copy_trade_ml_scorer.py":         "feature engine + XGBoost → ai_leaderboard.json",
        "copy_trade_self_analyzer.py":     "30min recursive learning + auto-bans",
        "copy_trade_streaming_scorer.py":  "online learner (River HoeffdingAdaptiveTree)",
        "copy_trade_reconcile.py":         "real-wallet ↔ internal-state audit",
        "copy_trade_ab_shadow.py":         "3 parallel paper strategies (LIVE/TIGHTER/LOOSER)",
        "copy_trade_chain_watcher.py":     "trade-time MM signal blocker",
        "copy_trade_calibrator.py":        "isotonic calibration",
        "copy_trade_reflection.py":        "LLM post-mortem reflection",
        "copy_trade_regime.py":            "market regime detection",
        "copy_trade_anomaly.py":           "anomaly detector",
        "copy_trade_market_scout.py":      "new market discovery",
        "copy_trade_profiler.py":          "wallet archetype profiling",
        "copy_trade_leaderboard_judge.py": "LLM leaderboard judge",
        "copy_trade_reject_miner.py":      "reject-class learning",
        "copy_trade_watchdog.py":          "process supervisor",
        "copy_trade_gate_controller.py":   "gate auto-tuner",
        "copy_trade_dashboard.py":         "this dashboard",
        "copy_trade_whale_discovery.py":   "new whale discovery",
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
    def _num(v, default=0):
        try:    return int(v)
        except (TypeError, ValueError): return default
    def _fmt(v):
        n = _num(v, None)
        return f"{n:,}" if n is not None else "?"
    pipe = {
        "trades_loaded":   _fmt(leader_stats.get("trades_loaded")),
        "wallets_total":   _fmt(leader_stats.get("wallets_featured")),
        "wallets_labeled": _fmt(leader_stats.get("wallets_with_labels")),
        "mm_banned":       _num(len(mm_bl.get("mm", [])) if isinstance(mm_bl, dict) else 0),
        "sybil_banned":    _num(len(mm_bl.get("sybil", [])) if isinstance(mm_bl, dict) else 0),
        "ml_qualified":    _fmt(leader_stats.get("qualified")),
        "ml_ranked":       _num(len(leader.get("ranked", [])) if isinstance(leader, dict) else 0),
        "analyzer_banned": _num(len(analyzer_bl.get("wallets", [])) if isinstance(analyzer_bl, dict) else 0),
        "banned_cats":     ", ".join(analyzer_bl.get("categories", [])) if isinstance(analyzer_bl, dict) else "",
        "banned_bands":    ", ".join(analyzer_bl.get("bands", [])) if isinstance(analyzer_bl, dict) else "",
        "open_count":      _num(pf["open_count"]),
        "resolved":        _num(pf["wins"] + pf["losses"]),
        "wins":            _num(pf["wins"]),
        "losses":          _num(pf["losses"]),
        "last_event_ts":   (recent[0].get("ts_iso", "")[-8:].split(".")[0] if recent else "?"),
        "last_event_type": recent[0].get("event", "") if recent else "?",
    }
    pipe["mm_sybil_total"] = pipe["mm_banned"] + pipe["sybil_banned"]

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
  <div style="display:flex;justify-content:space-between;align-items:center;margin:8px 0">
    <h2 style="margin:0">Live Pipeline · Click any stage to learn more</h2>
    <div style="font-size:11px;color:#94a3b8">
      <span id="live-dot" style="display:inline-block;width:8px;height:8px;border-radius:50%;background:#16a34a;box-shadow:0 0 8px #16a34a;animation:pulse 1.5s infinite;margin-right:4px"></span>
      <span id="live-ts">connecting…</span> · refresh <span id="live-rate">1s</span>
      <button onclick="togglePause()" id="pause-btn" style="margin-left:10px;background:#1e293b;color:#94a3b8;border:1px solid #334155;padding:3px 10px;border-radius:4px;cursor:pointer;font-size:11px">⏸ Pause</button>
    </div>
  </div>
  <small>Watched-wallet trade flow: on-chain event → ML scoring → signal validation → paper fill → resolution. Polls <code>/api/state</code> every second.</small>

  <!-- KPI strip -->
  <div class="kpi-row" style="margin-top:14px">
    <div class="kpi"><div class="label">Portfolio</div><div class="val" id="kpi-port">$0.00</div><small id="kpi-port-sub">—</small></div>
    <div class="kpi"><div class="label">Realized PnL</div><div class="val" id="kpi-pnl">$0.00</div><small id="kpi-pnl-sub">0W / 0L</small></div>
    <div class="kpi"><div class="label">Cash</div><div class="val" id="kpi-cash">$0.00</div></div>
    <div class="kpi"><div class="label">Deployed</div><div class="val" id="kpi-dep">$0.00</div><small id="kpi-dep-sub">0 open</small></div>
    <div class="kpi"><div class="label">ML Cycle</div><div class="val" id="kpi-cycle">—</div><small>last scorer run</small></div>
    <div class="kpi"><div class="label">Last Event</div><div class="val" style="font-size:14px" id="kpi-last">—</div><small id="kpi-last-sub">—</small></div>
  </div>

  <div class="pipe-flow">
    <div class="pipe-row">
      <div class="pipe-stage" data-stage="1" onclick="showStage(1)">
        <div class="stage-label">① Chain Ingest</div>
        <div class="stage-val" id="s1-val">🟢 Live</div>
        <div class="stage-sub">Polygon WS · OrderFilled</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" data-stage="2" onclick="showStage(2)">
        <div class="stage-label">② Trades DB</div>
        <div class="stage-val" id="s2-val">—</div>
        <div class="stage-sub">events · 14d window</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage warn" data-stage="3" onclick="showStage(3)">
        <div class="stage-label">③ MM/Sybil Filter</div>
        <div class="stage-val" id="s3-val">—</div>
        <div class="stage-sub" id="s3-sub">MM: —  · Sybil: —</div>
      </div>
    </div>

    <div class="pipe-row">
      <div class="pipe-stage" data-stage="4" onclick="showStage(4)">
        <div class="stage-label">④ Featurized</div>
        <div class="stage-val" id="s4-val">—</div>
        <div class="stage-sub">wallets in scope</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" data-stage="5" onclick="showStage(5)">
        <div class="stage-label">⑤ Labeled</div>
        <div class="stage-val" id="s5-val">—</div>
        <div class="stage-sub">with resolved trades</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" data-stage="6" onclick="showStage(6)">
        <div class="stage-label">⑥ ML Qualified</div>
        <div class="stage-val" id="s6-val">—</div>
        <div class="stage-sub">Path A/B/C pass</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" data-stage="7" onclick="showStage(7)">
        <div class="stage-label">⑦ Ranked</div>
        <div class="stage-val" id="s7-val">—</div>
        <div class="stage-sub">→ ai_leaderboard.json</div>
      </div>
    </div>

    <div class="pipe-row">
      <div class="pipe-stage err" data-stage="8" onclick="showStage(8)">
        <div class="stage-label">⑧ Analyzer Bans</div>
        <div class="stage-val" id="s8-val">—</div>
        <div class="stage-sub">post-loss exclusions</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" data-stage="9" onclick="showStage(9)">
        <div class="stage-label">⑨ Validate Signal</div>
        <div class="stage-val">⛔↔✓</div>
        <div class="stage-sub">11 gates · see rejects</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" data-stage="10" id="stage-10" onclick="showStage(10)">
        <div class="stage-label">⑩ Paper Buy</div>
        <div class="stage-val" id="s10-val">—</div>
        <div class="stage-sub">open positions</div>
      </div>
      <div class="pipe-arrow">→</div>
      <div class="pipe-stage" data-stage="11" id="stage-11" onclick="showStage(11)">
        <div class="stage-label">⑪ Resolve</div>
        <div class="stage-val" id="s11-val">—</div>
        <div class="stage-sub" id="s11-sub">— resolved</div>
      </div>
    </div>

    <div class="pipe-row" style="margin-top:10px">
      <div class="pipe-stage" data-stage="12" style="background:#1e293b;border-style:dashed" onclick="showStage(12)">
        <div class="stage-label">⑫ Self-Analyzer Feedback Loop</div>
        <div class="stage-val">↺ 30min</div>
        <div class="stage-sub" id="s12-sub">— @ —</div>
      </div>
    </div>
  </div>

  <!-- Stage detail panel — populated by JS on click -->
  <div id="stage-detail" style="display:none;background:#1e293b;border:1px solid #3b82f6;border-radius:8px;padding:18px;margin-top:16px;position:relative">
    <button onclick="closeStage()" style="position:absolute;top:8px;right:10px;background:transparent;border:none;color:#94a3b8;font-size:18px;cursor:pointer">×</button>
    <div id="stage-detail-body"></div>
  </div>

  <!-- Top-10 live wallets -->
  <h2 style="margin-top:24px">Top 10 Live Wallets (current leaderboard)</h2>
  <table>
    <thead><tr><th>#</th><th>Wallet</th><th>ML</th><th>Own n</th><th>Own WR</th><th>Own PnL</th><th>Hold</th><th>Active 12h</th><th>Age</th><th>Archetype</th></tr></thead>
    <tbody id="top10-body"><tr><td colspan="10">loading…</td></tr></tbody>
  </table>

  <div class="pipe-legend">
    <b style="color:#3b82f6">Stage detail:</b><br>
    <b>① Chain Ingest</b> — <code>copy_trade_chain_ingest.py</code>. WebSocket subscribed to Polygon CTF Exchange OrderFilled events. Decodes BUY/SELL maker+taker, hot-reloads MM blacklist.<br>
    <b>② Trades DB</b> — <code>data/trades.db</code> SQLite, 14d rolling, retention {cfg.get("TRADES_RETENTION_HOURS","96")}h.<br>
    <b>③ MM/Sybil Filter</b> — <code>data/mm_blacklist.json</code>. Built each ML cycle from spread_bet_pct, hedge_quick_pct, maker_ratio, coordination clusters.<br>
    <b>④–⑦ ML Scorer</b> — <code>copy_trade_ml_scorer.py</code>. Every {cfg.get("ML_SCORE_INTERVAL_SEC","180")}s: load trades, compute features, train XGBoost regressor + KMeans archetypes + IsolationForest, backtest replay, filter Path A (own_n≥{cfg.get("ML_PROFIT_MIN_OWN_N","3")}, own_wr&gt;{cfg.get("ML_PROFIT_MIN_OWN_WR","0.55")}, own_pnl&gt;${cfg.get("ML_PROFIT_MIN_OWN_PNL","5")}), drop banned, write top {cfg.get("ML_TOP_N","50")}.<br>
    <b>⑧ Analyzer Bans</b> — <code>data/analyzer_blacklists.json</code>. Wallets banned post-loss. Categories banned: <code>{pipe["banned_cats"] or "none"}</code>. Bands banned: <code>{pipe["banned_bands"] or "none"}</code>.<br>
    <b>⑨ Validate Signal</b> — <code>copy_trade_main.py:validate_buy_signal()</code>. Gates: ranked-only, MM blacklist, RT MM detector, entry price ∈ [<code>{cfg.get("MIN_POLY_PRICE","?")}</code>, <code>{cfg.get("MAX_COPY_ENTRY_PRICE","?")}</code>], spread ≤ <code>{cfg.get("POLY_MAX_SPREAD","0.06")}</code>, liq trap gap, time-to-resolve, wallet/market/category caps.<br>
    <b>⑩ Paper Buy</b> — DRY_RUN=<code>{cfg.get("DRY_RUN","?")}</code>. Sim journal at <code>sim_trades.jsonl</code>. Size = portfolio × <code>{cfg.get("POLY_SIZE_PCT","?")}</code> × tier_mult × bandit_mult.<br>
    <b>⑪ Resolve</b> — Static SL/PT (SL @ <code>{cfg.get("STOP_LOSS_THRESHOLD","?")}×entry</code>, PT @ <code>{cfg.get("PROFIT_TAKE_THRESHOLD","?")}</code>) or market resolution at end. ⚠ Binary instant-resolve markets bypass SL/PT.<br>
    <b>⑫ Self-Analyzer</b> — <code>copy_trade_self_analyzer.py</code> every {cfg.get("SELF_ANALYZER_INTERVAL_SEC","1800")}s. Auto-bans losing wallets, writes <code>cycle_for_claude.json</code> for Claude/LLM recommendation pass.
  </div>

  <h2 style="margin-top:24px">Live Event Ticker · new events highlight green</h2>
  <div class="pipe-ticker" id="ticker" style="height:220px"><div class="row">loading…</div></div>

  <h2 style="margin-top:24px">Daemon Health (system processes)</h2>
  <table>
    <thead><tr><th>Process</th><th>PID</th><th>Uptime</th><th>RSS</th><th>Role</th></tr></thead>
    <tbody id="daemon-body"><tr><td colspan="5">loading…</td></tr></tbody>
  </table>

</div><!-- /tab-pipeline -->

<script>
/* ────── Live pipeline polling + interactivity ────── */
const STAGE_INFO = {{
  1:  {{name:"Chain Ingest", file:"copy_trade_chain_ingest.py", what:"Subscribes to Polygon WebSocket (eth_subscribe → CTF Exchange OrderFilled). Decodes BUY/SELL maker+taker fills. Hot-reloads MM blacklist. Drops MM/Sybil wallets at the door.", env:["INGEST_WINDOW_HOURS","TRADES_RETENTION_HOURS"], outputs:["data/trades.db"]}},
  2:  {{name:"Trades DB", file:"data/trades.db", what:"SQLite store of every ingested fill: wallet, condition_id, token_id, price, shares, side, role, is_neg_risk. Rolling 14d window. Source of truth for ML features.", env:["TRADES_RETENTION_HOURS"], outputs:["queried by ml_scorer, self_analyzer"]}},
  3:  {{name:"MM/Sybil Filter", file:"copy_trade_ml_scorer.py", what:"Per ML cycle: classify wallets via spread_bet_pct (two-sided same cid), hedge_quick_pct (sell within 60s of buy), maker_ratio (resting bid sniper), coord_cluster_size (Sybil). Writes mm_blacklist.json. Re-read by chain_ingest each cycle.", env:["SPREAD_BET_MAX_PCT","MM_BUY_RATIO_MIN_SAMPLE","ML_SKIP_MM","ML_SKIP_SYBIL"], outputs:["data/mm_blacklist.json"]}},
  4:  {{name:"Featurized Wallets", file:"copy_trade_ml_scorer.py", what:"Builds per-wallet feature vector: trade_count, unique_markets, buy_ratio, sd_score, archetype (KMeans cluster id), MM flags, own_realized_pnl_usdc, own_win_rate, own_roi, age, activity recency.", env:["ML_LOOKBACK_HOURS"], outputs:["in-memory features dict"]}},
  5:  {{name:"Labeled Wallets", file:"copy_trade_ml_scorer.py", what:"Subset of featurized wallets that have ≥1 resolved BUY in resolved_markets.json. These provide XGBoost training labels (own win/loss).", env:["ML_LABEL_LOOKBACK_HOURS","ML_MIN_LABELS_PER_WALLET"], outputs:["XGBoost training set"]}},
  6:  {{name:"ML Qualified", file:"copy_trade_ml_scorer.py", what:"Path A (own_n≥N, own_wr>X, own_pnl>$Y) OR Path B (backtest edge) OR Path C (≥3 real copies, pnl>0). Drops banned wallets from analyzer_blacklists.json. Drops MM/Sybil/stale.", env:["ML_PROFIT_MIN_OWN_N","ML_PROFIT_MIN_OWN_WR","ML_PROFIT_MIN_OWN_PNL"], outputs:["pre-rank candidate set"]}},
  7:  {{name:"Ranked (ai_leaderboard.json)", file:"copy_trade_ml_scorer.py", what:"Top N wallets by ml_score (XGBoost predicted_pnl_pct + archetype_weight + anomaly_score). Tier sizing applied by main agent: T1 (1-5) 1.0× / T2 (6-15) 0.75× / T3 (16-30) 0.50×.", env:["ML_TOP_N","TOP_N_WALLETS"], outputs:["data/ai_leaderboard.json"]}},
  8:  {{name:"Analyzer Bans", file:"copy_trade_self_analyzer.py", what:"After each losing copy resolves (own_pnl<-1.0), wallet added to analyzer_blacklists.json wallets[]. Also bans categories/bands/archetypes. Hot-reread by main agent at each signal.", env:["BLACKLIST_MIN_COPIES","BLACKLIST_PNL_MAX"], outputs:["data/analyzer_blacklists.json"]}},
  9:  {{name:"Validate Buy Signal", file:"copy_trade_main.py:validate_buy_signal()", what:"11 gates in order: (1) wallet ranked/leaderboard, (2) ML MM/Sybil blacklist, (3) RT MM detector (sell/buy ratio + maker ratio), (4) analyzer wallet ban, (5) entry price ∈ [MIN_POLY_PRICE, MAX_COPY_ENTRY_PRICE], (6) spread ≤ POLY_MAX_SPREAD, (7) liquidity trap gap, (8) time-to-resolve ∈ [MIN_RESOLVE_SECS, MAX_RESOLVE_SECS], (9) wallet/market/category caps, (10) p10 quantile veto, (11) category/band/archetype ban.", env:["MIN_POLY_PRICE","MAX_COPY_ENTRY_PRICE","POLY_MAX_SPREAD","LIQ_TRAP_GAP","MIN_RESOLVE_SECS","MAX_RESOLVE_SECS","MAX_TRADE_PCT","MAX_MARKET_PCT","MAX_WALLET_PCT","MAX_CATEGORY_PCT"], outputs:["accepted → ⑩ · rejected → events.db"]}},
  10: {{name:"Paper Buy", file:"copy_trade_main.py + poly_adapter", what:"DRY_RUN=1: append SIM_BUY to sim_trades.jsonl with token_id, entry, shares, cost, source_wallet. Live mode: post GTC limit order to CLOB at whale_price. Size = portfolio × POLY_SIZE_PCT × tier_mult × bandit_mult × Kelly_fraction. Hard cap MAX_TRADE_PCT.", env:["DRY_RUN","POLY_SIZE_PCT","MAX_TRADE_PCT","BANDIT_PHASE"], outputs:["data/sim_trades.jsonl"]}},
  11: {{name:"Resolve", file:"copy_trade_main.py + harvester", what:"Two exit paths: (a) static SL/PT on best_bid (SL @ STOP_LOSS_THRESHOLD×entry, PT @ PROFIT_TAKE_THRESHOLD) — writes SIM_SELL; (b) market resolution from resolved_markets.json (winning_token check) — writes SIM_RESOLVE with won=true/false. ⚠ Binary instant-resolve markets often skip SL/PT.", env:["STOP_LOSS_THRESHOLD","PROFIT_TAKE_THRESHOLD"], outputs:["SIM_SELL / SIM_RESOLVE in sim_trades.jsonl"]}},
  12: {{name:"Self-Analyzer Feedback", file:"copy_trade_self_analyzer.py", what:"Every SELF_ANALYZER_INTERVAL_SEC: read sim_trades.jsonl, group resolutions by wallet/category/band/archetype. Auto-ban losers per BLACKLIST_MIN_COPIES + PNL_MAX. Write analyzer_blacklists.json + cycle_for_claude.json. Optional Claude/LLM recommendation pass → applies env edits.", env:["SELF_ANALYZER_INTERVAL_SEC","AUTO_APPLY_THRESHOLD","ANALYZER_LLM_ENABLED"], outputs:["analyzer_blacklists.json + cycle_for_claude.json"]}},
}};

const DAEMON_ROLES = {{
  "copy_trade_main.py":              "signal validation + paper trades",
  "copy_trade_chain_ingest.py":      "Polygon WS → trades.db",
  "copy_trade_ml_scorer.py":         "feature engine + XGBoost → ai_leaderboard.json",
  "copy_trade_self_analyzer.py":     "30min recursive learning + auto-bans",
  "copy_trade_streaming_scorer.py":  "online learner (River HoeffdingAdaptiveTree)",
  "copy_trade_reconcile.py":         "real-wallet ↔ internal-state audit",
  "copy_trade_ab_shadow.py":         "3 parallel paper strategies",
  "copy_trade_chain_watcher.py":     "trade-time MM signal blocker",
}};

let PAUSED = false;
let LAST_TS = 0;
let SEEN_EVENTS = new Set();   // dedupe ticker

function togglePause() {{
  PAUSED = !PAUSED;
  document.getElementById('pause-btn').textContent = PAUSED ? '▶ Resume' : '⏸ Pause';
  document.getElementById('live-dot').style.background = PAUSED ? '#fbbf24' : '#16a34a';
  document.getElementById('live-dot').style.boxShadow = '0 0 8px ' + (PAUSED ? '#fbbf24' : '#16a34a');
}}

function fmt(n) {{ if (n == null || n === '?') return '—'; if (typeof n === 'string') return n; return n.toLocaleString(); }}
function dollar(n, sign) {{ if (n == null) return '—'; const s = sign && n > 0 ? '+' : ''; return s + '$' + (Number(n).toFixed(2)); }}

function showStage(n) {{
  const info = STAGE_INFO[n]; if (!info) return;
  const el = document.getElementById('stage-detail');
  const body = document.getElementById('stage-detail-body');
  body.innerHTML =
    '<h2 style="margin:0 0 8px 0;color:#3b82f6">Stage ' + n + ' · ' + info.name + '</h2>' +
    '<div style="font-size:13px;line-height:1.6;color:#cbd5e1">' + info.what + '</div>' +
    '<div style="margin-top:12px;font-size:12px"><b style="color:#94a3b8">Source:</b> <code style="background:#0f172a;padding:2px 6px;border-radius:3px;color:#fbbf24">' + info.file + '</code></div>' +
    '<div style="margin-top:8px;font-size:12px"><b style="color:#94a3b8">Outputs:</b> ' + info.outputs.map(o => '<code style="background:#0f172a;padding:2px 6px;border-radius:3px;color:#16a34a;margin-right:4px">' + o + '</code>').join('') + '</div>' +
    '<div style="margin-top:8px;font-size:12px"><b style="color:#94a3b8">Env knobs:</b> ' + info.env.map(e => '<code style="background:#0f172a;padding:2px 6px;border-radius:3px;color:#e2e8f0;margin-right:4px">' + e + '</code>').join('') + '</div>';
  el.style.display = 'block';
  el.scrollIntoView({{behavior:'smooth', block:'nearest'}});
}}
function closeStage() {{ document.getElementById('stage-detail').style.display = 'none'; }}

function updateStages(s) {{
  document.getElementById('s2-val').textContent  = fmt(s.trades_loaded);
  document.getElementById('s3-val').textContent  = fmt(s.mm_banned + s.sybil_banned);
  document.getElementById('s3-sub').textContent  = 'MM: ' + fmt(s.mm_banned) + ' · Sybil: ' + fmt(s.sybil_banned);
  document.getElementById('s4-val').textContent  = fmt(s.wallets_total);
  document.getElementById('s5-val').textContent  = fmt(s.wallets_labeled);
  document.getElementById('s6-val').textContent  = fmt(s.ml_qualified);
  document.getElementById('s7-val').textContent  = fmt(s.ml_ranked);
  document.getElementById('s8-val').textContent  = fmt(s.analyzer_banned);
  document.getElementById('s10-val').textContent = fmt(s.open_count);
  document.getElementById('s11-val').textContent = s.wins + 'W / ' + s.losses + 'L';
  document.getElementById('s11-sub').textContent = s.resolved + ' resolved';
  document.getElementById('stage-10').classList.toggle('live', s.open_count > 0);
  const r = document.getElementById('stage-11');
  r.classList.remove('live','err');
  if (s.resolved > 0) r.classList.add(s.wins > 0 ? 'live' : 'err');
}}

function updateActivity(a) {{
  document.querySelector('[data-stage="1"]').classList.toggle('live', true);  // ingest always live if data flows
  document.querySelector('[data-stage="3"]').classList.toggle('warn', true);
  document.querySelector('[data-stage="6"]').classList.toggle('live', true);
  document.querySelector('[data-stage="8"]').classList.toggle('err', true);
}}

function updateKpi(p, s, last) {{
  document.getElementById('kpi-port').textContent = '$' + p.total.toFixed(2);
  document.getElementById('kpi-port-sub').textContent = 'start $' + p.start.toFixed(2);
  const pnlEl = document.getElementById('kpi-pnl');
  pnlEl.textContent = dollar(p.realized_pnl, true);
  pnlEl.style.color = p.realized_pnl >= 0 ? '#16a34a' : '#dc2626';
  document.getElementById('kpi-pnl-sub').textContent = s.wins + 'W / ' + s.losses + 'L · DD ' + p.drawdown_pct.toFixed(1) + '%';
  document.getElementById('kpi-cash').textContent = '$' + p.cash.toFixed(2);
  document.getElementById('kpi-dep').textContent  = '$' + p.deployed.toFixed(2);
  document.getElementById('kpi-dep-sub').textContent = s.open_count + ' open';
  document.getElementById('kpi-cycle').textContent = s.cycle_seconds ? (s.cycle_seconds.toFixed(0) + 's') : '—';
  document.getElementById('kpi-last').textContent = last.event || '—';
  document.getElementById('kpi-last-sub').textContent = last.ts || '—';
}}

function updateTop10(rows) {{
  const tb = document.getElementById('top10-body');
  if (!rows || !rows.length) {{ tb.innerHTML = '<tr><td colspan="10">(empty)</td></tr>'; return; }}
  tb.innerHTML = rows.map(r => {{
    const color = r.rank <= 5 ? '#16a34a' : (r.rank <= 15 ? '#3b82f6' : '#94a3b8');
    const holdColor = r.scalper ? '#dc2626' : (r.hold === 'buyhold' ? '#16a34a' : '#cbd5e1');
    return '<tr style="border-left:3px solid ' + color + '"><td>' + r.rank + '</td>' +
      '<td style="font-family:monospace;font-size:11px"><a href="https://polygonscan.com/address/' + r.addr + '" target="_blank" style="color:#60a5fa;text-decoration:none">' + r.addr.slice(0, 14) + '</a></td>' +
      '<td>' + r.ml.toFixed(3) + '</td>' +
      '<td>' + r.own_n + '</td>' +
      '<td>' + (r.own_wr * 100).toFixed(0) + '%</td>' +
      '<td style="color:' + (r.own_pnl >= 0 ? '#16a34a' : '#dc2626') + '">' + dollar(r.own_pnl, true) + '</td>' +
      '<td style="color:' + holdColor + ';font-size:11px">' + r.hold + '</td>' +
      '<td>' + r.active + '</td>' +
      '<td>' + (typeof r.age_h === 'number' ? r.age_h.toFixed(1) + 'h' : r.age_h) + '</td>' +
      '<td style="font-size:10px">' + r.arch + '</td></tr>';
  }}).join('');
}}

function updateTicker(ticker) {{
  const tb = document.getElementById('ticker');
  if (!ticker.length) {{ tb.innerHTML = '<div class="row">(no events yet)</div>'; return; }}
  const html = ticker.map(t => {{
    const key = t.ts + '|' + t.event + '|' + t.token;
    const isNew = !SEEN_EVENTS.has(key);
    SEEN_EVENTS.add(key);
    const emoji = {{SIM_BUY:'🟦', SIM_SELL:'🟧', SIM_RESOLVE:(t.won?'🟢':'🔴'), SIM_BUY_META:'🔹', SIM_SELL_META:'🔹'}}[t.event] || '·';
    const pnl   = t.pnl != null ? ' <span style="color:' + (t.pnl >= 0 ? '#16a34a' : '#dc2626') + '">pnl=' + dollar(t.pnl, true) + '</span>' : '';
    const src   = t.src ? ' src=' + t.src : '';
    const mkt   = t.market ? ' <small style="color:#64748b">· ' + t.market.slice(0, 50) + '</small>' : '';
    const bg    = isNew ? 'background:rgba(22,163,74,.15);animation:flashbg 2s ease-out' : '';
    return '<div class="row" style="' + bg + '">[' + t.ts + '] ' + emoji + ' <b>' + t.event + '</b> tok=' + t.token + ' $' + t.size.toFixed(2) + pnl + src + mkt + '</div>';
  }}).join('');
  tb.innerHTML = html;
}}

function updateDaemons(ds) {{
  const tb = document.getElementById('daemon-body');
  if (!ds.length) {{ tb.innerHTML = '<tr><td colspan="5">(none running)</td></tr>'; return; }}
  tb.innerHTML = ds.map(d =>
    '<tr><td>' + d.name + '</td><td>' + d.pid + '</td><td>' + d.etime + '</td><td>' + d.rss_mb + ' MB</td><td>' + (DAEMON_ROLES[d.name] || '—') + '</td></tr>'
  ).join('');
}}

async function pollState() {{
  if (PAUSED) return;
  try {{
    const t0 = performance.now();
    const r = await fetch('/api/state', {{cache:'no-store'}});
    if (!r.ok) throw new Error('http ' + r.status);
    const d = await r.json();
    const dt = (performance.now() - t0).toFixed(0);
    document.getElementById('live-ts').textContent = d.ts_iso + ' (' + dt + 'ms)';
    updateStages(d.stages);
    updateActivity(d.activity);
    const last = d.ticker[0] || {{}};
    updateKpi(d.portfolio, d.stages, last);
    updateTop10(d.top10);
    updateTicker(d.ticker);
    updateDaemons(d.daemons);
    document.getElementById('s12-sub').textContent = (last.event || '—') + ' @ ' + (last.ts || '—');
    LAST_TS = d.ts;
  }} catch (e) {{
    document.getElementById('live-ts').textContent = 'error: ' + e.message;
    document.getElementById('live-dot').style.background = '#dc2626';
  }}
}}

setInterval(pollState, 1000);
pollState();
</script>
<style>
@keyframes flashbg {{ 0%{{background:rgba(22,163,74,.4)}} 100%{{background:transparent}} }}
</style>

<p><small>copy_trade_dashboard · {_DATA}</small></p>
</body>
</html>"""


# ─── Unified dashboard: serves dashboard.py HTML + live /data endpoint ────────

import re as _re
import threading
from datetime import datetime, timezone, timedelta

_BASE        = Path(__file__).resolve().parent
_DASH_PY     = _BASE / "dashboard.py"
_HTML        = _BASE / "logs" / "dashboard_latest.html"
_CT_STATUS   = _BASE / "copytrade" / "data" / "agent_status.json"
_BIN_DB      = _BASE / "binarytrade" / "data" / "polymarket.db"
_LEADER_JSON = _BASE / "copytrade" / "data" / "wilson_leader.json"
_CT_LOG      = _BASE / "copytrade" / "logs" / "copytrade.log"


def _auto_refresh_loop():
    """Background: regenerate dashboard HTML when wilson_leader.json changes."""
    last_mtime = 0.0
    while True:
        try:
            mtime = _LEADER_JSON.stat().st_mtime if _LEADER_JSON.exists() else 0.0
            if mtime != last_mtime:
                last_mtime = mtime
                subprocess.run(["python3", str(_DASH_PY)], timeout=60,
                               cwd=str(_BASE))
        except Exception:
            pass
        time.sleep(10)


# ── Signal feed parser (for /feed endpoint) ──────────────────────────────────

_LOG_TS_RE    = _re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),\d+")
_INSTANT_RE   = _re.compile(r'⚡ INSTANT chain signal: (\S+) → "([^"]+)" \[(BUY|SELL)\]')
_SKIP_GEN_RE  = _re.compile(r'⏭\s*Skip:\s*(.+?)(?:\s*—\s*PolyApi.*)?$')
_SKIP_CB_RE   = _re.compile(r'⚡ Skip: (\S+)\s+—\s+(.+)$')
_FILL_RE      = _re.compile(r'(?:GTC\s*limit\s*placed|✅.*(?:filled|placed|order))', _re.IGNORECASE)

def _parse_ts(line):
    m = _LOG_TS_RE.match(line)
    if not m: return None
    try:
        naive = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
        return naive.astimezone().astimezone(timezone.utc)
    except Exception:
        return None

def _age(iso_str):
    try:
        dt = datetime.fromisoformat(iso_str)
        if dt.tzinfo is None: dt = dt.replace(tzinfo=timezone.utc)
        secs = int((datetime.now(timezone.utc) - dt).total_seconds())
        if secs < 60: return f"{secs}s ago"
        if secs < 3600: return f"{secs // 60}m ago"
        return f"{secs // 3600}h ago"
    except Exception:
        return "?"

def _esc(s):
    return (s.replace("&", "&amp;").replace("<", "&lt;")
             .replace(">", "&gt;").replace('"', "&quot;"))

def _build_feed_rows(minutes: int = 60):
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    events = []
    try:
        with open(_CT_LOG, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - 600_000))
            lines = f.read().decode("utf-8", errors="replace").splitlines()[1:]
    except Exception:
        lines = []
    last_leader = None
    for line in lines:
        m = _INSTANT_RE.search(line)
        if m:
            last_leader = m.group(1)
            _cts = _parse_ts(line)
            if _cts and _cts >= cutoff:
                events.append({"ts": _cts.isoformat(), "kind": "SIGNAL",
                               "leader": last_leader, "market": m.group(2)[:42],
                               "reason": m.group(3)})
            continue
        ts = _parse_ts(line)
        if ts is None or ts < cutoff:
            continue
        m = _FILL_RE.search(line)
        if m:
            events.append({"ts": ts.isoformat(), "kind": "FILL",
                           "leader": last_leader or "?", "market": "", "reason": "filled"})
            continue
        m = _SKIP_CB_RE.search(line)
        if m:
            events.append({"ts": ts.isoformat(), "kind": "SKIP",
                           "leader": m.group(1), "market": "", "reason": m.group(2)[:60]})
            continue
        m = _SKIP_GEN_RE.search(line)
        if m:
            events.append({"ts": ts.isoformat(), "kind": "SKIP",
                           "leader": last_leader or "?", "market": "", "reason": m.group(1)[:60]})

    rows = ""
    for ev in events[-100:][::-1]:
        badge_map = {"SIGNAL": ("badge-signal", "SIG"), "FILL": ("badge-fill", "FILL"),
                     "SKIP": ("badge-skip", "SKIP")}
        bc, bt = badge_map.get(ev["kind"], ("badge-new", ev["kind"]))
        badge = f'<span class="badge {bc}">{bt}</span>'
        rows += (
            f'<tr>'
            f'<td class="dim">{_age(ev["ts"])}</td>'
            f'<td>{badge}</td>'
            f'<td class="mono dim">{_esc(ev["leader"][:14])}</td>'
            f'<td>{_esc(ev["market"] or "—")}</td>'
            f'<td class="mono dim" style="white-space:nowrap">{_esc(ev["reason"])}</td>'
            f'</tr>'
        )
    if not rows:
        rows = '<tr><td colspan="5" style="text-align:center;color:#666">No signals in the last 60 min</td></tr>'
    return rows.encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_a):
        pass

    def do_GET(self):
        # ── /data — live JSON for 3s poller ──────────────────────────────────
        if self.path == "/data":
            try:
                ct = json.loads(_CT_STATUS.read_text()) if _CT_STATUS.exists() else {}
            except Exception:
                ct = {}
            bn = {}
            try:
                if _BIN_DB.exists():
                    _c = sqlite3.connect(f"file:{_BIN_DB}?mode=ro", uri=True, timeout=2)
                    _cur = _c.cursor()
                    _cur.execute("SELECT won, COUNT(*) FROM outcomes GROUP BY won")
                    _wl = dict(_cur.fetchall())
                    wins, losses = _wl.get(1, 0), _wl.get(0, 0)
                    _cur.execute("SELECT SUM(pnl) FROM outcomes WHERE pnl IS NOT NULL")
                    pnl = float((_cur.fetchone()[0] or 0))
                    _cur.execute("SELECT COUNT(*) FROM trades WHERE status='OPEN'")
                    open_n = _cur.fetchone()[0]
                    _cur.execute("SELECT MAX(ts) FROM trades")
                    max_ts = _cur.fetchone()[0]
                    _st = {}
                    _cur.execute("SELECT k, v FROM state")
                    for k, v in _cur.fetchall():
                        _st[k] = v
                    _today_start = int(datetime.now(timezone.utc).replace(
                        hour=0, minute=0, second=0, microsecond=0).timestamp())
                    _cur.execute("""
                        SELECT COUNT(*), SUM(CASE WHEN o.won=1 THEN 1 ELSE 0 END),
                               SUM(CASE WHEN o.won=0 THEN 1 ELSE 0 END),
                               SUM(o.pnl)
                        FROM trades t LEFT JOIN outcomes o ON o.trade_id=t.id
                        WHERE t.ts >= ? AND t.model_version != 'histback'
                    """, (_today_start,))
                    _td = _cur.fetchone()
                    today_n, today_w, today_l = (_td[0] or 0), (_td[1] or 0), (_td[2] or 0)
                    today_pnl = float(_td[3] or 0)
                    # Recent trades
                    _cur.execute("""
                        SELECT t.ts, t.asset, t.tf, t.direction, t.size_usd, t.status,
                               o.won, o.pnl
                        FROM trades t LEFT JOIN outcomes o ON o.trade_id=t.id
                        WHERE t.model_version != 'histback'
                        ORDER BY t.ts DESC LIMIT 10
                    """)
                    recent = []
                    for r in _cur.fetchall():
                        _rts, _ra, _rtf, _rd, _rsz, _rst, _rw, _rp = r
                        try: _rt_iso = datetime.fromtimestamp(int(_rts), tz=timezone.utc).isoformat()
                        except Exception: _rt_iso = ""
                        recent.append({"ts": _rt_iso, "asset": _ra, "tf": _rtf,
                                       "dir": _rd, "size": float(_rsz or 0),
                                       "status": _rst, "won": _rw, "pnl": float(_rp or 0)})
                    # Open positions
                    _cur.execute("""
                        SELECT t.ts, t.asset, t.tf, t.direction, t.size_usd, t.entry_price
                        FROM trades t WHERE t.status='OPEN' ORDER BY t.ts DESC
                    """)
                    open_pos = []
                    for r in _cur.fetchall():
                        _ots, _oa, _otf, _od, _osz, _oep = r
                        try: _ot_iso = datetime.fromtimestamp(int(_ots), tz=timezone.utc).isoformat()
                        except Exception: _ot_iso = ""
                        open_pos.append({"ts": _ot_iso, "asset": _oa, "tf": _otf,
                                         "dir": _od, "size": float(_osz or 0),
                                         "entry": float(_oep or 0)})
                    _c.close()
                    wr = (100.0 * wins / (wins + losses)) if (wins + losses) else 0
                    ts_iso = datetime.fromtimestamp(int(max_ts), tz=timezone.utc).isoformat() if max_ts else ""
                    _proc_running = False
                    try:
                        _ps = subprocess.run(["pgrep", "-f", "polymarket_cli"],
                                             capture_output=True, timeout=3)
                        _proc_running = _ps.returncode == 0
                    except Exception:
                        pass
                    _halt_ts = int(float(_st.get("halt_until_ts", 0)))
                    _halted = _halt_ts > time.time()
                    bn = {
                        "ts": ts_iso, "process_alive": _proc_running,
                        "phase": "HALTED" if _halted else ("RUNNING" if _proc_running else "STOPPED"),
                        "cycle": int(_st.get("daily_trade_count", 0)),
                        "stats": {
                            "wins": wins, "losses": losses, "wr": wr,
                            "open_positions": open_n, "realized_pnl": pnl,
                            "balance_usdc": float(_st.get("bankroll", 0)),
                            "halted": _halted, "halt_reason": "halt_timer" if _halted else None,
                            "consecutive_losses": int(_st.get("loss_streak", 0)),
                            "daily_pnl": today_pnl, "today_trades": today_n,
                            "today_wins": today_w, "today_losses": today_l,
                        },
                        "recent_trades": recent,
                        "open_positions_detail": open_pos,
                    }
            except Exception:
                pass
            payload = json.dumps({"copytrade": ct, "binary": bn}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(payload)

        # ── /feed — signal feed HTML rows ─────────────────────────────────────
        elif self.path == "/feed":
            content = _build_feed_rows()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(content)

        # ── /refresh-bg — regen HTML in background ────────────────────────────
        elif self.path == "/refresh-bg":
            subprocess.run(["python3", str(_DASH_PY)], timeout=30, cwd=str(_BASE))
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        # ── /refresh — regen + redirect ───────────────────────────────────────
        elif self.path == "/refresh":
            subprocess.run(["python3", str(_DASH_PY)], timeout=30, cwd=str(_BASE))
            self.send_response(302)
            self.send_header("Location", "/")
            self.end_headers()

        # ── /api/state — legacy pipeline state ────────────────────────────────
        elif self.path in ("/api/state", "/api/state/"):
            try:
                body = json.dumps(_build_pipeline_state()).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except Exception as e:
                self.send_error(500, str(e))

        # ── /copytrade-live — interactive CopyTrade pipeline session ──────────
        elif self.path in ("/copytrade-live", "/copytrade-live/"):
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

        # ── /binary-live — interactive Binary Audit + System Flow session ─────
        elif self.path in ("/binary", "/binary/", "/binarytrade",
                           "/binary-live", "/binary-live/"):
            try:
                from agents.polymarket import polymarket_dashboard as btd
                body = btd.render_html(include_whale=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                self.wfile.write(body)
            except Exception as e:
                self.send_error(500, str(e))

        # ── / — serve unified dashboard HTML ──────────────────────────────────
        elif self.path in ("/", "/index.html"):
            try:
                content = _HTML.read_bytes()
                content = content.replace(
                    b"onclick=\"refreshDashboard()\"",
                    b'onclick="window.location.href=\'/refresh\'"'
                )
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(content)))
                self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
                self.end_headers()
                self.wfile.write(content)
            except FileNotFoundError:
                self.send_error(404, "Dashboard not generated yet — run dashboard.py first")

        else:
            self.send_error(404)


def main():
    # Auto-refresh: regenerate HTML when wilson_leader.json changes (~30s)
    _t = threading.Thread(target=_auto_refresh_loop, daemon=True, name="auto-refresh")
    _t.start()
    server = HTTPServer(("0.0.0.0", _PORT), Handler)
    print(f"✅ Dashboard server → http://0.0.0.0:{_PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
