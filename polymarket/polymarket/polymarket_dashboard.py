"""
polymarket_dashboard.py — Standalone HTML dashboard for v2 audit.

Reads from polymarket.db + model pickle + analysis snapshot.
Generates a single self-contained HTML file with:
    - Bot state (bankroll, halt status, retraining)
    - Recent decisions (action / p_up / gates_failed)
    - Recent outcomes (PnL curve, WR rolling)
    - Open trades
    - Model info (version, n_train, regime specialists)
    - Whale flow on currently-live markets
    - Latest Qwen recommendations (if analysis_snapshot.json exists)
    - Data coverage (histback vs live, regime distribution)

CLI:
    python3 -m agents.polymarket.polymarket_dashboard
    python3 -m agents.polymarket.polymarket_dashboard --serve 8765
    python3 -m agents.polymarket.polymarket_dashboard --out /tmp/bt_dash.html
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from html import escape as esc
from pathlib import Path

try:
    from .polymarket_constants import ASSETS, TIMEFRAMES, CONFIG_VERSION
    from .polymarket_store import Store
    from . import polymarket_model as model_mod
    from . import polymarket_feed as feed
    from . import polymarket_whale_tracker as wt
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_constants import (
        ASSETS, TIMEFRAMES, CONFIG_VERSION,
    )
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import polymarket_model as model_mod
    from agents.polymarket import polymarket_feed as feed
    from agents.polymarket import polymarket_whale_tracker as wt

log = logging.getLogger("dashboard")

DEFAULT_OUT = Path(__file__).parent / "data" / "dashboard.html"
ANALYSIS_SNAPSHOT = Path(__file__).parent / "data" / "analysis_snapshot.json"
ANALYSIS_RECOS = Path(__file__).parent / "data" / "analysis_recommendations.txt"


# ─────────────────────────────────────────────────────────────────────────────
# Data gatherers
# ─────────────────────────────────────────────────────────────────────────────
def _gather_state(st: Store) -> dict:
    """Bot state snapshot: bankroll, halt, daily stats, retrain age."""
    state = st.load_state()
    now = int(time.time())
    last_retrain = st.get_state("last_retrain_ts", 0)
    return {
        "bankroll": state.get("bankroll", 6.0),
        "starting_bankroll": st.get_state("starting_bankroll", 6.0),
        "day_open_bankroll": st.get_state("day_open_bankroll", 6.0),
        "daily_trade_count": state.get("daily_trade_count", 0),
        "daily_pnl": state.get("daily_pnl", 0.0),
        "loss_streak": state.get("loss_streak", 0),
        "halt_until_ts": state.get("halt_until_ts", 0),
        "halt_active": state.get("halt_until_ts", 0) > now,
        "last_retrain_ts": last_retrain,
        "retrain_age_hours": (now - last_retrain) / 3600.0 if last_retrain else None,
        "config_version": CONFIG_VERSION,
    }


def _gather_overall_stats(st: Store) -> dict:
    """Total WR / PnL across all outcomes + by-source breakdown."""
    with st._conn() as cx:
        rows = cx.execute(
            """SELECT o.won, o.pnl, o.source, t.asset, t.tf, d.condition_id
               FROM outcomes o
               JOIN trades t ON t.id=o.trade_id
               JOIN decisions d ON d.id=t.decision_id"""
        ).fetchall()
    total = len(rows)
    wins = sum(r["won"] for r in rows)
    pnl = sum(r["pnl"] for r in rows)
    by_source = defaultdict(lambda: {"n": 0, "wins": 0, "pnl": 0.0})
    by_asset_tf = defaultdict(lambda: {"n": 0, "wins": 0, "pnl": 0.0})
    for r in rows:
        src = "histback" if r["condition_id"].startswith("histback_") else (
            "v1_import" if r["condition_id"].startswith("v1_") else "live"
        )
        b = by_source[src]
        b["n"] += 1; b["wins"] += r["won"]; b["pnl"] += r["pnl"]
        k = f"{r['asset']}/{r['tf']}"
        b2 = by_asset_tf[k]
        b2["n"] += 1; b2["wins"] += r["won"]; b2["pnl"] += r["pnl"]

    def _wr(d): return round(d["wins"] / d["n"], 4) if d["n"] else 0.0

    return {
        "total": total, "wins": wins,
        "wr": round(wins / total, 4) if total else 0.0,
        "pnl": round(pnl, 2),
        "by_source": {k: {**v, "wr": _wr(v), "pnl": round(v["pnl"], 2)}
                      for k, v in by_source.items()},
        "by_asset_tf": {k: {**v, "wr": _wr(v), "pnl": round(v["pnl"], 2)}
                        for k, v in by_asset_tf.items()},
    }


def _gather_recent_decisions(st: Store, limit: int = 50) -> list[dict]:
    """Last N decisions with model output + gate results."""
    with st._conn() as cx:
        rows = cx.execute(
            """SELECT id, ts, asset, tf, p_up, edge, action, direction,
                      reason, gates_failed
               FROM decisions
               ORDER BY ts DESC LIMIT ?""",
            (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def _gather_recent_outcomes(st: Store, limit: int = 50) -> list[dict]:
    """Last N resolved trades (live only, exclude histback fillers)."""
    with st._conn() as cx:
        rows = cx.execute(
            """SELECT o.won, o.pnl, o.resolved_ts, t.asset, t.tf, t.direction,
                      t.entry_price, t.size_usd, d.condition_id
               FROM outcomes o
               JOIN trades t ON t.id=o.trade_id
               JOIN decisions d ON d.id=t.decision_id
               WHERE d.condition_id NOT LIKE 'histback_%'
                 AND d.condition_id NOT LIKE 'v1_%'
                 AND d.condition_id NOT LIKE 'jsonl_%'
               ORDER BY o.resolved_ts DESC LIMIT ?""",
            (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def _gather_open_trades(st: Store) -> list[dict]:
    """Currently OPEN/FILLED trades not yet resolved."""
    return st.open_trades()


def _gather_model_info() -> dict:
    """Loaded model summary."""
    mdl = model_mod.load_latest()
    if mdl is None:
        return {"loaded": False}
    if isinstance(mdl, model_mod.RegimeModel):
        regime_counts = {k: v.n_train for k, v in mdl.regime_models.items()}
        return {
            "loaded": True, "type": "RegimeModel",
            "version": mdl.version[:12], "n_train": mdl.n_train,
            "trained_at": mdl.trained_at,
            "regime_counts": regime_counts,
            "global_train_metric": round(mdl.global_model.train_metric, 4),
            "calibrated": mdl.global_model.calibrator is not None,
            "n_features": len(mdl.feature_names),
        }
    return {
        "loaded": True, "type": "Model",
        "version": mdl.version[:12], "n_train": mdl.n_train,
        "trained_at": mdl.trained_at,
        "train_metric": round(mdl.train_metric, 4),
        "calibrated": mdl.calibrator is not None,
        "n_features": len(mdl.feature_names),
    }


def _gather_whale_flow_live() -> list[dict]:
    """Whale flow on currently-live markets."""
    try:
        markets = feed.discover_markets(ASSETS, TIMEFRAMES)
    except Exception:
        return []
    out = []
    for m in markets[:6]:  # cap to 6 to avoid hammering
        try:
            flow = wt.compute_whale_flow(m.get("condition_id", ""), min_usd=100)
            out.append({
                "asset": m["asset"], "tf": m["tf"],
                "slug": m["slug"],
                "secs_left": int(m.get("secs_left", 0)),
                **flow,
            })
        except Exception:
            continue
    return out


def _load_analysis_snapshot() -> dict | None:
    try:
        from . import polymarket_scalp_db as _scdb3
        return _scdb3.kv_get("analysis_snapshot")
    except Exception:
        return None


def _load_qwen_recos() -> str | None:
    if not ANALYSIS_RECOS.exists():
        return None
    try:
        return ANALYSIS_RECOS.read_text()
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# HTML rendering
# ─────────────────────────────────────────────────────────────────────────────
CSS = """
:root {
    --bg: #0d1117; --bg2: #161b22; --bg3: #21262d;
    --text: #e6edf3; --dim: #8b949e; --link: #58a6ff;
    --pos: #3fb950; --neg: #f85149; --warn: #d29922;
    --border: #30363d;
}
* { box-sizing: border-box; }
body {
    margin: 0; padding: 20px; background: var(--bg); color: var(--text);
    font: 14px/1.5 -apple-system, BlinkMacSystemFont, 'SF Mono', Monaco, monospace;
}
h1 { margin: 0 0 8px; font-size: 22px; }
h2 { margin: 24px 0 8px; font-size: 16px; color: var(--link);
     border-bottom: 1px solid var(--border); padding-bottom: 4px; }
.mono { font-family: 'SF Mono', Monaco, Consolas, monospace; }
.dim { color: var(--dim); }
.pos { color: var(--pos); }
.neg { color: var(--neg); }
.warn { color: var(--warn); }
.grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 12px; }
.card { background: var(--bg2); border: 1px solid var(--border); border-radius: 6px;
        padding: 12px; }
.card .label { font-size: 11px; color: var(--dim); text-transform: uppercase; letter-spacing: 0.5px; }
.card .value { font-size: 22px; font-weight: 600; margin-top: 4px; }
.card .sub { font-size: 11px; color: var(--dim); margin-top: 4px; }
table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 13px; }
th { text-align: left; padding: 6px 8px; color: var(--dim); font-weight: 500;
     border-bottom: 1px solid var(--border); }
td { padding: 6px 8px; border-bottom: 1px solid var(--border); }
tr:hover td { background: var(--bg3); }
.empty-state { text-align: center; padding: 24px; color: var(--dim); font-style: italic; }
.tag { display: inline-block; padding: 1px 6px; border-radius: 3px;
       font-size: 11px; background: var(--bg3); color: var(--dim); }
.tag.pos { background: rgba(63,185,80,0.15); color: var(--pos); }
.tag.neg { background: rgba(248,81,73,0.15); color: var(--neg); }
.tag.warn { background: rgba(210,153,34,0.15); color: var(--warn); }
pre { background: var(--bg2); border: 1px solid var(--border); border-radius: 6px;
      padding: 12px; white-space: pre-wrap; font-size: 12px; max-height: 500px; overflow: auto; }
.section { margin-bottom: 20px; }
.meta { color: var(--dim); font-size: 12px; }

/* ── Tabs ───────────────────────────────────────────── */
.tabs { display: flex; gap: 4px; margin: 16px 0 0; border-bottom: 1px solid var(--border); }
.tab-btn { background: none; border: none; color: var(--dim); padding: 10px 18px;
           cursor: pointer; font: inherit; font-size: 14px; border-bottom: 2px solid transparent; }
.tab-btn:hover { color: var(--text); }
.tab-btn.active { color: var(--link); border-bottom-color: var(--link); }
.tab-panel { display: none; padding-top: 16px; }
.tab-panel.active { display: block; }

/* ── System-flow visualization ─────────────────────── */
.flow-toolbar { display: flex; align-items: center; gap: 16px; margin-bottom: 16px; }
.flow-btn { background: var(--bg3); color: var(--link); border: 1px solid var(--border);
            border-radius: 6px; padding: 8px 14px; cursor: pointer; font: inherit; }
.flow-btn:hover { background: var(--border); }
.flow-hint { color: var(--dim); font-size: 12px; }
#flow-canvas { display: flex; flex-direction: column; gap: 0; }
.flow-stage { background: var(--bg2); border: 1px solid var(--border); border-radius: 8px;
              padding: 14px 16px; cursor: pointer; position: relative; transition: all .2s; }
.flow-stage:hover { border-color: var(--link); background: var(--bg3); }
.flow-stage.sel { border-color: var(--link); box-shadow: 0 0 0 1px var(--link); }
.flow-stage .stage-title { font-size: 15px; font-weight: 600; }
.flow-stage .stage-sub { font-size: 12px; color: var(--dim); margin-top: 2px; }
.flow-arrow { text-align: center; color: var(--dim); font-size: 18px; padding: 4px 0;
              position: relative; height: 28px; }
.flow-arrow .pulse { position: absolute; left: 50%; top: 0; width: 8px; height: 8px;
                     margin-left: -4px; border-radius: 50%; background: var(--link);
                     opacity: 0; }
.flow-arrow.firing .pulse { animation: pulseDown .5s ease-in forwards; }
@keyframes pulseDown { 0% { opacity: 1; top: 0; } 100% { opacity: 0; top: 24px; } }
.flow-stage.firing { border-color: var(--pos); box-shadow: 0 0 12px rgba(63,185,80,.4); }
.flow-badge { position: absolute; right: 14px; top: 14px; font-size: 11px;
              padding: 2px 8px; border-radius: 10px; background: var(--bg3); color: var(--dim); }
.flow-badge.live { background: rgba(63,185,80,.15); color: var(--pos); }
.flow-detail { margin-top: 18px; background: var(--bg2); border: 1px solid var(--border);
               border-radius: 8px; padding: 16px; min-height: 80px; }
.feat-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(180px,1fr)); gap: 6px; }
.feat-chip { display: flex; justify-content: space-between; padding: 4px 8px;
             background: var(--bg3); border-radius: 4px; font-size: 12px; }
.feat-chip.live { border-left: 2px solid var(--pos); }
.feat-chip.zero { opacity: .45; }
.feat-chip .fv { font-family: 'SF Mono', monospace; }
"""


def _fmt_ts(ts: int | None) -> str:
    if not ts:
        return "—"
    try:
        return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%m-%d %H:%M")
    except Exception:
        return "?"


def _fmt_pct(v: float | None, sign: bool = False) -> str:
    if v is None:
        return "—"
    s = f"{v*100:.1f}%"
    return f"+{s}" if (sign and v > 0) else s


def _render_state(state: dict) -> str:
    halt_html = ""
    if state["halt_active"]:
        halt_html = (f'<span class="tag neg">HALTED ({_fmt_ts(state["halt_until_ts"])})</span>')
    else:
        halt_html = '<span class="tag pos">RUNNING</span>'
    bank = state["bankroll"]
    start = state["starting_bankroll"]
    day_open = state["day_open_bankroll"]
    total_dd = (start - bank) / start * 100 if start > 0 else 0
    day_dd = (day_open - bank) / day_open * 100 if day_open > 0 else 0
    rt_age = state["retrain_age_hours"]
    rt_str = f"{rt_age:.1f}h ago" if rt_age else "—"
    return f"""
    <div class="grid">
        <div class="card">
            <div class="label">Status</div>
            <div class="value">{halt_html}</div>
            <div class="sub">loss streak: {state['loss_streak']}</div>
        </div>
        <div class="card">
            <div class="label">Bankroll</div>
            <div class="value mono">${bank:.2f}</div>
            <div class="sub">total DD: <span class="{'neg' if total_dd > 0 else 'pos'}">{total_dd:+.1f}%</span></div>
        </div>
        <div class="card">
            <div class="label">Today</div>
            <div class="value mono">{state['daily_trade_count']} trades</div>
            <div class="sub">day DD: <span class="{'neg' if day_dd > 0 else 'pos'}">{day_dd:+.1f}%</span></div>
        </div>
        <div class="card">
            <div class="label">Last Retrain</div>
            <div class="value mono" style="font-size: 16px;">{rt_str}</div>
            <div class="sub">{_fmt_ts(state['last_retrain_ts'])}</div>
        </div>
    </div>
    """


def _render_overall(stats: dict) -> str:
    rows = []
    for src, d in stats["by_source"].items():
        wr_class = "pos" if d["wr"] >= 0.55 else ("neg" if d["wr"] < 0.50 else "warn")
        rows.append(
            f"<tr><td>{esc(src)}</td><td class='mono'>{d['n']}</td>"
            f"<td class='mono {wr_class}'>{_fmt_pct(d['wr'])}</td>"
            f"<td class='mono'>${d['pnl']:+.2f}</td></tr>"
        )
    by_src_html = "".join(rows) or '<tr><td colspan="4" class="empty-state">No outcomes</td></tr>'

    rows2 = []
    for k in sorted(stats["by_asset_tf"]):
        d = stats["by_asset_tf"][k]
        wr_class = "pos" if d["wr"] >= 0.55 else ("neg" if d["wr"] < 0.50 else "warn")
        rows2.append(
            f"<tr><td>{esc(k)}</td><td class='mono'>{d['n']}</td>"
            f"<td class='mono {wr_class}'>{_fmt_pct(d['wr'])}</td>"
            f"<td class='mono'>${d['pnl']:+.2f}</td></tr>"
        )
    by_at_html = "".join(rows2) or '<tr><td colspan="4" class="empty-state">No outcomes</td></tr>'

    wr_class = "pos" if stats["wr"] >= 0.55 else ("neg" if stats["wr"] < 0.50 else "warn")
    return f"""
    <div class="grid" style="grid-template-columns: 1fr 1fr;">
        <div class="card">
            <div class="label">Overall WR</div>
            <div class="value mono {wr_class}">{_fmt_pct(stats['wr'])}</div>
            <div class="sub">{stats['wins']} / {stats['total']} | PnL: ${stats['pnl']:+.2f}</div>
            <table style="margin-top: 12px;">
                <tr><th>Source</th><th>N</th><th>WR</th><th>PnL</th></tr>
                {by_src_html}
            </table>
        </div>
        <div class="card">
            <div class="label">By Asset / TF</div>
            <table style="margin-top: 8px;">
                <tr><th>Pair</th><th>N</th><th>WR</th><th>PnL</th></tr>
                {by_at_html}
            </table>
        </div>
    </div>
    """


def _render_decisions(decisions: list[dict]) -> str:
    if not decisions:
        return '<div class="empty-state">No decisions logged</div>'
    rows = []
    for d in decisions:
        action_class = "pos" if d["action"] == "TRADE" else "dim"
        p_up = float(d["p_up"])
        p_str = f"{p_up*100:.1f}%"
        p_class = "pos" if p_up > 0.55 else ("neg" if p_up < 0.45 else "dim")
        reason = (d.get("reason") or "")[:30]
        rows.append(
            f"<tr>"
            f"<td class='mono dim'>{_fmt_ts(d['ts'])}</td>"
            f"<td>{esc(d['asset'])}/{esc(d['tf'])}</td>"
            f"<td><span class='tag {action_class}'>{esc(d['action'])}</span></td>"
            f"<td>{esc(d['direction'] or '—')}</td>"
            f"<td class='mono {p_class}'>{p_str}</td>"
            f"<td class='mono dim'>{esc(reason)}</td>"
            f"</tr>"
        )
    return f"""
    <table>
        <tr><th>Time UTC</th><th>Asset</th><th>Action</th><th>Dir</th><th>P_up</th><th>Reason</th></tr>
        {''.join(rows)}
    </table>
    """


def _render_outcomes(outcomes: list[dict]) -> str:
    if not outcomes:
        return '<div class="empty-state">No live outcomes yet (paper mode + no live trades resolved)</div>'
    rows = []
    cum = 0.0
    for o in reversed(outcomes):
        cum += o["pnl"]
    cum2 = 0.0
    pairs = []
    for o in reversed(outcomes):
        cum2 += o["pnl"]
        pairs.append((o, cum2))
    pairs.reverse()
    for o, cumv in pairs[:50]:
        won_class = "pos" if o["won"] else "neg"
        rows.append(
            f"<tr>"
            f"<td class='mono dim'>{_fmt_ts(o['resolved_ts'])}</td>"
            f"<td>{esc(o['asset'])}/{esc(o['tf'])}</td>"
            f"<td>{esc(o['direction'])}</td>"
            f"<td class='mono'>${float(o['size_usd']):.2f}</td>"
            f"<td class='mono'>{float(o['entry_price'])*100:.1f}¢</td>"
            f"<td class='mono {won_class}'>{'WIN' if o['won'] else 'LOSS'}</td>"
            f"<td class='mono {won_class}'>${o['pnl']:+.2f}</td>"
            f"<td class='mono dim'>${cumv:+.2f}</td>"
            f"</tr>"
        )
    return f"""
    <table>
        <tr><th>Time UTC</th><th>Asset</th><th>Dir</th><th>Size</th><th>Entry</th><th>Result</th><th>PnL</th><th>Cum</th></tr>
        {''.join(rows)}
    </table>
    """


def _render_open(trades: list[dict]) -> str:
    if not trades:
        return '<div class="empty-state">No open positions</div>'
    rows = []
    for t in trades:
        rows.append(
            f"<tr>"
            f"<td class='mono dim'>{_fmt_ts(t['ts'])}</td>"
            f"<td>{esc(t['asset'])}/{esc(t['tf'])}</td>"
            f"<td>{esc(t['direction'])}</td>"
            f"<td class='mono'>${float(t['size_usd']):.2f}</td>"
            f"<td class='mono'>{float(t['entry_price'])*100:.1f}¢</td>"
            f"<td class='mono dim'>{esc(t['status'])}</td>"
            f"</tr>"
        )
    return f"""
    <table>
        <tr><th>Time</th><th>Asset</th><th>Dir</th><th>Size</th><th>Entry</th><th>Status</th></tr>
        {''.join(rows)}
    </table>
    """


def _gather_scalp() -> dict:
    """Live MR-scalp + meta-labeling status: open positions, recent trades,
    realized WR/PnL, meta-model info."""
    import json as _json
    out = {"open": [], "recent": [], "n": 0, "wr": None,
           "mean_pnl_cents": None, "total_pnl_usd": None,
           "meta_loaded": False, "meta_n_train": None, "meta_base_wr": None}
    data = Path(__file__).parent / "data"
    try:
        from . import polymarket_scalp_db as _scdb
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as _scdb
    # open positions (DB)
    try:
        out["open"] = _scdb.get_state("open", []) or []
    except Exception:
        pass
    # resolved trades (DB)
    try:
        recs = _scdb.trades()
        if recs:
            out["recent"] = recs[-15:][::-1]
            n = len(recs)
            wins = sum(1 for r in recs if (r.get("pnl") or 0) > 0)
            pnl = sum((r.get("pnl") or 0) for r in recs)   # pnl already in $
            out["n"] = n
            out["wr"] = round(wins / n, 4)
            out["mean_pnl_cents"] = round(100 * pnl / n, 2)
            out["total_pnl_usd"] = round(pnl, 2)
    except Exception:
        pass
    # meta model
    try:
        import joblib
        mp = data / "scalp_meta_model.pkl"
        if mp.exists():
            d = joblib.load(mp)
            out["meta_loaded"] = True
            out["meta_n_train"] = d.get("n_train")
            out["meta_base_wr"] = d.get("base_wr")
    except Exception:
        pass
    return out


def _render_scalp(s: dict) -> str:
    meta_tag = ('<span class="tag pos">META ON</span>' if s.get("meta_loaded")
                else '<span class="tag warn">NO META MODEL</span>')
    wr = s.get("wr")
    wr_html = f"{wr*100:.1f}%" if wr is not None else "—"
    mp = s.get("mean_pnl_cents")
    mp_html = f"{mp:+.2f}¢" if mp is not None else "—"
    base_wr = s.get("meta_base_wr")
    base_html = f"{base_wr*100:.1f}%" if base_wr is not None else "—"
    cards = f"""
    <div class="grid">
        <div class="card">
            <div class="label">Strategy</div>
            <div class="value" style="font-size:16px;">MR + meta-label</div>
            <div class="sub">{meta_tag} | band 8¢ TP/SL 5¢</div>
        </div>
        <div class="card">
            <div class="label">Live Scalps Resolved</div>
            <div class="value mono">{s.get('n', 0)}</div>
            <div class="sub">open now: {len(s.get('open', []))}</div>
        </div>
        <div class="card">
            <div class="label">Realized WR / PnL</div>
            <div class="value mono">{wr_html}</div>
            <div class="sub">mean {mp_html}/trade | total ${s.get('total_pnl_usd') or 0:.2f}</div>
        </div>
        <div class="card">
            <div class="label">Meta-Model</div>
            <div class="value mono" style="font-size:16px;">{s.get('meta_n_train') or '—'} sigs</div>
            <div class="sub">backtest base WR {base_html} | filter ≥0.60</div>
        </div>
    </div>
    """
    # open positions table
    op_rows = []
    for p in s.get("open", []):
        pw = p.get("meta_pwin")
        op_rows.append(
            f"<tr><td>{esc(str(p.get('asset','')))}/{esc(str(p.get('tf','')))}</td>"
            f"<td>{esc(str(p.get('direction','')))}</td>"
            f"<td class='mono'>{float(p.get('entry',0))*100:.1f}¢</td>"
            f"<td class='mono'>{float(p.get('target',0))*100:.1f}¢</td>"
            f"<td class='mono'>{float(p.get('stop',0))*100:.1f}¢</td>"
            f"<td class='mono dim'>{esc(str(p.get('strat','')))}</td>"
            f"<td class='mono'>{(f'{pw:.2f}' if pw is not None else '—')}</td></tr>")
    op_html = (f"<table><tr><th>Asset</th><th>Dir</th><th>Entry</th><th>TP</th>"
               f"<th>SL</th><th>Strat</th><th>P(win)</th></tr>{''.join(op_rows)}</table>"
               if op_rows else '<div class="empty-state">No open scalps</div>')
    # recent resolved
    rc_rows = []
    for r in s.get("recent", []):
        pnl = r.get("pnl") or 0
        cls = "pos" if pnl > 0 else ("neg" if pnl < 0 else "dim")
        pw = r.get("meta_pwin")
        rc_rows.append(
            f"<tr><td class='mono dim'>{_fmt_ts(r.get('exit_ts') or r.get('open_ts'))}</td>"
            f"<td>{esc(str(r.get('asset','')))}/{esc(str(r.get('tf','')))}</td>"
            f"<td>{esc(str(r.get('direction','')))}</td>"
            f"<td class='mono'>{(f'{pw:.2f}' if pw is not None else '—')}</td>"
            f"<td class='mono'><span class='tag {cls}'>{pnl*100:+.1f}¢</span></td>"
            f"<td class='mono dim'>{esc(str(r.get('exit_reason','')))}</td></tr>")
    rc_html = (f"<table><tr><th>Time</th><th>Asset</th><th>Dir</th><th>P(win)</th>"
               f"<th>PnL</th><th>Exit</th></tr>{''.join(rc_rows)}</table>"
               if rc_rows else '<div class="empty-state">No resolved scalps yet</div>')
    return (cards + '<div style="margin-top:14px"><b>Open Scalps</b></div>' + op_html
            + '<div style="margin-top:14px"><b>Recent Resolved</b></div>' + rc_html)


def _render_model(info: dict) -> str:
    if not info.get("loaded"):
        return '<div class="empty-state">No model loaded — run walkforward --calibrate first</div>'
    rc = info.get("regime_counts", {})
    rc_html = " | ".join(f"{k}: {v}" for k, v in rc.items()) if rc else "no specialists"
    cal_tag = '<span class="tag pos">CALIBRATED</span>' if info.get("calibrated") else '<span class="tag warn">UNCALIBRATED</span>'
    return f"""
    <div class="grid">
        <div class="card">
            <div class="label">Type</div>
            <div class="value" style="font-size: 18px;">{esc(info['type'])}</div>
            <div class="sub">{cal_tag} | features: {info['n_features']}</div>
        </div>
        <div class="card">
            <div class="label">Version</div>
            <div class="value mono" style="font-size: 16px;">{esc(info['version'])}</div>
            <div class="sub">trained: {_fmt_ts(info['trained_at'])}</div>
        </div>
        <div class="card">
            <div class="label">N Train Rows</div>
            <div class="value mono">{info['n_train']:,}</div>
            <div class="sub">global log-loss: {info.get('global_train_metric', info.get('train_metric', '—'))}</div>
        </div>
        <div class="card" style="grid-column: span 3;">
            <div class="label">Regime Specialists</div>
            <div class="value mono" style="font-size: 14px;">{esc(rc_html)}</div>
        </div>
    </div>
    """


def _render_whale_flow(flows: list[dict]) -> str:
    if not flows:
        return '<div class="empty-state">No live markets or whale-tracker unreachable</div>'
    rows = []
    for f in flows:
        d = f.get("direction")
        dir_html = '<span class="tag dim">—</span>' if not d else (
            f'<span class="tag pos">BULL</span>' if d == "BULL" else '<span class="tag neg">BEAR</span>'
        )
        sig = float(f.get("signal", 0))
        sig_class = "pos" if sig > 0.2 else ("neg" if sig < -0.2 else "dim")
        rows.append(
            f"<tr>"
            f"<td>{esc(f['asset'])}/{esc(f['tf'])}</td>"
            f"<td class='mono dim'>{f['secs_left']}s left</td>"
            f"<td>{dir_html}</td>"
            f"<td class='mono {sig_class}'>{sig:+.2f}</td>"
            f"<td class='mono'>{f.get('whale_trades', 0)}</td>"
            f"<td class='mono'>${f.get('total_usd', 0):.0f}</td>"
            f"<td class='mono dim'>{f.get('wallet_count', 0)} wallets</td>"
            f"</tr>"
        )
    return f"""
    <table>
        <tr><th>Market</th><th>Window</th><th>Signal</th><th>Net Flow</th><th>Trades</th><th>Volume</th><th>Wallets</th></tr>
        {''.join(rows)}
    </table>
    <div class="meta" style="margin-top: 8px;">Threshold: trades ≥ $100 notional in last hour</div>
    """


def _render_coverage(snap: dict | None) -> str:
    if not snap:
        return '<div class="empty-state">No analysis snapshot — run polymarket_analysis_export</div>'
    cov = snap.get("data_coverage", {})
    return f"""
    <div class="grid">
        <div class="card">
            <div class="label">Total Labeled Rows</div>
            <div class="value mono">{cov.get('total_labeled_rows', 0):,}</div>
            <div class="sub">histback: {cov.get('histback_rows', 0):,} | live: {cov.get('live_rows', 0):,}</div>
        </div>
        <div class="card">
            <div class="label">By Regime</div>
            <div class="value mono" style="font-size: 14px;">
                {' | '.join(f"{k}: {v:,}" for k, v in cov.get('by_regime', {}).items())}
            </div>
        </div>
        <div class="card">
            <div class="label">By Asset</div>
            <div class="value mono" style="font-size: 14px;">
                {' | '.join(f"{k}: {v:,}" for k, v in cov.get('by_asset', {}).items())}
            </div>
        </div>
    </div>
    """


def _render_recos(text: str | None) -> str:
    if not text:
        return '<div class="empty-state">No Qwen recommendations — run polymarket_analysis_qwen</div>'
    return f"<pre>{esc(text[-4000:])}</pre>"


# ─────────────────────────────────────────────────────────────────────────────
# System-Flow tab — live interactive pipeline visualization
# ─────────────────────────────────────────────────────────────────────────────
_FLOW_CACHE_PATH = Path(__file__).parent / "data" / "flow_cache.json"
_FLOW_CACHE_TTL = 60.0  # seconds


def _gather_flow_data() -> dict:
    """Snapshot the live pipeline: data sources, features, model, rules, gates,
    last decision. Cached 60s on disk — fresh enough for human viewing, avoids
    24s render time on every HTTP hit."""
    import time as _t
    # Cache check
    try:
        from . import polymarket_scalp_db as _scdb4
        _cached = _scdb4.kv_get("flow_cache")
        if _cached and (_t.time() - _cached.get("_ts", 0)) < _FLOW_CACHE_TTL:
            return _cached
    except Exception:
        pass
    st = Store()

    # --- Live feature compute on a current market (best-effort) ---
    feature_values: dict = {}
    sample_market = None
    try:
        from . import polymarket_feed as feed
        from . import polymarket_features as ft
        markets = feed.discover_markets(["BTC"], ["15m"]) or []
        if markets:
            m = markets[0]
            sample_market = m.get("slug")
            symbol = "BTCUSDT"
            kl = feed.fetch_binance_klines(symbol, "15m", limit=200)
            ctx = {
                "asset": "BTC", "tf": "15m",
                "hour_utc": datetime.now(timezone.utc).hour,
                "binance_symbol": symbol,
                "condition_id": m.get("condition_id"),
                "market_start_ts": m.get("end_ts", 0) - 900,
                "market_end_ts": m.get("end_ts", 0),
            }
            feature_values = ft.compute_all(kl, ctx) or {}
    except Exception:
        feature_values = {}

    # Group features by source/tier for the flow display
    def _fv(name):
        v = feature_values.get(name)
        if v is None:
            return None
        try:
            return round(float(v), 4)
        except Exception:
            return str(v)

    feature_groups = {
        "Binance klines": ["rsi_div", "macd_div", "vwap_fade", "bb_revert",
                            "obv_div", "cvd_div", "ofi", "realized_vol",
                            "htf_rsi", "htf_macd", "htf_bb_pos", "liq_cluster",
                            "rel_strength_btc", "htf_align"],
        "Polymarket book": ["poly_book_imbalance", "poly_implied_p",
                            "poly_spread_pct", "book_imbalance",
                            "book_depth_ratio", "book_wall"],
        "Binance derivs": ["funding_extreme", "funding_momentum", "oi_delta",
                           "top_trader_lsr", "taker_lsr", "liquidation_imbalance"],
        "Alt-data (free APIs)": ["spot_perp_basis", "stable_mint_flow",
                                  "funding_divergence"],
        "Hyperliquid on-chain": ["hl_book_imbalance", "hl_taker_flow",
                                  "hl_funding_premium", "hl_oi_velocity"],
        "Meta": ["regime", "time_elapsed_pct", "smart_money", "news_blackout",
                 "poly_velocity"],
    }
    grouped = {}
    for src, names in feature_groups.items():
        grouped[src] = [{"name": n, "value": _fv(n),
                         "live": _fv(n) not in (None, 0, 0.0)}
                        for n in names]

    # --- Model info ---
    model_info = _gather_model_info()

    # --- Hypothesis-engine rules ---
    rules = []
    try:
        from . import polymarket_scalp_db as _scdb2
        wd = _scdb2.kv_get("winning_rules") or {}
        if wd:
            for w in wd.get("winners", [])[:10]:
                preds = " AND ".join(
                    f"{p['feature']}{p['op']}{p['threshold']}"
                    for p in w["rule"]["predicates"])
                rules.append({
                    "cond": preds, "dir": w["rule"]["direction"],
                    "holdout_wr": w["holdout"]["wr"], "holdout_n": w["holdout"]["n"],
                })
    except Exception:
        pass

    # --- Active gates / overrides ---
    overrides = {}
    try:
        from . import polymarket_scalp_db as _scdb6
        overrides = _scdb6.kv_get("runtime_overrides") or {}
    except Exception:
        pass

    # --- Last decision ---
    last_decision = None
    with st._conn() as cx:
        r = cx.execute(
            """SELECT ts, asset, tf, p_up, edge, action, direction, reason,
                      gates_passed, gates_failed
               FROM decisions ORDER BY ts DESC LIMIT 1"""
        ).fetchone()
        if r:
            last_decision = dict(r)

    # --- Live counts ---
    now = int(_t.time())
    with st._conn() as cx:
        d1h = cx.execute("SELECT COUNT(*) n, SUM(CASE WHEN action='TRADE' THEN 1 ELSE 0 END) t "
                         "FROM decisions WHERE ts > ?", (now - 3600,)).fetchone()
        op = cx.execute("SELECT COUNT(*) n FROM trades WHERE status IN ('OPEN','FILLED')").fetchone()
        o_all = cx.execute(
            "SELECT COUNT(*) n, SUM(won) w FROM outcomes o JOIN trades t ON t.id=o.trade_id "
            "JOIN decisions d ON d.id=t.decision_id "
            "WHERE d.condition_id NOT LIKE 'histback_%' AND d.condition_id NOT LIKE 'v1import_%'"
        ).fetchone()

    out = {
        "sample_market": sample_market,
        "feature_groups": grouped,
        "n_features_total": sum(len(v) for v in grouped.values()),
        "n_features_live": sum(1 for v in grouped.values() for f in v if f["live"]),
        "model": model_info,
        "rules": rules,
        "overrides": overrides,
        "last_decision": last_decision,
        "bankroll": st.get_state("bankroll", 0.0),
        "decisions_1h": d1h["n"] if d1h else 0,
        "trades_1h": (d1h["t"] or 0) if d1h else 0,
        "open_positions": op["n"] if op else 0,
        "live_n": o_all["n"] if o_all else 0,
        "live_wins": (o_all["w"] or 0) if o_all else 0,
        "cached_at": int(_t.time()),
    }
    try:
        try:
            from . import polymarket_scalp_db as _scdb5
            _scdb5.kv_set("flow_cache", {**out, "_ts": _t.time()})
        except Exception:
            pass
    except Exception:
        pass
    return out


def _render_system_flow(flow: dict) -> str:
    """Render the interactive pipeline. Data injected as JSON; JS animates it."""
    payload = json.dumps(flow)
    return f"""
<div id="flow-root">
  <div class="flow-toolbar">
    <button class="flow-btn" onclick="flowPulse()">▶ Pulse data through pipeline</button>
    <span class="flow-hint">Click any stage to inspect live values</span>
  </div>
  <div id="flow-canvas"></div>
  <div id="flow-detail" class="flow-detail">
    <div class="empty-state">Click a pipeline stage above to see live detail.</div>
  </div>
</div>
<script>
const FLOW = {payload};
</script>
"""


# ─────────────────────────────────────────────────────────────────────────────
# Main render
# ─────────────────────────────────────────────────────────────────────────────
def render_html(include_whale: bool = True) -> str:
    """Generate complete dashboard HTML with Audit + System-Flow tabs."""
    st = Store()
    state = _gather_state(st)
    stats = _gather_overall_stats(st)
    decisions = _gather_recent_decisions(st, limit=30)
    outcomes = _gather_recent_outcomes(st, limit=30)
    opens = _gather_open_trades(st)
    model_info = _gather_model_info()
    scalp_info = _gather_scalp()
    whale_flows = _gather_whale_flow_live() if include_whale else []
    snap = _load_analysis_snapshot()
    recos = _load_qwen_recos()
    flow = _gather_flow_data()

    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Binary Trade v2 Dashboard</title>
<style>{CSS}</style>
<meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body>
<h1>Binary Trade v2 — Dashboard</h1>
<div class="meta">Generated: {now_str} | Config: {esc(state['config_version'])} | DB: polymarket.db</div>

<div class="tabs">
  <button class="tab-btn active" onclick="showTab('audit')">📊 Audit</button>
  <button class="tab-btn" onclick="showTab('flow')">🔀 System Flow</button>
</div>

<div id="tab-audit" class="tab-panel active">
  <h2>Bot State</h2>
  <div class="section">{_render_state(state)}</div>

  <h2>Performance</h2>
  <div class="section">{_render_overall(stats)}</div>

  <h2>Model</h2>
  <div class="section">{_render_model(model_info)}</div>

  <h2>⚡ Scalp Engine (MR + Meta-Label)</h2>
  <div class="section">{_render_scalp(scalp_info)}</div>

  <h2>Data Coverage</h2>
  <div class="section">{_render_coverage(snap)}</div>

  <h2>Live Whale Flow</h2>
  <div class="section">{_render_whale_flow(whale_flows)}</div>

  <h2>Open Positions</h2>
  <div class="section">{_render_open(opens)}</div>

  <h2>Recent Live Outcomes</h2>
  <div class="section">{_render_outcomes(outcomes)}</div>

  <h2>Recent Decisions (last 30)</h2>
  <div class="section">{_render_decisions(decisions)}</div>

  <h2>Latest Qwen Recommendations</h2>
  <div class="section">{_render_recos(recos)}</div>
</div>

<div id="tab-flow" class="tab-panel">
  <h2>Live Pipeline — how a trade decision is made</h2>
  <div class="meta" style="margin-bottom:12px">
    Sample market: {esc(str(flow.get('sample_market') or '—'))} ·
    {flow['n_features_live']}/{flow['n_features_total']} features live this cycle
  </div>
  {_render_system_flow(flow)}
</div>

<script>
function showTab(name) {{
  document.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('tab-' + name).classList.add('active');
  event.target.classList.add('active');
  if (name === 'flow') renderFlow();
}}

// ── Pipeline stages definition ──────────────────────
function flowStages() {{
  const f = FLOW;
  const m = f.model || {{}};
  const ld = f.last_decision || {{}};
  const liveWR = f.live_n ? (100*f.live_wins/f.live_n).toFixed(1)+'%' : '—';
  return [
    {{ id:'sources', title:'1 · Data Sources',
       sub:'Binance · Polymarket · Binance-derivs · Alt-data · Hyperliquid',
       badge: Object.keys(f.feature_groups).length+' sources', live:true }},
    {{ id:'features', title:'2 · Feature Compute',
       sub:f.n_features_total+' signals computed per market per cycle',
       badge:f.n_features_live+'/'+f.n_features_total+' live',
       live:f.n_features_live>0 }},
    {{ id:'model', title:'3 · Model — XGBoost regime specialists + per-TF calibration',
       sub:(m.type||'—')+' · n_train='+(m.n_train||0)+' · '+(m.calibrated?'calibrated':'uncalibrated'),
       badge:'v'+((m.version||'').slice(0,8)||'—'), live:!!m.loaded }},
    {{ id:'rules', title:'4 · Hypothesis-Engine Rules',
       sub:(f.rules.length||0)+' discovered edge-pocket rules (holdout-validated)',
       badge:f.rules.length+' rules', live:f.rules.length>0 }},
    {{ id:'gates', title:'5 · Risk Gates + Overrides',
       sub:'edge · spread · daily-cap · correlation · auto-applied tunes',
       badge:Object.keys((f.overrides||{{}}).params||{{}}).length+' overrides', live:true }},
    {{ id:'decision', title:'6 · Decision',
       sub:(ld.action||'—')+' '+(ld.direction||'')+' · p_up='+(ld.p_up!=null?Number(ld.p_up).toFixed(3):'—')+' · '+(ld.reason||''),
       badge:ld.action||'—', live:ld.action==='TRADE' }},
    {{ id:'outcome', title:'7 · Execution → Outcome → Retrain loop',
       sub:'live WR '+liveWR+' over '+(f.live_n||0)+' trades · '+(f.open_positions||0)+' open · bankroll $'+Number(f.bankroll||0).toFixed(2),
       badge:liveWR, live:f.live_n>0 }},
  ];
}}

function renderFlow() {{
  const canvas = document.getElementById('flow-canvas');
  if (!canvas || canvas.dataset.rendered) return;
  const stages = flowStages();
  let html = '';
  stages.forEach((s, i) => {{
    html += `<div class="flow-stage" id="stage-${{s.id}}" onclick="flowSelect('${{s.id}}')">
      <span class="flow-badge ${{s.live?'live':''}}">${{s.badge}}</span>
      <div class="stage-title">${{s.title}}</div>
      <div class="stage-sub">${{s.sub}}</div></div>`;
    if (i < stages.length-1)
      html += `<div class="flow-arrow" id="arrow-${{i}}"><span class="pulse"></span>↓</div>`;
  }});
  canvas.innerHTML = html;
  canvas.dataset.rendered = '1';
}}

function flowSelect(id) {{
  document.querySelectorAll('.flow-stage').forEach(s => s.classList.remove('sel'));
  document.getElementById('stage-'+id).classList.add('sel');
  const d = document.getElementById('flow-detail');
  const f = FLOW;
  if (id === 'sources' || id === 'features') {{
    let h = '';
    for (const [src, feats] of Object.entries(f.feature_groups)) {{
      h += `<div style="margin-bottom:12px"><div class="stage-title" style="font-size:13px;color:var(--link)">${{src}}</div><div class="feat-grid">`;
      feats.forEach(ft => {{
        const zero = ft.value===0 || ft.value===null;
        h += `<div class="feat-chip ${{ft.live?'live':''}} ${{zero?'zero':''}}"><span>${{ft.name}}</span><span class="fv">${{ft.value==null?'—':ft.value}}</span></div>`;
      }});
      h += '</div></div>';
    }}
    d.innerHTML = h;
  }} else if (id === 'model') {{
    const m = f.model||{{}};
    let h = `<div class="stage-title">${{m.type||'—'}}</div>
      <div class="stage-sub">version ${{(m.version||'').slice(0,12)}} · n_train ${{m.n_train||0}} · ${{m.n_features||0}} features · ${{m.calibrated?'✅ calibrated':'⚠️ uncalibrated'}}</div>`;
    if (m.regime_counts) {{
      h += '<div class="feat-grid" style="margin-top:10px">';
      for (const [k,v] of Object.entries(m.regime_counts))
        h += `<div class="feat-chip live"><span>${{k}}</span><span class="fv">${{v}}</span></div>`;
      h += '</div>';
    }}
    d.innerHTML = h;
  }} else if (id === 'rules') {{
    if (!f.rules.length) {{ d.innerHTML = '<div class="empty-state">No rules mined yet.</div>'; return; }}
    let h = '<table><tr><th>Condition</th><th>Bet</th><th>Holdout WR</th><th>n</th></tr>';
    f.rules.forEach(r => {{
      const cls = r.holdout_wr>=0.55?'pos':(r.holdout_wr<0.5?'neg':'warn');
      h += `<tr><td class="mono" style="font-size:12px">${{r.cond}}</td><td>${{r.dir}}</td><td class="${{cls}}">${{(100*r.holdout_wr).toFixed(1)}}%</td><td>${{r.holdout_n}}</td></tr>`;
    }});
    h += '</table>';
    d.innerHTML = h;
  }} else if (id === 'gates') {{
    const o = f.overrides||{{}};
    let h = '<div class="stage-title">Active runtime overrides</div><div class="feat-grid" style="margin-top:10px">';
    for (const [k,v] of Object.entries(o.params||{{}}))
      h += `<div class="feat-chip live"><span>${{k}}</span><span class="fv">${{v}}</span></div>`;
    h += '</div>';
    if ((o.dropped_features||[]).length)
      h += `<div class="stage-sub" style="margin-top:10px">Dropped features: ${{o.dropped_features.join(', ')}}</div>`;
    d.innerHTML = h;
  }} else if (id === 'decision') {{
    const ld = f.last_decision||{{}};
    d.innerHTML = `<div class="feat-grid">
      <div class="feat-chip"><span>asset/tf</span><span class="fv">${{ld.asset||'—'}}/${{ld.tf||''}}</span></div>
      <div class="feat-chip"><span>action</span><span class="fv">${{ld.action||'—'}}</span></div>
      <div class="feat-chip"><span>direction</span><span class="fv">${{ld.direction||'—'}}</span></div>
      <div class="feat-chip"><span>p_up</span><span class="fv">${{ld.p_up!=null?Number(ld.p_up).toFixed(4):'—'}}</span></div>
      <div class="feat-chip"><span>edge</span><span class="fv">${{ld.edge!=null?Number(ld.edge).toFixed(4):'—'}}</span></div>
      </div>
      <div class="stage-sub" style="margin-top:10px">reason: ${{ld.reason||'—'}}</div>
      <div class="stage-sub">gates_passed: ${{ld.gates_passed||'—'}}</div>
      <div class="stage-sub">gates_failed: ${{ld.gates_failed||'—'}}</div>`;
  }} else if (id === 'outcome') {{
    const liveWR = f.live_n ? (100*f.live_wins/f.live_n).toFixed(1)+'%' : '—';
    d.innerHTML = `<div class="feat-grid">
      <div class="feat-chip live"><span>live WR</span><span class="fv">${{liveWR}}</span></div>
      <div class="feat-chip"><span>live trades</span><span class="fv">${{f.live_n||0}}</span></div>
      <div class="feat-chip"><span>open</span><span class="fv">${{f.open_positions||0}}</span></div>
      <div class="feat-chip"><span>bankroll</span><span class="fv">$${{Number(f.bankroll||0).toFixed(2)}}</span></div>
      <div class="feat-chip"><span>decisions/1h</span><span class="fv">${{f.decisions_1h||0}}</span></div>
      <div class="feat-chip"><span>trades/1h</span><span class="fv">${{f.trades_1h||0}}</span></div>
      </div>
      <div class="stage-sub" style="margin-top:10px">Resolved outcomes feed back into training → hourly retrain when drift detected. Closed loop.</div>`;
  }}
}}

function flowPulse() {{
  renderFlow();
  const stages = flowStages();
  let i = 0;
  function step() {{
    if (i >= stages.length) return;
    const stage = document.getElementById('stage-'+stages[i].id);
    if (stage) {{
      stage.classList.add('firing');
      setTimeout(() => stage.classList.remove('firing'), 500);
    }}
    const arrow = document.getElementById('arrow-'+i);
    if (arrow) {{
      arrow.classList.add('firing');
      setTimeout(() => arrow.classList.remove('firing'), 500);
    }}
    i++;
    setTimeout(step, 350);
  }}
  step();
}}
</script>

</body>
</html>"""


def write_dashboard(out_path: Path | None = None,
                    include_whale: bool = True) -> Path:
    """Render and write dashboard to disk. Returns output path."""
    out = out_path or DEFAULT_OUT
    out.parent.mkdir(parents=True, exist_ok=True)
    html = render_html(include_whale=include_whale)
    out.write_text(html)
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Optional HTTP server mode
# ─────────────────────────────────────────────────────────────────────────────
def serve(port: int = 8765, include_whale: bool = True):
    """Run lightweight HTTP server that regenerates on every request."""
    from http.server import HTTPServer, BaseHTTPRequestHandler

    class _H(BaseHTTPRequestHandler):
        def do_GET(self):
            try:
                html = render_html(include_whale=include_whale)
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(html.encode("utf-8"))
            except Exception as e:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(f"Error: {e}".encode("utf-8"))

        def log_message(self, *args):
            return  # silence

    srv = HTTPServer(("127.0.0.1", port), _H)
    print(f"Dashboard serving at http://127.0.0.1:{port}/  (Ctrl+C to stop)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=str, default=None,
                    help="Output path (default: data/dashboard.html)")
    ap.add_argument("--serve", type=int, default=None,
                    help="Run HTTP server on PORT instead of writing file")
    ap.add_argument("--no-whale", action="store_true",
                    help="Skip live whale-flow fetch (faster, offline)")
    args = ap.parse_args()
    include_whale = not args.no_whale

    if args.serve:
        serve(port=args.serve, include_whale=include_whale)
    else:
        out = write_dashboard(Path(args.out) if args.out else None,
                              include_whale=include_whale)
        print(f"Dashboard written → {out}")
        print(f"Open: file://{out}")


if __name__ == "__main__":
    main()
