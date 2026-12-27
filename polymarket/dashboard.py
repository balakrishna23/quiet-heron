#!/usr/bin/env python3
"""
Paisal Agent Dashboard Generator
Reads live agent data files and writes an HTML dashboard to logs/dashboard_latest.html
Run manually or via launchd every hour.
"""

import json
import os
import pathlib
import sqlite3
import sys
import time as _time
import urllib.request
import urllib.error
from datetime import datetime, timezone, timedelta

BASE    = pathlib.Path(__file__).parent
LOGS    = BASE / "logs"
OUT     = LOGS / "dashboard_latest.html"
_CT_DATA = BASE / "copytrade" / "data"
_BT_DATA = BASE / "binarytrade" / "data"
JOURNAL = _CT_DATA / "copy_trade_journal.jsonl"

LOGS.mkdir(exist_ok=True)

# Collect non-fatal load warnings so they can be surfaced in the HTML banner
# instead of silently swallowed. Previously any corrupt JSON/JSONL file just
# returned {} or [] and the dashboard rendered a zeroed view with no hint why.
_DASHBOARD_WARNINGS: list = []

# ── R17 Surgery 3: housekeeping — prune stale dashboard snapshots ────────────
# Run BEFORE the render kicks off so the new dashboard_latest always has
# free disk + clean archive. Fully defensive — a prune failure is logged
# but never breaks the render path.
try:
    from agent_housekeeping import prune_logs_dir as _prune_logs_dir
    _prune_result = _prune_logs_dir(LOGS)
    if _prune_result.get("deleted", 0) > 0 or _prune_result.get("errors", 0) > 0:
        _err_tail = (
            f" ({_prune_result['errors']} errors, first: {_prune_result.get('first_error','?')})"
            if _prune_result.get("errors", 0) > 0 else ""
        )
        print(
            f"[dashboard] housekeeping: pruned {_prune_result['deleted']} stale "
            f"snapshots ({_prune_result['bytes_freed'] / 1e6:.1f} MB freed){_err_tail}",
            file=sys.stderr, flush=True,
        )
except Exception as _house_err:  # noqa: BLE001
    print(f"[dashboard] housekeeping skipped: {_house_err}",
          file=sys.stderr, flush=True)

# ── helpers ───────────────────────────────────────────────────────────────────

def load_json(path, default=None):
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return default if default is not None else {}
    except Exception as e:
        _DASHBOARD_WARNINGS.append(f"{path.name}: {type(e).__name__}: {e}")
        print(f"[dashboard] WARN load_json({path.name}): {e}", file=sys.stderr)
        return default if default is not None else {}

def load_jsonl(path):
    try:
        out = []
        for ln, line in enumerate(path.read_text().splitlines(), 1):
            if not line.strip():
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError as e:
                _DASHBOARD_WARNINGS.append(f"{path.name}:{ln}: {e}")
                print(f"[dashboard] WARN load_jsonl({path.name}:{ln}): {e}", file=sys.stderr)
        return out
    except FileNotFoundError:
        return []
    except Exception as e:
        _DASHBOARD_WARNINGS.append(f"{path.name}: {type(e).__name__}: {e}")
        print(f"[dashboard] WARN load_jsonl({path.name}): {e}", file=sys.stderr)
        return []

def pct(n, d):
    return f"{n/d*100:.1f}%" if d else "—"

def usd(v):
    color = "pos" if v > 0 else ("neg" if v < 0 else "")
    sign  = "+" if v > 0 else ""
    return f'<span class="{color}">{sign}${v:,.2f}</span>'

def usd_plain(v):
    return f"${v:,.2f}"

def age(ts_str):
    try:
        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        # Handle naive timestamps (no timezone) — assume UTC
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        delta = datetime.now(timezone.utc) - ts
        mins  = int(delta.total_seconds() // 60)
        if mins < 0:
            return "just now"
        if mins < 60:
            return f"{mins}m ago"
        if mins < 1440:
            return f"{mins//60}h {mins%60}m ago"
        return f"{mins//1440}d {(mins%1440)//60}h ago"
    except Exception:
        return "?"

def esc(s):
    return str(s).replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")

def freshness_badge(ts_str, thresholds=(5, 30)):
    """Return a colored pill showing data age. Green < 5m, amber < 30m, red >= 30m.
    thresholds: (green_max_mins, amber_max_mins)"""
    if not ts_str:
        return '<span class="badge-fresh fresh-unknown">? unknown</span>'
    try:
        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        delta = datetime.now(timezone.utc) - ts
        mins  = int(delta.total_seconds() // 60)
        label = age(ts_str)
        if mins < 0:
            cls = "fresh-live"
            txt = "● live"
        elif mins < thresholds[0]:
            cls = "fresh-live"
            txt = f"● {label}"
        elif mins < thresholds[1]:
            cls = "fresh-warm"
            txt = f"◑ {label}"
        else:
            cls = "fresh-stale"
            txt = f"○ {label}"
        return f'<span class="badge-fresh {cls}">{txt}</span>'
    except Exception:
        return '<span class="badge-fresh fresh-unknown">? unknown</span>'

# ── Polymarket top markets (Gamma API) ───────────────────────────────────────

def fetch_top_markets(hours_ahead: float = 6, fetch_limit: int = 200) -> list:
    """Fetch Polymarket markets closing within `hours_ahead` hours, sorted by volume desc."""
    end_max = (datetime.now(timezone.utc) + timedelta(hours=hours_ahead)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    url = (
        f"https://gamma-api.polymarket.com/markets"
        f"?order=volume&ascending=false&limit={fetch_limit}"
        f"&active=true&closed=false&end_date_max={end_max}"
    )
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "paisal-dashboard/1.0"})
        with urllib.request.urlopen(req, timeout=8) as resp:
            markets = json.loads(resp.read().decode())
        # Client-side guard: keep only markets genuinely closing within the window
        now = datetime.now(timezone.utc)
        cutoff = now + timedelta(hours=hours_ahead)
        filtered = []
        for m in markets:
            end_str = m.get("endDate") or m.get("endDateIso") or ""
            if not end_str:
                continue
            try:
                dt = datetime.fromisoformat(end_str.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                if now <= dt <= cutoff:
                    filtered.append(m)
            except Exception:
                continue
        return filtered
    except Exception as e:
        print(f"[dashboard] WARN fetch_top_markets: {e}", file=sys.stderr)
        return []

def _vol_fmt(v) -> str:
    """Format USDC volume as $1.2M / $450K / $12K."""
    try:
        v = float(v)
    except Exception:
        return "—"
    if v >= 1_000_000:
        return f"${v/1_000_000:.1f}M"
    if v >= 1_000:
        return f"${v/1_000:.0f}K"
    return f"${v:.0f}"

def _odds_bar(tokens) -> str:
    """Render a compact YES/NO odds bar from token list."""
    try:
        yes_p = no_p = None
        for t in tokens:
            outcome = (t.get("outcome") or "").upper()
            price   = float(t.get("price") or 0)
            if outcome == "YES":
                yes_p = price
            elif outcome == "NO":
                no_p = price
        if yes_p is None or no_p is None:
            return "—"
        yes_pct = round(yes_p * 100)
        no_pct  = round(no_p  * 100)
        return (
            f'<span class="pos" style="font-weight:600">YES {yes_pct}%</span>'
            f'<span class="dim"> / </span>'
            f'<span class="neg" style="font-weight:600">NO {no_pct}%</span>'
        )
    except Exception:
        return "—"

def _close_str(end_date: str) -> str:
    """Human-readable close date (e.g. 'Apr 30' or '3d 2h')."""
    if not end_date:
        return "—"
    try:
        dt = datetime.fromisoformat(end_date.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = dt - datetime.now(timezone.utc)
        days  = delta.days
        hrs   = int(delta.total_seconds() // 3600)
        if days < 0:
            return "closed"
        if days == 0:
            return f"{hrs}h"
        if days < 3:
            return f"{days}d {hrs % 24}h"
        return dt.strftime("%-d %b")
    except Exception:
        return "—"

_top_markets     = fetch_top_markets(hours_ahead=6)[:10]
_top_markets_ts  = datetime.now(timezone.utc).strftime("%H:%M UTC")

# ── R14: event-log + bandit + graduate-candidate helpers ────────────────────
# Read-only sqlite access to events.db (Phase 1 event stream) and a defensive
# import of the Phase-2 Thompson bandit. All readers swallow exceptions and
# return empty/neutral values so a missing or locked DB never breaks the
# dashboard render.
_EVENTS_DB_PATH = _CT_DATA / "events.db"

# Defensive bandit import — agent_bandit may be absent or fail to import on
# older python; we never want that to take the dashboard down.
try:
    from agent_bandit import get_bandit as _get_bandit  # type: ignore  # noqa: E402
    _BANDIT_AVAILABLE = True
except Exception as _bandit_imp_err:
    _BANDIT_AVAILABLE = False
    _DASHBOARD_WARNINGS.append(f"agent_bandit unavailable: {_bandit_imp_err}")
    def _get_bandit():  # type: ignore[misc]
        return None


def _evdb_connect():
    """Return a read-only connection to events.db, or None on failure."""
    if not _EVENTS_DB_PATH.exists():
        return None
    try:
        conn = sqlite3.connect(
            f"file:{_EVENTS_DB_PATH}?mode=ro", uri=True, timeout=2.0
        )
        conn.row_factory = sqlite3.Row
        return conn
    except sqlite3.Error:
        return None


def _load_event_stats(hours: float) -> dict:
    """Counts by type within the last `hours`, plus latest event ts."""
    out = {"counts": {}, "total": 0, "latest_ts": None}
    conn = _evdb_connect()
    if conn is None:
        return out
    try:
        cutoff = _time.time() - hours * 3600.0
        rows = conn.execute(
            "SELECT type, COUNT(*) AS n FROM events "
            "WHERE ts >= ? GROUP BY type",
            (cutoff,),
        ).fetchall()
        out["counts"] = {r["type"]: r["n"] for r in rows}
        out["total"] = sum(out["counts"].values())
        latest = conn.execute("SELECT MAX(ts) AS hi FROM events").fetchone()
        if latest and latest["hi"]:
            out["latest_ts"] = float(latest["hi"])
    except sqlite3.Error:
        pass
    finally:
        try: conn.close()
        except Exception: pass
    return out


def _load_event_rejections(hours: float, limit: int = 8) -> list[tuple[str, int]]:
    """Top `limit` rejection reasons in the window. Returns [(reason, count), …]."""
    conn = _evdb_connect()
    if conn is None:
        return []
    try:
        cutoff = _time.time() - hours * 3600.0
        rows = conn.execute(
            "SELECT payload_json FROM events "
            "WHERE type = 'signal_rejected' AND ts >= ?",
            (cutoff,),
        ).fetchall()
    except sqlite3.Error:
        rows = []
    finally:
        try: conn.close()
        except Exception: pass
    counts: dict[str, int] = {}
    for r in rows:
        try:
            p = json.loads(r["payload_json"])
        except Exception:
            continue
        reason = str(p.get("reason", "(unknown)"))
        counts[reason] = counts.get(reason, 0) + 1
    return sorted(counts.items(), key=lambda kv: -kv[1])[:limit]


def _load_copy_scores_dict() -> dict:
    """Read copy_scores.json — flat {wallet: stats_dict}. Used by bandit + candidates."""
    p = BASE / "copy_scores.json"
    try:
        with open(p, "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _load_bandit_snapshot(scores_dict: dict, top_n: int = 20) -> list[dict]:
    """
    Per-wallet bandit posterior snapshot for the top-N most-active wallets.
    Returns rows with: wallet, name, n_resolved, posterior_mean, alpha, beta,
    sampled_mult, base_band ('LOW'/'HOLD'/'HIGH'), recent_pnl.
    """
    if not _BANDIT_AVAILABLE or not scores_dict:
        return []
    bandit = _get_bandit()
    if bandit is None:
        return []
    # Sort wallets by n_resolved desc — those are the wallets the bandit has
    # the strongest opinions on, so the most useful diagnostic snapshot.
    ranked = sorted(
        (
            (w, e) for w, e in scores_dict.items()
            if isinstance(e, dict) and int(e.get("copy_resolved", 0) or 0) >= 1
        ),
        key=lambda kv: -int(kv[1].get("copy_resolved", 0) or 0),
    )[:top_n]
    out: list[dict] = []
    for wallet, entry in ranked:
        try:
            mult, info = bandit.sample_multiplier(wallet)
        except Exception:
            continue
        post_mean = float(info.get("posterior_mean", 0.5))
        # Band classification — visual at-a-glance: would bandit have shrunk
        # this trade ('LOW'), held it ('HOLD'), or grown it ('HIGH')?
        if mult < 0.85:
            band = "LOW"
        elif mult > 1.15:
            band = "HIGH"
        else:
            band = "HOLD"
        out.append({
            "wallet": wallet,
            "name": str(entry.get("name") or wallet[:10]),
            "n_resolved": int(entry.get("copy_resolved", 0) or 0),
            "wins": int(entry.get("copy_wins", 0) or 0),
            "losses": int(entry.get("copy_losses", 0) or 0),
            "alpha": round(float(info.get("alpha", 1.0)), 2),
            "beta": round(float(info.get("beta", 1.0)), 2),
            "posterior_mean": post_mean,
            "sampled_p": round(float(info.get("sampled_p", post_mean)), 3),
            "sampled_mult": round(mult, 3),
            "band": band,
            "copy_pnl": float(entry.get("copy_pnl", 0.0) or 0.0),
        })
    return out


def _load_grad_candidates(
    scores_dict: dict,
    rules: dict,
    limit: int = 10,
) -> list[dict]:
    """
    Wallets that have started accumulating copy outcomes but haven't met all
    three promotion thresholds yet. Sorted by composite progress score.
    """
    if not scores_dict:
        return []
    min_n = int(rules.get("min_resolved", 10) or 10)
    min_roi = float(rules.get("min_realized_roi_pct", 5.0) or 5.0)
    min_pnl = float(rules.get("min_copy_pnl_usd", 5.0) or 5.0)
    rows: list[dict] = []
    for wallet, entry in scores_dict.items():
        if not isinstance(entry, dict):
            continue
        n = int(entry.get("copy_resolved", 0) or 0)
        if n < 3 or n >= min_n:
            # n >= min_n means they're already promotable (graduates section
            # will show them); n < 3 is too early to bother.
            continue
        roi = float(entry.get("avg_roi_pct", 0.0) or 0.0)
        pnl = float(entry.get("copy_pnl", 0.0) or 0.0)
        if roi >= min_roi and pnl >= min_pnl and n >= min_n:
            continue  # already qualifying
        # Composite progress: ratio against each threshold, capped 0..1, summed
        prog_n   = min(1.0, n / min_n) if min_n > 0 else 0.0
        prog_roi = min(1.0, max(0.0, roi / min_roi)) if min_roi > 0 else 0.0
        prog_pnl = min(1.0, max(0.0, pnl / min_pnl)) if min_pnl > 0 else 0.0
        composite = prog_n + prog_roi + prog_pnl
        rows.append({
            "wallet": wallet,
            "name": str(entry.get("name") or wallet[:10]),
            "n": n, "min_n": min_n, "prog_n": prog_n,
            "roi": roi, "min_roi": min_roi, "prog_roi": prog_roi,
            "pnl": pnl, "min_pnl": min_pnl, "prog_pnl": prog_pnl,
            "wins": int(entry.get("copy_wins", 0) or 0),
            "losses": int(entry.get("copy_losses", 0) or 0),
            "composite": composite,
        })
    rows.sort(key=lambda r: -r["composite"])
    return rows[:limit]


def _load_recent_activity(minutes: float = 30.0, limit: int = 200) -> list[dict]:
    """
    Build the per-event activity feed from events.db (Phase 1 stream).
    Replaces the legacy log-tail parser. Output shape matches the old one
    so the downstream aggregation + HTML rendering stays intact:

        {ts: iso, kind: SIGNAL|SKIP|FILL, leader: name, leader_addr: 0x…,
         market: str, reason: str, action?: BUY|SELL}
    """
    conn = _evdb_connect()
    if conn is None:
        return []
    try:
        cutoff = _time.time() - minutes * 60.0
        rows = conn.execute(
            "SELECT ts, type, wallet, payload_json FROM events "
            "WHERE ts >= ? AND type IN "
            "('signal_generated','signal_rejected','copy_placed','copy_filled') "
            "ORDER BY ts DESC LIMIT ?",
            (cutoff, limit),
        ).fetchall()
    except sqlite3.Error:
        rows = []
    finally:
        try: conn.close()
        except Exception: pass
    out: list[dict] = []
    for r in rows:
        try:
            p = json.loads(r["payload_json"]) if r["payload_json"] else {}
        except Exception:
            p = {}
        ts_iso = datetime.fromtimestamp(float(r["ts"]), tz=timezone.utc).isoformat()
        wallet = str(r["wallet"] or "").lower()
        name = str(p.get("source_name") or wallet[:12] or "?")
        market = str(p.get("question") or p.get("market") or "")[:60]
        _type = str(r["type"])
        if _type == "signal_generated":
            kind = "SIGNAL"
            reason = f"tier={p.get('tier','?')}"
            action = "BUY"
        elif _type == "signal_rejected":
            kind = "SKIP"
            reason = str(p.get("reason") or "?")[:40]
            action = ""
        elif _type in ("copy_placed", "copy_filled"):
            kind = "FILL"
            reason = "order placed" if _type == "copy_placed" else "filled"
            action = ""
        else:
            continue
        entry = {
            "ts": ts_iso, "kind": kind,
            "leader": name, "leader_addr": wallet,
            "market": market, "reason": reason,
        }
        if action:
            entry["action"] = action
        out.append(entry)
    # Reverse so oldest first (matching legacy shape that downstream code expects)
    out.reverse()
    return out


def _progress_bar(frac: float, width_px: int = 60) -> str:
    """Inline HTML progress bar used by graduate-candidates panel."""
    pct_w = max(0, min(100, int(round(frac * 100))))
    color = "var(--pos)" if frac >= 1.0 else (
        "var(--warn)" if frac >= 0.5 else "var(--neg)"
    )
    return (
        f'<div style="display:inline-block;width:{width_px}px;height:8px;'
        f'background:rgba(255,255,255,.08);border-radius:4px;vertical-align:middle">'
        f'<div style="width:{pct_w}%;height:100%;background:{color};'
        f'border-radius:4px"></div></div>'
    )


# ── load data ─────────────────────────────────────────────────────────────────

REFRESH_INTERVAL = 30  # seconds — data is live from chain daemon

now_utc  = datetime.now(timezone.utc)
now_str  = now_utc.strftime("%Y-%m-%d %H:%M UTC")
next_run = (now_utc + timedelta(seconds=REFRESH_INTERVAL)).strftime("%H:%M UTC")
entries    = load_jsonl(JOURNAL)
agent_st   = load_json(_CT_DATA / "agent_status.json")
wilson_ci_st = load_json(_CT_DATA / "wilson_chain_ingest_status.json")
wilson_sc_st = load_json(_CT_DATA / "wilson_scorer_status.json")
watchdog_st  = load_json(_CT_DATA / "watchdog_status.json")
binarytrade_st = load_json(_BT_DATA / "binarytrade_status.json")
leader     = load_json(_CT_DATA / "wilson_leader.json")
copy_sc = load_json(_CT_DATA / "copy_score.json")
graduates_json = load_json(_CT_DATA / "copy_graduates.json")
harvest = load_json(_CT_DATA / "harvest_ledger.json", default=[])
wh      = load_json(_CT_DATA / "wallet_history.json")
reconcile_data = load_json(_CT_DATA / "reconcile_report.json")

# ── R14: event-log + bandit + candidates data ────────────────────────────────
# Loaded once at the top of the render so downstream HTML builders can format
# without re-hitting sqlite/disk. All calls are defensive (return empty on err).
_event_stats_24h = _load_event_stats(24.0)
_event_stats_7d  = _load_event_stats(168.0)
_event_rejections_24h = _load_event_rejections(24.0, limit=8)
_event_latest_ts = _event_stats_7d.get("latest_ts")
# Render a ISO string for freshness_badge compatibility — it expects ISO-ish
# text. The badge helper handles None gracefully.
_event_latest_iso = (
    datetime.fromtimestamp(_event_latest_ts, tz=timezone.utc).isoformat()
    if _event_latest_ts else None
)

_copy_scores_flat = _load_copy_scores_dict()
_bandit_rows      = _load_bandit_snapshot(_copy_scores_flat, top_n=20)
_grad_cand_rules  = (
    graduates_json.get("promotion_rules", {})
    if isinstance(graduates_json, dict) else {}
)
_grad_candidates  = _load_grad_candidates(_copy_scores_flat, _grad_cand_rules, limit=12)

# ── R15: Today's Take data (hero strip) ──────────────────────────────────────
# Distill the most decision-relevant metrics into a single horizontal strip that
# sits at the top of the Leaders tab. Everything else below is drill-down.
_today_utc_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

copies  = [e for e in entries if e.get("event") == "COPY"]
exits   = [e for e in entries if e.get("event") == "EXIT"]
wins    = [e for e in entries if e.get("event") == "WIN"]
losses  = [e for e in entries if e.get("event") == "LOSS"]
resolved = wins + losses  # all resolved outcomes

cutoff_6h = datetime.now(timezone.utc) - timedelta(hours=6)
def after_cutoff(e):
    try:
        return datetime.fromisoformat(e.get("ts","").replace("Z","+00:00")) > cutoff_6h
    except Exception:
        return False

copies_6h   = [e for e in copies if after_cutoff(e)]
wins_6h     = [e for e in wins   if after_cutoff(e)]
losses_6h   = [e for e in losses if after_cutoff(e)]
resolved_6h = wins_6h + losses_6h
pnl_6h      = sum(e.get("pnl", 0) for e in resolved_6h)
total_pnl   = sum(e.get("pnl", 0) for e in resolved)
total_dep   = sum(e.get("size_usdc", 0) for e in copies)
dep_6h      = sum(e.get("size_usdc", 0) for e in copies_6h)
harvest_pnl = harvest[-1].get("cumulative", 0) if isinstance(harvest, list) and harvest else 0.0

# Cumulative average win / loss per trade (running edge metric)
_win_pnls    = [e.get("pnl", 0) for e in wins]
_loss_pnls   = [e.get("pnl", 0) for e in losses]
_win_pnls_6h = [e.get("pnl", 0) for e in wins_6h]
_loss_pnls_6h= [e.get("pnl", 0) for e in losses_6h]
avg_win_all  = (sum(_win_pnls)  / len(_win_pnls))  if _win_pnls  else 0.0
avg_loss_all = (sum(_loss_pnls) / len(_loss_pnls)) if _loss_pnls else 0.0
avg_win_6h   = (sum(_win_pnls_6h)  / len(_win_pnls_6h))  if _win_pnls_6h  else None
avg_loss_6h  = (sum(_loss_pnls_6h) / len(_loss_pnls_6h)) if _loss_pnls_6h else None
cum_avg_pnl  = total_pnl / len(resolved) if resolved else 0.0
cum_avg_6h   = pnl_6h / len(resolved_6h) if resolved_6h else None

# ── phantom open-copy detection ───────────────────────────────────────────────
# A COPY event is "resolved" when we see a WIN/LOSS with the same token_id.
# Anything else is still open. A copy that's been open >48h is almost certainly
# a ghost-bag from a market that'll never resolve through our WIN/LOSS path
# (e.g. manual redeem, market closed silently, wallet evicted). Surface the
# count so "Trades Placed" isn't quietly inflated forever.
_resolved_tokens = {e.get("token_id") for e in resolved if e.get("token_id")}
_open_copies = []
_stale_open_copies = []  # >48h with no resolution
_stale_cutoff = datetime.now(timezone.utc) - timedelta(hours=48)
for _c in copies:
    _tok = _c.get("token_id")
    if not _tok or _tok in _resolved_tokens:
        continue
    _open_copies.append(_c)
    try:
        _c_ts = datetime.fromisoformat(_c.get("ts","").replace("Z","+00:00"))
        if _c_ts.tzinfo is None:
            _c_ts = _c_ts.replace(tzinfo=timezone.utc)
        if _c_ts < _stale_cutoff:
            _stale_open_copies.append(_c)
    except Exception:
        pass
_open_count  = len(_open_copies)
_stale_count = len(_stale_open_copies)
_stale_dep   = sum(_c.get("size_usdc", 0) for _c in _stale_open_copies)

# ── Today's Take: aggregate decision-relevant numbers for the hero strip ─────
def _after_today(e) -> bool:
    try:
        _t = datetime.fromisoformat(e.get("ts","").replace("Z","+00:00"))
        if _t.tzinfo is None:
            _t = _t.replace(tzinfo=timezone.utc)
        return _t >= _today_utc_start
    except Exception:
        return False

_pnl_today = sum(e.get("pnl", 0) for e in resolved if _after_today(e))
_wins_today   = sum(1 for e in wins   if _after_today(e))
_losses_today = sum(1 for e in losses if _after_today(e))
_copies_today = sum(1 for e in copies if _after_today(e))

_signals_24h_hero = int(_event_stats_24h["counts"].get("signal_generated", 0))
_copies_24h_hero  = int(_event_stats_24h["counts"].get("copy_filled", 0) or _event_stats_24h["counts"].get("copy_placed", 0))
_rejected_24h_hero = int(_event_stats_24h["counts"].get("signal_rejected", 0))

# Bandit divergence: fraction of wallets with non-HOLD band (LOW or HIGH). A
# high divergence means the bandit disagrees with flat sizing — worth watching.
if _bandit_rows:
    _bandit_non_hold = sum(1 for r in _bandit_rows if r["band"] != "HOLD")
    _bandit_divergence_pct = 100.0 * _bandit_non_hold / max(1, len(_bandit_rows))
    _bandit_mean_mult = sum(r["sampled_mult"] for r in _bandit_rows) / max(1, len(_bandit_rows))
else:
    _bandit_non_hold = 0
    _bandit_divergence_pct = 0.0
    _bandit_mean_mult = 1.0

_rbw = leader.get("ranked_by_wilson", []) or []
if _rbw:
    board = _rbw
    _board_source = "wilson"
elif leader.get("ranked_by_ev"):
    board = leader.get("ranked_by_ev", [])
    _board_source = "ev_fallback"
    _DASHBOARD_WARNINGS.append(
        "wilson_leader.json has no ranked_by_wilson survivors — "
        "falling back to ranked_by_ev (no Wilson gate passed)"
    )
    print("[dashboard] WARN: ranked_by_wilson empty → falling back to ranked_by_ev", file=sys.stderr)
elif leader.get("ranked"):
    board = leader.get("ranked", [])
    _board_source = "ranked_only"
    _DASHBOARD_WARNINGS.append(
        "wilson_leader.json only has a raw 'ranked' list — "
        "no ranked_by_wilson or ranked_by_ev present"
    )
else:
    board = []
    _board_source = "none"
top5   = board[:20]  # sorted by Wilson score (gated at WILSON_GATE_FLOOR)
scores = copy_sc.get("scores", {})

# ── addr display helpers (full address + copy button) ────────────────────────
# Maps name (first-10-hex truncation) and addr (full 42-char) → {addr, username}.
_addr_lookup: dict = {}
for _w in board:
    _fa = (_w.get("addr") or "").strip()
    _nm = (_w.get("name") or "").strip()
    _un = (_w.get("username") or "").strip()   # Polymarket pseudonym if fetched
    # Discard malformed usernames: Polymarket API leaks two kinds of internal IDs:
    # 1) "0xABCD…-1774537366677" — checksummed addr + numeric timestamp
    # 2) "4-14", "3-7" etc — pure numeric internal IDs (digits-dash-digits)
    # Neither is a meaningful display name; fall back to shortened address.
    import re as _re
    if _un.startswith("0x") and len(_un) > 20:
        _un = ""
    elif _re.fullmatch(r'\d+-\d+', _un):
        _un = ""
    if _fa:
        _addr_lookup[_fa.lower()] = {"addr": _fa, "username": _un}
        if _nm:
            _addr_lookup[_nm.lower()] = {"addr": _fa, "username": _un}

def _esc_attr(s: str) -> str:
    return (s.replace("&","&amp;").replace("<","&lt;")
             .replace(">","&gt;").replace('"',"&quot;").replace("'","&#39;"))

def _addr_btn(raw: str) -> str:
    """Render wallet as Polymarket username (if known) or truncated address.
    Full address shown in tooltip on hover.
    """
    _key   = (raw or "").lower().strip()
    _entry = _addr_lookup.get(_key, {})
    _full  = _entry.get("addr", raw or "?")
    _un    = _entry.get("username", "")
    _ea    = _esc_attr(_full)
    if _un:
        _disp    = _esc_attr(_un)
        _tooltip = _esc_attr(f"{_un} · {_full}")
    else:
        _disp    = (_full[:10] + "…" + _full[-4:]) if len(_full) > 18 else _full
        _tooltip = _ea
    return (
        f'<span class="mono" title="{_tooltip}">{_disp}</span>'
    )

# ── per-wallet copy stats from journal ───────────────────────────────────────
from collections import defaultdict
wallet_copy_stats = defaultdict(lambda: {"copies": 0, "wins": 0, "losses": 0, "exits": 0, "pnl": 0.0, "win_pnl": 0.0, "loss_pnl": 0.0, "invested": 0.0, "exit_val": 0.0})
def _src_addr(e):
    """Consistently resolve source wallet from journal entry (wallet_addr or source_wallet)."""
    return (e.get("wallet_addr") or e.get("source_wallet") or "").lower()

for e in copies:
    s = wallet_copy_stats[_src_addr(e)]
    s["copies"]   += 1
    s["invested"] += e.get("size_usdc", 0)
for e in wins:
    s = wallet_copy_stats[_src_addr(e)]
    s["wins"]     += 1
    s["pnl"]      += e.get("pnl", 0)
    s["win_pnl"]  += e.get("pnl", 0)
    s["exit_val"] += e.get("exit_value", 0)
for e in losses:
    s = wallet_copy_stats[_src_addr(e)]
    s["losses"]   += 1
    s["pnl"]      += e.get("pnl", 0)
    s["loss_pnl"] += e.get("pnl", 0)
    s["exit_val"] += e.get("exit_value", 0)
for e in exits:
    s = wallet_copy_stats[_src_addr(e)]
    s["exits"]    += 1

board_gen      = leader.get("generated_at", "")
tracked        = len(wh) if wh else 0
active_wallets = sum(1 for v in wh.values() if v.get("cum_live_tx", 0) > 0) if wh else 0

# ── signal funnel: events.db stream (Phase 1 event log, replaces log-tail) ──
# Previously we parsed the rotating copytrade.log tail to rebuild signal/skip/fill
# history. With the event log now live, read directly from events.db. Same output
# shape so downstream aggregation + HTML rendering stays intact. Single source of
# truth, no log-format coupling, ~290 lines deleted.
_sig_events = _load_recent_activity(minutes=30.0, limit=400)
# ─────────────────────────────────────────────────────────────────────────────

# Aggregate rejection reasons for the last 15 min
_sig_15min_cutoff = datetime.now(timezone.utc) - timedelta(minutes=15)
_sig_signals_15m = 0
_sig_fills_15m   = 0
_sig_skips_15m   = 0
_sig_skip_reasons: dict = {}
for _ev in _sig_events:
    try:
        _ev_ts = datetime.fromisoformat(_ev["ts"])
        if _ev_ts.tzinfo is None:
            _ev_ts = _ev_ts.replace(tzinfo=timezone.utc)
    except Exception:
        continue
    if _ev_ts < _sig_15min_cutoff:
        continue
    if _ev["kind"] == "SIGNAL":
        _sig_signals_15m += 1
    elif _ev["kind"] == "FILL":
        _sig_fills_15m += 1
    elif _ev["kind"] == "SKIP":
        _sig_skips_15m += 1
        _sig_skip_reasons[_ev["reason"]] = _sig_skip_reasons.get(_ev["reason"], 0) + 1

# Hit rate — signals that became fills
_sig_hit_rate = (_sig_fills_15m / _sig_signals_15m * 100.0) if _sig_signals_15m else 0.0

# Build a per-leader list of COPY timestamps from the journal (last 30 min)
# Used to annotate SIGNAL rows with a "Copied?" badge.
_copy_cutoff = datetime.now(timezone.utc) - timedelta(minutes=30)
_journal_copy_ts: dict = {}   # wallet_name -> [datetime, ...]
for _jc in copies:
    try:
        _jc_ts = datetime.fromisoformat(_jc.get("ts", "").replace("Z", "+00:00"))
        if _jc_ts.tzinfo is None:
            _jc_ts = _jc_ts.replace(tzinfo=timezone.utc)
    except Exception:
        continue
    if _jc_ts < _copy_cutoff:
        continue
    _wn = _jc.get("wallet_name") or ""
    if _wn:
        _journal_copy_ts.setdefault(_wn, []).append(_jc_ts)

def _was_copied(leader_name: str, signal_ts_str: str, window_secs: int = 300) -> bool:
    """Return True if the journal has a COPY for leader_name within window_secs after signal_ts."""
    try:
        sig_ts = datetime.fromisoformat(signal_ts_str)
        if sig_ts.tzinfo is None:
            sig_ts = sig_ts.replace(tzinfo=timezone.utc)
    except Exception:
        return False
    for copy_ts in _journal_copy_ts.get(leader_name, []):
        if 0 <= (copy_ts - sig_ts).total_seconds() <= window_secs:
            return True
    return False

def _copy_badge(leader_name: str, signal_ts_str: str) -> str:
    """Return a Copied/Not-copied badge for a SIGNAL row."""
    try:
        sig_ts = datetime.fromisoformat(signal_ts_str)
        if sig_ts.tzinfo is None:
            sig_ts = sig_ts.replace(tzinfo=timezone.utc)
    except Exception:
        return '<span class="dim">—</span>'
    age_secs = (datetime.now(timezone.utc) - sig_ts).total_seconds()
    if _was_copied(leader_name, signal_ts_str):
        return '<span class="pos" style="font-weight:600">✓ Copied</span>'
    if age_secs < 60:
        return '<span class="dim">⏳</span>'
    return '<span class="dim">—</span>'

# Build HTML for the feed
_sig_events_display = list(reversed(_sig_events[-40:]))
_sig_feed_rows = ""
_td_trunc = 'style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap"'
_td_truncate = _td_trunc
_td_reason   = _td_trunc
for _ev in _sig_events_display:
    _t = age(_ev["ts"])
    _k = _ev["kind"]
    _lead_raw = _ev["leader"] or "?"
    # Prefer full addr (leader_addr) so _addr_btn can resolve username from _addr_lookup
    _lead_lookup_key = _ev.get("leader_addr") or _lead_raw
    _lead_html = _addr_btn(_lead_lookup_key)
    # shorten market: strip date suffix, truncate token ids
    _mkt_raw = _ev["market"] or "—"
    if _mkt_raw.startswith("token:"):
        _mkt_display = _mkt_raw[:22] + "…"
    else:
        # strip " - April 13, HH:MMxM-HH:MMxM ET" suffix to save space
        import re as _re_mkt
        _mkt_display = _re_mkt.sub(r'\s*-\s*\w+ \d+,.*$', '', _mkt_raw).strip() or _mkt_raw
        if len(_mkt_display) > 35:
            _mkt_display = _mkt_display[:33] + "…"
    _mkt  = esc(_mkt_display)
    _rsn  = esc((_ev["reason"] or "")[:40])
    if _k == "SIGNAL":
        _action = _ev.get("action", "")
        if _action == "BUY":
            _kind_html = '<span class="badge badge-signal">⬆ BUY</span>'
        elif _action == "SELL":
            _kind_html = '<span class="badge badge-exit">⬇ SELL</span>'
        else:
            _kind_html = '<span class="badge badge-signal">● SIGNAL</span>'
        _copied_html = _copy_badge(_ev["leader"], _ev["ts"])
    elif _k == "FILL":
        _kind_html = '<span class="badge badge-fill">✓ FILL</span>'
        _copied_html = '<span class="dim">—</span>'
    else:
        _kind_html = '<span class="badge badge-skip">⊘ SKIP</span>'
        _copied_html = '<span class="dim">—</span>'
    _sig_feed_rows += f"""
    <tr>
      <td class="dim" {_td_trunc}>{_t}</td>
      <td {_td_trunc}>{_kind_html}</td>
      <td {_td_trunc}>{_lead_html}</td>
      <td {_td_trunc}>{_mkt}</td>
      <td class="mono dim" {_td_trunc}>{_rsn}</td>
      <td style="text-align:center;overflow:hidden;white-space:nowrap">{_copied_html}</td>
    </tr>"""
if not _sig_feed_rows:
    _sig_feed_rows = '<tr><td colspan="6" class="empty-state">No signals in the last 30 min — agent may be idle or log rotated</td></tr>'

# Rejection breakdown bars
_sig_reason_rows = ""
if _sig_skip_reasons:
    _max_reason = max(_sig_skip_reasons.values()) or 1
    for _rsn_name, _cnt in sorted(_sig_skip_reasons.items(), key=lambda kv: -kv[1]):
        _bar_w = int(_cnt / _max_reason * 100)
        _sig_reason_rows += f"""
        <tr>
          <td class="mono" style="width:180px">{esc(_rsn_name)}</td>
          <td><div class="bar-wrap"><div class="bar" style="width:{_bar_w}%;background:#e3b341"></div><span>{_cnt}</span></div></td>
        </tr>"""
else:
    _sig_reason_rows = '<tr><td colspan="2" class="empty-state">No skips in last 15 min</td></tr>'

# ── error log ────────────────────────────────────────────────────────────────
error_entries = load_jsonl(_CT_DATA / "error_log.jsonl")
# Show last 24h of errors
cutoff_24h = datetime.now(timezone.utc) - timedelta(hours=24)
recent_errors = []
for e in error_entries:
    try:
        ts = datetime.fromisoformat(e.get("ts","").replace("Z","+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        if ts > cutoff_24h:
            recent_errors.append(e)
    except Exception:
        recent_errors.append(e)  # include if we can't parse timestamp

# Group by category for summary
from collections import Counter
error_counts = Counter(e.get("category","?") for e in recent_errors)

# ── agent status ─────────────────────────────────────────────────────────────
_ast_ts       = agent_st.get("ts", "")
_ast_cycle    = agent_st.get("cycle", 0)
# ── Config snapshot (from agents.env) ───────────────────────────────────────
_CONFIG_KEYS = ["DRY_RUN", "SIM_START_BALANCE_USDC", "POLY_SIZE_PCT", "MAX_TRADE_PCT",
                "MAX_MARKET_PCT", "MAX_WALLET_PCT", "MAX_CATEGORY_PCT",
                "MAX_RESOLVE_SECS", "MIN_RESOLVE_SECS", "MIN_POLY_PRICE",
                "MAX_COPY_ENTRY_PRICE", "TOP_N_WALLETS", "AI_LEADERBOARD_ENABLED",
                "BANDIT_PHASE", "STOP_LOSS_THRESHOLD", "PROFIT_TAKE_THRESHOLD",
                "MAX_DRAWDOWN_24H_PCT", "MAX_DRAWDOWN_7D_PCT"]
_config_dict: dict = {}
try:
    _env_path = pathlib.Path.home() / ".config" / "paisal" / "agents.env"
    for _ln in _env_path.read_text().splitlines():
        _ln = _ln.strip()
        if not _ln or _ln.startswith("#") or "=" not in _ln:
            continue
        _k, _, _v = _ln.partition("=")
        if _k.strip() in _CONFIG_KEYS:
            _config_dict[_k.strip()] = _v.strip()
except Exception:
    pass
_config_rows = "".join(
    f'<tr><td class="mono">{k}</td><td class="mono">{v}</td></tr>'
    for k, v in sorted(_config_dict.items())
) or '<tr><td colspan="2" class="dim">agents.env not found</td></tr>'

_ast_phase    = agent_st.get("phase", "UNKNOWN")
_ast_pid      = agent_st.get("pid", "?")
_ast_rescan   = agent_st.get("secs_to_rescan", 0)
_ast_watched  = agent_st.get("watched_wallets", 0)
_ast_stats    = agent_st.get("stats", {})
_ast_signals  = _ast_stats.get("signals", 0)
_ast_copies   = _ast_stats.get("copies", 0)
_ast_fills    = _ast_stats.get("fills", 0)
_ast_daily    = _ast_stats.get("daily_trades", 0)
_ast_deployed = _ast_stats.get("deployed_usdc", 0.0)

def _agent_status_cls_dot(ts, running_thresh=60, stalled_thresh=600):
    """Return (css_class, dot, label) based on heartbeat age."""
    if not ts:
        return "agent-stopped", "○", "NOT STARTED"
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        age_s = (datetime.now(timezone.utc) - dt).total_seconds()
        if age_s < running_thresh:  return "agent-running", "●", "RUNNING"
        if age_s < stalled_thresh:  return "agent-stalled", "◑", "STALLED"
        return "agent-stopped", "○", "STOPPED"
    except Exception:
        return "agent-stopped", "○", "STOPPED"

# Copy-trade agent
_agent_status_cls, _agent_status_dot, _agent_status_text = _agent_status_cls_dot(_ast_ts, 60, 600)
_rescan_str    = f"{_ast_rescan//60}m{_ast_rescan%60:02d}s" if _ast_rescan > 0 else "NOW"
_heartbeat_str = age(_ast_ts) if _ast_ts else "never"

# Wilson chain-ingest agent (dedicated status file)
_wci_ts      = wilson_ci_st.get("ts", "")
_wci_pid     = wilson_ci_st.get("pid", "?")
_wci_cycle   = wilson_ci_st.get("cycle", 0)
_wci_phase   = wilson_ci_st.get("phase", "?")
_wci_stats   = wilson_ci_st.get("stats", {})
_wci_cls, _wci_dot, _wci_label = _agent_status_cls_dot(_wci_ts, 120, 300)

# Wilson scorer agent (dedicated status file)
_wsc_ts      = wilson_sc_st.get("ts", "")
_wsc_pid     = wilson_sc_st.get("pid", "?")
_wsc_cycle   = wilson_sc_st.get("cycle", 0)
_wsc_phase   = wilson_sc_st.get("phase", "?")
_wsc_stats   = wilson_sc_st.get("stats", {})
_wsc_cls, _wsc_dot, _wsc_label = _agent_status_cls_dot(_wsc_ts, 360, 900)
_disc_lb_size  = len(board)

# Watchdog agent (periodic — runs every 120s)
_wd_ts      = watchdog_st.get("ts", "")
_wd_healthy = watchdog_st.get("healthy", 0)
_wd_total   = watchdog_st.get("total", 0)
_wd_actions = watchdog_st.get("actions_taken", 0)
_wd_agents  = watchdog_st.get("agents", {})
_wd_cls, _wd_dot, _wd_label = _agent_status_cls_dot(_wd_ts, 300, 600)

# Binary Trade agent — read live stats from polymarket.db
_bin_db_status_path = _BT_DATA / "polymarket.db"
_bin_pid   = "—"
_bin_phase = "?"
_bin_cycle = 0
_bin_model = "—"
_bin_stats = {}
_bin_ts    = ""
_bin_uptime_secs = 0
_bin_last_trade_ts = None
try:
    import subprocess as _sp2
    _ps_out = _sp2.run(["pgrep", "-f", "polymarket_cli"], capture_output=True, text=True, timeout=3)
    _bin_pids = _ps_out.stdout.strip().split()
    if _bin_pids:
        _bin_pid = _bin_pids[0]
except Exception:
    pass
try:
    _bdb = sqlite3.connect(f"file:{_bin_db_status_path}?mode=ro", uri=True, timeout=2)
    _bc = _bdb.cursor()
    _bc.execute("SELECT won, COUNT(*) FROM outcomes GROUP BY won")
    _bwl = dict(_bc.fetchall())
    _bwins = _bwl.get(1, 0)
    _blosses = _bwl.get(0, 0)
    _bc.execute("SELECT SUM(pnl) FROM outcomes WHERE pnl IS NOT NULL")
    _bpnl_total = float((_bc.fetchone()[0] or 0))
    _bc.execute("SELECT COUNT(*) FROM trades WHERE status='OPEN'")
    _bopen = _bc.fetchone()[0]
    _bc.execute("SELECT MAX(ts) FROM trades")
    _bmax_ts = _bc.fetchone()[0]
    _bdb_state = {}
    _bc.execute("SELECT k, v FROM state")
    for _sk, _sv in _bc.fetchall():
        _bdb_state[_sk] = _sv
    _bdb.close()
    _bwr = (100.0 * _bwins / (_bwins + _blosses)) if (_bwins + _blosses) else 0.0
    _bin_stats = {
        "wins": _bwins, "losses": _blosses, "wr": _bwr,
        "open_positions": _bopen, "realized_pnl": _bpnl_total,
        "balance_usdc": float(_bdb_state.get("bankroll", 0)),
        "halted": float(_bdb_state.get("halt_until_ts", 0)) > _time.time(),
        "halt_reason": None, "consecutive_losses": int(_bdb_state.get("loss_streak", 0)),
    }
    if _bmax_ts:
        _bin_last_trade_ts = int(_bmax_ts)
        _bin_ts = datetime.fromtimestamp(_bin_last_trade_ts, tz=timezone.utc).isoformat()
    _bin_phase = "HALTED" if _bin_stats.get("halted") else ("RUNNING" if _bin_pid != "—" else "STOPPED")
    _bin_cycle = int(_bdb_state.get("daily_trade_count", 0))
    _bin_model = _bdb_state.get("last_retrain_ts", "—")
    if _bin_model != "—":
        try:
            _bin_model = datetime.fromtimestamp(int(float(_bin_model)), tz=timezone.utc).strftime("%m-%d %H:%M")
        except Exception:
            pass
except Exception as _be:
    print(f"[dashboard] WARN binary DB read: {_be}", file=sys.stderr)
if _bin_pid != "—":
    _bin_cls, _bin_dot, _bin_label = "agent-running", "●", _bin_phase
else:
    _bin_cls, _bin_dot, _bin_label = "agent-stopped", "○", "STOPPED"

# Dashboard server — always running if we can generate this page
_dash_cls, _dash_dot, _dash_label = "agent-running", "●", "RUNNING"

# Caffeinate — just check if it has a PID via launchctl
import subprocess as _sp
def _launchctl_pid(svc):
    try:
        out = _sp.check_output(["launchctl", "list", svc], text=True, stderr=_sp.DEVNULL)
        for line in out.splitlines():
            if '"PID"' in line:
                return line.strip().split()[-1].rstrip(';')
    except Exception:
        pass
    return None

_caff_pid = _launchctl_pid("com.paisal.caffeinate")
_caff_cls  = "agent-running" if _caff_pid else "agent-stopped"
_caff_dot  = "●" if _caff_pid else "○"
_caff_label = "RUNNING" if _caff_pid else "STOPPED"

def _status_badge(cls, dot, label):
    return f'<span class="{cls}" style="font-weight:700">{dot} {label}</span>'

# ── Binary Trade dedicated panel (Overview tab) ──────────────────────────────
def _bin_phase_color(phase):
    p = str(phase or "").upper()
    if p == "FIRING":     return "var(--pos)"
    if p == "MONITORING": return "var(--warn)"
    if p == "COOLDOWN":   return "#f0883e"   # orange
    if p == "HALT":       return "var(--neg)"
    return "var(--dim)"

def _fmt_uptime(secs):
    try:
        secs = int(secs or 0)
    except Exception:
        return "—"
    if secs <= 0:
        return "0m"
    h, rem = divmod(secs, 3600)
    m = rem // 60
    if h > 0:
        return f"{h}h {m}m"
    return f"{m}m"

_bin_p_phase = str(_bin_phase or "?").upper()
_bin_p_phase_col = _bin_phase_color(_bin_p_phase)
_bin_p_hb = age(_bin_ts) if _bin_ts else "never"
_bin_p_uptime = _fmt_uptime(_bin_uptime_secs)
_bin_p_trades = _bin_cycle
_bin_p_wins   = _bin_stats.get("wins", 0)
_bin_p_losses = _bin_stats.get("losses", 0)
_bin_p_wr     = float(_bin_stats.get("wr", 0) or 0)
if _bin_p_wr >= 60:
    _bin_p_wr_col = "var(--pos)"
elif _bin_p_wr >= 50:
    _bin_p_wr_col = "var(--warn)"
else:
    _bin_p_wr_col = "var(--neg)"
_bin_p_open    = _bin_stats.get("open_positions", 0)
_bin_p_pnl     = float(_bin_stats.get("realized_pnl", 0) or 0)
_bin_p_pnl_col = "var(--pos)" if _bin_p_pnl >= 0 else "var(--neg)"
_bin_p_bal     = float(_bin_stats.get("balance_usdc", 0) or 0)
_bin_p_cl      = int(_bin_stats.get("consecutive_losses", 0) or 0)
_bin_p_cl_html = (
    f'<span style="color:var(--neg);font-weight:700">{_bin_p_cl}</span>'
    if _bin_p_cl >= 2 else f'<span style="color:var(--text)">{_bin_p_cl}</span>'
)
_bin_p_strat   = "—"
_bin_p_minconf = "—"
_bin_p_halted  = bool(_bin_stats.get("halted", False))
_bin_p_halt_reason = _bin_stats.get("halt_reason")
if _bin_p_halted:
    _bin_p_halt_html = (
        f'<span style="color:var(--neg);font-weight:700">YES</span>'
        f'<span class="dim" style="font-size:11px"> · {esc(str(_bin_p_halt_reason or "?"))}</span>'
    )
else:
    _bin_p_halt_html = '<span style="color:var(--pos);font-weight:700">NO ✓</span>'
_bin_p_last_trade = age(_bin_last_trade_ts) if _bin_last_trade_ts else "never"

_binarytrade_panel_html = f"""
<h2>🎯 Binary Trade Agent</h2>
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:16px;margin:8px 0 8px 0">

  <div class="card">
    <div class="card-label">Status &amp; Identity</div>
    <div style="font-size:13px;line-height:1.9;color:var(--text);margin-top:6px">
      <div>Phase: <strong style="color:{_bin_p_phase_col}">{esc(_bin_p_phase)}</strong></div>
      <div class="dim">PID: <span class="mono" style="color:var(--text)">{esc(str(_bin_pid))}</span></div>
      <div class="dim">Heartbeat: <span style="color:var(--text)">{esc(_bin_p_hb)}</span></div>
      <div class="dim">Uptime: <span style="color:var(--text)">{esc(_bin_p_uptime)}</span></div>
      <div class="dim">Model: <span style="color:var(--text)">{esc(str(_bin_model))}</span></div>
      <div class="dim">Cycle: <span style="color:var(--text)">#{esc(str(_bin_cycle))}</span></div>
    </div>
  </div>

  <div class="card">
    <div class="card-label">Trading Performance</div>
    <div style="font-size:13px;line-height:1.9;color:var(--text);margin-top:6px">
      <div class="dim">Trades today: <span style="color:var(--text)"><strong>{_bin_p_trades}</strong></span></div>
      <div class="dim">W / L: <span style="color:var(--pos)"><strong>{_bin_p_wins}W</strong></span> / <span style="color:var(--neg)"><strong>{_bin_p_losses}L</strong></span></div>
      <div class="dim">WR: <strong style="color:{_bin_p_wr_col}">{_bin_p_wr:.0f}%</strong></div>
      <div class="dim">Open positions: <span style="color:var(--text)"><strong>{_bin_p_open}</strong></span></div>
      <div class="dim">Realized P&amp;L: <strong style="color:{_bin_p_pnl_col}">${_bin_p_pnl:+.2f}</strong></div>
      <div class="dim">Balance: <span style="color:var(--text)"><strong>${_bin_p_bal:.2f}</strong></span></div>
      <div class="dim">Consec losses: {_bin_p_cl_html}</div>
    </div>
  </div>

  <div class="card">
    <div class="card-label">Risk &amp; State</div>
    <div style="font-size:13px;line-height:1.9;color:var(--text);margin-top:6px">
      <div class="dim">Halted: {_bin_p_halt_html}</div>
      <div class="dim">Last trade: <span style="color:var(--text)">{esc(_bin_p_last_trade)}</span></div>
      <div class="dim">Last retrain: <span style="color:var(--text)">{esc(str(_bin_model))}</span></div>
      <div class="dim">Daily trades: <span style="color:var(--text)"><strong>{_bin_p_trades}</strong></span></div>
    </div>
  </div>

</div>
"""

# ── freshness timestamps per data source ─────────────────────────────────────
_journal_ts     = entries[-1].get("ts", "") if entries else ""
_leaderboard_ts = board_gen
_harvest_ts     = harvest[-1].get("timestamp", "") if isinstance(harvest, list) and harvest else ""
_wh_ts          = max((v.get("last_seen","") for v in wh.values() if v.get("last_seen")), default="") if wh else ""
_error_ts       = error_entries[-1].get("ts", "") if error_entries else ""
_copy_score_ts  = copy_sc.get("generated_at", _journal_ts)
_graduates_ts   = graduates_json.get("generated_at", _copy_score_ts)
# R9: lookup for graduate badging on Leaderboard / Copy Stats rows.
_graduates_list = graduates_json.get("graduates", []) if isinstance(graduates_json, dict) else []
_graduates_by_addr = {
    str(g.get("addr", "")).lower(): g
    for g in _graduates_list
    if isinstance(g, dict) and g.get("addr")
}
_graduate_addrs = set(_graduates_by_addr.keys())
# Agent liveness: use the heartbeat file's ts, not the journal, because during
# skip-heavy periods (top-5 HF scalpers + MAX_POLY_PRICE) the journal can be
# >1h stale while the agent is actively polling every second. Journal ts is
# the right signal for "last actual trade", heartbeat ts for "agent alive".
_agent_ts       = _ast_ts

# ── HTML ──────────────────────────────────────────────────────────────────────

def stat_card(label, value, sub=""):
    sub_html = f'<div class="card-sub">{sub}</div>' if sub else ""
    return f"""
    <div class="card">
      <div class="card-label">{label}</div>
      <div class="card-value">{value}</div>
      {sub_html}
    </div>"""

# overview cards
win_rate_all = pct(len(wins), len(resolved)) if resolved else "—"
win_rate_6h  = pct(len(wins_6h), len(resolved_6h)) if resolved_6h else "—"

# Trades Placed sub-line: show open/stale breakdown so phantom copies don't
# quietly inflate the total. Stale = >48h open with no WIN/LOSS resolution.
if _stale_count > 0:
    _trades_sub = (
        f'Last 6h: {len(copies_6h)} · '
        f'<span class="dim">{_open_count} open</span> · '
        f'<span class="neg" title="open &gt;48h — likely phantom ghost-bags">'
        f'{_stale_count} stale (${_stale_dep:.0f})</span>'
    )
else:
    _trades_sub = f'Last 6h: {len(copies_6h)} · <span class="dim">{_open_count} open</span>'

_avg_win_sub  = (f"Last 6h: ${avg_win_6h:+.3f}" if avg_win_6h is not None else "Last 6h: —") + \
                (f"  ·  Avg loss: ${avg_loss_all:.3f}" if avg_loss_all else "")
_cum_avg_sub  = (f"Last 6h: ${cum_avg_6h:+.4f}" if cum_avg_6h is not None else "Last 6h: —") + \
                f"  ·  {len(resolved)} trades"

cards_html = "".join([
    stat_card("Total PnL",        usd(total_pnl),                   f"Last 6h: {usd(pnl_6h)}"),
    stat_card("Trades Placed",    f"{len(copies)}",                  _trades_sub),
    stat_card("Resolved",         f"{len(resolved)}",                f"{len(wins)}W / {len(losses)}L  ·  6h: {len(wins_6h)}W / {len(losses_6h)}L"),
    stat_card("Win Rate",         win_rate_all,                      f"Last 6h: {win_rate_6h}"),
    stat_card("Avg Win $",        f"${avg_win_all:+.3f}" if wins else "—",   _avg_win_sub),
    stat_card("Cum Avg PnL/Trade",f"${cum_avg_pnl:+.4f}" if resolved else "—", _cum_avg_sub),
    stat_card("Capital Deployed", usd_plain(total_dep),              f"Last 6h: {usd_plain(dep_6h)}"),
])

# leaderboard rows
if top5:
    lb_rows = ""
    lb_rows_copy = ""
    for i, w in enumerate(top5, 1):
        addr      = w.get("addr","").lower()
        name_html = _addr_btn(addr or w.get("name","?"))
        # R9: graduate badge — copy-proven wallet pinned onto the watchlist.
        if addr in _graduate_addrs:
            _g = _graduates_by_addr[addr]
            _grad_title = (
                f"Copy graduate — pinned onto watchlist. "
                f"realized ROI {_g.get('realized_roi_pct', 0):+.1f}% on "
                f"{_g.get('copy_resolved', 0)} copies "
                f"(${_g.get('copy_pnl', 0):+.2f}), "
                f"rolling {_g.get('rolling_n', 0)} ROI "
                f"{_g.get('rolling_roi_pct', 0):+.1f}%"
            )
            name_html = (
                f'<span title="{_grad_title}" '
                f'style="color:#a371f7;font-weight:700;margin-right:4px">🎓</span>'
                + name_html
            )
        ws        = w.get("wilson") or w.get("sd_score", 0) or 0   # Wilson / base score
        rs        = w.get("leaderboard_score") or w.get("paisal_score") or w.get("rank_score", ws) or ws  # Leaderboard Score
        wr        = w.get("win_rate", 0)
        n_wins    = w.get("wins", 0)
        n_total   = w.get("total", 0)
        tot_pnl   = w.get("total_pnl", 0)
        avg_prof  = w.get("avg_roi_pct", 0)  # stored as actual percent
        # R7/R8: recent_count (6h trade count) — informational only.
        # Under R8, recent_count is NOT a score multiplier; it's shown as
        # context. All rendered wallets passed the 8-in-6h discovery gate.
        _rc          = int(w.get("recent_count", 0) or 0)
        _sc_comp     = w.get("score_components", {}) or {}
        if _rc >= 30:
            _rc_col = "#3fb950"  # hyper-active
        elif _rc >= 15:
            _rc_col = "#e3b341"  # active
        elif _rc >= 8:
            _rc_col = "#d29922"  # min-active (passed gate floor)
        else:
            _rc_col = "var(--dim)"  # shouldn't render — gate enforces ≥8
        _rc_html = f'<span class="mono" style="color:{_rc_col}" title="{_rc} trades in last 6h (informational)">{_rc}</span>'
        # LB★ tooltip: quality-only multiplicative decomposition (R8)
        if _sc_comp:
            _lb_title = (
                f"base {_sc_comp.get('base',0):.3f} × size {_sc_comp.get('size',0):.2f} "
                f"× stab {_sc_comp.get('stab',0):.2f} × retn {_sc_comp.get('retn',0):.2f} "
                f"× fresh {_sc_comp.get('fresh',0):.2f} × copy {_sc_comp.get('copy',0):.2f} "
                f"= {rs:.3f}"
            )
        else:
            _lb_title = f"Leaderboard score {rs:.3f} (score_components unavailable)"
        # Last trade relative time
        _lt_ts    = w.get("last_trade_ts", 0)
        if _lt_ts:
            _lt_age = (datetime.now(timezone.utc).timestamp() - _lt_ts)
            if _lt_age < 60:       _lt_str = f'{int(_lt_age)}s ago'
            elif _lt_age < 3600:   _lt_str = f'{int(_lt_age/60)}m ago'
            else:                  _lt_str = f'{_lt_age/3600:.1f}h ago'
            # Colour: green <10m (1.10×), yellow 10-30m (1.00×), red 30m+ (0.90×)
            _lt_col = "#3fb950" if _lt_age < 600 else ("#e3b341" if _lt_age < 1800 else "#f85149")
            _lt_html = f'<span style="color:{_lt_col}">{_lt_str}</span>'
        else:
            _lt_html = '<span class="dim">—</span>'
        # NOTE: Lifetime WR column was removed — wilson_chain_discover.py scores
        # within the 12h rolling window only. If lifetime backfill lands,
        # re-add by reading w.get("lifetime_wr", 0.0) and the header row.

        # our copy stats — merge copy_score.json + journal for best accuracy
        sc          = scores.get(addr, {})
        jcs         = wallet_copy_stats.get(addr, {})
        c_copies    = jcs.get("copies", 0)
        # Use journal wins/losses (includes LOSS events); fall back to copy_score
        c_wins_j    = jcs.get("wins", 0)
        c_losses_j  = jcs.get("losses", 0)
        c_wins_sc   = sc.get("copy_wins", c_wins_j)
        c_losses_sc = sc.get("copy_losses", c_losses_j)
        # Surface reconciliation drift: if copy_score.json and journal disagree
        # on the same wallet, one of the writers is broken. Previously the max()
        # silently masked this. Now we log a warning to the dashboard banner.
        if c_wins_sc != c_wins_j or c_losses_sc != c_losses_j:
            _DASHBOARD_WARNINGS.append(
                f"reconcile drift {addr[:12]}: copy_score={c_wins_sc}W/{c_losses_sc}L "
                f"vs journal={c_wins_j}W/{c_losses_j}L"
            )
        # Use whichever source has more data
        c_wins_best  = max(c_wins_sc, c_wins_j)
        c_losses_best= max(c_losses_sc, c_losses_j)
        c_resolved   = c_wins_best + c_losses_best
        c_open       = max(0, c_copies - c_resolved)
        c_invested   = sc.get("total_invested", jcs.get("invested", 0.0))
        c_returned   = sc.get("total_returned", 0.0)
        c_pnl        = jcs.get("pnl", sc.get("copy_pnl", 0.0))  # journal includes both W and L pnl
        c_roi        = (c_returned - c_invested) / c_invested * 100 if c_invested > 0 and c_returned > 0 else (c_pnl / c_invested * 100 if c_invested > 0 else 0.0)

        # Per-wallet avg win $, avg loss $, cum avg PnL/trade
        _c_win_pnl   = jcs.get("win_pnl", 0.0)
        _c_loss_pnl  = jcs.get("loss_pnl", 0.0)
        _c_avg_win   = _c_win_pnl  / c_wins_best  if c_wins_best  > 0 else None
        _c_avg_loss  = _c_loss_pnl / c_losses_best if c_losses_best > 0 else None
        _c_cum_avg   = c_pnl / c_resolved           if c_resolved   > 0 else None

        def _money_cell(v, pos_threshold=0):
            if v is None: return '<span class="dim">—</span>'
            cls = "pos" if v > pos_threshold else ("neg" if v < 0 else "dim")
            sgn = "+" if v > 0 else ""
            return f'<span class="{cls}">{sgn}${v:.3f}</span>'

        c_avg_win_html  = _money_cell(_c_avg_win,  pos_threshold=0)
        c_avg_loss_html = _money_cell(_c_avg_loss, pos_threshold=0)
        c_cum_avg_html  = _money_cell(_c_cum_avg,  pos_threshold=0)

        if c_resolved > 0:
            c_wr_str = f"{c_wins_best/c_resolved*100:.0f}%"
            c_wr_cls = "pos" if c_wins_best/c_resolved >= 0.5 else "neg"
        elif c_copies > 0:
            c_wr_str = f'<span class="dim">{c_open} open</span>'
            c_wr_cls = ""
        else:
            c_wr_str = '<span class="dim">—</span>'
            c_wr_cls = ""

        c_roi_str  = f'<span class="{"pos" if c_roi>0 else ("neg" if c_roi<0 else "dim")}">{"+" if c_roi>0 else ""}{c_roi:.1f}%</span>' if c_resolved > 0 else '<span class="dim">—</span>'
        wpnl_html  = f'<span class="{"pos" if tot_pnl>=0 else "neg"}">{"+" if tot_pnl>0 else ""}${tot_pnl:,.0f}</span>'
        cpnl_html  = f'<span class="{"pos" if c_pnl>0 else ("neg" if c_pnl<0 else "dim")}">{"+" if c_pnl>0 else ""}${c_pnl:.2f}</span>'
        _medals    = ["🥇","🥈","🥉","4","5","6","7","8","9","10","11","12","13","14","15","16","17","18","19","20"]
        medal      = _medals[i-1] if i <= len(_medals) else str(i)

        _rank_html = f'<span class="mono dim" style="font-size:13px">{medal}</span>'
        lb_rows += f"""
        <tr>
          <td style="text-align:center">{_rank_html}</td>
          <td style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">{name_html}</td>
          <td style="text-align:center"><span class="mono dim">{ws:.3f}</span></td>
          <td title="{_lb_title}"><div class="bar-wrap"><div class="bar" style="width:{min(rs*100,100):.1f}%;max-width:60px;background:#e3b341"></div><span class="mono" style="color:#e3b341">{rs:.3f}</span></div></td>
          <td style="white-space:nowrap;text-align:center">{_lt_html}</td>
          <td style="text-align:center">{_rc_html}</td>
          <td class="their" style="text-align:center">{wr*100:.1f}%</td>
          <td class="their" style="text-align:center">{n_wins} / {n_total}</td>
          <td class="their" style="text-align:center"><span class="{"pos" if avg_prof>0 else ("neg" if avg_prof<0 else "")}">{"+" if avg_prof>0 else ""}{avg_prof:.1f}%</span></td>
          <td class="their" style="text-align:right">{wpnl_html}</td>
        </tr>"""
        lb_rows_copy += f"""
        <tr>
          <td style="text-align:center">{_rank_html}</td>
          <td style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">{name_html}</td>
          <td class="ours" style="text-align:center" title="{c_open} open">{c_copies}</td>
          <td class="ours" style="text-align:center">{c_wins_sc}W / {c_losses_sc}L</td>
          <td class="ours" style="text-align:center">{c_wr_str}</td>
          <td class="ours mono" style="text-align:right">{c_avg_win_html}</td>
          <td class="ours mono" style="text-align:right">{c_avg_loss_html}</td>
          <td class="ours mono" style="text-align:right">{c_cum_avg_html}</td>
          <td class="ours mono" style="text-align:right">${c_invested:.2f}</td>
          <td class="ours" style="text-align:center">{c_roi_str}</td>
          <td class="ours" style="text-align:right">{cpnl_html}</td>
        </tr>"""
    lb_body      = lb_rows
    lb_body_copy = lb_rows_copy
else:
    lb_body      = '<tr><td colspan="10" class="empty-state">No leaderboard data yet — scan pending</td></tr>'
    lb_body_copy = '<tr><td colspan="11" class="empty-state">No leaderboard data yet — scan pending</td></tr>'

# ── My Wallet row — pinned at bottom of leaderboard ─────────────────────────
# Reads from copy_trade_journal (already loaded above) instead of funder_stats,
# which only sees on-chain trades where token→condition mapping was available.
import math as _math
_my_wins   = len(wins)
_my_losses = len(losses)
_my_total  = _my_wins + _my_losses
if _my_total > 0:
    _my_wr   = _my_wins / _my_total
    _my_pnl  = total_pnl
    _my_dep  = total_dep
    _my_roi  = (_my_pnl / _my_dep * 100) if _my_dep > 0 else 0.0
    # Wilson lower bound (95% CI)
    _z = 1.96
    _ph = _my_wr
    _my_ws = ((_ph + _z*_z/(2*_my_total)
               - _z * _math.sqrt((_ph*(1-_ph) + _z*_z/(4*_my_total))/_my_total))
              / (1 + _z*_z/_my_total))
    _conf    = (' <span class="dim" title="' + str(_my_total)
               + ' resolved — need 8+ for reliable Wilson">(' + str(_my_total) + ' trades)</span>')\
               if _my_total < 8 else ""
    _pnl_cls  = "pos" if _my_pnl >= 0 else "neg"
    _pnl_sgn  = "+" if _my_pnl > 0 else ""
    _roi_cls  = "pos" if _my_roi > 0 else ("neg" if _my_roi < 0 else "")
    _roi_sgn  = "+" if _my_roi > 0 else ""
    _my_pnl_h = f'<span class="{_pnl_cls}">{_pnl_sgn}${_my_pnl:,.2f}</span>'
    _my_roi_h = f'<span class="{_roi_cls}">{_roi_sgn}{_my_roi:.1f}%</span>'
    # Exactly 10 cells to match the "Their Stats" leaderboard header (R7 added 6h col).
    # Historical note: this row previously had 15 cells (last with
    # colspan=6) from when the table was merged. After the tables were
    # split, the trailing cell overflowed the boundary. Trimmed to 9,
    # then re-expanded to 10 after R6/R7 added the 6h activity column.
    _my_row   = (
        '        <tr class="my-wallet-row">'
        # col 1: #
        f'<td style="text-align:center">👤</td>'
        # col 2: Wallet
        f'<td class="mono"><strong>You</strong>{_conf}</td>'
        # col 3: Wilson
        f'<td style="text-align:center"><span class="mono dim">{_my_ws:.3f}</span></td>'
        # col 4: LB ★ — not applicable for our row
        f'<td style="text-align:center"><span class="dim">—</span></td>'
        # col 5: Last Trade — not applicable
        f'<td style="text-align:center"><span class="dim">—</span></td>'
        # col 6: 6h recent_count — not applicable for our row
        f'<td style="text-align:center"><span class="dim">—</span></td>'
        # col 7: WR
        f'<td class="their" style="text-align:center">{_my_wr*100:.1f}%</td>'
        # col 8: W / Total
        f'<td class="their" style="text-align:center">{_my_wins} / {_my_total}</td>'
        # col 9: Avg %
        f'<td class="their" style="text-align:center">{_my_roi_h}</td>'
        # col 10: Their PnL (we reuse this slot for realized copy PnL)
        f'<td class="their" style="text-align:right">{_my_pnl_h}</td>'
        '</tr>'
    )
    lb_body += _my_row

# ── R9: Copy Graduates section ──────────────────────────────────────────────
# Sticky list of copy-proven wallets. Source: copy_graduates.json written by
# agent_wilson_discover. A graduate survives even if Wilson scoring later
# demotes it; the section tells the user which wallets are pinned, their
# realized PnL, and whether their rolling edge is still intact.
_leader_addr_set = {str(_w.get("addr","")).lower() for _w in board[:50]}
_graduates_sorted = sorted(
    _graduates_list,
    key=lambda g: float(g.get("copy_pnl") or 0.0),
    reverse=True,
)
if _graduates_sorted:
    _grad_rows = ""
    for _gi, _g in enumerate(_graduates_sorted, 1):
        _gaddr = str(_g.get("addr","")).lower()
        _gname = _addr_btn(_gaddr or _g.get("name", "?"))
        _greal = float(_g.get("realized_roi_pct") or 0.0)
        _groll = float(_g.get("rolling_roi_pct") or 0.0)
        _gpnl  = float(_g.get("copy_pnl") or 0.0)
        _gres  = int(_g.get("copy_resolved") or 0)
        _gw    = int(_g.get("copy_wins") or 0)
        _gl    = int(_g.get("copy_losses") or 0)
        _gn    = int(_g.get("rolling_n") or 0)
        _ginv  = float(_g.get("total_invested") or 0.0)
        # Status: healthy if rolling ≥ 0, warning if rolling < 0 but n < window
        # (not yet demoted), red if rolling < 0 at full window.
        _win_w = int(_g.get("rolling_window") or 10)
        if _gn < _win_w:
            _status_html = '<span class="dim" title="building rolling window">⏳ building</span>'
        elif _groll >= 0:
            _status_html = '<span class="pos">✓ edge intact</span>'
        else:
            _status_html = '<span class="neg" title="at risk — last window negative">⚠ at risk</span>'
        _on_lb = _gaddr in _leader_addr_set
        _lb_badge = ('<span class="pos" title="also on live leaderboard">on LB</span>'
                     if _on_lb else
                     '<span class="dim" title="pinned only via graduate status">pinned</span>')
        _greal_html = (f'<span class="{"pos" if _greal>0 else ("neg" if _greal<0 else "dim")}">'
                       f'{"+" if _greal>0 else ""}{_greal:.1f}%</span>')
        _groll_html = (f'<span class="{"pos" if _groll>0 else ("neg" if _groll<0 else "dim")}">'
                       f'{"+" if _groll>0 else ""}{_groll:.1f}%</span>'
                       f' <span class="dim" style="font-size:11px">({_gn})</span>')
        _gpnl_html = (f'<span class="{"pos" if _gpnl>0 else ("neg" if _gpnl<0 else "dim")}">'
                      f'{"+" if _gpnl>0 else ""}${_gpnl:.2f}</span>')
        _grad_rows += f"""
        <tr>
          <td style="text-align:center"><span class="mono dim">{_gi}</span></td>
          <td style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">🎓 {_gname}</td>
          <td style="text-align:center">{_lb_badge}</td>
          <td style="text-align:center">{_gw}W / {_gl}L</td>
          <td class="mono" style="text-align:right">${_ginv:.2f}</td>
          <td style="text-align:right">{_gpnl_html}</td>
          <td style="text-align:center">{_greal_html}</td>
          <td style="text-align:center">{_groll_html}</td>
          <td style="text-align:center">{_status_html}</td>
        </tr>"""
else:
    _grad_rows = (
        '<tr><td colspan="9" class="empty-state">'
        'No graduates yet — wallets qualify after ≥10 resolved copies, '
        '≥+5% realized ROI, and ≥$5 copy PnL.'
        '</td></tr>'
    )

_grad_stats = graduates_json.get("stats", {}) if isinstance(graduates_json, dict) else {}
_grad_rules = graduates_json.get("promotion_rules", {}) if isinstance(graduates_json, dict) else {}
_grad_demote = graduates_json.get("demotion_rules", {}) if isinstance(graduates_json, dict) else {}
_grad_summary = (
    f'{len(_graduates_sorted)} graduated · '
    f'{_grad_stats.get("candidates", 0)} candidates · '
    f'{_grad_stats.get("hard_blocked", 0)} hard-blocked · '
    f'{_grad_stats.get("demoted", 0)} demoted'
)
_grad_rules_text = (
    f'Promote: ≥{_grad_rules.get("min_resolved", 10)} copies, '
    f'≥{_grad_rules.get("min_realized_roi_pct", 5):.0f}% realized ROI, '
    f'≥${_grad_rules.get("min_copy_pnl_usd", 5):.0f} PnL · '
    f'Demote: last {_grad_demote.get("rolling_window", 10)} copies '
    f'ROI &lt; {_grad_demote.get("roi_pct_threshold", 0):.0f}%'
)

# ── R15: Today's Take hero strip ─────────────────────────────────────────────
# Five decision-first tiles at the top of the Leaders tab. Everything below is
# drill-down: leaderboards, per-leader stats, graduates, form. If you check
# the dashboard once a day, these five numbers are what you read.
def _tile(label: str, value_html: str, sub_html: str = "") -> str:
    sub_row = f'<div class="tile-sub">{sub_html}</div>' if sub_html else ""
    return (
        f'<div class="tile">'
        f'<div class="tile-label">{label}</div>'
        f'<div class="tile-value">{value_html}</div>'
        f'{sub_row}'
        f'</div>'
    )

_pnl_today_cls = "pos" if _pnl_today > 0 else ("neg" if _pnl_today < 0 else "dim")
_pnl_today_val = f'<span class="{_pnl_today_cls}">${_pnl_today:+.2f}</span>'
_pnl_today_sub = f'{_wins_today}W / {_losses_today}L · {_copies_today} new today'

_signals_today_val = f'<span class="mono">{_signals_24h_hero}</span>'
_signals_today_sub = (
    f'{_copies_24h_hero} copied · {_rejected_24h_hero} skipped · 24h'
    if _signals_24h_hero else '24h — waiting for first event'
)

_hit_rate_24h = (100.0 * _copies_24h_hero / _signals_24h_hero) if _signals_24h_hero else 0.0
_hit_cls = "pos" if _hit_rate_24h >= 20 else ("neg" if _hit_rate_24h < 5 else "dim")
_hit_val = f'<span class="{_hit_cls}">{_hit_rate_24h:.1f}%</span>'
_hit_sub = "signals → fills, 24h"

_bandit_div_cls = "dim"
if _bandit_divergence_pct >= 40:
    _bandit_div_cls = "pos"  # bandit has strong opinions — good signal
elif _bandit_divergence_pct >= 20:
    _bandit_div_cls = ""     # default text color
_bandit_div_val = (
    f'<span class="{_bandit_div_cls}">{_bandit_divergence_pct:.0f}%</span>'
    if _BANDIT_AVAILABLE else '<span class="dim">—</span>'
)
_bandit_div_sub = (
    f'mean mult {_bandit_mean_mult:.2f}× · {len(_bandit_rows)} wallets'
    if _BANDIT_AVAILABLE and _bandit_rows
    else 'bandit warming up' if _BANDIT_AVAILABLE else 'bandit unavailable'
)

_open_val = f'<span class="mono">{_open_count}</span>'
_open_sub = (
    f'<span class="neg">{_stale_count} stale &gt;48h</span>'
    if _stale_count else 'all healthy'
)

todays_take_section_html = f"""
<h2 style="margin-top:0">📌 Today's Take</h2>
<div class="tiles">
  {_tile("PnL Today",        _pnl_today_val,     _pnl_today_sub)}
  {_tile("Signals (24h)",    _signals_today_val, _signals_today_sub)}
  {_tile("Hit Rate (24h)",   _hit_val,           _hit_sub)}
  {_tile("Bandit Divergence",_bandit_div_val,    _bandit_div_sub)}
  {_tile("Open Positions",   _open_val,          _open_sub)}
</div>
"""

graduates_section_html = f"""
<h2 style="margin-top:28px">🎓 Copy Graduates — Sticky Watchlist <span style="font-size:13px;color:var(--dim);font-weight:400">{_grad_summary}</span> {freshness_badge(_graduates_ts, thresholds=(10, 60))}</h2>
<div style="color:var(--dim);font-size:12px;margin-bottom:8px;">Copy-proven wallets pinned onto the watchlist so we don't lose them when Wilson scoring churns. {_grad_rules_text}.</div>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col style="width:44px">
    <col>
    <col style="width:82px">
    <col style="width:90px">
    <col style="width:90px">
    <col style="width:92px">
    <col style="width:96px">
    <col style="width:108px">
    <col style="width:110px">
  </colgroup>
  <thead>
    <tr>
      <th style="text-align:center">#</th>
      <th>Wallet</th>
      <th style="text-align:center" title="on LB = also in wilson_leader.json this cycle; pinned = preserved only by graduate status">Source</th>
      <th class="sortable" style="text-align:center">W / L</th>
      <th class="sortable" style="text-align:right">Invested</th>
      <th class="sortable" style="text-align:right">PnL</th>
      <th class="sortable" style="text-align:center" title="Lifetime realized copy ROI (copy_pnl / invested)">Real ROI</th>
      <th class="sortable" style="text-align:center" title="Rolling {_grad_demote.get('rolling_window', 10)}-copy realized ROI — demotion signal">Rolling ROI</th>
      <th style="text-align:center">Status</th>
    </tr>
  </thead>
  <tbody>{_grad_rows}</tbody>
</table>
"""

# ── R14: Graduate Candidates panel ──────────────────────────────────────────
# Wallets that have ≥3 resolved copies but haven't yet cleared all three
# promotion thresholds. Answers "who's close to graduating?" The progress bars
# let you eyeball which leg each wallet is still short on (copies/ROI/PnL).
if _grad_candidates:
    _cand_rows_html = ""
    for _ci, _c in enumerate(_grad_candidates, 1):
        _cw = str(_c["wallet"])
        _cname = _addr_btn(_cw)
        _cn = _c["n"]; _cmin = _c["min_n"]
        _croi = _c["roi"]; _crmin = _c["min_roi"]
        _cpnl = _c["pnl"]; _cpmin = _c["min_pnl"]
        _roi_cls = "pos" if _croi > 0 else ("neg" if _croi < 0 else "dim")
        _pnl_cls = "pos" if _cpnl > 0 else ("neg" if _cpnl < 0 else "dim")
        _cand_rows_html += f"""
        <tr>
          <td style="text-align:center"><span class="mono dim">{_ci}</span></td>
          <td style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">🌱 {_cname}</td>
          <td style="text-align:center">{_c['wins']}W / {_c['losses']}L</td>
          <td style="text-align:center"><span class="mono">{_cn}/{_cmin}</span> {_progress_bar(_c['prog_n'])}</td>
          <td style="text-align:center"><span class="{_roi_cls} mono">{_croi:+.1f}%</span> {_progress_bar(_c['prog_roi'])}</td>
          <td style="text-align:center"><span class="{_pnl_cls} mono">{_cpnl:+.2f}</span> {_progress_bar(_c['prog_pnl'])}</td>
        </tr>"""
else:
    _cand_rows_html = (
        '<tr><td colspan="6" class="empty-state">'
        'No wallets near graduation yet — need ≥3 resolved copies before tracking progress.'
        '</td></tr>'
    )

grad_candidates_section_html = f"""
<h2 style="margin-top:28px">🌱 Graduate Candidates — Approaching Promotion <span style="font-size:13px;color:var(--dim);font-weight:400">{len(_grad_candidates)} wallets tracked</span></h2>
<div style="color:var(--dim);font-size:12px;margin-bottom:8px;">Wallets with 3+ resolved copies that haven't hit all three graduation thresholds. Bars show progress toward each leg.</div>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col style="width:44px">
    <col>
    <col style="width:100px">
    <col style="width:170px">
    <col style="width:180px">
    <col style="width:180px">
  </colgroup>
  <thead>
    <tr>
      <th style="text-align:center">#</th>
      <th>Wallet</th>
      <th class="sortable" style="text-align:center">W / L</th>
      <th style="text-align:center" title="Resolved copies vs minimum (promotion rule)">Copies</th>
      <th style="text-align:center" title="Average realized ROI vs promotion threshold">Avg ROI</th>
      <th style="text-align:center" title="Lifetime copy PnL vs promotion threshold">PnL</th>
    </tr>
  </thead>
  <tbody>{_cand_rows_html}</tbody>
</table>
"""

# ── R14: Bandit Shadow panel ────────────────────────────────────────────────
# Snapshot of the Phase-2 Thompson bandit: for the 20 wallets with the most
# resolved copies, sample a fresh multiplier and show α/β, posterior mean,
# band (LOW/HOLD/HIGH). This is the only way to see what the bandit would be
# doing before flipping to live.
if not _BANDIT_AVAILABLE:
    bandit_section_html = (
        '<h2 style="margin-top:28px">🎰 Bandit Shadow — Thompson Sampling '
        '<span style="font-size:13px;color:var(--neg);font-weight:400">unavailable</span></h2>'
        '<div class="empty-state">agent_bandit module failed to import — see load warnings at top of page.</div>'
    )
elif not _bandit_rows:
    bandit_section_html = (
        '<h2 style="margin-top:28px">🎰 Bandit Shadow — Thompson Sampling '
        '<span style="font-size:13px;color:var(--dim);font-weight:400">warming up</span></h2>'
        '<div class="empty-state">No wallets with resolved copies yet — bandit priors will populate as copies resolve.</div>'
    )
else:
    _b_rows_html = ""
    # Summary counts across the snapshot
    _n_low = sum(1 for r in _bandit_rows if r["band"] == "LOW")
    _n_hold = sum(1 for r in _bandit_rows if r["band"] == "HOLD")
    _n_high = sum(1 for r in _bandit_rows if r["band"] == "HIGH")
    for _bi, _br in enumerate(_bandit_rows, 1):
        _bname = _addr_btn(_br["wallet"])
        _mean = _br["posterior_mean"]
        _mult = _br["sampled_mult"]
        _band = _br["band"]
        if _band == "LOW":
            _band_html = '<span class="neg">⬇ LOW</span>'
            _mult_cls = "neg"
        elif _band == "HIGH":
            _band_html = '<span class="pos">⬆ HIGH</span>'
            _mult_cls = "pos"
        else:
            _band_html = '<span class="dim">● HOLD</span>'
            _mult_cls = "dim"
        _pnl = _br["copy_pnl"]
        _pnl_cls = "pos" if _pnl > 0 else ("neg" if _pnl < 0 else "dim")
        _b_rows_html += f"""
        <tr>
          <td style="text-align:center"><span class="mono dim">{_bi}</span></td>
          <td style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">🎰 {_bname}</td>
          <td style="text-align:center">{_br['wins']}W / {_br['losses']}L</td>
          <td class="mono" style="text-align:right">{_br['alpha']:.1f}</td>
          <td class="mono" style="text-align:right">{_br['beta']:.1f}</td>
          <td class="mono" style="text-align:center" title="Beta posterior mean = α/(α+β)">{_mean:.3f}</td>
          <td class="mono" style="text-align:center">{_br['sampled_p']:.3f}</td>
          <td class="mono {_mult_cls}" style="text-align:center" title="multiplier that would be applied in Phase 3">{_mult:.2f}×</td>
          <td style="text-align:center">{_band_html}</td>
          <td class="mono" style="text-align:right"><span class="{_pnl_cls}">{_pnl:+.2f}</span></td>
        </tr>"""
    _b_summary = (
        f'{len(_bandit_rows)} wallets · '
        f'<span class="neg">{_n_low} LOW</span> · '
        f'<span class="dim">{_n_hold} HOLD</span> · '
        f'<span class="pos">{_n_high} HIGH</span> · '
        f'shadow only (Phase 2)'
    )
    bandit_section_html = f"""
<h2 style="margin-top:28px">🎰 Bandit Shadow — Thompson Sampling <span style="font-size:13px;color:var(--dim);font-weight:400">{_b_summary}</span></h2>
<div style="color:var(--dim);font-size:12px;margin-bottom:8px;">Per-wallet Beta(α,β) posteriors over "probability a copy is profitable". Multiplier = piecewise-linear map of a sampled p (0.5 → 1.0×, clipped [0.25×, 2.0×]). Observed only — not applied to live sizing.</div>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col style="width:44px">
    <col>
    <col style="width:84px">
    <col style="width:56px">
    <col style="width:56px">
    <col style="width:80px">
    <col style="width:74px">
    <col style="width:78px">
    <col style="width:86px">
    <col style="width:86px">
  </colgroup>
  <thead>
    <tr>
      <th style="text-align:center">#</th>
      <th>Wallet</th>
      <th class="sortable" style="text-align:center">W / L</th>
      <th class="sortable" style="text-align:right" title="Beta α = 1 + wins (capped)">α</th>
      <th class="sortable" style="text-align:right" title="Beta β = 1 + losses (capped)">β</th>
      <th class="sortable" style="text-align:center" title="Posterior mean = α/(α+β)">Post. Mean</th>
      <th class="sortable" style="text-align:center" title="Latest Thompson sample">Sampled p</th>
      <th class="sortable" style="text-align:center" title="Sizing multiplier this sample">Mult</th>
      <th style="text-align:center" title="LOW <0.85×, HOLD 0.85–1.15×, HIGH >1.15×">Band</th>
      <th class="sortable" style="text-align:right">Copy PnL</th>
    </tr>
  </thead>
  <tbody>{_b_rows_html}</tbody>
</table>
"""

# ── R14: Event Log panel ────────────────────────────────────────────────────
# Direct read of events.db: 24h + 7d funnel (counts by type) and top
# signal_rejected reasons. Gives end-to-end observability on what chain_ingest
# is seeing, what copy_trade is rejecting, and what actually fills.
def _ev_row(kind: str) -> tuple[int, int]:
    return (
        int(_event_stats_24h["counts"].get(kind, 0)),
        int(_event_stats_7d["counts"].get(kind, 0)),
    )

_funnel_order = [
    ("trade_observed",    "Trades seen on chain (raw input)"),
    ("signal_generated",  "Trades flagged by copy_trade as potential buys"),
    ("signal_rejected",   "Rejected by gates (see reasons below)"),
    ("bandit_shadow",     "Phase-2 bandit recommendations logged"),
    ("copy_placed",       "Copy orders sent to Polymarket CLOB"),
    ("copy_filled",       "Orders that actually filled on-book"),
    ("copy_resolved",     "Copies that settled (win or loss)"),
    ("market_resolved",   "Markets the watchlist is closing out"),
]

_ev_rows_html = ""
for _k, _desc in _funnel_order:
    _n24, _n7d = _ev_row(_k)
    _n24_html = f'<span class="mono">{_n24:,}</span>' if _n24 > 0 else '<span class="dim mono">0</span>'
    _n7d_html = f'<span class="mono">{_n7d:,}</span>' if _n7d > 0 else '<span class="dim mono">0</span>'
    _ev_rows_html += f"""
        <tr>
          <td class="mono"><code style="font-size:12px">{_k}</code></td>
          <td style="color:var(--dim);font-size:12px">{_desc}</td>
          <td style="text-align:right">{_n24_html}</td>
          <td style="text-align:right">{_n7d_html}</td>
        </tr>"""

if _event_rejections_24h:
    _rej_rows_html = ""
    _rej_total = sum(n for _, n in _event_rejections_24h)
    for _reason, _n in _event_rejections_24h:
        _share = (_n / _rej_total * 100.0) if _rej_total else 0.0
        _rej_rows_html += f"""
        <tr>
          <td><code style="font-size:12px">{esc(_reason)}</code></td>
          <td class="mono" style="text-align:right">{_n}</td>
          <td class="mono dim" style="text-align:right">{_share:.0f}%</td>
        </tr>"""
else:
    _rej_rows_html = (
        '<tr><td colspan="3" class="empty-state">'
        'No signal_rejected events in the last 24h.'
        '</td></tr>'
    )

_ev_freshness = freshness_badge(_event_latest_iso, thresholds=(5, 30)) if _event_latest_iso else (
    '<span class="badge-fresh fresh-unknown">? no events</span>'
)
_ev_total_24h = _event_stats_24h.get("total", 0)
_ev_total_7d = _event_stats_7d.get("total", 0)
_ev_summary = f'{_ev_total_24h:,} events (24h) · {_ev_total_7d:,} (7d)'

events_section_html = f"""
<h2 style="margin-top:28px">📡 Event Log — Phase 1 Stream <span style="font-size:13px;color:var(--dim);font-weight:400">{_ev_summary}</span> {_ev_freshness}</h2>
<div style="color:var(--dim);font-size:12px;margin-bottom:8px;">Unified event stream from events.db. Top table = end-to-end funnel; bottom = top rejection reasons in the last 24h.</div>
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:16px;align-items:flex-start">
  <div>
    <h3 style="font-size:14px;margin:6px 0">End-to-end funnel</h3>
    <table class="sortable-table" style="table-layout:fixed;width:100%">
      <colgroup>
        <col style="width:160px">
        <col>
        <col style="width:84px">
        <col style="width:84px">
      </colgroup>
      <thead>
        <tr>
          <th>Event</th>
          <th>Meaning</th>
          <th class="sortable" style="text-align:right">24h</th>
          <th class="sortable" style="text-align:right">7d</th>
        </tr>
      </thead>
      <tbody>{_ev_rows_html}</tbody>
    </table>
  </div>
  <div>
    <h3 style="font-size:14px;margin:6px 0">Top rejection reasons (24h)</h3>
    <table class="sortable-table" style="table-layout:fixed;width:100%">
      <colgroup>
        <col>
        <col style="width:64px">
        <col style="width:64px">
      </colgroup>
      <thead>
        <tr>
          <th>Reason</th>
          <th class="sortable" style="text-align:right">Count</th>
          <th style="text-align:right">Share</th>
        </tr>
      </thead>
      <tbody>{_rej_rows_html}</tbody>
    </table>
  </div>
</div>
"""

# ── Recent Form panel: top-10 wallets + our wallet, last 15 W/L ────────────────

def _form_dots(form_list):
    """Convert ['W','L',...] to colored dot HTML."""
    if not form_list:
        return '<span class="dim">no data</span>'
    dots = ""
    for outcome in form_list:
        if outcome == "W":
            dots += '<span class="form-dot win" title="Win">●</span>'
        else:
            dots += '<span class="form-dot loss" title="Loss">●</span>'
    return dots

# Build our own wallet's last-15 from on-chain funder_stats (same source as "You" row)
# Build our own wallet's last-15 from the copy_trade_journal (same source as "You" row)
_sorted_resolved = sorted(resolved, key=lambda e: e.get("ts", ""))
_our_form_raw = ["W" if e.get("event") == "WIN" else "L" for e in _sorted_resolved][-15:]
_our_wins_15 = _our_form_raw.count("W")

# Get top-20 from ranked_by_wilson with recent_form, then add our wallet row
_form_wallets = []
for _w in board[:20]:
    _rf = _w.get("recent_form", [])
    _w15 = _rf.count("W") if _rf else 0
    # Sanitize username: discard internal Polymarket IDs (0xADDR-timestamp or N-NN format)
    _raw_un = (_w.get("username") or "").strip()
    if (_raw_un.startswith("0x") and len(_raw_un) > 20) or __import__('re').fullmatch(r'\d+-\d+', _raw_un):
        _raw_un = ""
    _form_wallets.append({
        "addr":     _w.get("addr", ""),            # full address for _addr_btn lookup
        "name":     _raw_un or _w.get("name") or "",
        "form":     _rf,
        "wins15":   _w15,
        "total15":  len(_rf),
        "hf_score": _w.get("wilson") or _w.get("sd_score") or 0,
        "is_ours":  False,
    })

# Add our wallet entry
_form_wallets.append({
    "name":    "🏠 Paisal (us)",
    "form":    _our_form_raw,
    "wins15":  _our_wins_15,
    "total15": len(_our_form_raw),
    "hf_score": None,
    "is_ours":  True,
})

# Sort by wins in last 15 (descending)
_form_wallets.sort(key=lambda x: x["wins15"], reverse=True)

form_rows = ""
for _fw in _form_wallets:
    # Use full addr for _addr_btn so username lookup works; fall back to name string
    _name  = _addr_btn(_fw.get("addr") or _fw["name"]) if not _fw["is_ours"] else esc(_fw["name"])
    _dots  = _form_dots(_fw["form"])
    _w15   = _fw["wins15"]
    _t15   = _fw["total15"]
    _ws    = f'{_fw["hf_score"]:.3f}' if _fw["hf_score"] is not None else "—"
    _row_cls = ' style="background:rgba(88,166,255,0.05)"' if _fw["is_ours"] else ""
    _pct   = f'{_w15/_t15*100:.0f}%' if _t15 > 0 else "—"
    # Guard: _t15 can be 0 (wallet has no recent_form data yet). Dividing would
    # crash the whole render and the atomic-write leaves the last good HTML in
    # place, making the dashboard look frozen. Default to "dim" when no sample.
    if _t15 > 0:
        _wl_cls = "pos" if (_w15 / _t15) >= 0.5 else "neg"
    else:
        _wl_cls = "dim"
    form_rows += f"""
    <tr{_row_cls}>
      <td>{_name}</td>
      <td style="letter-spacing:2px">{_dots}</td>
      <td style="text-align:center"><strong class="{_wl_cls}">{_w15}/{_t15}</strong></td>
      <td style="text-align:center" class="dim">{_pct}</td>
      <td style="text-align:center" class="dim">{_ws}</td>
    </tr>"""
if not form_rows:
    form_rows = '<tr><td colspan="5" class="empty-state">No form data yet — wilson_chain_discover starting up</td></tr>'

# ── Top Polymarket markets panel ──────────────────────────────────────────────
_mkt_rows = ""
for _m in _top_markets:
    _q       = esc((_m.get("question") or "")[:90] + ("…" if len(_m.get("question","")) > 90 else ""))
    _vol     = _vol_fmt(_m.get("volume") or _m.get("volumeClob") or 0)
    _liq     = _vol_fmt(_m.get("liquidity") or _m.get("liquidityClob") or 0)
    _odds    = _odds_bar(_m.get("tokens") or [])
    _close   = _close_str(_m.get("endDate") or _m.get("endDateIso") or "")
    _slug    = _m.get("slug") or ""
    _link    = f'https://polymarket.com/event/{_slug}' if _slug else "https://polymarket.com"
    _cat     = esc(_m.get("category") or "—")
    _mkt_rows += f"""
    <tr>
      <td><a href="{_link}" target="_blank" style="color:var(--fg);text-decoration:none">{_q}</a></td>
      <td style="text-align:right;font-variant-numeric:tabular-nums">{_vol}</td>
      <td style="text-align:right;font-variant-numeric:tabular-nums">{_liq}</td>
      <td style="text-align:center">{_odds}</td>
      <td style="text-align:center;color:var(--dim)">{_close}</td>
      <td style="text-align:center;color:var(--dim);font-size:11px">{_cat}</td>
    </tr>"""
if not _mkt_rows:
    _mkt_rows = '<tr><td colspan="6" class="empty-state">Could not fetch markets — Gamma API unavailable</td></tr>'

# ── Copy Performance panel: per-wallet realized results of OUR copies ─────────
# This is reality-grounded (what we actually earned/lost) vs Wilson/EV which is
# the wallet's own performance. Observability only — no decisions made from this yet.

_copy_stats = {}  # addr -> {name, copies, wins, losses, pnl, deployed, last_ts}
for _e in entries:
    _ev = _e.get("event", "")
    # COPY events: use wallet_addr / wallet_name
    # WIN/LOSS events: use source_wallet / source_name
    _addr = (_e.get("wallet_addr") or _e.get("source_wallet") or "").lower()
    _name = _e.get("wallet_name") or _e.get("source_name") or ""
    if not _addr:
        continue
    _w = _copy_stats.setdefault(_addr, {
        "name": "", "copies": 0, "wins": 0, "losses": 0,
        "pnl": 0.0, "win_pnl": 0.0, "loss_pnl": 0.0, "deployed": 0.0, "last_ts": "",
    })
    if _name and not _w["name"]:
        _w["name"] = _name
    _ts = _e.get("ts", "")
    if _ts > _w["last_ts"]:
        _w["last_ts"] = _ts
    if _ev == "COPY":
        _w["copies"]   += 1
        _w["deployed"] += float(_e.get("size_usdc") or 0)
    elif _ev == "WIN":
        _w["wins"]    += 1
        _w["pnl"]     += float(_e.get("pnl") or 0)
        _w["win_pnl"] += float(_e.get("pnl") or 0)
    elif _ev == "LOSS":
        _w["losses"]   += 1
        _w["pnl"]      += float(_e.get("pnl") or 0)
        _w["loss_pnl"] += float(_e.get("pnl") or 0)

# Build display rows — only wallets with ≥1 copy, sorted by resolved sample then PnL
_copy_perf_rows = []
for _addr, _w in _copy_stats.items():
    if _w["copies"] < 1:
        continue
    _resolved = _w["wins"] + _w["losses"]
    _wr  = (_w["wins"] / _resolved * 100.0) if _resolved else 0.0
    _roi = (_w["pnl"] / _w["deployed"] * 100.0) if _w["deployed"] > 0 else 0.0
    # Confidence tiers by sample size
    if _resolved >= 5:
        _tier = "proven"        # enough data to trust
    elif _resolved >= 2:
        _tier = "building"      # useful signal
    else:
        _tier = "new"           # not enough data
    _avg_w = _w["win_pnl"]  / _w["wins"]   if _w["wins"]   > 0 else None
    _avg_l = _w["loss_pnl"] / _w["losses"] if _w["losses"] > 0 else None
    _cum_a = _w["pnl"] / _resolved          if _resolved    > 0 else None
    _copy_perf_rows.append({
        "addr":     _addr,
        "name":     _w["name"] or _addr[:10],
        "copies":   _w["copies"],
        "wins":     _w["wins"],
        "losses":   _w["losses"],
        "resolved": _resolved,
        "wr":       _wr,
        "pnl":      _w["pnl"],
        "deployed": _w["deployed"],
        "roi":      _roi,
        "tier":     _tier,
        "last_ts":  _w["last_ts"],
        "avg_win":  _avg_w,
        "avg_loss": _avg_l,
        "cum_avg":  _cum_a,
    })

# Sort: proven first (by PnL desc), then building (by PnL desc), then new (by copies desc)
_tier_order = {"proven": 0, "building": 1, "new": 2}
_copy_perf_rows.sort(key=lambda r: (
    _tier_order[r["tier"]],
    -r["pnl"] if r["tier"] != "new" else 0,
    -r["copies"] if r["tier"] == "new" else 0,
))

# Summary stats for the panel header
_proven_count   = sum(1 for r in _copy_perf_rows if r["tier"] == "proven")
_building_count = sum(1 for r in _copy_perf_rows if r["tier"] == "building")
_total_wallets  = len(_copy_perf_rows)
_total_resolved = sum(r["resolved"] for r in _copy_perf_rows)
_total_copies   = sum(r["copies"]   for r in _copy_perf_rows)

# Render: show top 15 (proven + building + top new), with visual tier distinction
copy_perf_rows_html = ""
for _r in _copy_perf_rows[:15]:
    _name_html = _addr_btn(_r.get("addr") or _r["name"])
    _pnl_cls   = "pos" if _r["pnl"] > 0 else ("neg" if _r["pnl"] < 0 else "dim")
    _roi_cls   = "pos" if _r["roi"] > 0 else ("neg" if _r["roi"] < 0 else "dim")
    _wr_cls    = "pos" if _r["wr"] >= 55 else ("neg" if _r["resolved"] >= 2 and _r["wr"] < 45 else "dim")
    # Tier badge
    if _r["tier"] == "proven":
        _tier_badge = '<span class="badge badge-proven" title="≥5 resolved — reliable signal">PROVEN</span>'
    elif _r["tier"] == "building":
        _tier_badge = '<span class="badge badge-building" title="2-4 resolved — early signal">BUILDING</span>'
    else:
        _tier_badge = '<span class="badge badge-new" title="<2 resolved — not enough data">NEW</span>'
    _wr_disp   = f'{_r["wr"]:.0f}%' if _r["resolved"] >= 1 else "—"
    _roi_disp  = f'{"+" if _r["roi"] > 0 else ""}{_r["roi"]:.1f}%' if _r["deployed"] > 0 else "—"
    _pnl_disp  = f'{"+" if _r["pnl"] > 0 else ""}${_r["pnl"]:.2f}' if _r["pnl"] != 0 else "$0.00"
    def _mc(v):
        if v is None: return '<span class="dim">—</span>'
        cls = "pos" if v > 0 else "neg"
        return f'<span class="mono {cls}">{"+" if v>0 else ""}${v:.3f}</span>'
    copy_perf_rows_html += f"""
    <tr>
      <td>{_name_html}</td>
      <td style="text-align:center">{_tier_badge}</td>
      <td style="text-align:center" class="mono">{_r["copies"]}</td>
      <td style="text-align:center" class="mono"><span class="pos">{_r["wins"]}</span><span class="dim">/</span><span class="neg">{_r["losses"]}</span></td>
      <td style="text-align:center" class="mono {_wr_cls}">{_wr_disp}</td>
      <td style="text-align:right">{_mc(_r["avg_win"])}</td>
      <td style="text-align:right">{_mc(_r["avg_loss"])}</td>
      <td style="text-align:right">{_mc(_r["cum_avg"])}</td>
      <td style="text-align:right" class="mono dim">${_r["deployed"]:.2f}</td>
      <td style="text-align:right" class="mono {_pnl_cls}"><strong>{_pnl_disp}</strong></td>
      <td style="text-align:right" class="mono {_roi_cls}"><strong>{_roi_disp}</strong></td>
    </tr>"""
if not copy_perf_rows_html:
    copy_perf_rows_html = '<tr><td colspan="11" class="empty-state">No copy trades journaled yet</td></tr>'

# ── unified activity feed: merge COPY + WIN + LOSS, sort newest first ─────────
def _wallet_display(e):
    """Return (addr_btn_html, full_addr_for_title) for an activity row."""
    waddr = (e.get("wallet_addr","") or e.get("source_wallet","")).strip()
    wname = (e.get("wallet_name","") or waddr or "?").strip()
    # Prefer the full address; fall back to name (short hex or journal label)
    raw = waddr or wname
    return _addr_btn(raw), waddr or wname

_all_events = []
for e in entries:
    ev = e.get("event","")
    if ev in ("COPY","WIN","LOSS"):
        _all_events.append(e)

_all_events.sort(key=lambda e: e.get("ts",""), reverse=True)
recent_activity = _all_events[:20]

activity_rows = ""
for e in recent_activity:
    ev       = e.get("event","COPY")
    dir_     = e.get("direction","?")
    dir_cls  = "bull" if dir_.lower() in ("up","yes","UP","YES") else "bear"
    wdisplay, wtitle = _wallet_display(e)
    market   = esc(e.get("market","?")[:42])
    ts_str   = esc(age(e.get("ts","")))
    pnl_v    = e.get("pnl", None)
    roi_v    = e.get("roi", None)
    exit_val = e.get("exit_value", None)

    # Outcome badge
    if ev == "WIN":
        outcome_html = '<span class="badge badge-win">✓ WIN</span>'
        row_style    = ""
    elif ev == "LOSS":
        outcome_html = '<span class="badge badge-loss">✗ LOSS</span>'
        row_style    = ""
    else:
        outcome_html = '<span class="badge badge-open">→ OPEN</span>'
        row_style    = ""

    # Entry price & size
    entry_p = e.get("entry_price") or e.get("price", 0)
    size_u  = e.get("size_usdc") or e.get("entry_usdc", 0)

    # PnL cell
    if pnl_v is not None:
        pnl_cls  = "pos" if pnl_v > 0 else "neg"
        pnl_sign = "+" if pnl_v > 0 else ""
        pnl_html = f'<span class="{pnl_cls}">{pnl_sign}${pnl_v:.2f}</span>'
    else:
        pnl_html = '<span class="dim">—</span>'

    # ROI cell
    if roi_v is not None:
        roi_cls  = "pos" if roi_v > 0 else "neg"
        roi_html = f'<span class="{roi_cls}">{"+" if roi_v>0 else ""}{roi_v*100:.1f}%</span>'
    else:
        roi_html = '<span class="dim">—</span>'

    # Exit value cell
    exit_html = f'${exit_val:.2f}' if exit_val is not None else '<span class="dim">—</span>'

    activity_rows += f"""
    <tr>
      <td class="dim">{ts_str}</td>
      <td>{outcome_html}</td>
      <td>{wdisplay}</td>
      <td>{market}</td>
      <td><span class="badge {dir_cls}">{esc(dir_)}</span></td>
      <td class="mono">{entry_p:.3f}</td>
      <td class="mono">${size_u:.2f}</td>
      <td class="mono">{exit_html}</td>
      <td class="mono">{pnl_html}</td>
      <td class="mono">{roi_html}</td>
    </tr>"""

if not activity_rows:
    activity_rows = '<tr><td colspan="10" class="empty-state">No activity yet</td></tr>'

# harvest rows
recent_h = [h for h in (harvest if isinstance(harvest,list) else []) if h.get("redeemed",0)>0][-5:][::-1]
harvest_rows = ""
total_redeemed = sum(h.get("redeemed",0) for h in (harvest if isinstance(harvest,list) else []))
for h in recent_h:
    harvest_rows += f"""
    <tr>
      <td class="dim">{esc(age(h.get("timestamp","")))}</td>
      <td>{h.get("positions_checked",0)}</td>
      <td>{h.get("redeemed",0)}</td>
      <td class="mono pos">+${h.get("pnl",0):.2f}</td>
      <td class="mono">${h.get("cumulative",0):.2f}</td>
    </tr>"""
if not harvest_rows:
    harvest_rows = '<tr><td colspan="5" class="empty-state">No harvests yet</td></tr>'

# ── error section HTML ──────────────────────────────────────────────────────
error_summary_rows = ""
if error_counts:
    for cat, cnt in error_counts.most_common(10):
        error_summary_rows += f"""
        <tr>
          <td class="mono">{esc(cat)}</td>
          <td style="text-align:right">{cnt}</td>
        </tr>"""
else:
    error_summary_rows = '<tr><td colspan="2" class="empty-state">No errors in last 24h ✅</td></tr>'

# last 15 individual errors, newest first
error_detail_rows = ""
for e in recent_errors[-15:][::-1]:
    cat = esc(e.get("category", "?"))
    msg = esc(e.get("message", "")[:80])
    det = esc(e.get("details", "")[:100])
    ts  = age(e.get("ts", ""))
    error_detail_rows += f"""
    <tr>
      <td class="dim">{ts}</td>
      <td class="mono" style="color:var(--neg)">{cat}</td>
      <td>{msg}</td>
      <td class="dim" style="font-size:12px">{det}</td>
    </tr>"""
if not error_detail_rows:
    error_detail_rows = '<tr><td colspan="4" class="empty-state">No errors in last 24h ✅</td></tr>'

total_errors_24h = len(recent_errors)

# ── Binary Up/Down agent panel — ALL data from polymarket.db ────────────────
_PROJECT_ROOT = BASE.parent
_BIN_DB_PATH  = _BT_DATA / "polymarket.db"
_BIN_ANALYSIS = _BT_DATA / "analysis_snapshot.json"

# Session stats from DB
_bin_wins = _bin_losses = _bin_tot = 0
_bin_wr = 0.0
_bin_pnl = 0.0
_bin_today = 0
_bin_pending = 0
_bin_min_cf = "—"
_bin_skips = 0
_bin_cooldown = 0
_bin_state_ts = ""
_bin_state_age_min = 9999
_bin_bankroll = 0.0
try:
    _bsdb = sqlite3.connect(f"file:{_BIN_DB_PATH}?mode=ro", uri=True, timeout=2)
    _bsc = _bsdb.cursor()
    _bsc.execute("SELECT won, COUNT(*) FROM outcomes GROUP BY won")
    _bwld = dict(_bsc.fetchall())
    _bin_wins = _bwld.get(1, 0)
    _bin_losses = _bwld.get(0, 0)
    _bin_tot = _bin_wins + _bin_losses
    _bin_wr = (100.0 * _bin_wins / _bin_tot) if _bin_tot else 0.0
    _bsc.execute("SELECT SUM(pnl) FROM outcomes WHERE pnl IS NOT NULL")
    _bin_pnl = float((_bsc.fetchone()[0] or 0))
    _bsc.execute("SELECT COUNT(*) FROM trades WHERE status='OPEN'")
    _bin_pending = _bsc.fetchone()[0]
    _bsc.execute("SELECT MAX(ts) FROM trades")
    _bmax = _bsc.fetchone()[0]
    if _bmax:
        _bin_state_ts = datetime.fromtimestamp(int(_bmax), tz=timezone.utc).isoformat()
        _bin_state_age_min = (_time.time() - int(_bmax)) / 60.0
    _bdb_st = {}
    _bsc.execute("SELECT k, v FROM state")
    for _sk, _sv in _bsc.fetchall():
        _bdb_st[_sk] = _sv
    _bin_today = int(_bdb_st.get("daily_trade_count", 0))
    _bin_cooldown = int(_bdb_st.get("loss_streak", 0))
    _bin_bankroll = float(_bdb_st.get("bankroll", 0))
    _bin_cooldown = int(_bdb_st.get("loss_streak", 0))
    _bsdb.close()
except Exception as _bse:
    print(f"[dashboard] WARN binary stats from DB: {_bse}", file=sys.stderr)

_BIN_LOG_PATH = _BT_DATA.parent / "logs" / "binarytrade.log"

# WR breakdown from analysis_snapshot.json (refreshed periodically)
_bin_analysis = load_json(_BIN_ANALYSIS, default={})
_bin_wr_by_asset = _bin_analysis.get("win_rate_breakdown", {}).get("by_asset", {})
_bin_wr_by_tf = _bin_analysis.get("win_rate_breakdown", {}).get("by_tf", {})
_bin_top_features = sorted(
    (_bin_analysis.get("feature_importances", {}).get("global", {}).items()),
    key=lambda kv: -kv[1],
)[:8]
_bin_gate_stats = _bin_analysis.get("gate_stats", {})

_bin_strat_rows = ""
for _tf_key, _tf_data in sorted(_bin_wr_by_tf.items()):
    _tf_n = _tf_data.get("n", 0)
    _tf_wr = _tf_data.get("wr", 0) * 100
    _tf_col = "var(--pos)" if _tf_wr >= 60 else ("var(--neg)" if _tf_wr < 50 else "var(--text)")
    _bin_strat_rows += (
        f"<tr><td class='mono'><strong>{esc(_tf_key)}</strong></td>"
        f"<td class='mono' style='color:{_tf_col}'>{_tf_wr:.1f}%</td>"
        f"<td>{_tf_n:,}</td></tr>"
    )

# Journal from DB: recent trades+outcomes
_bin_act_rows_html = ""
try:
    _bjdb = sqlite3.connect(f"file:{_BIN_DB_PATH}?mode=ro", uri=True, timeout=2)
    _bjc = _bjdb.cursor()
    _bjc.execute("""
        SELECT t.ts, t.asset, t.direction, t.size_usd, t.status,
               o.won, o.pnl, o.exit_price
        FROM trades t LEFT JOIN outcomes o ON o.trade_id = t.id
        WHERE t.model_version != 'histback'
        ORDER BY t.ts DESC LIMIT 30
    """)
    for _jr in _bjc.fetchall():
        _jts, _jasset, _jdir, _jsize, _jstatus, _jwon, _jpnl, _jexit = _jr
        try:
            _jhms = datetime.fromtimestamp(int(_jts), tz=timezone.utc).strftime("%H:%M:%S")
        except Exception:
            _jhms = "?"
        if _jstatus == "OPEN":
            _jcol = "#58a6ff"
            _jact = "OPEN"
            _jdet = f"{_jasset} {_jdir} ${float(_jsize):.2f}"
        elif _jwon is not None:
            _jcol = "var(--pos)" if _jwon else "var(--neg)"
            _jact = "WIN" if _jwon else "LOSS"
            _jdet = f"{_jasset} {_jdir} pnl=${float(_jpnl or 0):+.2f}"
        else:
            _jcol = "var(--dim)"
            _jact = _jstatus or "?"
            _jdet = f"{_jasset} {_jdir}"
        _bin_act_rows_html += (
            f"<tr>"
            f"<td class='mono' style='font-size:11px'>{esc(_jhms)}</td>"
            f"<td class='mono' style='color:{_jcol};font-size:12px'><strong>{esc(_jact)}</strong></td>"
            f"<td class='dim' style='font-size:12px'>{esc(_jdet)}</td>"
            f"</tr>"
        )
    _bjdb.close()
except Exception:
    pass
if not _bin_act_rows_html:
    _bin_act_rows_html = '<tr><td colspan="3" class="empty-state">No recent trades</td></tr>'

_bin_pnl_col = "var(--pos)" if _bin_pnl >= 0 else "var(--neg)"
_bin_wr_col  = "var(--pos)" if _bin_wr >= 60 else ("var(--neg)" if _bin_wr < 50 and _bin_tot>=5 else "var(--text)")

_bin_cal_ts = _bin_analysis.get("generated_at", _bin_analysis.get("ts", "—"))
if not isinstance(_bin_cal_ts, str):
    _bin_cal_ts = str(_bin_cal_ts)
_bin_blk_txt = ", ".join(str(b) for b in _bin_analysis.get("blacklist", [])) or "none"
_bin_tune_html = '<tr><td class="empty-state">Auto-tune data sourced from DB state table</td></tr>'

# Panel A: Polymarket token price-action samples (last 30 min)
_bin_price_rows_html = ""
try:
    _conn = sqlite3.connect(f"file:{_BIN_DB_PATH}?mode=ro", uri=True, timeout=2.0)
    _cur = _conn.cursor()
    _cur.execute("""
        SELECT token_id, COUNT(*) as n, MIN(ts) as first_ts, MAX(ts) as last_ts,
               MIN(price) as min_p, MAX(price) as max_p,
               (SELECT price FROM token_prices p2
                  WHERE p2.token_id=p1.token_id ORDER BY ts DESC LIMIT 1) as cur_p
        FROM token_prices p1
        WHERE ts > strftime('%s', 'now') - 1800
        GROUP BY token_id
        ORDER BY last_ts DESC LIMIT 20
    """)
    _rows = _cur.fetchall()
    _conn.close()
except Exception as _e:
    _rows = []

_price_html_rows = []
for _r in _rows:
    _tid, _n, _first_ts, _last_ts, _min_p, _max_p, _cur_p = _r
    if _cur_p is None or _min_p is None or _max_p is None:
        continue
    try:
        _first_hm = datetime.fromtimestamp(int(_first_ts), tz=timezone.utc).strftime("%H:%M")
        _last_hm  = datetime.fromtimestamp(int(_last_ts),  tz=timezone.utc).strftime("%H:%M")
    except Exception:
        _first_hm = _last_hm = "?"
    _age_min = max(1.0, (int(_last_ts) - int(_first_ts)) / 60.0)
    _vel_bpm = ((float(_cur_p) - float(_min_p)) / _age_min) * 10000.0
    _rising  = float(_cur_p) >= float(_max_p) - 1e-9
    _falling = float(_cur_p) <= float(_min_p) + 1e-9
    if float(_cur_p) > 0.55 and _rising:
        _row_col = "var(--pos)"
    elif float(_cur_p) < 0.45 and _falling:
        _row_col = "var(--neg)"
    else:
        _row_col = "var(--dim)"
    _price_html_rows.append(
        f"<tr style='color:{_row_col}'>"
        f"<td class='mono'>{esc(str(_tid)[:10])}…</td>"
        f"<td>{int(_n)}</td>"
        f"<td class='mono dim'>{_first_hm}→{_last_hm}</td>"
        f"<td class='mono'>{float(_min_p)*100:.1f}¢→{float(_max_p)*100:.1f}¢</td>"
        f"<td class='mono'>{float(_cur_p)*100:.1f}¢</td>"
        f"<td class='mono'>{_vel_bpm:+.1f} bps/min</td>"
        f"</tr>"
    )
_bin_price_rows_html = "".join(_price_html_rows) or (
    '<tr><td colspan="6" class="empty-state">No data yet — wait 5 min for first samples</td></tr>'
)

# Panels B & C: parse last 200 lines of bot log
_log_tail = []
try:
    with open(_BIN_LOG_PATH, "r", errors="replace") as _f:
        _log_tail = _f.readlines()[-200:]
except Exception:
    _log_tail = []

import re as _bin_re
# Panel B: confidence-scaled sizing
# Expected pattern (flexible): "... [ASSET] ... size scaled: edge=12.3% mult=2.0x final=$3.00 ..."
_size_pat = _bin_re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+(\d{2}:\d{2}:\d{2}))[,\d]*\s+\S+\s+(?:\[(BTC|ETH|SOL)\][^]]*)?.*?"
    r"size scaled[:\s]+.*?edge\s*=\s*([+-]?\d+(?:\.\d+)?)%?.*?"
    r"mult\s*=\s*([+-]?\d+(?:\.\d+)?)\s*x?.*?"
    r"final\s*=\s*\$?([+-]?\d+(?:\.\d+)?)",
    _bin_re.IGNORECASE
)
_size_rows = []
for _ln in _log_tail:
    _m = _size_pat.search(_ln)
    if not _m:
        continue
    _t_full, _hms, _asset, _edge, _mult, _final = _m.groups()
    _asset = _asset or "?"
    try:
        _mult_f = float(_mult)
    except Exception:
        _mult_f = 1.0
    if _mult_f >= 2.0:
        _row_col = "var(--pos)"
    elif _mult_f >= 1.5:
        _row_col = "#d1a738"
    elif _mult_f < 1.0:
        _row_col = "var(--neg)"
    else:
        _row_col = "var(--text)"
    _size_rows.append(
        f"<tr style='color:{_row_col}'>"
        f"<td class='mono'>{esc(_hms)}</td>"
        f"<td>{esc(_asset)}</td>"
        f"<td class='mono'>{esc(_edge)}%</td>"
        f"<td class='mono'><b>{_mult_f:.2f}×</b></td>"
        f"<td class='mono'>${esc(_final)}</td>"
        f"</tr>"
    )
_size_rows = _size_rows[-25:][::-1]
_bin_size_rows_html = "".join(_size_rows) or (
    '<tr><td colspan="5" class="empty-state">No sizing events yet — wait for first scaled trade</td></tr>'
)

# Panel C: 15m early-exit fires
_exit_pat = _bin_re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+(\d{2}:\d{2}:\d{2}))[,\d]*\s+\S+\s+(?:\[(BTC|ETH|SOL)\][^]]*)?.*?"
    r"\[?15m\s*(?:EXIT|EARLY)[\]\s:]*\s*"
    r"(LOCK|CUT)?[^a-zA-Z]*?"
    r"(?:price\s*=\s*\$?([+-]?\d+(?:\.\d+)?)\s*¢?)?[^a-zA-Z]*?"
    r"(?:t\s*=\s*([+-]?\d+(?:\.\d+)?)\s*m?)?",
    _bin_re.IGNORECASE
)
_exit_rows = []
for _ln in _log_tail:
    if "15m" not in _ln:
        continue
    if "[15m EXIT]" not in _ln and "15m EARLY" not in _ln and "[15m EARLY]" not in _ln:
        continue
    _m = _exit_pat.search(_ln)
    if not _m:
        continue
    _t_full, _hms, _asset, _kind, _price, _tin = _m.groups()
    _asset = _asset or "?"
    _kind  = (_kind or "").upper()
    if _kind == "LOCK":
        _row_col = "var(--pos)"
    elif _kind == "CUT":
        _row_col = "var(--neg)"
    else:
        _row_col = "var(--text)"
    _exit_rows.append(
        f"<tr style='color:{_row_col}'>"
        f"<td class='mono'>{esc(_hms)}</td>"
        f"<td>{esc(_asset)}</td>"
        f"<td><b>{esc(_kind) or '-'}</b></td>"
        f"<td class='mono'>{esc(_price) if _price else '-'}</td>"
        f"<td class='mono'>{esc(_tin) if _tin else '-'}m</td>"
        f"</tr>"
    )
_exit_rows = _exit_rows[-25:][::-1]
_bin_exit_rows_html = "".join(_exit_rows) or (
    '<tr><td colspan="5" class="empty-state">No 15m exits yet — wait for first early exit fire</td></tr>'
)

# ── Pipeline Visibility Panels (1-6) ────────────────────────────────────────
# Read a bigger log tail for richer parsing
_log_tail_big = []
try:
    with open(_BIN_LOG_PATH, "r", errors="replace") as _f:
        _log_tail_big = _f.readlines()[-3000:]
except Exception:
    _log_tail_big = []

# Helper: parse "YYYY-MM-DD HH:MM:SS" timestamp from a log line, return epoch or None
_ts_parse_re = _bin_re.compile(r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})")
def _bin_line_epoch(_ln):
    _m = _ts_parse_re.match(_ln)
    if not _m:
        return None
    try:
        return datetime.strptime(_m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
    except Exception:
        return None

_now_epoch = _time.time()

# ── Panel 1: Live Decision Flow per (asset × TF) ────────────────────────────
# Build per-(asset,tf) snapshot from last 5 min of logs
_flow_window_sec = 300
_flow_data = {(a, tf): {} for a in ("BTC", "ETH", "SOL") for tf in ("15m", "1h")}

# Regexes for various decision-flow patterns
_re_proba   = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+PROBA:\s+dir=(UP|DOWN)\s+p_up=([0-9.]+).*?n_sigs=(\d+).*?cal_n=(\d+|None)")
_re_conf_p  = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+conf=(\d+)\s+p_dir=([0-9.]+)")
_re_conf_ch = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+conf=(\d+)\s+CHOP=([0-9.]+)\s+signals=\[(.*?)\]")
_re_ood     = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+OOD\s+dampener:\s+mult=([0-9.]+)")
_re_conf_w  = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+(?:CONFORMAL|conformal).*?width=([0-9.]+)(?:.*?interval=([0-9.\[\],\s]+))?")
_re_htf     = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+Step2\s+HTF\(.*?\)=(\w+)\s+\(need\s+(\w+)\)")
_re_htf_cf  = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+HTF\s+1h=\w+\s+conflicts")
_re_theta   = _bin_re.compile(r"\[THETA\]\s+(BTC|ETH|SOL)/(15m|1h|5m|4h)\s+secs_left=(\d+).*?factor=([0-9.]+).*?conf_floor=(\d+)")
_re_spread  = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+SKIP\s+—\s+spread\s+([0-9.]+)\s+>\s+([0-9.]+)")
_re_evpass  = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+EV\s+gate\s+PASS")
_re_evfail  = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+(?:SKIP\s+—\s+EV|EV\s+gate\s+FAIL)")
_re_skip    = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+SKIP\s+—\s+(.*)")
_re_trade   = _bin_re.compile(r">>>\s+TRADE\s+\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]:\s+(UP|DOWN)\s+\|\s+conf=(\d+)\s+\|\s+\$([0-9.]+)\s+\|\s+proba=(\S+)")
_re_no_mkt  = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\]\s+NO\s+MARKET")
_re_blklst  = _bin_re.compile(r"\[(BTC|ETH|SOL)\]\[(15m|1h|5m|4h)\].*?blacklist.*?-(\d+)")
_re_cycle_start = _bin_re.compile(r">>>\s+FIRING\s+<<<")

# Iterate log_tail_big in time order, only keep lines from last `_flow_window_sec`
_skip_counter = {}  # for panel 4 aggregation
for _ln in _log_tail_big:
    _ep = _bin_line_epoch(_ln)
    if _ep is None or _ep < _now_epoch - _flow_window_sec:
        # still parse skip reasons from older lines for panel 4 (last 500 lines)
        pass
    # Skip-reason aggregation: parse all lines (last 3000)
    _ms = _re_skip.search(_ln)
    if _ms:
        _reason = _ms.group(3).strip()
        # Bucket reason: take first 50 chars before details/numbers
        _key = _bin_re.sub(r"[\d.+\-=,$%()<>≥≤]+", "", _reason).strip()
        _key = _bin_re.sub(r"\s+", " ", _key)[:60].strip(" ·—-")
        if not _key:
            _key = _reason[:60]
        _skip_counter[_key] = _skip_counter.get(_key, 0) + 1

# Now parse fresh window for live decision flow
_log_recent = [ln for ln in _log_tail_big if (_bin_line_epoch(ln) or 0) >= _now_epoch - _flow_window_sec]
for _ln in _log_recent:
    for _key_re, _kind in (
        (_re_proba,  "proba"),
        (_re_conf_p, "conf_p"),
        (_re_conf_ch,"conf_ch"),
        (_re_ood,    "ood"),
        (_re_conf_w, "cwidth"),
        (_re_htf,    "htf"),
        (_re_htf_cf, "htf_cf"),
        (_re_spread, "spread"),
        (_re_evpass, "ev_pass"),
        (_re_evfail, "ev_fail"),
        (_re_skip,   "skip"),
        (_re_trade,  "trade"),
        (_re_no_mkt, "no_mkt"),
        (_re_blklst, "blklst"),
    ):
        _m = _key_re.search(_ln)
        if not _m:
            continue
        _a, _tf = _m.group(1), _m.group(2)
        if (_a, _tf) not in _flow_data:
            _flow_data[(_a, _tf)] = {}
        _d = _flow_data[(_a, _tf)]
        if _kind == "proba":
            _d["dir"] = _m.group(3); _d["p_up"] = float(_m.group(4))
            _d["n_sigs"] = int(_m.group(5))
            _d["cal_n"] = _m.group(6)
        elif _kind == "conf_p":
            _d["conf_initial"] = int(_m.group(3)); _d["p_dir"] = float(_m.group(4))
        elif _kind == "conf_ch":
            _d["conf_final"] = int(_m.group(3)); _d["chop"] = float(_m.group(4))
            _d["signals"] = _m.group(5)
        elif _kind == "ood":
            _d["ood_mult"] = float(_m.group(3))
        elif _kind == "cwidth":
            _d["cwidth"] = float(_m.group(3))
        elif _kind == "htf":
            _d["htf_have"] = _m.group(3); _d["htf_need"] = _m.group(4)
        elif _kind == "htf_cf":
            _d["htf_conflict"] = True
        elif _kind == "spread":
            _d["spread_skip"] = (_m.group(3), _m.group(4))
        elif _kind == "ev_pass":
            _d["ev"] = "PASS"
        elif _kind == "ev_fail":
            _d["ev"] = "FAIL"
        elif _kind == "skip":
            _d["outcome"] = "SKIP"; _d["skip_reason"] = _m.group(3).strip()[:80]
        elif _kind == "trade":
            _d["outcome"] = "TRADE"
            _d["trade_dir"] = _m.group(3); _d["trade_conf"] = int(_m.group(4))
            _d["trade_size"] = float(_m.group(5)); _d["trade_strategy"] = _m.group(6)
        elif _kind == "no_mkt":
            _d["outcome"] = "NO MARKET"
        elif _kind == "blklst":
            _d["blklst_pen"] = int(_m.group(3))

def _flow_cell(_a, _tf):
    _d = _flow_data.get((_a, _tf), {})
    if not _d:
        return (
            f"<div style='border:1px solid #30363d;padding:10px;border-radius:8px;background:#0d1117;min-height:120px'>"
            f"<div class='mono' style='font-weight:600;font-size:12px;color:var(--dim)'>{_a} {_tf}</div>"
            f"<div class='dim' style='font-size:11px;margin-top:6px'>NO MARKET / no recent activity</div>"
            f"</div>"
        )
    _outcome = _d.get("outcome", "—")
    if _outcome == "TRADE":
        _bg = "#0a2818"; _border = "var(--pos)"
    elif _outcome == "SKIP":
        _bg = "#2a1414"; _border = "var(--neg)"
    elif _outcome == "NO MARKET":
        _bg = "#1c2128"; _border = "var(--dim)"
    else:
        _bg = "#161b22"; _border = "#30363d"
    _dir   = _d.get("dir", "?")
    _p_up  = _d.get("p_up")
    _p_col = "var(--pos)" if (isinstance(_p_up,(int,float)) and _p_up > 0.6) else \
             ("var(--neg)" if (isinstance(_p_up,(int,float)) and _p_up < 0.4) else "var(--text)")
    _p_str = f"{_p_up:.3f}" if isinstance(_p_up,(int,float)) else "—"
    _ci = _d.get("conf_initial"); _cf = _d.get("conf_final")
    _ood= _d.get("ood_mult")
    _cw = _d.get("cwidth")
    _conf_line = ""
    if _ci is not None and _cf is not None:
        _conf_line = f"Conf: {_ci}→{_cf}"
        if _ood is not None:
            _conf_line += f" (OOD ×{_ood:.2f})"
    elif _ci is not None:
        _conf_line = f"Conf: {_ci}"
    _cw_line = f"Width: {_cw:.2f}" if isinstance(_cw,(int,float)) else "Width: <span class='dim'>—</span>"
    # Gates summary
    _gates = []
    if "htf_have" in _d:
        _ok = _d.get("htf_have") == _d.get("htf_need")
        _gates.append(("✓HTF" if _ok and not _d.get("htf_conflict") else "✗HTF"))
    if "spread_skip" in _d:
        _gates.append("✗Spr")
    if _d.get("ev") == "PASS":
        _gates.append("✓EV")
    elif _d.get("ev") == "FAIL":
        _gates.append("✗EV")
    if not _gates:
        _gates_str = "<span class='dim'>—</span>"
    else:
        _gates_str = " ".join(
            f"<span style='color:{'var(--pos)' if g.startswith('✓') else 'var(--neg)'}'>{g}</span>"
            for g in _gates
        )
    # Outcome
    if _outcome == "TRADE":
        _outcome_html = (
            f"<div style='color:var(--pos);font-weight:600;font-size:12px'>"
            f"→ TRADE {_d.get('trade_dir','?')} ${_d.get('trade_size',0):.2f}"
            f" <span class='dim'>({_d.get('trade_strategy','?')})</span></div>"
        )
    elif _outcome == "SKIP":
        _outcome_html = (
            f"<div style='color:var(--neg);font-weight:600;font-size:12px'>"
            f"→ SKIP <span class='dim' style='font-weight:400'>{esc(_d.get('skip_reason','—'))}</span></div>"
        )
    elif _outcome == "NO MARKET":
        _outcome_html = "<div class='dim' style='font-size:12px'>→ NO MARKET</div>"
    else:
        _outcome_html = "<div class='dim' style='font-size:12px'>→ in-progress</div>"
    _proba_line = (
        f"dir=<b style='color:{_p_col}'>{_dir}</b> "
        f"p_up=<span style='color:{_p_col}'>{_p_str}</span> "
        f"<span class='dim'>n_sigs={_d.get('n_sigs','—')} cal_n={_d.get('cal_n','—')}</span>"
    )
    return (
        f"<div style='border:1px solid {_border};padding:10px;border-radius:8px;background:{_bg};min-height:140px'>"
        f"<div class='mono' style='font-weight:600;font-size:12px;margin-bottom:4px'>{_a} {_tf}</div>"
        f"<div class='mono' style='font-size:11px'>{_proba_line}</div>"
        f"<div class='mono dim' style='font-size:11px;margin-top:3px'>{_conf_line}</div>"
        f"<div class='mono dim' style='font-size:11px'>{_cw_line}</div>"
        f"<div class='mono' style='font-size:11px;margin-top:3px'>Gates: {_gates_str}</div>"
        f"<div style='margin-top:6px'>{_outcome_html}</div>"
        f"</div>"
    )

_flow_grid = (
    "<div style='display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:10px'>"
    + _flow_cell("BTC","15m") + _flow_cell("ETH","15m") + _flow_cell("SOL","15m")
    + _flow_cell("BTC","1h")  + _flow_cell("ETH","1h")  + _flow_cell("SOL","1h")
    + "</div>"
)

# ── Panel 2: Active Gates Status ────────────────────────────────────────────
_state_kv = {}
try:
    _conn = sqlite3.connect(f"file:{_BIN_DB_PATH}?mode=ro", uri=True, timeout=2.0)
    _cur = _conn.cursor()
    _cur.execute("SELECT k, v FROM state")
    for _k, _v in _cur.fetchall():
        _state_kv[_k] = _v
    _conn.close()
except Exception:
    pass

def _kv_json(_k, _default=None):
    try:
        return json.loads(_state_kv.get(_k, "null")) or _default
    except Exception:
        return _default
def _kv_int(_k, _default=0):
    try:
        return int(float(_state_kv.get(_k, _default)))
    except Exception:
        return _default
def _kv_float(_k, _default=0.0):
    try:
        return float(_state_kv.get(_k, _default))
    except Exception:
        return _default

_halt_until   = _kv_int("halt_until_ts", 0)
_halt_active  = _halt_until > _time.time()
_cons_losses  = _kv_int("loss_streak", 0)
_loss_halt_threshold = 3
_loss_halt_active = _cons_losses >= _loss_halt_threshold
_last_loss_by_asset = _kv_json("last_loss_ts_by_asset", {}) or {}
_trades_today = _kv_int("daily_trade_count", 0)
_daily_pnl    = _kv_float("daily_pnl", 0.0)
_day_open_br  = _kv_float("day_open_bankroll", 0.0)
_open_pos     = _kv_json("open_positions", []) or []
_blklst       = []

# News blackout: scan recent log
_news_active = any("news blackout" in _ln.lower() or "news_blackout" in _ln.lower()
                   for _ln in _log_tail_big[-200:])

def _gate_row(_label, _state_text, _is_active, _details=""):
    _col = "var(--neg)" if _is_active else "var(--pos)"
    _badge = "ACTIVE" if _is_active else "INACTIVE"
    return (
        f"<tr>"
        f"<td><b>{esc(_label)}</b></td>"
        f"<td><span style='color:{_col};font-weight:600'>{_badge}</span></td>"
        f"<td class='mono dim' style='font-size:12px'>{esc(_state_text)}</td>"
        f"<td class='dim' style='font-size:12px'>{esc(_details)}</td>"
        f"</tr>"
    )

_gate_rows = []
_gate_rows.append(_gate_row("Halt Timer",
    f"halt_until_ts={_halt_until}", _halt_active,
    "halts all trading until timestamp expires"))
_gate_rows.append(_gate_row("Loss-Streak Halt",
    f"{_cons_losses}/{_loss_halt_threshold} consecutive losses", _loss_halt_active,
    "auto-halt after N consecutive losses"))
_gate_rows.append(_gate_row("Daily Trade Cap",
    f"{_trades_today} trades today", _trades_today >= 20,
    "daily trade count limit"))
_dd_pct = (((_daily_pnl / _day_open_br) * 100) if _day_open_br > 0 else 0.0)
_gate_rows.append(_gate_row("Daily Drawdown",
    f"pnl=${_daily_pnl:+.2f} ({_dd_pct:+.1f}%)", _dd_pct <= -5.0,
    "daily PnL vs day-open bankroll"))
_gate_rows.append(_gate_row("Open Positions",
    f"{len(_open_pos)} open", len(_open_pos) >= 4,
    "concurrent position limit"))
for _a in ("BTC","ETH","SOL"):
    _last_loss_ts = _last_loss_by_asset.get(_a, 0)
    try:
        _last_loss_ts = int(float(_last_loss_ts))
    except Exception:
        _last_loss_ts = 0
    _cooldown_active = (_last_loss_ts > 0 and (_time.time() - _last_loss_ts) < 300)
    _gate_rows.append(_gate_row(
        f"{_a} Cooldown",
        f"last_loss={_last_loss_ts}",
        _cooldown_active,
        "per-asset cooldown after loss"
    ))

_bin_gates_rows_html = "".join(_gate_rows)

# ── Panel 3: XGB Model Status ───────────────────────────────────────────────
# Pattern: [XGB] BTC/15m trained on 4955 samples (0 live + 4955 paper) — train_acc=0.755 test_acc=0.775
_re_xgb = _bin_re.compile(
    r"\[XGB\]\s+(BTC|ETH|SOL)/(15m|1h|4h|5m)\s+trained\s+on\s+(\d+)\s+samples\s+\((\d+)\s+live\s+\+\s+(\d+)\s+paper\).*?train_acc=([0-9.]+).*?test_acc=([0-9.]+)"
)
_re_xgb_bal = _bin_re.compile(
    r"\[XGB\]\s+(BTC|ETH|SOL)/(15m|1h|4h|5m)\s+class\s+balance:\s+pos=(\d+)\s+neg=(\d+)"
)
_xgb_data = {(a, tf): {} for a in ("BTC","ETH","SOL") for tf in ("15m","1h","4h")}
_24h_ago = _now_epoch - 24*3600
for _ln in _log_tail_big:
    _ep = _bin_line_epoch(_ln) or 0
    if _ep < _24h_ago:
        continue
    _m = _re_xgb.search(_ln)
    if _m:
        _a, _tf, _n, _live, _paper, _tr, _te = _m.groups()
        if (_a, _tf) in _xgb_data:
            _xgb_data[(_a,_tf)] = {
                "ts": _ep, "n": int(_n), "live": int(_live), "paper": int(_paper),
                "train_acc": float(_tr), "test_acc": float(_te),
                **_xgb_data[(_a,_tf)],
            }
    _mb = _re_xgb_bal.search(_ln)
    if _mb:
        _a, _tf, _pos, _neg = _mb.groups()
        if (_a, _tf) in _xgb_data:
            _xgb_data[(_a,_tf)].update({"pos": int(_pos), "neg": int(_neg)})

def _xgb_cell(_a, _tf):
    _d = _xgb_data.get((_a,_tf), {})
    if not _d.get("n"):
        return (
            f"<td><div class='mono dim' style='font-size:11px'>{_a} {_tf}</div>"
            f"<div class='dim' style='font-size:11px'>no train in 24h</div></td>"
        )
    _ts = _d.get("ts", 0)
    _age_min = max(0, (_now_epoch - _ts) / 60.0)
    _age_str = f"{_age_min:.0f}m ago" if _age_min < 90 else f"{_age_min/60:.1f}h ago"
    _te = _d.get("test_acc", 0)
    _col = "var(--pos)" if _te >= 0.6 else ("#d1a738" if _te >= 0.55 else "var(--neg)")
    _bal = ""
    if "pos" in _d and "neg" in _d:
        _tot = _d["pos"] + _d["neg"]
        _bal = f"pos {_d['pos']}/{_tot}" if _tot else ""
    return (
        f"<td>"
        f"<div class='mono' style='font-size:11px;font-weight:600'>{_a} {_tf}</div>"
        f"<div class='mono' style='font-size:11px;color:{_col}'>test_acc={_te:.3f}</div>"
        f"<div class='dim' style='font-size:11px'>n={_d.get('n','—')} ({_d.get('live',0)}L/{_d.get('paper',0)}P)</div>"
        f"<div class='dim' style='font-size:11px'>{_bal}</div>"
        f"<div class='dim' style='font-size:11px'>{_age_str}</div>"
        f"</td>"
    )

_xgb_rows_html = ""
for _tf in ("15m", "1h", "4h"):
    _xgb_rows_html += (
        f"<tr>"
        + _xgb_cell("BTC", _tf) + _xgb_cell("ETH", _tf) + _xgb_cell("SOL", _tf)
        + f"</tr>"
    )

# ── Panel 4: Recent Skip Reasons ────────────────────────────────────────────
_skip_total = sum(_skip_counter.values())
_top_skips = sorted(_skip_counter.items(), key=lambda kv: -kv[1])[:12]
_skip_rows_html = ""
for _reason, _cnt in _top_skips:
    _pct = (100.0 * _cnt / _skip_total) if _skip_total else 0.0
    _bar_w = min(100, int(_pct * 2))
    _skip_rows_html += (
        f"<tr>"
        f"<td class='dim' style='font-size:12px'>{esc(_reason) or '<em>unknown</em>'}</td>"
        f"<td class='mono'>{_cnt}</td>"
        f"<td class='mono'>{_pct:.1f}%</td>"
        f"<td><div style='background:#21262d;height:6px;border-radius:3px;width:120px'>"
        f"<div style='background:var(--accent);height:6px;border-radius:3px;width:{_bar_w}px'></div></div></td>"
        f"</tr>"
    )
if not _skip_rows_html:
    _skip_rows_html = '<tr><td colspan="4" class="empty-state">No skip events parsed yet</td></tr>'

# ── Panel 5: Recent Trades (last 20) ────────────────────────────────────────
_trade_rows_html = ""
try:
    _conn = sqlite3.connect(f"file:{_BIN_DB_PATH}?mode=ro", uri=True, timeout=2.0)
    _cur = _conn.cursor()
    _cur.execute("""
        SELECT t.ts, t.asset, t.tf, t.direction, t.entry_price, t.size_usd,
               o.pnl, o.won, t.model_version, t.status
          FROM trades t LEFT JOIN outcomes o ON o.trade_id = t.id
          WHERE t.model_version != 'histback'
          ORDER BY t.ts DESC LIMIT 20
    """)
    _trade_rows = _cur.fetchall()
    _conn.close()
except Exception:
    _trade_rows = []

for _tr in _trade_rows:
    _ts, _a, _tf, _dr, _ep, _sz, _pnl, _won, _mv, _status = _tr
    try:
        _t_str = datetime.fromtimestamp(int(_ts), tz=timezone.utc).strftime("%m-%d %H:%M")
    except Exception:
        _t_str = "?"
    if _won == 1:
        _row_col = "var(--pos)"; _outcome = "WIN"
    elif _won == 0 and _pnl is not None:
        _row_col = "var(--neg)"; _outcome = "LOSS"
    elif _status == "OPEN":
        _row_col = "var(--dim)"; _outcome = "PENDING"
    else:
        _row_col = "var(--text)"; _outcome = _status or "—"
    _dir_col = "var(--pos)" if _dr == "UP" else "var(--neg)" if _dr == "DOWN" else "var(--text)"
    _pnl_str = f"${float(_pnl):+.2f}" if _pnl is not None else "—"
    _ep_str  = f"{float(_ep):.2f}" if _ep is not None else "—"
    _sz_str  = f"${float(_sz):.2f}" if _sz is not None else "—"
    _trade_rows_html += (
        f"<tr style='color:{_row_col}'>"
        f"<td class='mono' style='font-size:11px'>{_t_str}</td>"
        f"<td class='mono'>{esc(_a or '?')}/{esc(_tf or '?')}</td>"
        f"<td class='mono' style='color:{_dir_col};font-weight:600'>{esc(_dr or '?')}</td>"
        f"<td class='mono'>{_ep_str}</td>"
        f"<td class='mono'>{_sz_str}</td>"
        f"<td class='mono'>{esc((_mv or '')[:20])}</td>"
        f"<td class='mono'><b>{_outcome}</b></td>"
        f"<td class='mono'>{_pnl_str}</td>"
        f"</tr>"
    )
if not _trade_rows_html:
    _trade_rows_html = '<tr><td colspan="8" class="empty-state">No trades in DB yet</td></tr>'

# ── Panel 6: Pipeline Stats (rolling 24h) ───────────────────────────────────
# Count cycles, markets, trades, skip categories, avg cycle time
_pipe_cycles = 0
_pipe_markets = 0
_pipe_trades_placed = 0
_pipe_skip_corr = 0
_pipe_skip_spread = 0
_pipe_skip_htf = 0
_pipe_skip_ev = 0
_pipe_skip_theta = 0
_pipe_llm_calls = 0
_cycle_starts = []  # epoch per FIRING

for _ln in _log_tail_big:
    _ep = _bin_line_epoch(_ln) or 0
    if _ep < _24h_ago:
        continue
    if ">>> FIRING <<<" in _ln:
        _pipe_cycles += 1
        _cycle_starts.append(_ep)
    if "FOUND live market:" in _ln:
        _pipe_markets += 1
    if ">>> TRADE [" in _ln:
        _pipe_trades_placed += 1
    if "SKIP — correlated window" in _ln or "correlated window" in _ln:
        _pipe_skip_corr += 1
    if "SKIP — spread" in _ln:
        _pipe_skip_spread += 1
    if "SKIP — HTF" in _ln or "HTF CONFLICT" in _ln:
        _pipe_skip_htf += 1
    if "SKIP — EV" in _ln or "EV gate FAIL" in _ln:
        _pipe_skip_ev += 1
    if "theta conf floor" in _ln.lower() or "SKIP — theta" in _ln:
        _pipe_skip_theta += 1
    if "[REFLECT] chat" in _ln or "[JUDGE] chat" in _ln or "llm_judge" in _ln.lower():
        _pipe_llm_calls += 1

# Average cycle time = mean diff between consecutive starts (clamp outliers)
if len(_cycle_starts) >= 2:
    _cycle_starts.sort()
    _diffs = [b - a for a, b in zip(_cycle_starts, _cycle_starts[1:]) if 5 <= (b - a) <= 600]
    _avg_cycle = (sum(_diffs) / len(_diffs)) if _diffs else 0
else:
    _avg_cycle = 0

def _pipe_tile(_label, _val, _sub=""):
    return (
        f"<div class='tile'>"
        f"<div class='tile-label'>{esc(_label)}</div>"
        f"<div class='tile-value'>{esc(str(_val))}</div>"
        f"<div class='tile-sub'>{esc(_sub)}</div>"
        f"</div>"
    )

_pipe_tiles_html = (
    _pipe_tile("Cycles (24h)", _pipe_cycles, f"avg {_avg_cycle:.1f}s/cycle")
    + _pipe_tile("Markets Found", _pipe_markets, "FOUND live market events")
    + _pipe_tile("Trades Placed", _pipe_trades_placed, "successful >>> TRADE")
    + _pipe_tile("Skip: Correlated", _pipe_skip_corr, "elected away (other asset chosen)")
    + _pipe_tile("Skip: Spread", _pipe_skip_spread, "spread > limit")
    + _pipe_tile("Skip: HTF", _pipe_skip_htf, "HTF conflict / weak proba")
    + _pipe_tile("Skip: EV", _pipe_skip_ev, "EV gate fail")
    + _pipe_tile("Skip: Theta", _pipe_skip_theta, "theta conf floor")
    + _pipe_tile("LLM Calls", _pipe_llm_calls, "reflect / judge invocations")
)

binary_section_html = f"""
<h2>🎯 Binary Up/Down Agent — BTC · ETH · SOL &nbsp;
  <span style="font-size:13px;color:var(--dim);font-weight:400">
    state {freshness_badge(_bin_state_ts, thresholds=(10, 60))} · calibrated {esc(_bin_cal_ts[:19])}
  </span>
</h2>

<div class="tile-grid" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px;margin:12px 0">
  <div class="tile"><div class="tile-label">Session W/L</div>
      <div class="tile-value" id="bt-wl" style="color:{_bin_wr_col}">{_bin_wins}/{_bin_losses}</div>
      <div class="tile-sub" id="bt-wr-sub">WR {_bin_wr:.1f}% · n={_bin_tot}</div></div>
  <div class="tile"><div class="tile-label">Realized PnL</div>
      <div class="tile-value" id="bt-pnl" style="color:{_bin_pnl_col}">${_bin_pnl:+.2f}</div>
      <div class="tile-sub">USDC</div></div>
  <div class="tile"><div class="tile-label">Today</div>
      <div class="tile-value" id="bt-today">{_bin_today}</div>
      <div class="tile-sub" id="bt-today-sub">cap=20/day</div></div>
  <div class="tile"><div class="tile-label">Open</div>
      <div class="tile-value" id="bt-open">{_bin_pending}</div>
      <div class="tile-sub">awaiting resolution</div></div>
  <div class="tile"><div class="tile-label">Bankroll</div>
      <div class="tile-value" id="bt-bankroll">${_bin_bankroll:.2f}</div>
      <div class="tile-sub">USDC balance</div></div>
  <div class="tile"><div class="tile-label">Loss Streak</div>
      <div class="tile-value" id="bt-streak">{_bin_cooldown}</div>
      <div class="tile-sub">consecutive losses</div></div>
</div>

<!-- Live open positions -->
<div id="bt-open-positions" style="margin:12px 0"></div>

<!-- Live recent trades -->
<div id="bt-recent-trades" style="margin:12px 0"></div>

<h3 style="margin-top:22px">Win Rate by Timeframe</h3>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col style="width:80px">
    <col style="width:100px">
    <col style="width:80px">
  </colgroup>
  <thead>
    <tr>
      <th>TF</th>
      <th>WR</th>
      <th>N</th>
    </tr>
  </thead>
  <tbody>{_bin_strat_rows}</tbody>
</table>
<div class="dim" style="font-size:12px;margin-top:6px">
  Blacklist: {_bin_blk_txt}
</div>

<h3 style="margin-top:22px">Recent Journal Activity</h3>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col style="width:140px">
    <col style="width:80px">
    <col>
  </colgroup>
  <thead>
    <tr><th>Time</th><th>Action</th><th>Details</th></tr>
  </thead>
  <tbody>{_bin_act_rows_html}</tbody>
</table>

<h3 style="margin-top:22px">Auto-Tune Log</h3>
<table style="width:100%">
  <tbody>{_bin_tune_html}</tbody>
</table>

<!-- ── Panel A: Polymarket token price action (last 30 min) ── -->
<div class="card" style="margin-top:22px">
  <h3>🎯 Polymarket Token Price Action <span class="dim" style="font-size:12px;font-weight:400">last 30 min · {len(_rows)} markets</span></h3>
  <table class="sortable-table" style="width:100%">
    <thead>
      <tr>
        <th>Condition</th>
        <th>Samples</th>
        <th>Window</th>
        <th>Range</th>
        <th>Cur</th>
        <th>Velocity</th>
      </tr>
    </thead>
    <tbody>{_bin_price_rows_html}</tbody>
  </table>
</div>

<!-- ── Panel B: Confidence-scaled sizing ── -->
<div class="card" style="margin-top:18px">
  <h3>📊 Confidence-Scaled Sizing <span class="dim" style="font-size:12px;font-weight:400">recent log scrape · last 200 lines</span></h3>
  <table class="sortable-table" style="width:100%">
    <thead>
      <tr>
        <th>Time</th>
        <th>Asset</th>
        <th>Edge</th>
        <th>Multiplier</th>
        <th>Final $</th>
      </tr>
    </thead>
    <tbody>{_bin_size_rows_html}</tbody>
  </table>
  <div class="dim" style="font-size:11px;margin-top:6px">
    <span style="color:var(--pos)">●</span> ≥2.0× (high conviction) ·
    <span style="color:#d1a738">●</span> 1.5–2.0× ·
    <span style="color:var(--text)">●</span> 1.0× baseline ·
    <span style="color:var(--neg)">●</span> &lt;1.0× (de-sized)
  </div>
</div>

<!-- ── Panel C: 15m early-exit activity ── -->
<div class="card" style="margin-top:18px">
  <h3>🚪 15m Early Exit Activity <span class="dim" style="font-size:12px;font-weight:400">LOCK / CUT fires · last 200 log lines</span></h3>
  <table class="sortable-table" style="width:100%">
    <thead>
      <tr>
        <th>Time</th>
        <th>Asset</th>
        <th>Type</th>
        <th>Token Px</th>
        <th>t-in-win</th>
      </tr>
    </thead>
    <tbody>{_bin_exit_rows_html}</tbody>
  </table>
  <div class="dim" style="font-size:11px;margin-top:6px">
    <span style="color:var(--pos)">●</span> LOCK = profit lock-in ·
    <span style="color:var(--neg)">●</span> CUT = loss cut
  </div>
</div>

<!-- ── Panel 1: Live Decision Flow per (asset × TF) ── -->
<div class="card" style="margin-top:18px">
  <h3>🔬 Live Decision Flow <span class="dim" style="font-size:12px;font-weight:400">last 5 min · per (asset × TF)</span></h3>
  {_flow_grid}
  <div class="dim" style="font-size:11px;margin-top:8px">
    Per cell: PROBA (dir, p_up, n_sigs, cal_n) → confidence chain (initial→final, OOD/blacklist mults) → conformal width → gates → outcome.
    <span style="color:var(--pos)">Green</span> = TRADE · <span style="color:var(--neg)">Red</span> = SKIP · <span style="color:var(--dim)">Gray</span> = NO MARKET.
  </div>
</div>

<!-- ── Panel 2: Active Gates Status ── -->
<div class="card" style="margin-top:18px">
  <h3>🛡️ Active Gates Status <span class="dim" style="font-size:12px;font-weight:400">risk controls · current state</span></h3>
  <table class="sortable-table" style="width:100%">
    <thead>
      <tr>
        <th style="width:170px">Gate</th>
        <th style="width:100px">Status</th>
        <th>State</th>
        <th>Notes</th>
      </tr>
    </thead>
    <tbody>{_bin_gates_rows_html}</tbody>
  </table>
</div>

<!-- ── Panel 3: XGB Model Status ── -->
<div class="card" style="margin-top:18px">
  <h3>🧠 XGB Model Status <span class="dim" style="font-size:12px;font-weight:400">trained models · last 24h freshness</span></h3>
  <table style="width:100%">
    <thead>
      <tr>
        <th style="width:33%">BTC</th>
        <th style="width:33%">ETH</th>
        <th style="width:33%">SOL</th>
      </tr>
    </thead>
    <tbody>{_xgb_rows_html}</tbody>
  </table>
  <div class="dim" style="font-size:11px;margin-top:6px">
    <span style="color:var(--pos)">●</span> test_acc ≥ 0.60 ·
    <span style="color:#d1a738">●</span> 0.55–0.60 ·
    <span style="color:var(--neg)">●</span> &lt; 0.55
  </div>
</div>

<!-- ── Panel 4: Recent Skip Reasons ── -->
<div class="card" style="margin-top:18px">
  <h3>🚫 Recent Skip Reasons <span class="dim" style="font-size:12px;font-weight:400">aggregated · last 3000 log lines · n={_skip_total}</span></h3>
  <table class="sortable-table" style="width:100%">
    <thead>
      <tr>
        <th>Skip Reason</th>
        <th style="width:80px">Count</th>
        <th style="width:80px">%</th>
        <th style="width:140px">Distribution</th>
      </tr>
    </thead>
    <tbody>{_skip_rows_html}</tbody>
  </table>
</div>

<!-- ── Panel 5: Recent Trades (last 20) ── -->
<div class="card" style="margin-top:18px">
  <h3>📒 Recent Trades <span class="dim" style="font-size:12px;font-weight:400">last 20 from DB · trades table</span></h3>
  <table class="sortable-table" style="width:100%">
    <thead>
      <tr>
        <th>Time</th>
        <th>Asset/TF</th>
        <th>Dir</th>
        <th>Entry</th>
        <th>Size</th>
        <th>Model</th>
        <th>Outcome</th>
        <th>PnL</th>
      </tr>
    </thead>
    <tbody>{_trade_rows_html}</tbody>
  </table>
  <div class="dim" style="font-size:11px;margin-top:6px">
    <span style="color:var(--pos)">●</span> WIN ·
    <span style="color:var(--neg)">●</span> LOSS ·
    <span style="color:var(--dim)">●</span> PENDING (awaiting resolution)
  </div>
</div>

<!-- ── Panel 6: Pipeline Stats (rolling 24h) ── -->
<div class="card" style="margin-top:18px">
  <h3>📈 Pipeline Stats <span class="dim" style="font-size:12px;font-weight:400">rolling 24h from log</span></h3>
  <div class="tile-grid" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px;margin-top:10px">
    {_pipe_tiles_html}
  </div>
</div>
"""

html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<!-- no hard meta-refresh: tab state preserved via sessionStorage, data updates via background fetch -->
<title>Paisal Dashboard</title>
<style>
  :root {{
    --bg: #0d1117; --surface: #161b22; --border: #30363d;
    --text: #e6edf3; --fg: #e6edf3; --dim: #8b949e; --accent: #58a6ff;
    --pos: #3fb950; --neg: #f85149; --bull: #3fb950; --bear: #f85149;
    --warn: #e3b341;
    --warn-bg: #2d1a1a; --warn-border: #6b2424; --warn-text: #f87171;
    /* R15 design tokens — use these instead of magic numbers */
    --space-xs: 4px; --space-sm: 8px; --space-md: 16px; --space-lg: 28px;
    --card-radius: 10px;
  }}
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{ background: var(--bg); color: var(--text); font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; font-size: 14px; line-height: 1.6; padding: 28px 32px; max-width: 1800px; margin: 0 auto; }}
  h1 {{ font-size: 22px; font-weight: 700; margin-bottom: 6px; line-height: 1.3; }}
  h2 {{ font-size: 11px; font-weight: 600; color: var(--dim); text-transform: uppercase; letter-spacing: .08em; margin: 32px 0 12px; }}
  .meta {{ color: var(--dim); font-size: 12px; }}
  /* ── Cards ── */
  .cards {{ display: grid; grid-template-columns: repeat(auto-fill, minmax(175px, 1fr)); gap: 12px; }}
  .card {{ background: var(--surface); border: 1px solid var(--border); border-radius: 10px; padding: 16px 18px; }}
  .card-label {{ color: var(--dim); font-size: 10px; text-transform: uppercase; letter-spacing: .08em; margin-bottom: 8px; }}
  .card-value {{ font-size: 22px; font-weight: 700; line-height: 1.2; }}
  .card-sub {{ color: var(--dim); font-size: 11px; margin-top: 6px; line-height: 1.5; }}
  .pos {{ color: var(--pos); }}
  .neg {{ color: var(--neg); }}
  /* ── Tables ── */
  table {{ width: 100%; border-collapse: collapse; background: var(--surface); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; font-size: 13px; }}
  /* Slightly tighter horizontal padding on numeric/center-aligned columns so
     short headers like "WR", "ROI" sit comfortably without bloating the
     column width beyond the fixed-layout allocation. */
  th {{ background: #1c2128; color: var(--dim); font-size: 10px; text-transform: uppercase; letter-spacing: .06em; padding: 10px 10px; text-align: left; border-bottom: 1px solid var(--border); white-space: nowrap; }}
  td {{ padding: 10px 10px; border-bottom: 1px solid #21262d; vertical-align: middle; line-height: 1.5; }}
  /* Keep the leftmost Wallet column comfortable. */
  th:first-child, td:first-child {{ padding-left: 16px; }}
  th:last-child,  td:last-child  {{ padding-right: 16px; }}
  tr:last-child td {{ border-bottom: none; }}
  tr:hover td {{ background: #1c2128; }}
  tr:hover td.their {{ background: #111d2e; }}
  tr:hover td.ours   {{ background: #0d2818; }}
  th.their, td.their {{ background: #0c1825; }}
  th.ours,  td.ours  {{ background: #0a1a10; }}
  .trunc {{ overflow: hidden; text-overflow: ellipsis; white-space: nowrap; max-width: 0; }}
  .mono {{ font-family: "SF Mono", "Fira Code", monospace; font-size: 12px; }}
  .dim {{ color: var(--dim); }}
  .empty-state {{ text-align: center; color: var(--dim); padding: 20px; font-size: 13px; }}
  /* ── Badges ── */
  .badge {{ display: inline-flex; align-items: center; padding: 2px 7px; border-radius: 10px; font-size: 11px; font-weight: 600; line-height: 1.6; white-space: nowrap; }}
  .bull  {{ background: #1a3a2a; color: var(--bull); }}
  .bear  {{ background: #3a1a1a; color: var(--bear); }}
  .badge-win     {{ background: #1a3a2a; color: var(--pos); }}
  .badge-loss    {{ background: #3a1a1a; color: var(--neg); }}
  .badge-open    {{ background: #1a1a2e; color: var(--accent); }}
  .badge-fill    {{ background: #1a3a2a; color: var(--pos); }}
  .badge-skip    {{ background: #2a2510; color: #e3b341; }}
  .badge-signal  {{ background: #1a1a2e; color: var(--accent); }}
  .badge-exit    {{ background: #2a1a2a; color: #c586c0; }}
  .badge-proven  {{ background: #1a3a2a; color: var(--pos); }}
  .badge-building{{ background: #2a2510; color: #e3b341; }}
  .badge-new     {{ background: #21262d; color: var(--dim); }}
  /* ── Score bars ── */
  .bar-wrap {{ display: flex; align-items: center; gap: 6px; }}
  .bar {{ height: 5px; background: var(--accent); border-radius: 3px; min-width: 4px; }}
  .bar-wrap span {{ font-family: "SF Mono", monospace; font-size: 11px; color: var(--dim); white-space: nowrap; }}
  /* ── Form dots ── */
  .form-dot {{ font-size: 13px; margin: 0 1px; vertical-align: middle; }}
  .form-dot.win  {{ color: var(--pos); }}
  .form-dot.loss {{ color: var(--neg); }}
  /* ── Agent status bar ── */
  .agent-status-bar {{ display: grid; grid-template-columns: auto repeat(10, 1fr); align-items: center; gap: 0; background: var(--surface); border: 1px solid var(--border); border-radius: 10px; padding: 14px 18px; overflow: hidden; }}
  .agent-indicator {{ display: flex; align-items: center; gap: 8px; font-size: 14px; font-weight: 700; padding-right: 24px; border-right: 1px solid var(--border); margin-right: 8px; white-space: nowrap; }}
  .agent-running  {{ color: var(--pos); }}
  .agent-stalled  {{ color: #e3b341; }}
  .agent-stopped  {{ color: var(--neg); }}
  .agent-stat {{ display: flex; flex-direction: column; gap: 3px; padding: 0 16px; border-left: 1px solid var(--border); }}
  .agent-stat-label {{ color: var(--dim); font-size: 9px; text-transform: uppercase; letter-spacing: .07em; }}
  .agent-stat-val {{ font-size: 13px; font-weight: 600; white-space: nowrap; }}
  /* ── Phase & scan badges ── */
  .phase-badge {{ display: inline-block; padding: 1px 8px; border-radius: 8px; font-size: 11px; font-weight: 600; background: #1c2a1c; color: var(--pos); }}
  .phase-scanning {{ background: #1c2a3a; color: var(--accent); }}
  .scan-row {{ display: flex; gap: 24px; background: var(--surface); border: 1px solid var(--border); border-radius: 10px; padding: 14px 18px; flex-wrap: wrap; }}
  .scan-item {{ display: flex; flex-direction: column; gap: 4px; min-width: 90px; }}
  .scan-label {{ color: var(--dim); font-size: 10px; text-transform: uppercase; letter-spacing:.07em; }}
  .scan-val {{ font-size: 16px; font-weight: 600; }}
  /* ── Freshness badges ── */
  .badge-fresh  {{ display: inline-block; padding: 1px 8px; border-radius: 8px; font-size: 11px; font-weight: 500; vertical-align: middle; margin-left: 6px; white-space: nowrap; }}
  .fresh-live   {{ background: #1a3a2a; color: var(--pos); }}
  .fresh-warm   {{ background: #2a2510; color: #e3b341; }}
  .fresh-stale  {{ background: #3a1a1a; color: var(--neg); }}
  .fresh-unknown{{ background: #21262d; color: var(--dim); }}
  /* ── Warning banner ── */
  .warn-banner {{ background: var(--warn-bg); border: 1px solid var(--warn-border); color: var(--warn-text); padding: 10px 14px; margin: 10px 0; border-radius: 6px; font-size: 12px; }}
  /* ── Meta row ── */
  .meta-row {{ display: flex; align-items: center; justify-content: space-between; margin-bottom: 24px; }}
  /* ── Refresh button ── */
  .refresh-btn {{
    background: #21262d; border: 1px solid var(--border); color: var(--text);
    padding: 5px 14px; border-radius: 6px; font-size: 12px; cursor: pointer;
    transition: background .15s, border-color .15s;
  }}
  .refresh-btn:hover {{ background: #30363d; border-color: var(--accent); color: var(--accent); }}
  .refresh-btn.spinning {{ opacity: .6; cursor: wait; animation: spin .8s linear infinite; }}
  @keyframes spin {{ to {{ transform: rotate(360deg); }} }}
  /* ── Sortable column headers ── */
  th.sortable {{ cursor: pointer; user-select: none; position: relative; padding-right: 18px; }}
  th.sortable:hover {{ color: var(--accent); }}
  th.sortable::after {{ content: "⇅"; position: absolute; right: 4px; top: 50%; transform: translateY(-50%); font-size: 9px; opacity: .4; }}
  th.sortable.asc::after  {{ content: "▲"; opacity: .9; color: var(--accent); }}
  th.sortable.desc::after {{ content: "▼"; opacity: .9; color: var(--accent); }}
  /* ── My Wallet pinned row ── */
  tr.my-wallet-row td {{ background: #0d1f30; border-top: 2px solid #1f6feb; }}
  tr.my-wallet-row:hover td {{ background: #112540; }}
  /* ── Footer ── */
  footer {{ margin-top: 40px; color: var(--dim); font-size: 11px; text-align: center; border-top: 1px solid var(--border); padding-top: 20px; }}
  /* ── Tabs ── */
  .tab-bar {{ display: flex; gap: 2px; margin: 24px 0 0; border-bottom: 1px solid var(--border); }}
  .tab-btn {{
    background: none; border: none; border-bottom: 2px solid transparent;
    color: var(--dim); padding: 9px 20px; font-size: 13px; font-weight: 500;
    cursor: pointer; margin-bottom: -1px; transition: color .15s, border-color .15s;
  }}
  .tab-btn:hover {{ color: var(--text); }}
  .tab-btn.active {{ color: var(--accent); border-bottom-color: var(--accent); }}
  .tab-panel {{ display: none; }}
  .tab-panel.active {{ display: block; padding-top: 4px; }}
  .group-bar {{
    display: flex; gap: 0; margin: 20px 0 0;
    border-bottom: 3px solid var(--accent);
  }}
  .group-btn {{
    background: #161b22; color: #8b949e; border: 1px solid var(--border);
    border-bottom: none; padding: 12px 32px; cursor: pointer;
    font-size: 16px; font-weight: 700; letter-spacing: 0.3px;
    border-radius: 8px 8px 0 0; margin-right: 4px; transition: background 0.15s;
  }}
  .group-btn:hover {{ background: #21262d; color: var(--text); }}
  .group-btn.active {{ background: var(--accent); color: #fff; border-color: var(--accent); }}
  .tab-group {{ display: none; }}
  .tab-group.active {{ display: block; border-top: none; }}
  .bin-tab-panel {{ display: none; padding-top: 4px; }}
  .bin-tab-panel.active {{ display: block; }}
  /* ── Live feed pulse dot ── */
  @keyframes pulse {{ 0%,100% {{ opacity:1; }} 50% {{ opacity:.3; }} }}
  .pulse-dot {{ display: inline-block; width: 7px; height: 7px; border-radius: 50%;
    background: var(--pos); animation: pulse 1.4s ease-in-out infinite;
    margin-right: 6px; vertical-align: middle; }}
  /* ── Live feed tab full-page table ── */
  #tab-signals table {{ font-size: 14px; }}
  #tab-signals td, #tab-signals th {{ padding: 10px 14px; }}
  #tab-signals td:last-child, #tab-signals th:last-child {{ white-space: nowrap; }}
  .feed-meta {{ display: flex; align-items: center; justify-content: space-between;
    margin: 16px 0 10px; }}
  .feed-meta-left {{ font-size: 13px; font-weight: 600; display: flex; align-items: center; gap: 8px; }}
  .feed-ts {{ font-size: 12px; color: var(--dim); }}
  /* ── R15 Today's Take hero tiles ── */
  .tiles {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
    gap: var(--space-md); margin-bottom: var(--space-lg); }}
  .tile {{ background: var(--surface); border: 1px solid var(--border);
    border-radius: var(--card-radius); padding: 14px 16px; }}
  .tile-label {{ color: var(--dim); font-size: 10px; text-transform: uppercase;
    letter-spacing: .08em; margin-bottom: 6px; }}
  .tile-value {{ font-size: 22px; font-weight: 700; line-height: 1.2; }}
  .tile-sub {{ color: var(--dim); font-size: 11px; margin-top: 4px;
    line-height: 1.5; }}

  /* ── Responsive: tables scroll horizontally ── */
  .table-wrap {{ overflow-x: auto; -webkit-overflow-scrolling: touch; }}

  /* ── Mobile ── */
  @media (max-width: 768px) {{
    body {{ padding: 12px 10px; font-size: 13px; }}
    h1 {{ font-size: 18px; }}
    .group-bar {{ gap: 0; }}
    .group-btn {{ padding: 10px 16px; font-size: 14px; flex: 1; text-align: center; }}
    .tab-bar {{ flex-wrap: wrap; gap: 0; }}
    .tab-btn {{ padding: 8px 10px; font-size: 11px; white-space: nowrap; }}
    .agent-status-bar {{
      grid-template-columns: 1fr 1fr !important;
      gap: 8px; padding: 10px 12px;
    }}
    .agent-indicator {{ border-right: none; padding-right: 0; margin-right: 0;
      grid-column: 1 / -1; border-bottom: 1px solid var(--border); padding-bottom: 8px; margin-bottom: 4px; }}
    .cards {{ grid-template-columns: repeat(auto-fill, minmax(140px, 1fr)); gap: 8px; }}
    .card {{ padding: 12px; }}
    .card-value {{ font-size: 18px; }}
    .tiles {{ grid-template-columns: repeat(2, 1fr); gap: 8px; }}
    .tile {{ padding: 10px 12px; }}
    .tile-value {{ font-size: 18px; }}
    table {{ font-size: 12px; display: block; overflow-x: auto; -webkit-overflow-scrolling: touch; }}
    th, td {{ padding: 6px 8px; white-space: nowrap; }}
    th:first-child, td:first-child {{ padding-left: 8px; }}
    th:last-child, td:last-child {{ padding-right: 8px; }}
    .tile-grid {{ grid-template-columns: repeat(2, 1fr) !important; }}
    .feed-meta {{ flex-direction: column; align-items: flex-start; gap: 4px; }}
    .meta-row {{ flex-direction: column; gap: 4px; }}
  }}

  /* ── Small phones ── */
  @media (max-width: 400px) {{
    body {{ padding: 8px 6px; }}
    .group-btn {{ padding: 8px 10px; font-size: 13px; }}
    .tiles {{ grid-template-columns: 1fr 1fr; }}
    .cards {{ grid-template-columns: 1fr 1fr; }}
  }}
</style>
</head>
<body>

<h1>🤖 Paisal Agent Dashboard</h1>
<div class="meta-row">
  <div class="meta">
    <span>🕐 Last updated: <strong>{now_str}</strong></span>
    &nbsp;·&nbsp;
    <span>⏭ Next update: <strong>{next_run}</strong></span>
    &nbsp;·&nbsp;
    <span>{len(entries)} journal entries</span>
  </div>
  <button class="refresh-btn" onclick="refreshDashboard()">⟳ Refresh</button>
</div>
{''.join(['<div class="warn-banner"><strong>⚠ Dashboard warnings:</strong><br>' + '<br>'.join(esc(w) for w in _DASHBOARD_WARNINGS) + '</div>']) if _DASHBOARD_WARNINGS else ''}

<nav class="group-bar">
  <button class="group-btn active" onclick="switchGroup('copytrade', this)">💹 CopyTrade</button>
  <button class="group-btn"        onclick="switchGroup('binary',    this)">🎯 Binary</button>

</nav>

<div id="grp-copytrade" class="tab-group active">

<nav class="tab-bar">
  <button class="tab-btn active" onclick="switchTab('overview', this)">📊 Overview</button>
  <button class="tab-btn"        onclick="switchTab('leaders',  this)">🏆 Leaders</button>
  <button class="tab-btn"        onclick="switchTab('activity', this)">📋 Activity</button>
  <button class="tab-btn"        onclick="switchTab('markets',  this)">🌍 Markets</button>
  <button class="tab-btn"        onclick="switchTab('signals',  this)"><span class="pulse-dot"></span>⚡ Signals</button>
  <button class="tab-btn"        onclick="switchTab('errors',   this)">⚠️ Errors</button>
  <button class="tab-btn"        onclick="switchTab('ct-pipeline', this); loadIframe('ct-pipeline-frame', '/copytrade-live')">⚙️ Live Pipeline</button>
</nav>

<div id="tab-overview" class="tab-panel active">

<h2>🤖 Agent Status</h2>
<table>
  <thead>
    <tr>
      <th style="width:200px;white-space:nowrap">Agent</th>
      <th style="width:110px">Status</th>
      <th style="width:100px">Heartbeat</th>
      <th style="width:60px">PID</th>
      <th>Details</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><strong>Copy Trade</strong> <span class="dim" style="font-size:11px">copytrade/main</span></td>
      <td id="live-ct-status">{_status_badge(_agent_status_cls, _agent_status_dot, _agent_status_text)}</td>
      <td class="mono dim" id="live-ct-hb">{_heartbeat_str}</td>
      <td class="mono dim">{_ast_pid}</td>
      <td class="dim" style="font-size:12px">
        Phase: <strong style="color:var(--text)" id="live-ct-phase">{_ast_phase}</strong> &nbsp;·&nbsp;
        Cycle: <strong style="color:var(--text)">#<span id="live-ct-cycle">{_ast_cycle}</span></strong> &nbsp;·&nbsp;
        Watching: <strong style="color:var(--text)"><span id="live-ct-watched">{_ast_watched}</span> wallets</strong> &nbsp;·&nbsp;
        Next scan: <strong style="color:var(--text)">{_rescan_str}</strong> &nbsp;·&nbsp;
        Signals (15m): <strong style="color:var(--text)">{_sig_signals_15m + _sig_skips_15m + _sig_fills_15m}</strong> &nbsp;·&nbsp;
        Copies: <strong style="color:var(--text)" id="live-ct-copies">{_ast_copies}</strong> &nbsp;·&nbsp;
        Fills: <strong style="color:var(--text)" id="live-ct-fills">{_ast_fills}</strong> &nbsp;·&nbsp;
        Today: <strong style="color:var(--text)" id="live-ct-daily">{_ast_daily}</strong> &nbsp;·&nbsp;
        Deployed: <strong class="live-ct-deployed-wrap" id="live-ct-deployed">${_ast_deployed:.2f}</strong>
      </td>
    </tr>
    <tr>
      <td><strong>Chain Ingest</strong> <span class="dim" style="font-size:11px">wilson_chain_ingest</span></td>
      <td>{_status_badge(_wci_cls, _wci_dot, _wci_label)}</td>
      <td class="mono dim">{age(_wci_ts) if _wci_ts else "never"}</td>
      <td class="mono dim">{_wci_pid}</td>
      <td class="dim" style="font-size:12px">
        Phase: <strong style="color:var(--text)">{_wci_phase}</strong> &nbsp;·&nbsp;
        Cycle: <strong style="color:var(--text)">#{_wci_cycle}</strong> &nbsp;·&nbsp;
        Blocks: <strong style="color:var(--text)">{_wci_stats.get('blocks', 0):,}</strong> &nbsp;·&nbsp;
        SD events: <strong style="color:var(--text)">{_wci_stats.get('events_sd', 0):,}</strong> &nbsp;·&nbsp;
        Wallets: <strong style="color:var(--text)">{_wci_stats.get('wallets', 0):,}</strong> &nbsp;·&nbsp;
        Resolved: <strong style="color:var(--text)">{_wci_stats.get('resolved', 0):,}</strong> &nbsp;·&nbsp;
        Pending: <strong style="color:var(--text)">{_wci_stats.get('pending', 0):,}</strong>
      </td>
    </tr>
    <tr>
      <td><strong>Wilson Scorer</strong> <span class="dim" style="font-size:11px">wilson_discover</span></td>
      <td>{_status_badge(_wsc_cls, _wsc_dot, _wsc_label)}</td>
      <td class="mono dim">{age(_wsc_ts) if _wsc_ts else "never"}</td>
      <td class="mono dim">{_wsc_pid}</td>
      <td class="dim" style="font-size:12px">
        Phase: <strong style="color:var(--text)">{_wsc_phase}</strong> &nbsp;·&nbsp;
        Cycle: <strong style="color:var(--text)">#{_wsc_cycle}</strong> &nbsp;·&nbsp;
        Leaderboard: <strong style="color:var(--text)">{_disc_lb_size}/50</strong> &nbsp;·&nbsp;
        Scored: <strong style="color:var(--text)">{_wsc_stats.get('wallets_scored', 0):,}</strong> &nbsp;·&nbsp;
        Trades: <strong style="color:var(--text)">{_wsc_stats.get('trades_loaded', 0):,}</strong> &nbsp;·&nbsp;
        Leader: <strong style="color:var(--pos)">{_wsc_stats.get('leader', '—')}</strong>
      </td>
    </tr>
    <tr>
      <td><strong>Watchdog</strong> <span class="dim" style="font-size:11px">watchdog</span></td>
      <td>{_status_badge(_wd_cls, _wd_dot, _wd_label)}</td>
      <td class="mono dim">{age(_wd_ts) if _wd_ts else "never"}</td>
      <td class="mono dim">—</td>
      <td class="dim" style="font-size:12px">
        Healthy: <strong style="color:var(--pos)">{_wd_healthy}/{_wd_total}</strong> &nbsp;·&nbsp;
        Actions: <strong style="color:var(--text)">{_wd_actions}</strong> &nbsp;·&nbsp;
        {' &nbsp;·&nbsp; '.join(f'{k}: <strong style="color:var(--{"pos" if v == "HEALTHY" else "neg"})">{v}</strong>' for k, v in _wd_agents.items()) if _wd_agents else '<span class="dim">awaiting first sweep</span>'}
      </td>
    </tr>
    <tr>
      <td><strong>Dashboard Server</strong> <span class="dim" style="font-size:11px">dashboard_server</span></td>
      <td>{_status_badge(_dash_cls, _dash_dot, _dash_label)}</td>
      <td class="mono dim">now</td>
      <td class="mono dim">—</td>
      <td class="dim" style="font-size:12px">Serving on port 7771 &nbsp;·&nbsp; Auto-refresh on wilson_leader.json change</td>
    </tr>
    <tr>
      <td style="white-space:nowrap"><strong>Caffeinate</strong> <span class="dim" style="font-size:11px">keeps Mac awake</span></td>
      <td>{_status_badge(_caff_cls, _caff_dot, _caff_label)}</td>
      <td class="mono dim">—</td>
      <td class="mono dim">{_caff_pid or "—"}</td>
      <td class="dim" style="font-size:12px">Prevents sleep during live trading</td>
    </tr>
  </tbody>
</table>

<h2>Overview &nbsp;<span style="font-size:13px;color:var(--dim);font-weight:400">agent {freshness_badge(_agent_ts, thresholds=(2, 10))} · last trade {freshness_badge(_journal_ts, thresholds=(15, 120))}</span></h2>
<div class="cards">{cards_html}</div>

<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:20px;margin-top:16px">
<div>
  <h3 style="font-size:13px;color:var(--dim);margin:0 0 6px">📋 Reconcile (Real Account)</h3>
  <table>
    <tr><th>Field</th><th>Value</th></tr>
    <tr><td>Real balance</td><td>${reconcile_data.get("balance_usdc", "?")}</td></tr>
    <tr><td>CLOB open</td><td>{reconcile_data.get("clob_open_count", "?")}</td></tr>
    <tr><td>Internal open</td><td>{reconcile_data.get("internal_open_count", "?")}</td></tr>
    <tr><td>Phantom</td><td>{len(reconcile_data.get("phantom_internal", []))}</td></tr>
    <tr><td>Missing</td><td>{len(reconcile_data.get("missing_internal", []))}</td></tr>
    <tr><td>Generated</td><td>{str(reconcile_data.get("generated_at", "?"))[:19]}</td></tr>
  </table>
</div>
<div>
  <h3 style="font-size:13px;color:var(--dim);margin:0 0 6px">⚙️ Config Snapshot</h3>
  <table>
    <tr><th>Key</th><th>Value</th></tr>
    {_config_rows}
  </table>
</div>
</div>

</div><!-- /tab-overview -->

<div id="tab-leaders" class="tab-panel">

{todays_take_section_html}

{bandit_section_html}

{events_section_html}

<h2>💰 Copy Performance — Our Realized Results &nbsp;<span style="font-size:13px;color:var(--dim);font-weight:400">{_proven_count} proven · {_building_count} building · {_total_wallets} total · {_total_resolved}/{_total_copies} resolved</span> {freshness_badge(_journal_ts, thresholds=(10, 60))}</h2>
<div style="color:var(--dim);font-size:12px;margin-bottom:8px;">
  What we actually earned copying each wallet (vs Wilson/EV which measures their own trading). This is the source of truth for keep/drop decisions.
</div>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col>                          <!-- Wallet — flex, ~160px min -->
    <col style="width:90px">      <!-- Tier: PROVEN/BUILDING badge -->
    <col style="width:56px">      <!-- Copies: 1-3 digit count -->
    <col style="width:78px">      <!-- W / L: "15W / 3L" -->
    <col style="width:60px">      <!-- WR%: "100%" -->
    <col style="width:86px">      <!-- Avg Win $: "+$0.583" -->
    <col style="width:86px">      <!-- Avg Loss $: "-$0.960" -->
    <col style="width:86px">      <!-- Cum Avg: "+$0.310" -->
    <col style="width:84px">      <!-- Deployed: "$125.50" -->
    <col style="width:88px">      <!-- Our PnL: "+$12.34" -->
    <col style="width:70px">      <!-- ROI%: "+20.1%" -->
  </colgroup>
  <thead>
    <tr>
      <th class="sortable">Wallet</th>
      <th class="sortable" style="text-align:center">Tier</th>
      <th class="sortable" style="text-align:center">Copies</th>
      <th class="sortable" style="text-align:center">W / L</th>
      <th class="sortable" style="text-align:center">WR%</th>
      <th class="sortable" style="text-align:right" title="Average $ profit per winning copy">Avg Win $</th>
      <th class="sortable" style="text-align:right" title="Average $ loss per losing copy">Avg Loss $</th>
      <th class="sortable" style="text-align:right" title="Cumulative average PnL per copy">Cum Avg</th>
      <th class="sortable" style="text-align:right">Deployed</th>
      <th class="sortable" style="text-align:right">Our PnL</th>
      <th class="sortable" style="text-align:right">ROI%</th>
    </tr>
  </thead>
  <tbody>{copy_perf_rows_html}</tbody>
</table>

<h2>📊 Leaderboard — Their Stats {freshness_badge(_leaderboard_ts, thresholds=(5, 30))}</h2>
<div style="color:var(--dim);font-size:12px;margin-bottom:8px;">Discovery pool ({len(board)}/50). Wilson + Paisal ★ score drives who gets added to the watchlist.</div>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col style="width:44px">     <!-- #: medal emoji or number -->
    <col>                         <!-- Wallet: flex -->
    <col style="width:74px">     <!-- Wilson: "0.722" (header "WILSON" needs ~78px inc padding) -->
    <col style="width:112px">    <!-- LB ★: bar + "1.144" -->
    <col style="width:94px">     <!-- Last Trade: "15m ago" (header "LAST TRADE") -->
    <col style="width:58px">     <!-- 6h: "115" — R6 recent_count (window=ACTIVE_WINDOW_HOURS) -->
    <col style="width:66px">     <!-- WR: "100.0%" fits with padding -->
    <col style="width:104px">    <!-- W/Total: header "W / TOTAL" is wide -->
    <col style="width:84px">     <!-- Avg%: "+397%" — up to 4 digits -->
    <col style="width:104px">    <!-- Their PnL: header "THEIR PNL" needs ~100px -->
  </colgroup>
  <thead>
    <tr>
      <th class="sortable" style="text-align:center">#</th>
      <th>Wallet</th>
      <th class="sortable" style="text-align:center" title="Pure Wilson lower-bound score">Wilson</th>
      <th class="sortable" style="text-align:center;color:#e3b341" title="Leaderboard Score = Wilson × Size(Sharpe) × Stab(Sortino) × Retn(DWR) × Fresh(avgROI) × CopyMult. Quality-only — activity is enforced at the discovery gate, not mixed into the rank score.">LB ★</th>
      <th style="text-align:center" title="Time since last on-chain trade">Last Trade</th>
      <th class="sortable" style="text-align:center" title="Trades in last 6h — informational. All wallets here passed the 8-in-6h discovery gate. Not a score multiplier (R8).">6h</th>
      <th class="their sortable" style="text-align:center" title="Win rate on resolved HF positions">WR</th>
      <th class="their sortable" style="text-align:center">W / Total</th>
      <th class="their sortable" style="text-align:center">Avg %</th>
      <th class="their sortable" style="text-align:right">Their PnL</th>
    </tr>
  </thead>
  <tbody>{lb_body}</tbody>
</table>

<h2 style="margin-top:28px">🤖 Our Copy Stats per Leader {freshness_badge(_journal_ts, thresholds=(10, 60))}</h2>
<div style="color:var(--dim);font-size:12px;margin-bottom:8px;">What we actually made copying each wallet — Avg Win/Loss shows the edge asymmetry, Cum Avg is the bottom line.</div>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col style="width:44px">     <!-- #: medal/number -->
    <col>                         <!-- Wallet: flex -->
    <col style="width:66px">     <!-- Trades: "153" (header "TRADES" at uppercase) -->
    <col style="width:84px">     <!-- W / L: "10W / 3L" -->
    <col style="width:82px">     <!-- Copy WR: header "COPY WR" needs ~80px -->
    <col style="width:92px">     <!-- Avg Win $: "+$0.583" (header "AVG WIN $") -->
    <col style="width:96px">     <!-- Avg Loss $: "-$0.960" (header "AVG LOSS $") -->
    <col style="width:88px">     <!-- Cum Avg: "+$0.310" -->
    <col style="width:90px">     <!-- Invested: "$125.50" (header "INVESTED" ~ 78px) -->
    <col style="width:80px">     <!-- ROI: "+100.0%" (header "ROI" narrow, cell wide) -->
    <col style="width:96px">     <!-- Our PnL: "+$12.34" (header "OUR PNL") -->
  </colgroup>
  <thead>
    <tr>
      <th class="sortable" style="text-align:center">#</th>
      <th>Wallet</th>
      <th class="ours sortable" style="text-align:center">Trades</th>
      <th class="ours sortable" style="text-align:center">W / L</th>
      <th class="ours sortable" style="text-align:center">Copy WR</th>
      <th class="ours sortable" style="text-align:right" title="Average $ profit per winning copy">Avg Win $</th>
      <th class="ours sortable" style="text-align:right" title="Average $ loss per losing copy">Avg Loss $</th>
      <th class="ours sortable" style="text-align:right" title="Cumulative average PnL per copy trade">Cum Avg</th>
      <th class="ours sortable" style="text-align:right">Invested</th>
      <th class="ours sortable" style="text-align:right">ROI</th>
      <th class="ours sortable" style="text-align:right">Our PnL</th>
    </tr>
  </thead>
  <tbody>{lb_body_copy}</tbody>
</table>

{graduates_section_html}

{grad_candidates_section_html}

<h2>🔥 Recent Form — Last 15 Trades {freshness_badge(_leaderboard_ts, thresholds=(5, 30))}</h2>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col>                         <!-- Wallet: flex -->
    <col style="width:210px">    <!-- Last 15: 15 dots × ~12px + margins -->
    <col style="width:68px">     <!-- W / L: "15/15" -->
    <col style="width:64px">     <!-- Win %: "100%" -->
    <col style="width:62px">     <!-- Wilson: "0.722" -->
  </colgroup>
  <thead>
    <tr>
      <th class="sortable">Wallet</th>
      <th style="text-align:center">Last 15</th>
      <th class="sortable" style="text-align:center">W / L</th>
      <th class="sortable" style="text-align:center">Win %</th>
      <th class="sortable" style="text-align:center">Wilson</th>
    </tr>
  </thead>
  <tbody>{form_rows}</tbody>
</table>

</div><!-- /tab-leaders -->

<div id="tab-markets" class="tab-panel">

<h2>🌍 Polymarket — Closing Next 6h &nbsp;<span style="font-size:13px;color:var(--dim);font-weight:400">{len(_top_markets)} markets · sorted by volume · {_top_markets_ts}</span></h2>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col>                          <!-- Market: flex, question text -->
    <col style="width:82px">      <!-- Volume: "$1.2M" -->
    <col style="width:84px">      <!-- Liquidity: "$850K" -->
    <col style="width:120px">     <!-- Odds: YES/NO bar -->
    <col style="width:88px">      <!-- Closes: "in 2h 30m" -->
    <col style="width:82px">      <!-- Category: "Crypto" -->
  </colgroup>
  <thead>
    <tr>
      <th class="sortable">Market</th>
      <th class="sortable" style="text-align:right">Volume</th>
      <th class="sortable" style="text-align:right">Liquidity</th>
      <th style="text-align:center">Odds</th>
      <th class="sortable" style="text-align:center">Closes</th>
      <th class="sortable" style="text-align:center">Category</th>
    </tr>
  </thead>
  <tbody>{_mkt_rows}</tbody>
</table>

</div><!-- /tab-markets -->

<div id="tab-activity" class="tab-panel">

<h2>📋 Recent Activity {freshness_badge(_journal_ts, thresholds=(2, 10))}</h2>
<table class="sortable-table" style="table-layout:fixed;width:100%">
  <colgroup>
    <col style="width:58px">     <!-- Time: "21:33" -->
    <col style="width:72px">     <!-- Outcome: WIN/LOSS/COPY badge -->
    <col style="width:122px">    <!-- Wallet: short address -->
    <col>                         <!-- Market: flex, long text -->
    <col style="width:46px">     <!-- Dir: YES/NO -->
    <col style="width:58px">     <!-- Entry: "0.500" -->
    <col style="width:62px">     <!-- Size: "$1.00" -->
    <col style="width:70px">     <!-- Exit Val: "$1.3456" -->
    <col style="width:78px">     <!-- PnL: "+$0.345" -->
    <col style="width:66px">     <!-- ROI: "+123%" -->
  </colgroup>
  <thead>
    <tr>
      <th class="sortable">Time</th>
      <th class="sortable">Outcome</th>
      <th class="sortable">Wallet</th>
      <th class="sortable">Market</th>
      <th class="sortable" style="text-align:center">Dir</th>
      <th class="sortable" style="text-align:right">Entry</th>
      <th class="sortable" style="text-align:right">Size</th>
      <th class="sortable" style="text-align:right">Exit Val</th>
      <th class="sortable" style="text-align:right">PnL</th>
      <th class="sortable" style="text-align:right">ROI</th>
    </tr>
  </thead>
  <tbody>{activity_rows}</tbody>
</table>

</div><!-- /tab-activity -->

<div id="tab-errors" class="tab-panel">

<h2>⚠️ Errors (24h) &nbsp;<span style="font-size:13px;color:var(--dim);font-weight:400">{total_errors_24h} total</span> {freshness_badge(_error_ts, thresholds=(5, 30))}</h2>
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px;align-items:start">
  <div>
    <table>
      <thead><tr><th>Category</th><th style="text-align:right">Count</th></tr></thead>
      <tbody>{error_summary_rows}</tbody>
    </table>
  </div>
  <div>
    <table>
      <thead><tr><th>Time</th><th>Category</th><th>Message</th><th>Details</th></tr></thead>
      <tbody>{error_detail_rows}</tbody>
    </table>
  </div>
</div>

</div><!-- /tab-errors -->

<div id="tab-signals" class="tab-panel">
  <div class="feed-meta">
    <div class="feed-meta-left">
      <span class="pulse-dot"></span>
      <span>Live Signal Feed</span>
      <span class="badge" style="background:#1a2a1a;color:#3fb950;font-size:11px" id="feed-countdown">next refresh in 3s</span>
    </div>
    <span class="feed-ts" id="feed-last-update">—</span>
  </div>
  <table style="table-layout:fixed;width:100%">
    <colgroup>
      <col style="width:52px">   <!-- Time: "21:33" -->
      <col style="width:66px">   <!-- Kind: BUY/SELL/SKIP badge -->
      <col style="width:128px">  <!-- Leader: short address -->
      <col>                      <!-- Market — flex -->
      <col style="width:150px">  <!-- Reason: skip/block reason text -->
      <col style="width:46px">   <!-- ✓: copied checkmark -->
    </colgroup>
    <thead>
      <tr>
        <th style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">Time</th>
        <th style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">Kind</th>
        <th style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">Leader</th>
        <th style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">Market</th>
        <th style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">Reason</th>
        <th style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;text-align:center">✓</th>
      </tr>
    </thead>
    <tbody id="sig-live-tbody">
      <tr><td colspan="6" class="empty-state">Loading…</td></tr>
    </tbody>
  </table>
</div><!-- /tab-signals -->

<div id="tab-ct-pipeline" class="tab-panel">
  <iframe id="ct-pipeline-frame" style="width:100%;height:calc(100vh - 140px);border:1px solid var(--border);border-radius:8px;background:var(--bg)"></iframe>
</div>

</div><!-- /grp-copytrade -->

<div id="grp-binary" class="tab-group">

<nav class="tab-bar" id="bin-tab-bar">
  <button class="tab-btn active" onclick="switchBinTab('bin-overview', this)">📊 Overview</button>
  <button class="tab-btn"        onclick="switchBinTab('bin-pipeline', this); loadIframe('bin-pipeline-frame', '/binary-live')">⚙️ Live Session</button>
</nav>

<div id="tab-bin-overview" class="bin-tab-panel active">

<h2>🤖 Binary Agent Status</h2>
<table>
  <thead>
    <tr>
      <th style="width:200px;white-space:nowrap">Agent</th>
      <th style="width:110px">Status</th>
      <th style="width:100px">Heartbeat</th>
      <th style="width:60px">PID</th>
      <th>Details</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><strong>Binary Trade</strong> <span class="dim" style="font-size:11px">polymarket_cli</span></td>
      <td id="live-bin-status">{_status_badge(_bin_cls, _bin_dot, _bin_label)}</td>
      <td class="mono dim" id="live-bin-hb">{age(_bin_ts) if _bin_ts else "never"}</td>
      <td class="mono dim">{_bin_pid}</td>
      <td class="dim" style="font-size:12px">
        Phase: <strong style="color:var(--text)" id="live-bin-phase">{_bin_phase}</strong> &nbsp;·&nbsp;
        Cycle: <strong style="color:var(--text)">#<span id="live-bin-cycle">{_bin_cycle}</span></strong> &nbsp;·&nbsp;
        W/L: <strong style="color:var(--text)" id="live-bin-wl">{_bin_stats.get('wins', 0)}/{_bin_stats.get('losses', 0)}</strong> &nbsp;·&nbsp;
        WR: <strong id="live-bin-wr" style="color:var(--{'pos' if _bin_stats.get('wr', 0) >= 60 else 'neg'})">{_bin_stats.get('wr', 0):.0f}%</strong> &nbsp;·&nbsp;
        Open: <strong style="color:var(--text)" id="live-bin-open">{_bin_stats.get('open_positions', 0)}</strong> &nbsp;·&nbsp;
        P&amp;L: <strong id="live-bin-pnl" style="color:var(--{'pos' if _bin_stats.get('realized_pnl', 0) >= 0 else 'neg'})">${_bin_stats.get('realized_pnl', 0):+.2f}</strong> &nbsp;·&nbsp;
        Bankroll: <strong style="color:var(--text)" id="live-bin-bankroll">${_bin_stats.get('balance_usdc', 0):.2f}</strong> &nbsp;·&nbsp;
        Loss streak: <strong style="color:var(--text)" id="live-bin-cl">{_bin_stats.get('consecutive_losses', 0)}</strong> &nbsp;·&nbsp;
        Last retrain: <strong style="color:var(--text)">{_bin_model}</strong>
        <span id="live-bin-halted">{f' &nbsp;·&nbsp; <span style="color:var(--neg)">HALTED: {_bin_stats.get("halt_reason", "?")}</span>' if _bin_stats.get('halted') else ''}</span>
      </td>
    </tr>
  </tbody>
</table>

{binary_section_html}
</div><!-- /tab-bin-overview -->

<div id="tab-bin-pipeline" class="bin-tab-panel" style="display:none">
  <iframe id="bin-pipeline-frame" style="width:100%;height:calc(100vh - 140px);border:1px solid var(--border);border-radius:8px;background:var(--bg)"></iframe>
</div>

</div><!-- /grp-binary -->

<footer>Auto-generated by dashboard.py · {now_str}</footer>

<script>
function refreshDashboard() {{
  const btn = document.querySelector('.refresh-btn');
  if (btn) {{ btn.textContent = '⟳ Regenerating...'; btn.disabled = true; }}
  fetch('/refresh-bg').then(() => {{
    if (btn) {{ btn.textContent = '⟳ Refresh'; btn.disabled = false; }}
  }}).catch(() => {{
    if (btn) {{ btn.textContent = '⟳ Refresh'; btn.disabled = false; }}
  }});
}}

// ── Group switching (top level: CopyTrade | Binary) ──────────────────────────
function loadIframe(frameId, url) {{
  const f = document.getElementById(frameId);
  if (f && !f.src) f.src = url;
}}

function switchBinTab(id, btn) {{
  document.querySelectorAll('.bin-tab-panel').forEach(p => p.style.display = 'none');
  document.querySelectorAll('#bin-tab-bar .tab-btn').forEach(b => b.classList.remove('active'));
  const panel = document.getElementById('tab-' + id);
  if (panel) panel.style.display = 'block';
  btn.classList.add('active');
}}

function switchGroup(id, btn) {{
  document.querySelectorAll('.tab-group').forEach(g => g.classList.remove('active'));
  document.querySelectorAll('.group-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('grp-' + id).classList.add('active');
  btn.classList.add('active');
  try {{ sessionStorage.setItem('paisal_active_group', id); }} catch(e) {{}}
}}

// ── Tab switching — persists active tab in sessionStorage ────────────────────
function switchTab(id, btn) {{
  document.querySelectorAll('#grp-copytrade .tab-panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('#grp-copytrade .tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('tab-' + id).classList.add('active');
  btn.classList.add('active');
  try {{ sessionStorage.setItem('paisal_active_tab', id); }} catch(e) {{}}
  if (id === 'signals') pollFeed();
}}

// Restore group + tab on load
document.addEventListener('DOMContentLoaded', function() {{
  try {{
    const savedGrp = sessionStorage.getItem('paisal_active_group');
    if (savedGrp) {{
      const gbtn = document.querySelector(`[onclick="switchGroup('${{savedGrp}}', this)"]`);
      if (gbtn) switchGroup(savedGrp, gbtn);
    }}
    const saved = sessionStorage.getItem('paisal_active_tab');
    if (saved) {{
      const btn = document.querySelector(`[onclick="switchTab('${{saved}}', this)"]`);
      if (btn) switchTab(saved, btn);
    }}
  }} catch(e) {{}}
}});

// Background data refresh every 30s — no page reload, tab state preserved
setInterval(() => {{ fetch('/refresh-bg').catch(() => {{}}); }}, 30000);

// ── 3s live data poller — updates agent status cells without page reload ──────
(function() {{
  function _set(id, html) {{
    const el = document.getElementById(id);
    if (el && el.innerHTML !== html) el.innerHTML = html;
  }}
  function _setTxt(id, txt) {{
    const el = document.getElementById(id);
    if (el && el.textContent !== String(txt)) el.textContent = txt;
  }}
  function _statusBadge(cls, dot, txt) {{
    const dotColor = dot === '🟢' ? '#3fb950' : dot === '🟡' ? '#e3b341' : '#f85149';
    return `<span style="display:inline-flex;align-items:center;gap:4px">` +
           `<span style="color:${{dotColor}};font-size:10px">●</span>` +
           `<span class="${{cls}}" style="font-size:12px">${{txt}}</span></span>`;
  }}
  function _age(iso) {{
    if (!iso) return 'never';
    try {{
      const secs = Math.floor((Date.now() - new Date(iso).getTime()) / 1000);
      if (secs < 60) return secs + 's ago';
      if (secs < 3600) return Math.floor(secs/60) + 'm ago';
      return Math.floor(secs/3600) + 'h ago';
    }} catch(e) {{ return '?'; }}
  }}
  function _statusClass(secs) {{
    if (secs < 120) return {{ cls:'', dot:'🟢', label:'LIVE' }};
    if (secs < 600) return {{ cls:'dim', dot:'🟡', label:'STALE' }};
    return {{ cls:'neg', dot:'🔴', label:'DEAD' }};
  }}

  function liveUpdate() {{
    fetch('/data').then(r => r.ok ? r.json() : null).then(d => {{
      if (!d) return;

      // ── Copy Trade ─────────────────────────────────────────────────────────
      const ct = d.copytrade || {{}};
      const ctSecs = ct.ts ? Math.floor((Date.now() - new Date(ct.ts).getTime()) / 1000) : 9999;
      const ctSt = _statusClass(ctSecs);
      _set('live-ct-status', _statusBadge(ctSt.cls, ctSt.dot, ctSt.label));
      _setTxt('live-ct-hb', _age(ct.ts));
      _setTxt('live-ct-phase', ct.phase || '?');
      _setTxt('live-ct-cycle', ct.cycle ?? '?');
      _setTxt('live-ct-watched', (ct.stats || {{}}).watched_wallets ?? ct.watched_wallets ?? '?');
      _setTxt('live-ct-copies', (ct.stats || {{}}).copies ?? '?');
      _setTxt('live-ct-fills', (ct.stats || {{}}).fills ?? '?');
      _setTxt('live-ct-daily', (ct.stats || {{}}).daily_trades ?? '?');
      const dep = (ct.stats || {{}}).deployed_usdc ?? 0;
      const depEl = document.getElementById('live-ct-deployed');
      if (depEl) {{
        depEl.textContent = '$' + dep.toFixed(2);
        depEl.style.color = dep > 0 ? 'var(--pos)' : 'var(--dim)';
      }}

      // ── Binary Trade ───────────────────────────────────────────────────────
      const bn = d.binary || {{}};
      const bnAlive = bn.process_alive;
      const bnSt = bnAlive ? {{ cls:'', dot:'🟢', label: bn.phase || 'RUNNING' }}
                           : {{ cls:'neg', dot:'🔴', label:'STOPPED' }};
      _set('live-bin-status', _statusBadge(bnSt.cls, bnSt.dot, bnSt.label));
      _setTxt('live-bin-hb', _age(bn.ts));
      _setTxt('live-bin-phase', bn.phase || '?');
      _setTxt('live-bin-cycle', bn.cycle ?? '?');
      const bs = bn.stats || {{}};
      _setTxt('live-bin-wl', `${{bs.wins ?? 0}}/${{bs.losses ?? 0}}`);
      const wr = bs.wr ?? 0;
      const wrEl = document.getElementById('live-bin-wr');
      if (wrEl) {{ wrEl.textContent = wr.toFixed(0) + '%'; wrEl.style.color = wr >= 60 ? 'var(--pos)' : 'var(--neg)'; }}
      _setTxt('live-bin-open', bs.open_positions ?? 0);
      const pnl = bs.realized_pnl ?? 0;
      const pnlEl = document.getElementById('live-bin-pnl');
      if (pnlEl) {{ pnlEl.textContent = '$' + (pnl >= 0 ? '+' : '') + pnl.toFixed(2); pnlEl.style.color = pnl >= 0 ? 'var(--pos)' : 'var(--neg)'; }}
      const brBarEl = document.getElementById('live-bin-bankroll');
      if (brBarEl) brBarEl.textContent = '$' + (bs.balance_usdc ?? 0).toFixed(2);
      _setTxt('live-bin-cl', bs.consecutive_losses ?? 0);
      const haltedEl = document.getElementById('live-bin-halted');
      if (haltedEl) haltedEl.innerHTML = bs.halted ? ` &nbsp;·&nbsp; <span style="color:var(--neg)">HALTED: ${{bs.halt_reason || '?'}}</span>` : '';

      // ── Binary tiles ──
      const wlEl = document.getElementById('bt-wl');
      if (wlEl) {{
        wlEl.textContent = `${{bs.wins||0}}/${{bs.losses||0}}`;
        wlEl.style.color = wr >= 60 ? 'var(--pos)' : wr < 50 ? 'var(--neg)' : 'var(--text)';
      }}
      const wrSub = document.getElementById('bt-wr-sub');
      if (wrSub) wrSub.textContent = `WR ${{wr.toFixed(1)}}% · n=${{(bs.wins||0)+(bs.losses||0)}}`;
      const pnlTile = document.getElementById('bt-pnl');
      if (pnlTile) {{
        pnlTile.textContent = '$' + (pnl >= 0 ? '+' : '') + pnl.toFixed(2);
        pnlTile.style.color = pnl >= 0 ? 'var(--pos)' : 'var(--neg)';
      }}
      _setTxt('bt-today', bs.today_trades ?? 0);
      const tdSub = document.getElementById('bt-today-sub');
      if (tdSub) {{
        const dpnl = bs.daily_pnl ?? 0;
        tdSub.textContent = `${{bs.today_wins||0}}W/${{bs.today_losses||0}}L · $${{dpnl>=0?'+':''}}${{dpnl.toFixed(2)}}`;
      }}
      _setTxt('bt-open', bs.open_positions ?? 0);
      const brEl = document.getElementById('bt-bankroll');
      if (brEl) brEl.textContent = '$' + (bs.balance_usdc ?? 0).toFixed(2);
      _setTxt('bt-streak', bs.consecutive_losses ?? 0);

      // ── Open positions detail ──
      const opDiv = document.getElementById('bt-open-positions');
      const opList = bn.open_positions_detail || [];
      if (opDiv && opList.length > 0) {{
        let h = '<h3 style="margin-top:12px">Open Positions</h3><table class="sortable-table" style="width:100%"><thead><tr><th>Time</th><th>Asset</th><th>Dir</th><th>Size</th><th>Entry</th></tr></thead><tbody>';
        opList.forEach(p => {{
          const dirCol = p.dir === 'UP' ? 'var(--pos)' : 'var(--neg)';
          const t = p.ts ? _age(p.ts) : '?';
          h += `<tr><td class="mono dim">${{t}}</td><td class="mono">${{p.asset||'?'}}/${{p.tf||'?'}}</td><td class="mono" style="color:${{dirCol}};font-weight:600">${{p.dir||'?'}}</td><td class="mono">${{p.size.toFixed(2)}}</td><td class="mono">${{p.entry.toFixed(2)}}</td></tr>`;
        }});
        h += '</tbody></table>';
        opDiv.innerHTML = h;
      }} else if (opDiv) {{
        opDiv.innerHTML = '';
      }}

      // ── Recent trades ──
      const rtDiv = document.getElementById('bt-recent-trades');
      const rtList = bn.recent_trades || [];
      if (rtDiv && rtList.length > 0) {{
        let h = '<h3 style="margin-top:12px">Recent Trades (live)</h3><table class="sortable-table" style="width:100%"><thead><tr><th>Time</th><th>Asset</th><th>Dir</th><th>Size</th><th>Result</th><th>PnL</th></tr></thead><tbody>';
        rtList.forEach(t => {{
          let col, res;
          if (t.won === 1) {{ col = 'var(--pos)'; res = 'WIN'; }}
          else if (t.won === 0 && t.pnl !== null) {{ col = 'var(--neg)'; res = 'LOSS'; }}
          else {{ col = 'var(--dim)'; res = t.status || 'OPEN'; }}
          const dirCol = t.dir === 'UP' ? 'var(--pos)' : 'var(--neg)';
          const age = t.ts ? _age(t.ts) : '?';
          const pstr = t.pnl ? ('$' + (t.pnl >= 0 ? '+' : '') + t.pnl.toFixed(2)) : '—';
          h += `<tr style="color:${{col}}"><td class="mono dim">${{age}}</td><td class="mono">${{t.asset||'?'}}/${{t.tf||'?'}}</td><td class="mono" style="color:${{dirCol}};font-weight:600">${{t.dir||'?'}}</td><td class="mono">${{t.size.toFixed(2)}}</td><td class="mono"><b>${{res}}</b></td><td class="mono">${{pstr}}</td></tr>`;
        }});
        h += '</tbody></table>';
        rtDiv.innerHTML = h;
      }}
    }}).catch(() => {{}});
  }}

  liveUpdate();
  setInterval(liveUpdate, 3000);
}})();

// ── Live signal feed — polls /feed every 3 s ─────────────────────────────────
// ── Live feed countdown + poll ───────────────────────────────────────────────
const FEED_INTERVAL = 3; // seconds
let _feedCountdown = FEED_INTERVAL;
let _countdownTimer = null;

function _tickCountdown() {{
  const el = document.getElementById('feed-countdown');
  if (el) {{
    el.textContent = _feedCountdown > 0 ? _feedCountdown : '↻';
    if (_feedCountdown > 0) _feedCountdown--;
  }}
}}

function pollFeed() {{
  fetch('/feed')
    .then(r => r.ok ? r.text() : null)
    .then(html => {{
      if (html === null) return;
      const ov = document.getElementById('sig-feed-tbody');
      if (ov) ov.innerHTML = html;
      const lv = document.getElementById('sig-live-tbody');
      if (lv) lv.innerHTML = html;
      const ts = document.getElementById('feed-last-update');
      if (ts) {{
        const now = new Date();
        const pad = n => String(n).padStart(2,'0');
        ts.textContent = 'Last updated ' + pad(now.getHours()) + ':' + pad(now.getMinutes()) + ':' + pad(now.getSeconds());
      }}
      // Only reset if countdown has reached 0 (↻ displayed)
      // Delay reset to ensure ↻ is visible for at least 500ms
      if (_feedCountdown === 0) {{
        setTimeout(() => {{ _feedCountdown = FEED_INTERVAL; }}, 500);
      }}
    }})
    .catch(() => {{ if (_feedCountdown === 0) {{ setTimeout(() => {{ _feedCountdown = FEED_INTERVAL; }}, 500); }} }});
}}

// Tick the countdown every second, poll every FEED_INTERVAL seconds
setInterval(_tickCountdown, 1000);
setInterval(pollFeed, FEED_INTERVAL * 1000);
</script>
<script>
// ── Sortable tables ─────────────────────────────────────────────────────
(function() {{
  /**
   * Parse cell text into a sortable value.
   * Handles: "$1.23", "-$0.45", "45.2%", "3 / 7", "+12.9%", plain numbers, strings.
   */
  function parseCell(txt) {{
    txt = txt.trim();
    // Strip HTML tags (badges, spans)
    txt = txt.replace(/<[^>]*>/g, '').trim();
    // Remove non-breaking spaces
    txt = txt.replace(/\u00a0/g, ' ').trim();
    // "$1.23" or "-$0.45" or "+$0.68"
    let m = txt.match(/^[+\\-]?\\$([\\d,.]+)/);
    if (m) return parseFloat(txt.replace(/[$,]/g, ''));
    // "45.2%" or "+12.9%" or "-30.4%"
    m = txt.match(/^([+\\-]?[\\d.]+)\\s*%/);
    if (m) return parseFloat(m[1]);
    // "3 / 7" (W/L style) — sort by first number
    m = txt.match(/^(\\d+)\\s*\\/\\s*(\\d+)/);
    if (m) return parseInt(m[1]);
    // Plain number
    m = txt.match(/^[+\\-]?[\\d,.]+$/);
    if (m) return parseFloat(txt.replace(/,/g, ''));
    return txt.toLowerCase();
  }}

  /**
   * Build column index map for multi-row headers with rowspan/colspan.
   * Returns: Map<thElement, dataColumnIndex>
   */
  function buildColMap(thead) {{
    const rows = thead.querySelectorAll('tr');
    const grid = [];  // grid[row][col] = th element or null (spanned)
    const maxCols = 20;
    for (let r = 0; r < rows.length; r++) grid[r] = new Array(maxCols).fill(null);

    const thToCol = new Map();
    for (let r = 0; r < rows.length; r++) {{
      let c = 0;
      for (const th of rows[r].children) {{
        while (c < maxCols && grid[r][c] !== null) c++;
        const rs = parseInt(th.getAttribute('rowspan') || '1');
        const cs = parseInt(th.getAttribute('colspan') || '1');
        for (let dr = 0; dr < rs; dr++)
          for (let dc = 0; dc < cs; dc++)
            if (r+dr < grid.length && c+dc < maxCols) grid[r+dr][c+dc] = th;
        // Only map if it spans exactly 1 column (actual data column)
        if (cs === 1) thToCol.set(th, c);
        c += cs;
      }}
    }}
    return thToCol;
  }}

  document.querySelectorAll('th.sortable').forEach(th => {{
    th.addEventListener('click', function() {{
      const thead = th.closest('thead');
      const table = th.closest('table');
      const tbody = table.querySelector('tbody');
      if (!tbody) return;

      const colMap = buildColMap(thead);
      const colIdx = colMap.get(th);
      if (colIdx === undefined) return;

      // Toggle direction
      const wasAsc = th.classList.contains('asc');
      // Clear all sort indicators in this table
      table.querySelectorAll('th.sortable').forEach(h => h.classList.remove('asc', 'desc'));
      const dir = wasAsc ? 'desc' : 'asc';
      th.classList.add(dir);

      const rows = Array.from(tbody.querySelectorAll('tr'));
      rows.sort((a, b) => {{
        const cellA = a.children[colIdx];
        const cellB = b.children[colIdx];
        if (!cellA || !cellB) return 0;
        const vA = parseCell(cellA.textContent);
        const vB = parseCell(cellB.textContent);
        let cmp = 0;
        if (typeof vA === 'number' && typeof vB === 'number') cmp = vA - vB;
        else cmp = String(vA).localeCompare(String(vB));
        return dir === 'asc' ? cmp : -cmp;
      }});
      rows.forEach(r => tbody.appendChild(r));
    }});
  }});
}})();
</script>
<style>
  th {{ position: relative; }}
  .col-resizer {{
    position: absolute; right: 0; top: 0; bottom: 0;
    width: 5px; cursor: col-resize; user-select: none;
    background: transparent; z-index: 1;
  }}
  .col-resizer:hover, .col-resizer.resizing {{ background: var(--accent); opacity: .5; }}
</style>
<script>
// ── Column resize ────────────────────────────────────────────────────────────
// Only locks widths for visible tables (offsetWidth > 0).
// Hidden-tab tables keep their CSS-specified widths intact.
// Re-runs when switching tabs so drag handles appear correctly.
(function() {{
  function initTableResizer(table) {{
    table.querySelectorAll('thead th').forEach(th => {{
      if (th.dataset.resizerDone) return;  // already wired
      th.dataset.resizerDone = '1';
      // Lock current rendered width — but only if the table is actually visible.
      // If offsetWidth is 0 (display:none parent), skip so CSS widths stay intact.
      if (th.offsetWidth > 0) {{
        th.style.width = th.offsetWidth + 'px';
      }}
      const handle = document.createElement('div');
      handle.className = 'col-resizer';
      th.appendChild(handle);
      let startX, startW;
      handle.addEventListener('mousedown', e => {{
        e.preventDefault();
        startX = e.pageX;
        startW = th.offsetWidth;
        handle.classList.add('resizing');
        const onMove = ev => {{
          const newW = Math.max(40, startW + ev.pageX - startX);
          th.style.width = newW + 'px';
        }};
        const onUp = () => {{
          handle.classList.remove('resizing');
          document.removeEventListener('mousemove', onMove);
          document.removeEventListener('mouseup', onUp);
        }};
        document.addEventListener('mousemove', onMove);
        document.addEventListener('mouseup', onUp);
      }});
    }});
  }}

  // Init visible tables on page load
  document.querySelectorAll('table').forEach(initTableResizer);

  // Re-init when switching tabs (so newly-visible tables get resizer handles
  // and their column widths get locked from the actual rendered widths)
  const _origSwitch = window.switchTab;
  window.switchTab = function(id, btn) {{
    _origSwitch(id, btn);
    const panel = document.getElementById('tab-' + id);
    if (panel) panel.querySelectorAll('table').forEach(t => {{
      // Reset resizerDone so we re-lock widths now that the table is visible
      t.querySelectorAll('thead th').forEach(th => delete th.dataset.resizerDone);
      initTableResizer(t);
    }});
  }};

  const _origSwitchGroup = window.switchGroup;
  window.switchGroup = function(id, btn) {{
    _origSwitchGroup(id, btn);
    const grp = document.getElementById('grp-' + id);
    if (grp) grp.querySelectorAll('table').forEach(t => {{
      t.querySelectorAll('thead th').forEach(th => delete th.dataset.resizerDone);
      initTableResizer(t);
    }});
  }};
}})();
</script>
</body>
</html>"""

# Atomic write: write to a temp sibling then os.replace() so the HTTP server
# (dashboard_server.py) never reads a half-written file mid-render.
_out_tmp = OUT.with_suffix(OUT.suffix + ".tmp")
_out_tmp.write_text(html)
os.replace(_out_tmp, OUT)

archive = LOGS / f"dashboard_{datetime.now().strftime('%Y%m%d_%H%M')}.html"
archive.write_text(html)

# Archive cleanup: prune dashboard_*.html and dashboard_*.md snapshots older
# than 7 days. The dashboard runs frequently (launchd + /refresh on-demand)
# and was previously growing unbounded. Only touches files matching the
# dashboard_YYYYMMDD_HHMM.* pattern to avoid collateral damage.
_now_ts = datetime.now().timestamp()
_cutoff = _now_ts - (7 * 86400)
_pruned = 0
try:
    for _old in LOGS.glob("dashboard_*.html"):
        try:
            if _old.name == OUT.name:
                continue
            if _old.stat().st_mtime < _cutoff:
                _old.unlink()
                _pruned += 1
        except Exception as _e:
            print(f"[dashboard] WARN prune {_old.name}: {_e}", file=sys.stderr)
    for _old in LOGS.glob("dashboard_*.md"):
        try:
            if _old.stat().st_mtime < _cutoff:
                _old.unlink()
                _pruned += 1
        except Exception as _e:
            print(f"[dashboard] WARN prune {_old.name}: {_e}", file=sys.stderr)
except Exception as _e:
    print(f"[dashboard] WARN archive cleanup failed: {_e}", file=sys.stderr)

print(f"✅ Dashboard written to {OUT}")
print(f"   Archive: {archive}")
if _pruned:
    print(f"   Pruned {_pruned} archives older than 7 days")
