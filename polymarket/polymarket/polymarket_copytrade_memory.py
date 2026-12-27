"""
Copy-Trade Memory — fetch resolved copy trades with full context.

Joins events.db tables:
  copy_filled       — entry (whale, price, size, latency)
  copy_resolved     — outcome (won/lost, pnl, roi)
  signal_generated  — context (cluster_n, copy_mult, wilson, question)

Output: list[ResolvedTrade] for downstream consumers (reflection, dashboards).

Used by:
  - polymarket_copytrade_reflection.py (nightly LLM post-mortem)
  - dashboards / analytics
"""
from __future__ import annotations
import json
import sqlite3
import time
import os
from pathlib import Path
from typing import Iterator

ROOT = Path(__file__).resolve().parent.parent
EVENTS_DB = ROOT / "data" / "events.db"
PROFILES = ROOT / "data" / "wallet_profiles.json"


# ── Heuristic category (mirror of profiler / main) ──────────────────────────
def market_category(title: str) -> str:
    t = (title or "").lower()
    if "up or down" in t or "5-min" in t or "5min" in t:
        return "crypto-5min"
    if any(k in t for k in ("bitcoin", "btc", "ethereum", "eth", "solana", "sol ", "crypto")):
        return "crypto-other"
    if any(k in t for k in ("election", "trump", "biden", "president", "senate", "congress", "vote", "primary")):
        return "politics"
    if any(k in t for k in ("nfl", "nba", "mlb", "nhl", "soccer", "football", "basketball", "tennis", "ufc", "boxing")):
        return "sports"
    if any(k in t for k in ("temperature", "weather", "rain", "snow")):
        return "weather"
    if any(k in t for k in ("fed ", "rate cut", "rate hike", "cpi", "inflation", "gdp", "unemployment")):
        return "macro"
    if any(k in t for k in ("movie", "oscar", "grammy", "song", "album", "celeb")):
        return "pop-culture"
    return "other"


def entry_band(price: float) -> str:
    if price < 0.30: return "lt30"
    if price < 0.40: return "30_40"
    if price < 0.50: return "40_50"
    if price < 0.60: return "50_60"
    if price < 0.70: return "60_70"
    return "gte70"


def _load_profiles() -> dict:
    if not PROFILES.exists():
        return {}
    try:
        return json.load(PROFILES.open())
    except Exception:
        return {}


def fetch_resolved_trades(since_ts: float, db: sqlite3.Connection | None = None) -> list[dict]:
    """Return resolved copy trades since `since_ts`. Each row joined with
    entry context (filled) + signal context (generated). Best-effort joins on
    (wallet, condition_id) — events for same trade share these."""
    own = False
    if db is None:
        db = sqlite3.connect(f"file:{EVENTS_DB}?mode=ro", uri=True)
        own = True
    profiles = _load_profiles()

    out = []
    try:
        # Pull resolved
        for ts, wallet, cid, pj in db.execute(
            "SELECT ts, wallet, condition_id, payload_json FROM events "
            "WHERE type='copy_resolved' AND ts>=? ORDER BY ts",
            (since_ts,),
        ):
            try:
                rp = json.loads(pj or "{}")
            except Exception:
                continue
            wallet_l = (wallet or "").lower()

            # Best-effort entry context
            ent = db.execute(
                "SELECT payload_json FROM events "
                "WHERE type='copy_filled' AND wallet=? AND condition_id=? AND ts<=? "
                "ORDER BY ts DESC LIMIT 1",
                (wallet, cid, ts),
            ).fetchone()
            ep = json.loads(ent[0]) if ent and ent[0] else {}

            # Best-effort signal context (wilson, cluster_n, copy_mult)
            sig = db.execute(
                "SELECT payload_json FROM events "
                "WHERE type='signal_generated' AND wallet=? AND condition_id=? AND ts<=? "
                "ORDER BY ts DESC LIMIT 1",
                (wallet, cid, ts),
            ).fetchone()
            sp = json.loads(sig[0]) if sig and sig[0] else {}

            title = sp.get("question") or rp.get("market") or ""
            entry_px = float(ep.get("price") or rp.get("entry_price") or 0)

            prof = profiles.get(wallet_l, {}) or {}
            tag = (prof.get("tag") or {}) if isinstance(prof.get("tag"), dict) else {}

            out.append({
                "ts": ts,
                "wallet": wallet_l,
                "wallet_short": wallet_l[:12],
                "source_name": ep.get("source_name") or sp.get("source_name") or "",
                "cid": cid,
                "title": title[:120],
                "category": market_category(title),
                "direction": ep.get("direction") or sp.get("direction") or rp.get("direction") or "",
                "entry_price": entry_px,
                "entry_band": entry_band(entry_px),
                "entry_usdc": float(ep.get("actual_usdc") or rp.get("entry_usdc") or 0),
                "exit_value": float(rp.get("exit_value") or 0),
                "won": bool(rp.get("won")),
                "pnl": float(rp.get("pnl") or 0),
                "roi": float(rp.get("roi") or 0),
                "wilson": float(sp.get("wilson") or 0),
                "cluster_n": int(sp.get("cluster_n") or 1),
                "copy_mult": float(sp.get("copy_mult") or 1),
                "latency_ms": int(ep.get("latency_ms") or 0),
                "whale_primary": tag.get("primary") or "",
                "whale_style": tag.get("style") or "",
                "whale_weak": tag.get("weak") or [],
                "specialty_match": tag.get("primary") and tag["primary"] == market_category(title),
            })
    finally:
        if own:
            db.close()
    return out


def aggregate_stats(trades: list[dict]) -> dict:
    """Quick W/L stats by category, entry band, cluster_n, specialty match."""
    if not trades:
        return {"n": 0}
    n = len(trades)
    wins = sum(1 for t in trades if t["won"])
    pnl = sum(t["pnl"] for t in trades)

    by_cat = {}
    for t in trades:
        d = by_cat.setdefault(t["category"], {"n": 0, "w": 0, "pnl": 0.0})
        d["n"] += 1; d["w"] += int(t["won"]); d["pnl"] += t["pnl"]

    by_band = {}
    for t in trades:
        d = by_band.setdefault(t["entry_band"], {"n": 0, "w": 0, "pnl": 0.0})
        d["n"] += 1; d["w"] += int(t["won"]); d["pnl"] += t["pnl"]

    by_specialty = {"match": {"n": 0, "w": 0, "pnl": 0.0},
                    "miss": {"n": 0, "w": 0, "pnl": 0.0},
                    "no_profile": {"n": 0, "w": 0, "pnl": 0.0}}
    for t in trades:
        if not t["whale_primary"]:
            k = "no_profile"
        elif t["specialty_match"]:
            k = "match"
        else:
            k = "miss"
        by_specialty[k]["n"] += 1
        by_specialty[k]["w"] += int(t["won"])
        by_specialty[k]["pnl"] += t["pnl"]

    by_cluster = {}
    for t in trades:
        cn = min(t["cluster_n"], 5)  # bin 5+
        d = by_cluster.setdefault(cn, {"n": 0, "w": 0, "pnl": 0.0})
        d["n"] += 1; d["w"] += int(t["won"]); d["pnl"] += t["pnl"]

    return {
        "n": n,
        "wins": wins,
        "wr": wins / n if n else 0,
        "pnl": round(pnl, 2),
        "by_category": by_cat,
        "by_entry_band": by_band,
        "by_specialty": by_specialty,
        "by_cluster_n": {str(k): v for k, v in by_cluster.items()},
    }


if __name__ == "__main__":
    import sys
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 7
    cutoff = time.time() - days * 86400
    rows = fetch_resolved_trades(cutoff)
    print(f"Resolved last {days}d: {len(rows)}")
    stats = aggregate_stats(rows)
    print(json.dumps(stats, indent=2))
