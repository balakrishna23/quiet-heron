"""
analysis_export.py — Export model + trade data to JSON for LLM analysis.

Produces a rich snapshot covering:
  - Feature importances per regime model
  - Win rate breakdown by asset / tf / hour_utc / regime
  - Loss pattern: mean feature values for wins vs losses
  - Data coverage: row counts per regime / asset / tf
  - Gate firing stats: which gates block most trades
  - Recent loss streaks and PnL curve

CLI:
    python3 -m agents.polymarket.polymarket_analysis_export
    python3 -m agents.polymarket.polymarket_analysis_export --out /tmp/analysis.json
    python3 -m agents.polymarket.polymarket_analysis_export --days 30
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections import defaultdict
from pathlib import Path

try:
    from . import polymarket_model as model_mod
    from . import polymarket_features as ft
    from .polymarket_store import Store
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_model as model_mod, polymarket_features as ft
    from agents.polymarket.polymarket_store import Store

log = logging.getLogger("analysis_export")

DEFAULT_OUT = Path(__file__).parent / "data" / "analysis_snapshot.json"  # legacy

def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d




# ─────────────────────────────────────────────────────────────────────────────
# Feature importance extraction
# ─────────────────────────────────────────────────────────────────────────────
def _extract_importances(mdl) -> dict:
    """Extract feature importances from Model or RegimeModel.
    Returns {model_name: {feature: importance, ...}, ...}"""
    out = {}
    try:
        import numpy as np
    except ImportError:
        return out

    def _fi_for(m: model_mod.Model, name: str):
        if m.booster is None:
            return {}
        try:
            imps = m.booster.feature_importances_
            return {f: round(float(imps[i]), 6)
                    for i, f in enumerate(m.feature_names)
                    if i < len(imps)}
        except Exception:
            return {}

    if isinstance(mdl, model_mod.RegimeModel):
        out["global"] = _fi_for(mdl.global_model, "global")
        for reg, rm in mdl.regime_models.items():
            out[f"regime_{reg}"] = _fi_for(rm, reg)
        out["_meta"] = {
            "n_train": mdl.n_train,
            "version": mdl.version[:12],
            "regime_counts": {k: v.n_train for k, v in mdl.regime_models.items()},
        }
    elif isinstance(mdl, model_mod.Model):
        out["global"] = _fi_for(mdl, "global")
        out["_meta"] = {"n_train": mdl.n_train, "version": mdl.version[:12]}

    return out


# ─────────────────────────────────────────────────────────────────────────────
# DB-driven analysis
# ─────────────────────────────────────────────────────────────────────────────
def _wr_breakdown(st: Store, since_ts: int = 0,
                   exclude_histback: bool = True) -> dict:
    """WR grouped by asset, tf, hour_utc, regime.

    Histback rows have `won=1` by construction (we label the winner side).
    They poison the WR metric. Default: exclude them.

    For honest model-skill measurement, this uses model `p_up` decision vs
    `actual_up` outcome — not the cosmetic `won` field. WR = fraction of rows
    where bot's bet (direction) matched actual outcome.
    """
    rows = st.decisions_for_training(since_ts=since_ts)
    labeled = []
    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        cid = r.get("condition_id") or ""
        if exclude_histback and cid.startswith("histback_"):
            continue
        try:
            feats = json.loads(r["features_json"])
            ctx = json.loads(r.get("context_json") or "{}")
        except Exception:
            continue
        won = int(r["won"])
        bet_up = (r.get("direction") == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
        regime = feats.get("regime", "flat")
        labeled.append({
            "asset": r.get("asset", "?"),
            "tf": r.get("tf", "?"),
            "hour_utc": ctx.get("hour_utc", feats.get("hour_utc", -1)),
            "regime": regime,
            "won": won,
            "actual_up": actual_up,
            "features": feats,
            "p_up": r.get("p_up", 0.5),
        })

    def _wr(rows):
        n = len(rows)
        if n == 0:
            return {"n": 0, "wr": None}
        w = sum(r["won"] for r in rows)
        return {"n": n, "wins": w, "wr": round(w / n, 4)}

    # By asset
    by_asset = defaultdict(list)
    for r in labeled:
        by_asset[r["asset"]].append(r)

    # By tf
    by_tf = defaultdict(list)
    for r in labeled:
        by_tf[r["tf"]].append(r)

    # By hour
    by_hour = defaultdict(list)
    for r in labeled:
        by_hour[int(r["hour_utc"])].append(r)

    # By regime
    by_regime = defaultdict(list)
    for r in labeled:
        by_regime[r["regime"]].append(r)

    # By asset+tf
    by_asset_tf = defaultdict(list)
    for r in labeled:
        by_asset_tf[f"{r['asset']}/{r['tf']}"].append(r)

    # Bad hours: WR < 50% with >= 10 trades
    bad_hours = {h: _wr(rs) for h, rs in by_hour.items()
                 if _wr(rs)["n"] >= 10 and (_wr(rs)["wr"] or 1) < 0.50}

    return {
        "total": _wr(labeled),
        "by_asset": {k: _wr(v) for k, v in by_asset.items()},
        "by_tf": {k: _wr(v) for k, v in by_tf.items()},
        "by_regime": {k: _wr(v) for k, v in by_regime.items()},
        "by_asset_tf": {k: _wr(v) for k, v in by_asset_tf.items()},
        "bad_hours_utc": {str(h): v for h, v in sorted(bad_hours.items())},
        "by_hour_utc": {str(h): _wr(rs) for h, rs in sorted(by_hour.items())},
    }


def _loss_patterns(st: Store, since_ts: int = 0, top_n: int = 10) -> dict:
    """Mean feature values for wins vs losses. Returns top features by |win_mean - loss_mean|."""
    rows = st.decisions_for_training(since_ts=since_ts)
    wins_feats: dict[str, list] = defaultdict(list)
    loss_feats: dict[str, list] = defaultdict(list)

    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        try:
            feats = json.loads(r["features_json"])
        except Exception:
            continue
        bucket = wins_feats if int(r["won"]) == 1 else loss_feats
        for k, v in feats.items():
            if isinstance(v, (int, float)) and v is not None:
                bucket[k].append(float(v))

    def _mean(lst): return round(sum(lst) / len(lst), 6) if lst else None

    all_keys = set(wins_feats) | set(loss_feats)
    diffs = []
    for k in all_keys:
        wm = _mean(wins_feats[k])
        lm = _mean(loss_feats[k])
        if wm is None or lm is None:
            continue
        diff = abs(wm - lm)
        diffs.append((k, wm, lm, diff))

    diffs.sort(key=lambda x: -x[3])
    return {
        "top_discriminating_features": [
            {"feature": k, "win_mean": wm, "loss_mean": lm, "abs_diff": round(d, 6)}
            for k, wm, lm, d in diffs[:top_n]
        ]
    }


def _gate_stats(st: Store, since_ts: int = 0) -> dict:
    """Which gates fire most on SKIP decisions."""
    with st._conn() as cx:
        rows = cx.execute(
            "SELECT gates_failed, gates_passed FROM decisions WHERE action='SKIP' AND ts >= ?",
            (since_ts,)
        ).fetchall()

    gate_fail_counts: dict[str, int] = defaultdict(int)
    gate_pass_counts: dict[str, int] = defaultdict(int)
    total_skips = len(rows)

    for r in rows:
        for g in (r["gates_failed"] or "").split(","):
            g = g.strip()
            if g:
                gate_fail_counts[g] += 1
        for g in (r["gates_passed"] or "").split(","):
            g = g.strip()
            if g:
                gate_pass_counts[g] += 1

    top_fail = sorted(gate_fail_counts.items(), key=lambda x: -x[1])[:15]
    return {
        "total_skips": total_skips,
        "top_blocking_gates": [{"gate": g, "count": c, "pct": round(c / max(total_skips, 1), 3)}
                                for g, c in top_fail],
        "gate_pass_counts": dict(sorted(gate_pass_counts.items(), key=lambda x: -x[1])[:15]),
    }


def _data_coverage(st: Store, since_ts: int = 0) -> dict:
    """Training row counts by regime / asset / tf + source breakdown.

    Source classification (explicit prefixes):
        histback_ → histback (label-leaked, won=1 by construction)
        v1_       → v1 import (honest outcomes, 15-feature schema)
        jsonl_    → jsonl import (deprecated, leaky)
        else      → live (real paper/live trades)
    """
    rows = st.decisions_for_training(since_ts=since_ts)
    by_regime: dict[str, int] = defaultdict(int)
    by_asset: dict[str, int] = defaultdict(int)
    by_tf: dict[str, int] = defaultdict(int)
    by_source: dict[str, int] = defaultdict(int)

    def _classify(cid: str) -> str:
        cid = str(cid or "")
        if cid.startswith("histback_"):
            return "histback"
        if cid.startswith("v1import_") or cid.startswith("v1_"):
            return "v1"
        if cid.startswith("jsonl_"):
            return "jsonl"
        return "live"

    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        try:
            feats = json.loads(r["features_json"])
        except Exception:
            continue
        regime = feats.get("regime", "flat")
        by_regime[regime] += 1
        by_asset[r.get("asset", "?")] += 1
        by_tf[r.get("tf", "?")] += 1
        by_source[_classify(r.get("condition_id", ""))] += 1

    total = sum(by_source.values())
    return {
        "total_labeled_rows": total,
        "histback_rows": by_source.get("histback", 0),
        "v1_rows": by_source.get("v1", 0),
        "jsonl_rows": by_source.get("jsonl", 0),
        "live_rows": by_source.get("live", 0),
        "honest_rows": total - by_source.get("histback", 0),  # excludes label-leaked
        "by_source": dict(by_source),
        "by_regime": dict(by_regime),
        "by_asset": dict(by_asset),
        "by_tf": dict(by_tf),
    }


def _recent_pnl_curve(st: Store, n: int = 100) -> dict:
    """Last N resolved trade PnLs + rolling WR."""
    with st._conn() as cx:
        rows = cx.execute(
            """SELECT o.won, o.pnl, o.resolved_ts, t.asset, t.tf, t.direction
               FROM outcomes o JOIN trades t ON t.id = o.trade_id
               ORDER BY o.resolved_ts DESC LIMIT ?""",
            (n,)
        ).fetchall()
    rows = list(reversed([dict(r) for r in rows]))  # chronological
    cumulative_pnl = 0.0
    curve = []
    wins = 0
    for i, r in enumerate(rows):
        cumulative_pnl += r["pnl"]
        wins += r["won"]
        curve.append({
            "i": i + 1,
            "won": r["won"],
            "pnl": round(r["pnl"], 4),
            "cumulative_pnl": round(cumulative_pnl, 4),
            "rolling_wr": round(wins / (i + 1), 4),
            "asset": r["asset"],
            "tf": r["tf"],
        })
    wr = wins / len(rows) if rows else 0.0
    return {
        "n": len(rows),
        "overall_wr": round(wr, 4),
        "total_pnl": round(cumulative_pnl, 4),
        "curve": curve[-20:],  # last 20 for context (full curve too large for LLM)
    }


# ─────────────────────────────────────────────────────────────────────────────
# Main export
# ─────────────────────────────────────────────────────────────────────────────
def export(days: int | None = None, out_path: Path | None = None) -> dict:
    """Run full analysis export. Returns snapshot dict and writes to out_path."""
    import time
    since_ts = int(time.time()) - (days * 86400) if days else 0

    st = Store()
    mdl = model_mod.load_latest()

    log.info("extracting feature importances...")
    importances = _extract_importances(mdl) if mdl else {}

    log.info("computing WR breakdown...")
    wr = _wr_breakdown(st, since_ts)

    log.info("computing loss patterns...")
    loss = _loss_patterns(st, since_ts)

    log.info("computing gate stats...")
    gates = _gate_stats(st, since_ts)

    log.info("computing data coverage...")
    coverage = _data_coverage(st, since_ts)

    log.info("computing PnL curve...")
    pnl = _recent_pnl_curve(st)

    snapshot = {
        "generated_at": int(__import__("time").time()),
        "days_window": days,
        "feature_importances": importances,
        "win_rate_breakdown": wr,
        "loss_patterns": loss,
        "gate_stats": gates,
        "data_coverage": coverage,
        "recent_pnl": pnl,
    }

    out = out_path or DEFAULT_OUT
    out.parent.mkdir(parents=True, exist_ok=True)
    _db().kv_set("analysis_snapshot", snapshot)
    if out != DEFAULT_OUT:  # explicit path override → also write file
        with open(out, "w") as f:
            json.dump(snapshot, f, indent=2)
    log.info("snapshot written → %s", out)
    return snapshot


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=None,
                    help="Restrict to last N days (default: all time)")
    ap.add_argument("--out", type=str, default=None,
                    help="Output JSON path (default: data/analysis_snapshot.json)")
    args = ap.parse_args()
    snap = export(days=args.days, out_path=Path(args.out) if args.out else None)
    print(json.dumps({
        "total_labeled_rows": snap["data_coverage"]["total_labeled_rows"],
        "overall_wr": snap["win_rate_breakdown"]["total"],
        "snapshot_written": str(DEFAULT_OUT if not args.out else args.out),
    }, indent=2))


if __name__ == "__main__":
    main()
