"""
import_v1.py — Import v1 feature_log → v2 store.

v1 stores signals as `["name:BULL", "name:BEAR", ...]` plus a categorical
`regime` and `direction`/`correct` for labels.  We map v1 → v2's 15-signal
subset by reading the directional polarity for each.

Mapping (v1 -> v2):
    rsi_div           -> rsi_div          (BULL=+1, BEAR=-1, else 0)
    macd_div          -> macd_div         (same)
    vwap_fade         -> vwap_fade        (same scaling: +/-1)
    bb_revert/bb_touch-> bb_revert        (same)
    obv_div           -> obv_div          (same)
    cvd_div           -> cvd_div          (same)
    book_imbalance    -> book_imbalance   (same)
    funding_extreme   -> funding_extreme  (BULL=+2, BEAR=-2 fallback; ~Z-score)
    multi_tf_align    -> htf_align        (BULL=+1, BEAR=-1)
    regime            -> regime           (chop/mid/trend/flat already aligned)
    time_elapsed_pct  -> 0.5              (backfill is mid-window approx)

Out-of-scope for backfill (left at neutral 0):
    poly_velocity, smart_money, news_blackout, liq_cluster

Outcome: `actual_up = (correct == 1) == (direction == 'UP')`.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import sys
from pathlib import Path

# Allow running as module or script
try:
    from .polymarket_store import Decision, Store
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Decision, Store

V1_DB = Path(__file__).parent.parent / "polymarket" / "data" / "polymarket.db"

log = logging.getLogger("import_v1")


# v1 signal name -> v2 signal name
SIGNAL_MAP = {
    "rsi_div": "rsi_div",
    "macd_div": "macd_div",
    "vwap_fade": "vwap_fade",
    "bb_revert": "bb_revert",
    "bb_touch": "bb_revert",
    "obv_div": "obv_div",
    "cvd_div": "cvd_div",
    "book_imbalance": "book_imbalance",
    "funding_extreme": "funding_extreme",
    "funding_extreme_xchg": "funding_extreme",
    "multi_tf_align": "htf_align",
    "liq_cluster": "liq_cluster",
    "smart_money": "smart_money",
}

# v2 signals that produce categorical strings vs numeric
CATEGORICAL_SIGNALS = {"smart_money", "regime"}


def _parse_signals(raw: str | None) -> dict:
    """Parse v1's signal list. Returns {v2_name: value}."""
    if not raw:
        return {}
    try:
        items = json.loads(raw)
    except Exception:
        return {}

    out: dict = {}
    for entry in items:
        if not isinstance(entry, str):
            continue
        # Some rows are "name" (no direction), others "name:BULL" / "name:BEAR"
        if ":" in entry:
            name, polarity = entry.split(":", 1)
        else:
            name, polarity = entry, ""
        name = name.strip()
        polarity = polarity.strip().upper()
        v2_name = SIGNAL_MAP.get(name)
        if not v2_name:
            continue

        if v2_name == "smart_money":
            out[v2_name] = "BULL" if polarity == "BULL" else (
                "BEAR" if polarity == "BEAR" else None
            )
            continue

        if v2_name == "funding_extreme":
            # crude scaling to Z-score
            if polarity == "BULL":
                out[v2_name] = 2.0
            elif polarity == "BEAR":
                out[v2_name] = -2.0
            else:
                out[v2_name] = 0.0
            continue

        # generic +1 / -1 / 0
        if polarity == "BULL":
            out[v2_name] = 1.0
        elif polarity == "BEAR":
            out[v2_name] = -1.0
        else:
            out[v2_name] = 0.0
    return out


def _v2_feature_row(v1_row: dict) -> dict:
    """Build the {feat_name: value} dict v2 stores in feature_log."""
    sig = _parse_signals(v1_row.get("signals"))
    feats = {
        "rsi_div":         sig.get("rsi_div", 0.0),
        "macd_div":        sig.get("macd_div", 0.0),
        "vwap_fade":       sig.get("vwap_fade", 0.0),
        "bb_revert":       sig.get("bb_revert", 0.0),
        "obv_div":         sig.get("obv_div", 0.0),
        "cvd_div":         sig.get("cvd_div", 0.0),
        "book_imbalance":  sig.get("book_imbalance", 0.0),
        "poly_velocity":   0.0,                           # not in backfill
        "smart_money":     sig.get("smart_money"),        # may be None
        "funding_extreme": sig.get("funding_extreme", 0.0),
        "news_blackout":   0.0,                           # not in backfill
        "liq_cluster":     sig.get("liq_cluster", 0.0),
        "htf_align":       sig.get("htf_align", 0.0),
        "regime":          v1_row.get("regime") or "mid",
        "time_elapsed_pct": 0.5,                          # mid-window approx
    }
    return feats


def _v2_context_row(v1_row: dict) -> dict:
    return {
        "asset":    v1_row.get("asset"),
        "tf":       v1_row.get("interval"),
        "hour_utc": int(v1_row.get("hour_utc") or 0),
    }


def import_all(v2_store: Store, limit: int | None = None,
               only_15m_1h: bool = True) -> dict:
    """Import all backfill rows from v1's feature_log into v2 store."""
    if not V1_DB.exists():
        raise FileNotFoundError(f"v1 db not found: {V1_DB}")

    cx = sqlite3.connect(V1_DB)
    cx.row_factory = sqlite3.Row
    q = (
        "SELECT id, ts, asset, interval, direction, signals, regime, "
        "       hour_utc, confidence, correct "
        "FROM feature_log "
        "WHERE method='backfill' "
        "  AND correct IS NOT NULL "
        "  AND direction IS NOT NULL"
    )
    if only_15m_1h:
        q += " AND interval IN ('15m','1h')"
    if limit:
        q += f" LIMIT {int(limit)}"
    rows = cx.execute(q).fetchall()
    cx.close()

    n_imported = 0
    n_skipped = 0
    asset_counts: dict = {}
    for r in rows:
        v1_row = dict(r)
        direction = v1_row.get("direction")
        if direction not in ("UP", "DOWN"):
            n_skipped += 1
            continue

        correct = int(v1_row["correct"])
        # actual_up: did Polymarket resolve Up?
        # if we bet UP and won -> Up; if bet DOWN and won -> Down (actual_up=0)
        bet_up = direction == "UP"
        if (bet_up and correct == 1) or (not bet_up and correct == 0):
            actual_up = 1
        else:
            actual_up = 0
        # we'll log this via the decisions+trades+outcomes trio, since
        # cmd_train reconstructs actual_up from direction + won.
        # In v2 schema: won = (we bet X and X actually happened).
        # We want trainable rows so that won + direction yield correct actual_up:
        #   actual_up = (bet_up == won)
        # Thus won = (direction == "UP") == actual_up
        won = 1 if (bet_up == bool(actual_up)) else 0

        feats = _v2_feature_row(v1_row)
        ctx = _v2_context_row(v1_row)

        d = Decision(
            ts=int(v1_row["ts"]),
            asset=v1_row["asset"],
            tf=v1_row["interval"],
            condition_id=f"v1import_{v1_row['id']}",
            p_up=0.5,
            edge=0.0,
            action="TRADE",
            direction=direction,
            reason="v1_import",
            gates_passed="",
            gates_failed="",
            model_version="v1_backfill",
            config_version="v1_import",
        )
        decision_id = v2_store.log_decision(d, features=feats, context=ctx)

        # Log a paired trade + outcome so won/direction can reconstruct
        from .polymarket_store import Outcome, Trade
        t = Trade(
            ts=int(v1_row["ts"]),
            decision_id=decision_id,
            asset=v1_row["asset"],
            tf=v1_row["interval"],
            condition_id=f"v1import_{v1_row['id']}",
            token_id="v1import",
            direction=direction,
            entry_price=0.5,
            size_usd=1.0,
            status="CLOSED",
            order_id=f"v1_{v1_row['id']}",
            model_version="v1_backfill",
            config_version="v1_import",
        )
        trade_id = v2_store.log_trade(t)
        v2_store.log_outcome(Outcome(
            trade_id=trade_id,
            won=won,
            pnl=0.0,                                      # synthetic
            exit_price=1.0 if won else 0.0,
            resolved_ts=int(v1_row["ts"]) + 900,
            source="v1_import",
        ))

        n_imported += 1
        asset_counts[v1_row["asset"]] = asset_counts.get(v1_row["asset"], 0) + 1

    return {
        "imported": n_imported,
        "skipped":  n_skipped,
        "by_asset": asset_counts,
    }


# NOTE: JSONL import path was removed — it had label leakage (polarity inferred
# from trade direction → trivial direction predictor) and stale 15-feature schema.
# Use historical_backfill.py for clean training data from Polymarket resolutions.


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    st = Store()
    print(json.dumps(import_all(st), indent=2))


if __name__ == "__main__":
    main()
