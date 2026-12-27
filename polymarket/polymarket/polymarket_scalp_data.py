"""
polymarket_scalp_data.py — Renewable scalp dataset + meta-model refresh.

The bootstrap scalp_series.json (101 markets) was a one-time extract. Going
forward the LIVE dense logger (scalp_prices.jsonl) is the renewable source:
it writes {ts, condition_id, up_mid, bid, ask, start_ts, end_ts, ...} every
poll. This module folds new logged markets into scalp_series.json and retrains
the meta-labeling model, so the filter keeps learning from fresh data instead
of decaying on the static bootstrap.

    rebuild_series()  : merge logger ticks into scalp_series.json (union; prefer
                        the longer series per cid). Keeps cids with >=MIN_TICKS.
    refresh()         : rebuild_series() + scalp_meta.train_and_save() when the
                        dataset grew enough to matter.

CLI:
    python3 -m agents.polymarket.polymarket_scalp_data
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from pathlib import Path

log = logging.getLogger("scalp_data")

DATA = Path(__file__).parent / "data"
SERIES_PATH = DATA / "scalp_series.json"
PRICES_PATH = DATA / "scalp_prices.jsonl"
MIN_TICKS = 40            # min ticks for a market to be usable
RETRAIN_GROWTH = 5        # retrain only if >= this many new markets added


def _series_from_logger() -> dict:
    """Group logger ticks (from DB) into {cid: [[ts, up_mid], ...]}."""
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    by = defaultdict(list)
    for r in db.price_rows():
        cid = r.get("condition_id") or r.get("cid")
        mid = r.get("up_mid")
        if mid is None:
            mid = r.get("mid")
        ts = r.get("ts")
        if cid and mid is not None and ts is not None:
            by[cid].append([float(ts), float(mid)])
    out = {}
    for cid, pts in by.items():
        pts.sort(key=lambda x: x[0])
        if len(pts) >= MIN_TICKS:
            out[cid] = pts
    return out


def rebuild_series() -> dict:
    """Merge logger markets into scalp_series.json. Union by cid; for an
    overlapping cid keep whichever series has more ticks."""
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    existing = db.get_series()
    fresh = _series_from_logger()
    added = 0
    grown = 0
    updates = {}
    for cid, pts in fresh.items():
        old = existing.get(cid)
        if old is None:
            existing[cid] = pts; updates[cid] = pts
            added += 1
        elif len(pts) > len(old):
            existing[cid] = pts; updates[cid] = pts
            grown += 1
    total_ticks = sum(len(v) for v in existing.values())
    if updates:
        db.set_series(updates)
    res = {"markets": len(existing), "added": added, "grown": grown,
           "total_ticks": total_ticks, "logger_markets": len(fresh)}
    log.info("rebuild_series: %s", res)
    return res


def refresh(force: bool = False) -> dict:
    """Rebuild dataset, retrain meta-model when it grew enough."""
    try:
        from . import polymarket_scalp_meta as meta
    except ImportError:
        import sys
        sys.path.insert(0, str(Path(__file__).parent.parent.parent))
        from agents.polymarket import polymarket_scalp_meta as meta

    rb = rebuild_series()
    if not force and rb["added"] < RETRAIN_GROWTH:
        return {"rebuild": rb, "retrained": False,
                "reason": f"only +{rb['added']} markets (<{RETRAIN_GROWTH})"}
    train = meta.train_and_save()
    meta._CACHE.pop("m", None)   # invalidate cached model so live reloads fresh
    return {"rebuild": rb, "retrained": True, "train": train}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    print(json.dumps(refresh(force=True), indent=2))


if __name__ == "__main__":
    main()
