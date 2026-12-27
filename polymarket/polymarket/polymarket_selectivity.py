"""
polymarket_selectivity.py — Find the conviction threshold that yields 70% WR.

Thesis: on an efficient market, you don't beat 50% on ALL trades. You beat it
on a SMALL, high-conviction subset. This sweeps selectivity knobs and reports
WR vs trade-count, so we can pick the operating point that hits ~70% WR (even
if it means very few trades).

Method: walk-forward on honest labeled rows (excl histback). For each test row,
compute:
    - model edge |p_up - 0.5|
    - rule agreement (hypothesis-engine rule fires same direction as model)
Then sweep (min_edge × require_rule_agreement) and report WR + n at each cell.

CLI:
    python3 -m agents.polymarket.polymarket_selectivity
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path

try:
    from .polymarket_store import Store
    from . import polymarket_features as ft
    from . import polymarket_model as model_mod
    from . import polymarket_hypothesis_engine as he
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import polymarket_features as ft
    from agents.polymarket import polymarket_model as model_mod
    from agents.polymarket import polymarket_hypothesis_engine as he

log = logging.getLogger("selectivity")

WINDOW = 5000
TEST_BATCH = 500
EDGE_GRID = [0.05, 0.08, 0.10, 0.12, 0.15, 0.18, 0.20]


def _load_rows() -> list[dict]:
    st = Store()
    rows = st.decisions_for_training(since_ts=0)
    out = []
    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        cid = r.get("condition_id") or ""
        if cid.startswith("histback_"):
            continue
        try:
            feats = json.loads(r["features_json"])
            ctx = json.loads(r.get("context_json") or "{}")
        except Exception:
            continue
        won = int(r["won"])
        bet_up = (r.get("direction") == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
        out.append({"ts": r["ts"], "features": feats, "context": ctx,
                    "actual_up": actual_up})
    out.sort(key=lambda r: r["ts"])
    return out


def sweep() -> dict:
    import numpy as np
    rows = _load_rows()
    log.info("loaded %d honest rows", len(rows))
    if len(rows) < WINDOW + TEST_BATCH + 100:
        return {"error": f"too_few_rows ({len(rows)})"}

    # Walk-forward OOF predictions + rule agreement, per test row
    preds = []  # (edge, model_dir, actual_up, rule_agrees)
    rules = he.load_winners()
    i = WINDOW
    while i + 10 + TEST_BATCH <= len(rows):
        train = rows[:i]
        test = rows[i + 10: i + 10 + TEST_BATCH]
        try:
            mdl = model_mod.train(train)
        except Exception:
            i += TEST_BATCH
            continue
        for r in test:
            vec = ft.to_model_vector(r["features"], r["context"])
            p = mdl.predict_proba_up(vec)
            edge = abs(p - 0.5)
            mdir = "UP" if p >= 0.5 else "DOWN"
            # rule vote
            rr = he.apply_rules(r["features"]) if rules else {"direction": None}
            agrees = (rr.get("direction") == mdir)
            preds.append((edge, mdir, int(r["actual_up"]), bool(agrees)))
        i += TEST_BATCH
        log.info("fold done, preds=%d", len(preds))

    if not preds:
        return {"error": "no_preds"}

    def wr_at(min_edge, require_rule):
        n = w = 0
        for edge, mdir, actual, agrees in preds:
            if edge < min_edge:
                continue
            if require_rule and not agrees:
                continue
            n += 1
            won = 1 if (mdir == "UP") == bool(actual) else 0
            w += won
        return n, (w / n if n else 0.0)

    total = len(preds)
    grid = []
    best = {"wr": 0, "config": None, "n": 0}
    for req_rule in (False, True):
        for me_ in EDGE_GRID:
            n, wr = wr_at(me_, req_rule)
            rate = n / total
            grid.append({
                "min_edge": me_, "require_rule": req_rule,
                "n": n, "trade_rate": round(rate, 4), "wr": round(wr, 4),
            })
            # track best WR with at least 30 trades (statistically meaningful)
            if n >= 30 and wr > best["wr"]:
                best = {"wr": round(wr, 4), "n": n,
                        "config": {"min_edge": me_, "require_rule": req_rule}}

    # find configs that hit >= 0.70 with >= 20 trades
    seventy = [g for g in grid if g["wr"] >= 0.70 and g["n"] >= 20]
    return {
        "total_preds": total,
        "grid": grid,
        "best_wr_min30": best,
        "configs_hitting_70pct_min20": seventy,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    print(json.dumps(sweep(), indent=2))


if __name__ == "__main__":
    main()
