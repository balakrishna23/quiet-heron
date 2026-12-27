"""
polymarket_hypothesis_engine.py — Self-evolving rule miner.

XGB + TCN saw the WHOLE feature space and found no global edge. But pockets
of edge may exist — specific feature CONDITIONS where WR is materially > 50%.
This engine brute-force searches for such conditions:

    "WHEN feature_A op_a threshold_A [AND feature_B op_b threshold_B]
     THEN bet UP (or DOWN)"

For each candidate rule:
    1. Find historical rows matching the condition
    2. If n >= MIN_SUPPORT (e.g. 100), compute WR on those rows
    3. If WR > MIN_WR (e.g. 0.55), save as winner
    4. Survivors persist to data/winning_rules.json
    5. At decision time, strategy can apply rules as conviction boost / gate override

This is genuine evolution — the system discovers conditional pockets of edge
that monolithic models miss because they average over everything.

CLI:
    python3 -m agents.polymarket.polymarket_hypothesis_engine --mine --top 20
    python3 -m agents.polymarket.polymarket_hypothesis_engine --evaluate
    python3 -m agents.polymarket.polymarket_hypothesis_engine --show
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from itertools import combinations, product
from pathlib import Path

try:
    from .polymarket_store import Store
    from . import polymarket_features as ft
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import polymarket_features as ft

log = logging.getLogger("hypothesis_engine")

WINNERS_PATH = Path(__file__).parent / "data" / "winning_rules.json"  # legacy
ALL_RULES_PATH = Path(__file__).parent / "data" / "all_rules_eval.jsonl"  # legacy

def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d



# Numeric features worth searching over (skip categoricals + already-zero)
CANDIDATE_FEATURES = [
    "rsi_div", "macd_div", "vwap_fade", "bb_revert", "obv_div", "cvd_div",
    "liq_cluster", "htf_align", "time_elapsed_pct",
    "htf_rsi", "htf_macd", "htf_bb_pos",
    "rel_strength_btc", "ofi", "realized_vol", "funding_momentum", "oi_delta",
    "funding_extreme",
]
# Thresholds to try per feature (signed Z-scores cover most signals)
THRESHOLDS = [-1.0, -0.5, -0.2, 0.2, 0.5, 1.0]
OPERATORS = ["<", ">"]
DIRECTIONS = ["UP", "DOWN"]
MAX_PREDICATES = 2  # complexity cap: rules of 1 or 2 conditions

MIN_SUPPORT = 100         # need >= this many matching rows
MIN_WR = 0.55             # rule must demonstrate >= this WR
WILSON_CI_FLOOR = 0.52    # 95% CI lower bound must clear this


# ─────────────────────────────────────────────────────────────────────────────
# Data load
# ─────────────────────────────────────────────────────────────────────────────
def _load_rows(exclude_histback: bool = True) -> list[dict]:
    """Load labeled rows with features + actual_up."""
    st = Store()
    rows = st.decisions_for_training(since_ts=0)
    out = []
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
        out.append({
            "features": feats, "context": ctx, "actual_up": actual_up,
            "ts": r["ts"],
        })
    out.sort(key=lambda r: r["ts"])
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Rule representation + evaluation
# ─────────────────────────────────────────────────────────────────────────────
def _eval_predicate(row_feats: dict, pred: dict) -> bool:
    """Check if a single predicate {feature, op, threshold} holds on a row."""
    v = row_feats.get(pred["feature"])
    if v is None:
        return False
    try:
        v = float(v)
    except (TypeError, ValueError):
        return False
    if pred["op"] == "<":
        return v < pred["threshold"]
    if pred["op"] == ">":
        return v > pred["threshold"]
    return False


def _eval_rule(rows: list[dict], rule: dict) -> dict:
    """Evaluate rule on rows. Returns {n, wins, wr, wilson_lower}."""
    preds = rule["predicates"]
    direction = rule["direction"]  # "UP" or "DOWN"
    n = wins = 0
    for r in rows:
        if not all(_eval_predicate(r["features"], p) for p in preds):
            continue
        n += 1
        # actual_up=1 means UP won. Rule says bet UP → win if actual_up=1.
        won = 1 if (direction == "UP" and r["actual_up"] == 1) or \
                   (direction == "DOWN" and r["actual_up"] == 0) else 0
        wins += won
    if n == 0:
        return {"n": 0, "wins": 0, "wr": 0.0, "wilson_lower": 0.0}
    wr = wins / n
    # Wilson score interval lower bound (95%)
    import math
    z = 1.96
    p_hat = wr
    denom = 1 + z * z / n
    center = (p_hat + z * z / (2 * n)) / denom
    margin = (z * math.sqrt(p_hat * (1 - p_hat) / n + z * z / (4 * n * n))) / denom
    wilson_lower = max(0.0, center - margin)
    return {"n": n, "wins": wins, "wr": round(wr, 4),
            "wilson_lower": round(wilson_lower, 4)}


# ─────────────────────────────────────────────────────────────────────────────
# Rule generation + mining
# ─────────────────────────────────────────────────────────────────────────────
def _generate_rules(max_predicates: int = MAX_PREDICATES):
    """Yield candidate rules. Combinatorial: features × ops × thresholds × direction."""
    # 1-predicate rules
    for feat in CANDIDATE_FEATURES:
        for op in OPERATORS:
            for thr in THRESHOLDS:
                for direction in DIRECTIONS:
                    yield {
                        "predicates": [{"feature": feat, "op": op, "threshold": thr}],
                        "direction": direction,
                    }
    if max_predicates < 2:
        return
    # 2-predicate rules (AND of two different features — skip same-feature combos)
    feat_pairs = list(combinations(CANDIDATE_FEATURES, 2))
    for f1, f2 in feat_pairs:
        for op1, op2 in product(OPERATORS, OPERATORS):
            for thr1, thr2 in product(THRESHOLDS, THRESHOLDS):
                for direction in DIRECTIONS:
                    yield {
                        "predicates": [
                            {"feature": f1, "op": op1, "threshold": thr1},
                            {"feature": f2, "op": op2, "threshold": thr2},
                        ],
                        "direction": direction,
                    }


def mine_rules(top_k: int = 20, exclude_histback: bool = True,
                max_predicates: int = MAX_PREDICATES,
                min_support: int = MIN_SUPPORT,
                min_wr: float = MIN_WR,
                wilson_floor: float = WILSON_CI_FLOOR) -> dict:
    """Search rule space, return top-K rules by Wilson lower bound."""
    rows = _load_rows(exclude_histback=exclude_histback)
    log.info("evaluating rules on %d rows", len(rows))
    if len(rows) < 1000:
        return {"error": f"too_few_rows ({len(rows)})"}

    # Holdout split: train on first 70%, validate on last 30%
    split = int(len(rows) * 0.7)
    train, holdout = rows[:split], rows[split:]
    log.info("split: train=%d holdout=%d", len(train), len(holdout))

    all_evals = []
    n_evaluated = 0
    for rule in _generate_rules(max_predicates=max_predicates):
        train_res = _eval_rule(train, rule)
        n_evaluated += 1
        # Train-set filter: require support + WR + Wilson CI floor
        if (train_res["n"] >= min_support and
            train_res["wr"] >= min_wr and
            train_res["wilson_lower"] >= wilson_floor):
            # Validate on holdout
            ho_res = _eval_rule(holdout, rule)
            entry = {
                "rule": rule, "train": train_res, "holdout": ho_res,
                "score": train_res["wilson_lower"],  # rank by train Wilson
            }
            all_evals.append(entry)
        if n_evaluated % 5000 == 0:
            log.info("evaluated %d rules, %d candidates so far",
                     n_evaluated, len(all_evals))

    log.info("total evaluated: %d, candidates: %d", n_evaluated, len(all_evals))
    # Sort by holdout WR (out-of-sample performance) tiebroken by train Wilson
    all_evals.sort(key=lambda e: (e["holdout"]["wr"], e["score"]), reverse=True)

    # Keep only rules that ALSO hold up on holdout
    winners = [e for e in all_evals
               if e["holdout"]["n"] >= 30 and e["holdout"]["wr"] >= min_wr][:top_k]

    _db().kv_set("winning_rules", {
            "generated_at": int(time.time()),
            "n_evaluated": n_evaluated,
            "n_candidates": len(all_evals),
            "n_winners": len(winners),
            "min_support": min_support,
            "min_wr": min_wr,
            "wilson_floor": wilson_floor,
            "winners": winners,
        })

    # Log full eval to DB (for inspection)
    for e in all_evals[:200]:
        _db().log_add("all_rules_eval", e)

    return {
        "n_evaluated": n_evaluated,
        "n_candidates": len(all_evals),
        "n_winners": len(winners),
        "top_winners": winners[:5],
    }


# ─────────────────────────────────────────────────────────────────────────────
# Inference: apply winning rules at decision time
# ─────────────────────────────────────────────────────────────────────────────
def load_winners() -> list[dict]:
    """Returns list of winning rule entries (rule + metadata)."""
    try:
        return (_db().kv_get("winning_rules") or {}).get("winners", [])
    except Exception:
        return []


def apply_rules(features: dict) -> dict:
    """Returns {direction: "UP"/"DOWN"/None, confidence: 0-1, fired_rules: list}.
    If multiple rules fire with consistent direction, confidence aggregates.
    If conflict (one says UP, one says DOWN), returns direction=None."""
    winners = load_winners()
    if not winners:
        return {"direction": None, "confidence": 0.0, "fired_rules": []}

    up_score = down_score = 0.0
    fired = []
    for entry in winners:
        rule = entry["rule"]
        if all(_eval_predicate(features, p) for p in rule["predicates"]):
            # weight by holdout WR (out-of-sample edge)
            w = max(0.0, entry["holdout"]["wr"] - 0.5)
            if rule["direction"] == "UP":
                up_score += w
            else:
                down_score += w
            fired.append({
                "rule": rule, "holdout_wr": entry["holdout"]["wr"],
                "weight": w,
            })

    if not fired:
        return {"direction": None, "confidence": 0.0, "fired_rules": []}

    if up_score > down_score * 1.5:
        return {"direction": "UP", "confidence": min(1.0, up_score),
                "fired_rules": fired}
    if down_score > up_score * 1.5:
        return {"direction": "DOWN", "confidence": min(1.0, down_score),
                "fired_rules": fired}
    return {"direction": None, "confidence": 0.0, "fired_rules": fired}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--mine", action="store_true", help="Search rule space")
    ap.add_argument("--show", action="store_true", help="Show saved winners")
    ap.add_argument("--evaluate", action="store_true",
                    help="Re-evaluate saved winners on latest data")
    ap.add_argument("--top", type=int, default=20)
    ap.add_argument("--max-predicates", type=int, default=2)
    ap.add_argument("--min-support", type=int, default=MIN_SUPPORT)
    ap.add_argument("--min-wr", type=float, default=MIN_WR)
    args = ap.parse_args()

    if args.mine:
        r = mine_rules(top_k=args.top, max_predicates=args.max_predicates,
                        min_support=args.min_support, min_wr=args.min_wr)
        print(json.dumps(r, indent=2, default=str))
    elif args.show:
        winners = load_winners()
        print(f"{len(winners)} winning rules:")
        for w in winners:
            preds = " AND ".join(f"{p['feature']}{p['op']}{p['threshold']}"
                                  for p in w["rule"]["predicates"])
            print(f"  {preds} → {w['rule']['direction']} "
                  f"(train WR={w['train']['wr']} n={w['train']['n']}, "
                  f"holdout WR={w['holdout']['wr']} n={w['holdout']['n']})")
    elif args.evaluate:
        rows = _load_rows()
        ho_n = int(len(rows) * 0.3)
        recent = rows[-ho_n:]
        for w in load_winners():
            r = _eval_rule(recent, w["rule"])
            preds = " AND ".join(f"{p['feature']}{p['op']}{p['threshold']}"
                                  for p in w["rule"]["predicates"])
            print(f"  {preds} → {w['rule']['direction']} | "
                  f"recent: n={r['n']} wr={r['wr']:.3f} wilson_lo={r['wilson_lower']:.3f}")
    else:
        print("Specify --mine, --show, or --evaluate")


if __name__ == "__main__":
    main()
