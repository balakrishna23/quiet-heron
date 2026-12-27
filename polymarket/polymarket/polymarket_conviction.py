"""
polymarket_conviction.py — Multi-signal conviction aggregator.

Combines independent parallel signals into a single conviction vote. No single
signal has edge on this market (all ~coinflip), but AGREEMENT across diverse,
weakly-correlated signals is the conviction thesis: trade only when multiple
independent voters point the same way.

Voters (each → UP / DOWN / abstain, with a weight):
    1. model      — XGBoost p_up (direction + edge magnitude)
    2. rules      — hypothesis-engine discovered rules
    3. smart_money— copytrade leaderboard wallets' flow on this market
    4. markov     — markov price-dynamics edge (intra-window context)

Output:
    {direction, conviction (0-1), n_agree, n_voters, votes:{...}}
Trade only when conviction >= MIN_CONVICTION and n_agree >= MIN_AGREE.

Used as a soft layer in strategy.decide: logged always; gates when enabled.

CLI:
    python3 -m agents.polymarket.polymarket_conviction --demo
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path

log = logging.getLogger("conviction")

MIN_CONVICTION = 0.5     # net weighted agreement threshold
MIN_AGREE = 2            # need >= N voters agreeing

# Voter weights (sum normalizes). Tune as evidence accumulates.
WEIGHTS = {
    "model": 1.0,
    "rules": 1.0,
    "smart_money": 1.2,   # real-money proven wallets weighted highest
    "markov": 0.6,
}


def aggregate(features: dict, ctx: dict, p_up: float,
              condition_id: str | None = None) -> dict:
    """Collect votes from all signals → conviction dict.

    features/ctx : current feature + context dicts
    p_up         : model probability (from XGB)
    condition_id : market id (for smart_money lookup)
    """
    votes: dict[str, dict] = {}

    # 1. Model vote — direction by p_up, weight scaled by edge
    edge = abs(p_up - 0.5)
    if edge >= 0.04:
        votes["model"] = {"dir": "UP" if p_up >= 0.5 else "DOWN",
                          "w": WEIGHTS["model"] * min(1.0, edge / 0.10)}

    # 2. Hypothesis rules
    try:
        from . import polymarket_hypothesis_engine as he
        r = he.apply_rules(features)
        if r.get("direction"):
            votes["rules"] = {"dir": r["direction"],
                              "w": WEIGHTS["rules"] * min(1.0, r.get("confidence", 0.5))}
    except Exception:
        pass

    # 3. Smart money (copytrade leaderboard flow on this market)
    if condition_id:
        try:
            from . import polymarket_smart_money as sm
            s = sm.smart_money_signal(condition_id)
            d = s.get("direction")
            if d in ("BULL", "BEAR"):
                votes["smart_money"] = {
                    "dir": "UP" if d == "BULL" else "DOWN",
                    "w": WEIGHTS["smart_money"] * min(1.0, abs(s.get("score", 0))),
                }
        except Exception:
            pass

    # 4. Markov edge (uses recent token-price history if available)
    if condition_id:
        try:
            from . import polymarket_scalp as scalp
            from . import polymarket_markov as mk
            hist = scalp._recent_prices_for_cid(condition_id)
            if len(hist) >= 30:
                cur = hist[-1]
                edge_r = mk.markov_edge(hist, cur, steps_to_expiry=10)
                if edge_r.get("side"):
                    votes["markov"] = {"dir": edge_r["side"],
                                       "w": WEIGHTS["markov"] * (0.8 if edge_r.get("confident") else 0.4)}
        except Exception:
            pass

    # Tally
    up_w = sum(v["w"] for v in votes.values() if v["dir"] == "UP")
    down_w = sum(v["w"] for v in votes.values() if v["dir"] == "DOWN")
    total_w = up_w + down_w
    if total_w <= 0:
        return {"direction": None, "conviction": 0.0, "n_agree": 0,
                "n_voters": len(votes), "votes": votes, "reason": "no_votes"}

    if up_w > down_w:
        direction = "UP"
        conviction = up_w / total_w
        n_agree = sum(1 for v in votes.values() if v["dir"] == "UP")
    else:
        direction = "DOWN"
        conviction = down_w / total_w
        n_agree = sum(1 for v in votes.values() if v["dir"] == "DOWN")

    confident = conviction >= MIN_CONVICTION and n_agree >= MIN_AGREE
    return {
        "direction": direction if confident else None,
        "lean": direction,
        "conviction": round(conviction, 4),
        "n_agree": n_agree,
        "n_voters": len(votes),
        "confident": confident,
        "votes": {k: {"dir": v["dir"], "w": round(v["w"], 3)} for k, v in votes.items()},
    }


def _demo():
    feats = {"regime": "mid", "rsi_div": 0.5, "ofi": 0.3, "htf_bb_pos": -0.2}
    ctx = {"asset": "BTC", "tf": "15m", "hour_utc": 12}
    for p in (0.62, 0.50, 0.38):
        c = aggregate(feats, ctx, p, condition_id=None)
        print(f"p_up={p}: dir={c['direction']} conv={c['conviction']} "
              f"agree={c['n_agree']}/{c['n_voters']} votes={c['votes']}")


def main():
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--demo", action="store_true")
    args = ap.parse_args()
    if args.demo:
        _demo()
    else:
        print("Specify --demo")


if __name__ == "__main__":
    main()
