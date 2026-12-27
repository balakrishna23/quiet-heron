"""
polymarket_plan.py — The scalp engine's "brain": a per-trade plan.

Before every entry the trader builds a TradePlan: it gathers all evidence
(momentum strength, category edge, on-chain order flow, spread/fill quality,
risk/exposure), scores a CONVICTION, decides ENTER vs SKIP, and writes a
human-readable rationale. The trader only enters when the plan says ENTER, and
the full plan is logged — so every trade has an explicit, auditable "why".

This replaces scattered implicit gates with one transparent decision. It is
deterministic (rule-scored, not an LLM) so it runs in microseconds across all
markets every 20s — but it reasons: it weighs independent signals into a single
conviction and explains itself.

    build_plan(ctx) -> dict   # the plan; ctx carries the gathered signals
    log_plan(plan)            # append to data/scalp_plans.jsonl

Conviction model (0..1): start at the base momentum edge, add/subtract for each
corroborating/conflicting signal, gate on a minimum.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

PLANS_PATH = Path(__file__).parent / "data" / "scalp_plans.jsonl"

# Per-category expected net edge (¢/trade) from the 1969-trade live audit
# (net of ~0.5c taker spread). Drives conviction + which categories trade.
CATEGORY_EDGE = {
    "esports": 0.124, "tweet": 0.096,
    "crypto": -0.062, "sports": -0.129, "other": -0.069,
}
MIN_CONVICTION = 0.50      # ENTER threshold


def build_plan(ctx: dict) -> dict:
    """Assemble + score a trade plan from gathered signals.

    ctx keys: asset, tf, category, direction, momentum_k, mom_magnitude,
              entry, target, stop, spread, chain_flow, exposure, max_exposure,
              today_pnl, halted.
    """
    cat = ctx.get("category", "other")
    direction = ctx.get("direction", "")
    reasons: list[str] = []
    blockers: list[str] = []

    # ── hard blockers (risk) ──────────────────────────────────────────────
    if ctx.get("halted"):
        blockers.append(f"risk_halt:{ctx['halted']}")
    if ctx.get("exposure", 0) >= ctx.get("max_exposure", 1e9):
        blockers.append("exposure_cap")

    # ── conviction build ──────────────────────────────────────────────────
    edge_c = CATEGORY_EDGE.get(cat, -0.05)
    # base: map category net edge to 0..1 (0.124c esports → ~0.62)
    conviction = 0.5 + min(max(edge_c, -0.15), 0.15) * 1.0   # ±0.15 swing
    if cat in ("esports", "tweet"):
        reasons.append(f"{cat} +{edge_c:.3f}c/trade net edge")
    else:
        blockers.append(f"category {cat} net-negative ({edge_c:+.3f}c)")

    # momentum strength: more consecutive ticks / bigger move = stronger trend
    k = ctx.get("momentum_k", 2)
    mag = ctx.get("mom_magnitude", 0.0)
    if k >= 3:
        conviction += 0.05; reasons.append(f"{k}-tick trend")
    if mag >= 0.02:
        conviction += 0.05; reasons.append(f"move {mag*100:.1f}c")

    # on-chain order flow (copytrade): independent confirmation
    cf = ctx.get("chain_flow")
    if cf is not None:
        flow_up = cf > 0
        agrees = (flow_up and direction == "UP") or (not flow_up and direction == "DOWN")
        if agrees:
            conviction += 0.08; reasons.append(f"on-chain flow agrees ${cf:+.0f}")
        else:
            conviction -= 0.12; reasons.append(f"on-chain flow AGAINST ${cf:+.0f}")

    # fill quality: tight spread protects the thin edge (taker pays spread)
    sp = ctx.get("spread")
    if sp is not None:
        if sp <= 0.01:
            conviction += 0.04; reasons.append(f"tight book {sp*100:.1f}c")
        elif sp > 0.02:
            conviction -= 0.06; reasons.append(f"wide book {sp*100:.1f}c")

    conviction = round(max(0.0, min(1.0, conviction)), 3)

    decide = "ENTER" if (not blockers and conviction >= MIN_CONVICTION) else "SKIP"
    if blockers:
        rationale = "SKIP — " + "; ".join(blockers)
    elif conviction < MIN_CONVICTION:
        rationale = f"SKIP — conviction {conviction:.2f}<{MIN_CONVICTION} ({'; '.join(reasons) or 'thin'})"
    else:
        rationale = (f"ENTER {direction} {ctx.get('asset','')} @ {ctx.get('entry')} "
                     f"(conv {conviction:.2f}): " + "; ".join(reasons))

    return {
        "ts": int(time.time()),
        "asset": ctx.get("asset"), "tf": ctx.get("tf"), "cid": ctx.get("cid"),
        "category": cat, "direction": direction,
        "decision": decide, "conviction": conviction,
        "expected_edge_c": edge_c,
        "entry": ctx.get("entry"), "target": ctx.get("target"),
        "stop": ctx.get("stop"), "size_usd": ctx.get("size_usd"),
        "chain_flow": cf, "spread": sp,
        "reasons": reasons, "blockers": blockers,
        "rationale": rationale,
    }


def log_plan(plan: dict) -> None:
    try:
        try:
            from . import polymarket_scalp_db as db
        except ImportError:
            from agents.polymarket import polymarket_scalp_db as db
        db.add_plan(plan)
    except Exception:
        pass


if __name__ == "__main__":
    demo = build_plan({
        "asset": "LoL: T1 vs GenG", "tf": "mkt", "category": "esports",
        "direction": "UP", "momentum_k": 3, "mom_magnitude": 0.03,
        "entry": 0.55, "target": 0.60, "stop": 0.52, "size_usd": 10,
        "spread": 0.008, "chain_flow": 120.0, "exposure": 20, "max_exposure": 60,
        "halted": None,
    })
    print(json.dumps(demo, indent=2))
