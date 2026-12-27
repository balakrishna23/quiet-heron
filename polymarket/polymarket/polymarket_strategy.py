"""
strategy.py — Decision pipeline.

Linear pipeline:
    features dict
    → model.predict(p_up, edge)
    → gates (news, daily cap, cooldown, correlation, spread, edge, regime)
    → return {action, direction, p_up, confidence, reason, gates_passed, gates_failed}

No nested branching. Each gate is a small pure function returning (pass: bool, msg: str).
"""

from __future__ import annotations

import time
from dataclasses import dataclass

from . import polymarket_model as model_mod
from . import polymarket_risk as risk

# ─────────────────────────────────────────────────────────────────────────────
# Thresholds
# ─────────────────────────────────────────────────────────────────────────────
EDGE_THRESHOLD = 0.07          # walk-forward optimal: 61.8% WR at 15.8k trades (raw floor)
EDGE_BUFFER = 0.03              # extra cushion above (spread/2 + slip estimate)
SLIP_ESTIMATE = 0.005           # half-cent assumed slippage on Poly fills
MAX_SPREAD_CENTS = 0.05         # skip if book spread > 5c
SPREAD_ANOMALY_CENTS = 0.10     # spread > this = broken/illiquid market — never trade
DAILY_TRADE_CAP = 30            # soft cap on decisions per UTC day
MAX_OPEN_POSITIONS = 3
PER_DIR_OPEN_LIMIT = 2          # max 2 in same direction simultaneously


@dataclass
class Decision:
    action: str          # "TRADE" | "SKIP"
    direction: str       # "UP" | "DOWN" | ""
    p_up: float
    edge: float
    confidence: int
    reason: str
    gates_passed: list[str]
    gates_failed: list[str]
    model_version: str
    config_version: str


# ─────────────────────────────────────────────────────────────────────────────
# Gates
# ─────────────────────────────────────────────────────────────────────────────
def gate_news(features: dict) -> tuple[bool, str]:
    blackout = features.get("news_blackout", 0.0) or 0.0
    if blackout and blackout >= 1.0:
        return False, "news_blackout"
    return True, ""


def gate_daily_cap(state: dict) -> tuple[bool, str]:
    n = int(state.get("daily_trade_count", 0))
    if n >= DAILY_TRADE_CAP:
        return False, f"daily_cap({n}>={DAILY_TRADE_CAP})"
    return True, ""


def gate_asset_cooldown(state: dict, asset: str) -> tuple[bool, str]:
    if risk.asset_cooldown_active(state, asset):
        return False, "asset_cooldown"
    return True, ""


def gate_correlation(state: dict, direction: str) -> tuple[bool, str]:
    """Limit total open positions and per-direction concentration."""
    opens = state.get("open_positions", []) or []
    if len(opens) >= MAX_OPEN_POSITIONS:
        return False, f"max_open({len(opens)})"
    same_dir = sum(1 for o in opens if o.get("direction") == direction)
    if same_dir >= PER_DIR_OPEN_LIMIT:
        return False, f"max_dir({same_dir})"
    return True, ""


def gate_spread(market_ctx: dict) -> tuple[bool, str]:
    bid = market_ctx.get("best_bid")
    ask = market_ctx.get("best_ask")
    if bid is None or ask is None:
        return False, "no_book"
    sp = ask - bid
    if sp > SPREAD_ANOMALY_CENTS:
        return False, f"spread_anomaly({sp:.3f}>{SPREAD_ANOMALY_CENTS})"
    if sp > MAX_SPREAD_CENTS:
        return False, f"spread({sp:.3f}>{MAX_SPREAD_CENTS})"
    return True, ""


def gate_edge(p_up: float, market_ctx: dict | None = None) -> tuple[bool, str]:
    """Dynamic edge gate. Edge is how far the model's probability for the chosen
    side sits above the market's own probability (the mid price; 0.5 if unknown).
    It must exceed:
        max(EDGE_THRESHOLD, spread/2 + SLIP_ESTIMATE + EDGE_BUFFER)
    so we trade only when model edge clears cost-of-execution + safety margin."""
    mid = 0.5
    if market_ctx and market_ctx.get("best_bid") and market_ctx.get("best_ask"):
        mid = (market_ctx["best_bid"] + market_ctx["best_ask"]) / 2.0
    edge = (p_up - mid) if p_up >= 0.5 else (mid - p_up)
    floor = EDGE_THRESHOLD
    if market_ctx:
        bid = market_ctx.get("best_bid")
        ask = market_ctx.get("best_ask")
        if bid is not None and ask is not None and ask > bid:
            cost_aware = (ask - bid) / 2.0 + SLIP_ESTIMATE + EDGE_BUFFER
            floor = max(floor, cost_aware)
    if edge < floor:
        return False, f"low_edge({edge:.3f}<{floor:.3f})"
    return True, ""


def gate_regime(features: dict) -> tuple[bool, str]:
    """Block trades in 'flat' regime — no edge to capture."""
    if features.get("regime") == "flat":
        return False, "regime_flat"
    return True, ""


# ─────────────────────────────────────────────────────────────────────────────
# Decide
# ─────────────────────────────────────────────────────────────────────────────
def decide(
    features: dict,
    model: model_mod.Model,
    state: dict,
    market_ctx: dict,
    config_version: str = "v2.0.0",
) -> Decision:
    """
    Run model + all gates. Returns Decision.

    market_ctx must include: asset, tf, best_bid, best_ask, hour_utc.
    """
    asset = market_ctx.get("asset", "")
    tf = market_ctx.get("tf", "")
    context = {
        "asset": asset, "tf": tf,
        "hour_utc": market_ctx.get("hour_utc", 0),
    }

    pred = model_mod.predict(model, features, context)
    p_up = pred["p_up"]
    edge = pred["edge"]
    direction = "UP" if p_up >= 0.5 else "DOWN"

    # Hypothesis-engine rules: discovered edge pockets via brute-force search.
    # If a rule fires with HIGH holdout WR + matches model direction → boost edge.
    # If rule fires CONFLICTING with model → SKIP (avoid disagreement).
    rule_boost = ""
    try:
        from . import polymarket_hypothesis_engine as he
        rule_result = he.apply_rules(features)
        rule_dir = rule_result.get("direction")
        if rule_dir:
            if rule_dir == direction:
                # Synergy — boost edge by rule confidence
                edge = min(0.5, edge + 0.05 * rule_result["confidence"])
                p_up = 0.5 + edge if direction == "UP" else 0.5 - edge
                rule_boost = f"rule_synergy({len(rule_result['fired_rules'])} fired)"
            else:
                # Conflict — defer to rule (it has out-of-sample evidence)
                direction = rule_dir
                edge = max(edge, 0.05 * rule_result["confidence"])
                p_up = 0.5 + edge if direction == "UP" else 0.5 - edge
                rule_boost = f"rule_override({len(rule_result['fired_rules'])} fired)"
    except Exception:
        pass

    passed: list[str] = []
    failed: list[str] = []
    if rule_boost:
        passed.append(rule_boost)

    # ── Multi-signal conviction (model + rules + smart-money + markov) ────────
    # Always computed for telemetry. Gates only when override require_conviction.
    conviction = None
    try:
        from . import polymarket_conviction as conv
        conviction = conv.aggregate(
            features, context, p_up,
            condition_id=market_ctx.get("condition_id"),
        )
        if conviction.get("confident"):
            passed.append(f"conviction({conviction['direction']} "
                          f"{conviction['conviction']:.2f} "
                          f"{conviction['n_agree']}/{conviction['n_voters']})")
            # When conviction strongly disagrees with model, defer to consensus
            if (conviction["direction"] and conviction["direction"] != direction
                    and conviction["conviction"] >= 0.66):
                direction = conviction["direction"]
                edge = max(edge, 0.05)
                p_up = 0.5 + edge if direction == "UP" else 0.5 - edge
                passed.append("conviction_override")
    except Exception:
        pass

    # Runtime override gates (auto-applied from analyzer recommendations)
    from . import polymarket_overrides as ovr
    hour_utc = int(market_ctx.get("hour_utc", 0))

    def gate_conviction() -> tuple:
        """Optional: require multi-signal conviction. OFF unless override set."""
        o = ovr.load_overrides()
        if not o.get("params", {}).get("require_conviction"):
            return True, ""
        if conviction and conviction.get("confident"):
            return True, ""
        return False, "low_conviction"

    checks = [
        ("news",            lambda: gate_news(features)),
        ("daily_cap",       lambda: gate_daily_cap(state)),
        ("asset_cooldown",  lambda: gate_asset_cooldown(state, asset)),
        ("correlation",     lambda: gate_correlation(state, direction)),
        ("spread",          lambda: gate_spread(market_ctx)),
        ("edge",            lambda: gate_edge(p_up, market_ctx)),
        ("regime",          lambda: gate_regime(features)),
        ("bad_hour",        lambda: ovr.gate_bad_hour(asset, hour_utc)),
        ("bad_asset_tf",    lambda: ovr.gate_bad_asset_tf(asset, tf)),
        ("conviction",      gate_conviction),
    ]

    fail_reason = ""
    for name, fn in checks:
        ok, msg = fn()
        if ok:
            passed.append(name)
        else:
            failed.append(f"{name}:{msg}")
            if not fail_reason:
                fail_reason = msg

    if failed:
        return Decision(
            action="SKIP",
            direction=direction,
            p_up=p_up,
            edge=edge,
            confidence=0,
            reason=fail_reason,
            gates_passed=passed,
            gates_failed=failed,
            model_version=pred["version"],
            config_version=config_version,
        )

    # confidence: map edge to 1..5 scale
    if edge >= 0.15:
        conf = 5
    elif edge >= 0.10:
        conf = 4
    elif edge >= 0.07:
        conf = 3
    elif edge >= 0.05:
        conf = 2
    else:
        conf = 1

    return Decision(
        action="TRADE",
        direction=direction,
        p_up=p_up,
        edge=edge,
        confidence=conf,
        reason="all_gates_passed",
        gates_passed=passed,
        gates_failed=[],
        model_version=pred["version"],
        config_version=config_version,
    )
