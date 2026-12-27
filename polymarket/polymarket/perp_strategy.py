"""
perp_strategy.py — Fresh microstructure-momentum strategy for stock perps.

Thesis (v0, to be measured on paper before trusting):
    Equity perps on the xyz dex are oracle-pegged to the underlying. Inside the
    regular session the oracle trends in short bursts; HL order-book pressure
    leads those bursts because perp takers position ahead of the oracle tick.
    So: enter in the direction of a confirmed short-term move ONLY when the
    book imbalance agrees, size the stop to recent volatility, and take profit
    at a fixed R-multiple. Pure trend-follow with a microstructure filter — no
    mean-reversion (that was the binary-market edge; perps are directional/levered
    with funding, a different game).

This module is PURE: signal() takes a price buffer + microstructure scalars and
returns a decision. The trader supplies live inputs and handles execution.

Signal gates (all must pass):
    1. enough history (>= MIN_BARS mids)
    2. |momentum| over LOOKBACK exceeds MOM_THRESH × recent volatility
    3. book imbalance sign agrees with momentum sign, |imbalance| >= IMB_THRESH
    4. volatility in a tradeable band (not dead, not exploding)

Stop distance = STOP_VOL_MULT × sigma (price units). Target = R_MULTIPLE × stop.
"""

from __future__ import annotations

import math

try:
    from . import perp_constants as C
except ImportError:
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_constants as C

# Tunables (paper-mode starting points; auto-apply/evolution can tune later)
MIN_BARS = 12          # need at least this many mids in the buffer
LOOKBACK = 10          # bars for the momentum measurement
MOM_THRESH = 1.0       # momentum must exceed this × sigma to fire
IMB_THRESH = 0.15      # min |book imbalance| to confirm
VOL_FLOOR_BPS = 3.0    # below this the name is dead — skip
VOL_CEIL_BPS = 120.0   # above this it's gapping — skip
STOP_VOL_MULT = 2.0    # stop = 2σ from entry


def _returns(mids: list[float]) -> list[float]:
    out = []
    for i in range(1, len(mids)):
        if mids[i - 1] > 0:
            out.append((mids[i] - mids[i - 1]) / mids[i - 1])
    return out


def _sigma(rets: list[float]) -> float:
    n = len(rets)
    if n < 2:
        return 0.0
    mean = sum(rets) / n
    var = sum((r - mean) ** 2 for r in rets) / (n - 1)
    return math.sqrt(var)


def features(mids: list[float]) -> dict | None:
    """Causal features from a price buffer (oldest→newest)."""
    if len(mids) < MIN_BARS:
        return None
    rets = _returns(mids)
    sigma = _sigma(rets)                       # per-bar return stdev
    look = min(LOOKBACK, len(mids) - 1)
    mom = (mids[-1] - mids[-1 - look]) / mids[-1 - look] if mids[-1 - look] > 0 else 0.0
    sigma_bps = sigma * 1e4
    return {"mom": mom, "sigma": sigma, "sigma_bps": sigma_bps, "look": look}


def signal(mids: list[float], book_imb: float | None,
           taker_flow: float | None = None) -> dict:
    """Return a decision dict.

    {action: 'FLAT'|'ENTER', direction: 'LONG'|'SHORT', stop_dist, target_dist,
     conf, reason}. stop_dist/target_dist are in PRICE units off the entry mid."""
    f = features(mids)
    if not f:
        return {"action": "FLAT", "reason": "insufficient_history"}

    px = mids[-1]
    sigma, sigma_bps, mom = f["sigma"], f["sigma_bps"], f["mom"]

    # Gate 4: volatility band
    if sigma_bps < VOL_FLOOR_BPS:
        return {"action": "FLAT", "reason": f"vol_dead({sigma_bps:.1f}bps)"}
    if sigma_bps > VOL_CEIL_BPS:
        return {"action": "FLAT", "reason": f"vol_gapping({sigma_bps:.1f}bps)"}

    # Gate 2: momentum must clear MOM_THRESH × sigma (over the lookback the
    # threshold scales with horizon → sqrt(look))
    mom_thresh = MOM_THRESH * sigma * math.sqrt(f["look"])
    if abs(mom) < mom_thresh:
        return {"action": "FLAT", "reason": f"mom_weak({mom:.4f}<{mom_thresh:.4f})"}

    direction = "LONG" if mom > 0 else "SHORT"

    # Gate 3: book imbalance must agree in sign + clear magnitude
    if book_imb is None:
        return {"action": "FLAT", "reason": "no_book"}
    imb_sign = 1 if book_imb > 0 else -1
    mom_sign = 1 if mom > 0 else -1
    if imb_sign != mom_sign or abs(book_imb) < IMB_THRESH:
        return {"action": "FLAT",
                "reason": f"imb_disagree(imb={book_imb:.2f},mom={mom:+.4f})"}

    # Optional taker-flow boost to confidence (don't gate on it — may be empty)
    flow_bonus = 0.0
    if taker_flow is not None and (1 if taker_flow > 0 else -1) == mom_sign:
        flow_bonus = min(abs(taker_flow), 1.0) * 0.2

    stop_dist = STOP_VOL_MULT * sigma * px           # price units
    target_dist = C.R_MULTIPLE * stop_dist
    # confidence: momentum strength over threshold + imbalance magnitude
    conf = min(1.0, (abs(mom) / mom_thresh - 1.0) * 0.5
               + abs(book_imb) * 0.5 + flow_bonus)
    return {
        "action": "ENTER", "direction": direction,
        "entry_ref": px, "stop_dist": stop_dist, "target_dist": target_dist,
        "conf": round(conf, 3), "sigma_bps": round(sigma_bps, 2),
        "mom": round(mom, 5), "book_imb": round(book_imb, 3),
        "reason": "ok",
    }
