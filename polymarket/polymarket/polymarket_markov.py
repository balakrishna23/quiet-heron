"""
polymarket_markov.py — Markov-chain price-dynamics edge model.

Adapted from @de1lymoon's Polymarket quant framework. DIFFERENT from the
outcome-prediction XGB: this models how the TOKEN PRICE itself moves as a
state machine, simulates forward to expiry, and compares the model-implied
probability to the current market price. The gap = edge.

5 steps:
    1. build_transition_matrix(prices, n_states)  — discretize price into
       buckets, count P(state_i → state_j).
    2. monte_carlo(T, start_state, steps, n_sims)  — walk matrix forward to
       expiry N times; fraction ending YES = model probability.
    3. calibrate(raw_prob)  — correct for empirical longshot bias (Becker 72M).
    4. (Kelly sizing handled by risk.py — quarter-Kelly.)
    5. (Maker execution handled by execution.py — never cross spread.)

Edge rule (longshot bias): below 30¢ as a taker, the NO side is cheaper than
fair — favor it. Encoded in markov_edge().

Runs on token-price history (scalp_prices.jsonl from scalp_logger). As a HELPER:
its (model_prob − market_price) gap is an ensemble signal, not a replacement.

CLI:
    python3 -m agents.polymarket.polymarket_markov --analyze   # on logged prices
    python3 -m agents.polymarket.polymarket_markov --matrix    # show a sample matrix
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections import defaultdict
from pathlib import Path

log = logging.getLogger("markov")

SCALP_DATA = Path(__file__).parent / "data" / "scalp_prices.jsonl"

# Empirical calibration: naive model prob -> real resolution rate
# (longshot bias: cheap longshots resolve LESS often than priced).
CALIBRATION = {
    0.01: 0.0043, 0.05: 0.0418, 0.10: 0.087, 0.20: 0.181, 0.30: 0.285,
    0.50: 0.500, 0.70: 0.715, 0.80: 0.819, 0.90: 0.913, 0.95: 0.958,
}
MIN_STATE_OBS = 20   # a transition-matrix row needs >= this many observations
BELOW_NO_RULE = 0.30  # below this price, favor NO (ride longshot bias)


# ─────────────────────────────────────────────────────────────────────────────
# Step 1: transition matrix
# ─────────────────────────────────────────────────────────────────────────────
def build_transition_matrix(prices: list[float], n_states: int = 10):
    """Discretize prices [0,1] into n_states buckets, count transitions,
    normalize rows. Returns (T, row_obs_counts)."""
    import numpy as np
    if len(prices) < 3:
        return None, None
    arr = np.clip(np.array(prices, dtype=float), 0.0, 0.999)
    states = np.clip((arr * n_states).astype(int), 0, n_states - 1)
    T = np.zeros((n_states, n_states))
    for i in range(len(states) - 1):
        T[states[i], states[i + 1]] += 1
    row_obs = T.sum(axis=1).copy()
    row_sums = T.sum(axis=1, keepdims=True)
    row_sums[row_sums == 0] = 1
    return T / row_sums, row_obs


# ─────────────────────────────────────────────────────────────────────────────
# Step 2: Monte Carlo forward simulation
# ─────────────────────────────────────────────────────────────────────────────
def monte_carlo(T, start_state: int, steps: int, n_sims: int = 10000,
                n_states: int = 10) -> float:
    """Simulate n_sims price paths `steps` forward through T. Returns fraction
    of paths ending in YES territory (state >= n_states//2)."""
    import numpy as np
    if T is None or steps <= 0:
        return 0.5
    finals = np.empty(n_sims, dtype=int)
    states_idx = np.arange(n_states)
    for s in range(n_sims):
        st = start_state
        for _ in range(steps):
            row = T[st]
            if row.sum() <= 0:
                break
            st = np.random.choice(states_idx, p=row)
        finals[s] = st
    return float((finals >= n_states // 2).mean())


# ─────────────────────────────────────────────────────────────────────────────
# Step 3: calibration (longshot bias)
# ─────────────────────────────────────────────────────────────────────────────
def calibrate(raw_prob: float) -> float:
    """Linear-interpolate raw model prob against empirical resolution rate."""
    keys = sorted(CALIBRATION.keys())
    if raw_prob <= keys[0]:
        return CALIBRATION[keys[0]]
    if raw_prob >= keys[-1]:
        return CALIBRATION[keys[-1]]
    for i in range(len(keys) - 1):
        lo, hi = keys[i], keys[i + 1]
        if lo <= raw_prob <= hi:
            frac = (raw_prob - lo) / (hi - lo)
            return CALIBRATION[lo] + frac * (CALIBRATION[hi] - CALIBRATION[lo])
    return raw_prob


# ─────────────────────────────────────────────────────────────────────────────
# Combined edge signal
# ─────────────────────────────────────────────────────────────────────────────
def markov_edge(price_history: list[float], current_price: float,
                steps_to_expiry: int, n_states: int = 10,
                n_sims: int = 5000) -> dict:
    """Full pipeline → edge dict.

    Returns:
      {model_prob, calibrated_prob, market_price, edge, side, confident}
    edge = calibrated_prob − market_price (cents-of-prob).
    side = 'UP' (buy YES) / 'DOWN' (buy NO) / None.
    Below-30¢ longshot rule: prefer NO when taking cheap.
    """
    import numpy as np
    if len(price_history) < 30:
        return {"side": None, "reason": f"insufficient_history({len(price_history)})"}
    T, row_obs = build_transition_matrix(price_history, n_states)
    if T is None:
        return {"side": None, "reason": "matrix_failed"}
    start_state = int(np.clip(int(current_price * n_states), 0, n_states - 1))
    # Sparse-row guard: if start row under-observed, signal low confidence
    sparse = (row_obs is not None and row_obs[start_state] < MIN_STATE_OBS)

    raw = monte_carlo(T, start_state, steps_to_expiry, n_sims, n_states)
    cal = calibrate(raw)
    edge = cal - current_price

    side = None
    if abs(edge) >= 0.04:
        side = "UP" if edge > 0 else "DOWN"
    # Longshot bias: below 30¢ as a taker, NO is structurally cheap → lean NO
    if current_price < BELOW_NO_RULE and side == "UP":
        # Only override to NO if edge is marginal; strong UP edge still trades UP
        if edge < 0.07:
            side = "DOWN"
    return {
        "model_prob": round(raw, 4),
        "calibrated_prob": round(cal, 4),
        "market_price": round(current_price, 4),
        "edge": round(edge, 4),
        "side": side,
        "confident": (not sparse) and side is not None,
        "start_state_obs": int(row_obs[start_state]) if row_obs is not None else 0,
        "reason": "sparse_start_row" if sparse else "ok",
    }


# ─────────────────────────────────────────────────────────────────────────────
# Analysis on logged scalp prices
# ─────────────────────────────────────────────────────────────────────────────
def analyze(data_path: Path | None = None) -> dict:
    """Per-market: build matrix from that market's price series, report
    transition structure + a sample edge at the latest price."""
    data_path = data_path or SCALP_DATA
    if not data_path.exists():
        return {"error": "no_scalp_data — run scalp_logger first"}
    by_cid: dict[str, list[dict]] = defaultdict(list)
    with open(data_path) as f:
        for line in f:
            try:
                r = json.loads(line)
            except Exception:
                continue
            if r.get("condition_id") and r.get("up_mid") is not None:
                by_cid[r["condition_id"]].append(r)

    results = []
    total_obs = 0
    for cid, rows in by_cid.items():
        rows.sort(key=lambda x: x["ts"])
        prices = [r["up_mid"] for r in rows]
        total_obs += len(prices)
        if len(prices) < 30:
            continue
        last = rows[-1]
        win = last["end_ts"] - last["start_ts"]
        secs_left = max(0, last["end_ts"] - last["ts"])
        # steps ≈ remaining polls (assume ~20s cadence)
        steps = max(1, secs_left // 20)
        edge = markov_edge(prices, prices[-1], int(steps))
        results.append({"cid": cid[:20], "n_prices": len(prices), **edge})

    return {
        "markets": len(by_cid),
        "total_price_obs": total_obs,
        "analyzable_markets": len(results),
        "samples": results[:10],
        "note": "needs ~30+ price points per market; scalp_logger builds this over time",
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--analyze", action="store_true")
    ap.add_argument("--matrix", action="store_true", help="Demo matrix on synthetic prices")
    args = ap.parse_args()
    if args.analyze:
        print(json.dumps(analyze(), indent=2))
    elif args.matrix:
        import numpy as np
        prices = [0.45, 0.47, 0.43, 0.48, 0.52, 0.50, 0.54, 0.51, 0.49, 0.53,
                  0.55, 0.52, 0.50, 0.48, 0.51, 0.53, 0.56, 0.54, 0.52, 0.50]
        T, obs = build_transition_matrix(prices)
        print("transition matrix (rounded):")
        print(np.round(T, 2))
        print("row observations:", obs)
        p = monte_carlo(T, start_state=5, steps=10)
        print(f"monte_carlo start=5 steps=10: raw={p:.3f} calibrated={calibrate(p):.3f}")
    else:
        print("Specify --analyze or --matrix")


if __name__ == "__main__":
    main()
