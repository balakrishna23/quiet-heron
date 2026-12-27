"""
polymarket_copymirror_measure.py — Honest forward + walk-forward measurement of the
copy-mirror edge. Built BEFORE the data flows so the +12% / 61% claim is never acted
on unmeasured.

Copy-mirror is the ONE approach that survived honest measurement (+12% ROI / 61% WR on
174 real resolved copies). But that was a backtest on historical wallets. This module
holds the LIVE paper mirror to the same bar the model trainer holds momentum to:

  - FORWARD: realized WR / ROI / Wilson lower-CI on the live copymirror_trades.
  - WALK-FORWARD: split the closed trades by time (early half = "in-sample", late half
    = "out-of-sample"). An edge that only shows up in the early half is regime/selection
    luck (the 2yr-momentum-PASS → 10yr-REJECT lesson). The late half is the honest test.
  - BASELINE GAP: realized vs the 0.61 WR / +12% ROI claim — is it transferring or decaying?
  - ATTRIBUTION: per-wallet realized PnL, so a single lucky/unlucky wallet can't masquerade
    as (or hide) a real edge.

VERDICT: edge | degraded | decayed | monitoring — same honest ladder as the edge engine.
A 'decayed' verdict (in-sample positive, out-of-sample negative) is the one that matters:
it means the mirror is fitting the past, not capturing live alpha.

DB-backed (polymarket.db) — reads copymirror_trades, writes kv 'copymirror_measure'.
No flat files. Read by the edge engine / dashboard.

Run: python3 -m agents.polymarket.polymarket_copymirror_measure          # measure + report
"""
from __future__ import annotations

import logging
import time
from pathlib import Path

try:
    from . import polymarket_scalp_db as db
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_scalp_db as db

log = logging.getLogger("copymirror.measure")

# The validated backtest baseline we are forward-testing against.
BASELINE_WR = 0.61
BASELINE_ROI = 0.12
MIN_TRADES = 10          # below this → monitoring (not enough to judge)
MIN_SPLIT = 6            # need this many per half before a walk-forward verdict is trusted
START_BANKROLL = 500.0

# Reuse the edge engine's vetted statistics (single source for Wilson/shuffle math).
try:
    from agents.edge_engine import wilson_lower, binom_pvalue
except Exception:  # noqa: BLE001 — fallback keeps this module self-sufficient
    import math

    def wilson_lower(wins: int, n: int, z: float = 1.645) -> float:
        if n == 0:
            return 0.0
        p = wins / n
        denom = 1 + z * z / n
        centre = p + z * z / (2 * n)
        spread = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
        return (centre - spread) / denom

    def binom_pvalue(wins: int, n: int) -> float:
        if n == 0:
            return 1.0
        mu, sigma = n * 0.5, math.sqrt(n * 0.25)
        z = (wins - 0.5 - mu) / sigma
        return 0.5 * math.erfc(z / math.sqrt(2))


def _stats(trades: list[dict]) -> dict:
    n = len(trades)
    if n == 0:
        return {"n": 0, "wr": None, "wr_lower": None, "roi": None,
                "pnl_per_trade": None, "total_pnl": None, "shuffle_p": None}
    wins = sum(1 for t in trades if t.get("won"))
    total_pnl = sum(t.get("pnl") or 0.0 for t in trades)
    invested = sum(t.get("size_usd") or 0.0 for t in trades) or 1.0
    return {
        "n": n, "wr": round(wins / n, 3), "wr_lower": round(wilson_lower(wins, n), 3),
        "roi": round(total_pnl / invested, 4), "pnl_per_trade": round(total_pnl / n, 4),
        "total_pnl": round(total_pnl, 2), "shuffle_p": round(binom_pvalue(wins, n), 4),
    }


def _verdict(full: dict, early: dict, late: dict) -> str:
    """edge | degraded | decayed | monitoring.

    decayed  — the dangerous one: in-sample (early) positive but out-of-sample (late)
               negative. The mirror is fitting the past, not capturing live alpha.
    edge     — enough trades, out-of-sample WR lower-CI ≥ 0.50 AND positive ROI AND
               shuffle-significant. A real, surviving edge.
    degraded — has data but doesn't clear the edge bar (yet).
    """
    if full["n"] < MIN_TRADES:
        return "monitoring"
    if (early["n"] >= MIN_SPLIT and late["n"] >= MIN_SPLIT
            and (early.get("pnl_per_trade") or 0) > 0 and (late.get("pnl_per_trade") or 0) < 0):
        return "decayed"
    if (late["n"] >= MIN_SPLIT and (late.get("wr_lower") or 0) >= 0.50
            and (late.get("pnl_per_trade") or 0) > 0 and (late.get("shuffle_p") or 1) < 0.10):
        return "edge"
    return "degraded"


def _attribution(trades: list[dict]) -> list[dict]:
    """Per-wallet realized PnL/WR — so one wallet can't masquerade as the edge."""
    by: dict[str, dict] = {}
    for t in trades:
        w = t.get("wallet", "?")
        b = by.setdefault(w, {"wallet": w, "n": 0, "wins": 0, "pnl": 0.0})
        b["n"] += 1
        b["wins"] += int(bool(t.get("won")))
        b["pnl"] += t.get("pnl") or 0.0
    rows = [{"wallet": w[:12], "n": b["n"], "wr": round(b["wins"] / b["n"], 2),
             "pnl": round(b["pnl"], 2)} for w, b in by.items()]
    return sorted(rows, key=lambda r: -r["pnl"])


def measure() -> dict:
    trades = sorted((t for t in (db.log_read("copymirror_trades") or [])),
                    key=lambda t: t.get("exit_ts") or 0)
    full = _stats(trades)
    # Walk-forward split by time (chronological halves)
    mid = len(trades) // 2
    early, late = _stats(trades[:mid]), _stats(trades[mid:])
    verdict = _verdict(full, early, late)
    snap = {
        "ts": time.time(), "verdict": verdict,
        "full": full, "in_sample": early, "out_of_sample": late,
        "baseline": {"wr": BASELINE_WR, "roi": BASELINE_ROI, "n_backtest": 174},
        "vs_baseline": {
            "wr_gap": round((full["wr"] - BASELINE_WR), 3) if full["wr"] is not None else None,
            "roi_gap": round((full["roi"] - BASELINE_ROI), 4) if full["roi"] is not None else None,
        },
        "attribution": _attribution(trades)[:12],
        "equity": round(START_BANKROLL + (full["total_pnl"] or 0.0), 2),
    }
    db.kv_set("copymirror_measure", snap)        # DB = source of truth
    return snap


def report() -> dict:
    s = measure()
    f, e, o = s["full"], s["in_sample"], s["out_of_sample"]
    icon = {"edge": "✅", "degraded": "⚠️", "decayed": "🛑", "monitoring": "👁"}.get(s["verdict"], "?")
    print(f"{icon} COPY-MIRROR — verdict={s['verdict']}")
    if f["n"] == 0:
        print("  no closed mirror trades yet — harness armed; will measure as wallets qualify.")
        print(f"  (baseline to beat: WR {BASELINE_WR:.0%} / ROI +{BASELINE_ROI:.0%} on 174 backtest copies)")
        return s
    print(f"  FULL         n={f['n']:<4} WR={f['wr']} CI₉₀={f['wr_lower']} "
          f"ROI={f['roi']} pnl/t={f['pnl_per_trade']} p={f['shuffle_p']}")
    print(f"  in-sample    n={e['n']:<4} WR={e['wr']} pnl/t={e['pnl_per_trade']}")
    print(f"  OUT-SAMPLE   n={o['n']:<4} WR={o['wr']} CI₉₀={o['wr_lower']} pnl/t={o['pnl_per_trade']}  ← the honest test")
    vb = s["vs_baseline"]
    print(f"  vs baseline  WR gap={vb['wr_gap']:+} ROI gap={vb['roi_gap']:+}")
    if s["attribution"]:
        print("  top wallets:")
        for a in s["attribution"][:5]:
            print(f"    {a['wallet']:14} n={a['n']:<3} wr={a['wr']} pnl=${a['pnl']}")
    return s


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    report()


if __name__ == "__main__":
    main()
