"""
polymarket_conviction_report.py — Forward measurement of conviction edge.

Smart-money + markov voters are LIVE-only (need on-chain cid lookups historical
rows lack). So we can't backtest them — we measure forward: as live trades
resolve, bucket WR by whether the decision was conviction-confident and by how
many voters agreed. This answers "do the extra voters lift WR past 60%?"

Reads resolved LIVE trades, parses the conviction string logged in
decisions.gates_passed (e.g. "conviction(UP 0.75 3/4)").

CLI:
    python3 -m agents.polymarket.polymarket_conviction_report
"""

from __future__ import annotations

import json
import logging
import re
import sys
from pathlib import Path

try:
    from .polymarket_store import Store
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store

log = logging.getLogger("conviction_report")

CONV_RE = re.compile(r"conviction\((UP|DOWN)\s+([\d.]+)\s+(\d+)/(\d+)\)")


def report() -> dict:
    st = Store()
    with st._conn() as cx:
        rows = cx.execute(
            """SELECT d.gates_passed, o.won
               FROM outcomes o
               JOIN trades t ON t.id=o.trade_id
               JOIN decisions d ON d.id=t.decision_id
               WHERE d.condition_id NOT LIKE 'histback_%'
                 AND d.condition_id NOT LIKE 'v1import_%'
                 AND d.condition_id NOT LIKE 'v1_%'"""
        ).fetchall()

    buckets = {
        "all": [0, 0],
        "conviction_confident": [0, 0],
        "no_conviction": [0, 0],
        "agree_2": [0, 0],
        "agree_3plus": [0, 0],
        "conv_ge_0.66": [0, 0],
    }
    for r in rows:
        gp = r["gates_passed"] or ""
        won = int(r["won"])
        buckets["all"][0] += 1; buckets["all"][1] += won
        m = CONV_RE.search(gp)
        if m:
            conv = float(m.group(2)); agree = int(m.group(3))
            buckets["conviction_confident"][0] += 1
            buckets["conviction_confident"][1] += won
            key = "agree_3plus" if agree >= 3 else "agree_2"
            buckets[key][0] += 1; buckets[key][1] += won
            if conv >= 0.66:
                buckets["conv_ge_0.66"][0] += 1
                buckets["conv_ge_0.66"][1] += won
        else:
            buckets["no_conviction"][0] += 1
            buckets["no_conviction"][1] += won

    out = {}
    for k, (n, w) in buckets.items():
        out[k] = {"n": n, "wins": w, "wr": round(w / n, 4) if n else None}
    return out


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    print(json.dumps(report(), indent=2))


if __name__ == "__main__":
    main()
