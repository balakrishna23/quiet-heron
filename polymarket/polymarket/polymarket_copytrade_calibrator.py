"""
Decision-Quality Calibrator — separate "good process / bad luck" from "bad process".

Reads last N closed copies from polymarket_copytrade_memory. For each, asks LLM:
given the info available AT TIME of decision (whale's profile, market category,
entry price, cluster, etc.), was the COPY decision correct regardless of outcome?

Output: data/decision_calibration.json — per-trade decision-quality score
0-10 + tag. Aggregated: decision_quality_avg per (whale, category, band).

Used downstream by reflection (future): rather than only outcome-tuning,
process-tune the gates that produced bad-quality decisions.

Schedule: weekly via launchd.
"""
from __future__ import annotations
import json, time, os, logging
from datetime import datetime, timezone
from pathlib import Path
from collections import defaultdict

import polymarket_copytrade_memory as mem
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "decision_calibration.json"
LOOKBACK_DAYS = int(os.environ.get("CALIBRATOR_LOOKBACK_DAYS", "14"))
TIMEOUT = int(os.environ.get("CALIBRATOR_TIMEOUT", "240"))
MAX_TRADES = int(os.environ.get("CALIBRATOR_MAX_TRADES", "25"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s %(message)s")
log = logging.getLogger("calibrator")


PROMPT = """You are auditing copy-trade decisions for PROCESS QUALITY (not outcome).

For each trade below, score 0-10 whether the DECISION was correct given info at trade time:
  0-3 = bad process (gate should have caught this)
  4-6 = marginal process
  7-10 = good process (correct decision, outcome irrelevant)

CONTEXT (per trade):
  category, entry_band: market type/price-band
  whale_primary, whale_style: profile at time of trade
  specialty_match: whether whale's primary == market category
  cluster_n: how many watchlist whales hit same cid in 60s
  copy_mult: size we used
  wilson: whale's Wilson at time
  outcome: won/lost (only used to validate, NOT to score process)

TRADES:
{trades}

Output STRICT JSON, no prose:
{{
  "scores": [
    {{"idx": <int>, "process_score": 0-10, "tag": "good|marginal|bad", "rationale": "<<=80 chars>"}}
  ]
}}

Rules:
- Process score is INDEPENDENT of outcome. Lucky win on bad process = low score.
- Cite specific signal: "specialty_match=miss + cluster_n=1 + entry 50_60 = bad bucket per lessons"."""


def _call_ollama(prompt: str) -> dict | None:
    return call_llm(role="reasoning", prompt=prompt, timeout=TIMEOUT)



def main():
    cutoff = time.time() - LOOKBACK_DAYS * 86400
    trades = mem.fetch_resolved_trades(cutoff)[-MAX_TRADES:]
    if len(trades) < 10:
        log.warning(f"Only {len(trades)} trades — skip"); return
    log.info(f"Calibrating {len(trades)} trades over {LOOKBACK_DAYS}d")

    rows = []
    for i, t in enumerate(trades):
        rows.append({
            "idx": i,
            "category": t["category"],
            "entry_band": t["entry_band"],
            "whale_primary": t["whale_primary"],
            "whale_style": t["whale_style"],
            "specialty_match": "match" if t["specialty_match"] else (
                "no_profile" if not t["whale_primary"] else "miss"),
            "cluster_n": t["cluster_n"],
            "copy_mult": round(t["copy_mult"], 2),
            "wilson": round(t["wilson"], 2),
            "outcome": "won" if t["won"] else "lost",
            "pnl": round(t["pnl"], 2),
        })

    prompt = PROMPT.format(trades=json.dumps(rows, indent=1))
    log.info(f"Calling {"DeepSeek-R1-0528-TEE / qwen3:8b"} (prompt={len(prompt)} chars)…")
    t0 = time.time()
    out = _call_ollama(prompt)
    log.info(f"LLM returned in {time.time()-t0:.1f}s")
    if not out:
        log.warning("Empty response"); return

    scores = (out or {}).get("scores", [])
    by_score = []
    for s in scores:
        try:
            i = int(s.get("idx", -1))
            if 0 <= i < len(trades):
                t = trades[i]
                by_score.append({
                    "ts": t["ts"], "wallet": t["wallet"], "cid": t["cid"],
                    "category": t["category"], "entry_band": t["entry_band"],
                    "won": t["won"], "pnl": t["pnl"],
                    "process_score": s.get("process_score"),
                    "tag": s.get("tag", ""),
                    "rationale": (s.get("rationale", "") or "")[:120],
                })
        except Exception:
            pass

    # Aggregate per (category, entry_band): avg process_score for good vs bad outcomes
    bucket = defaultdict(lambda: {"n": 0, "sum_score": 0.0, "wins": 0})
    for r in by_score:
        k = f"{r['category']}_{r['entry_band']}"
        try:
            bucket[k]["n"] += 1
            bucket[k]["sum_score"] += float(r["process_score"] or 0)
            if r["won"]:
                bucket[k]["wins"] += 1
        except Exception:
            pass
    by_bucket = {k: {"n": v["n"], "avg_score": round(v["sum_score"]/max(v["n"],1), 2),
                     "wr": round(v["wins"]/max(v["n"],1), 2)}
                 for k, v in bucket.items()}

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "model": "DeepSeek-R1-0528-TEE / qwen3:8b",
        "n_trades": len(by_score),
        "scored_trades": by_score,
        "by_bucket": by_bucket,
    }
    OUT.write_text(json.dumps(payload, indent=2))
    log.info(f"Wrote {len(by_score)} scored trades → {OUT}")
    bad = sorted(by_score, key=lambda x: x.get("process_score") or 0)[:5]
    for r in bad:
        log.info(f"  BAD-PROCESS score={r['process_score']} {r['category']}/{r['entry_band']} pnl={r['pnl']:+.2f} — {r['rationale']}")


if __name__ == "__main__":
    main()
