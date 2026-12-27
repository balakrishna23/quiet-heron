"""
Reject-Signal Miner — analyse rejected signals, suggest gate tuning.

Reads recent `signal_rejected` events. Clusters by reason. LLM evaluates
whether each cluster represents:
  - correct rejects (gate working as intended)
  - false rejects (good signals over-filtered → suggest threshold relax)

Output: data/gate_suggestions.json — for human review (NOT auto-applied).

Schedule: weekly via launchd.
"""
from __future__ import annotations
import json, time, os, logging, sqlite3
from collections import defaultdict, Counter
from datetime import datetime, timezone
from pathlib import Path
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
EVENTS_DB = ROOT / "data" / "events.db"
OUT = ROOT / "data" / "gate_suggestions.json"

LOOKBACK_DAYS = int(os.environ.get("REJECT_MINER_LOOKBACK_DAYS", "7"))
TIMEOUT = int(os.environ.get("REJECT_MINER_TIMEOUT", "240"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s %(message)s")
log = logging.getLogger("reject_miner")


def _reject_clusters() -> dict:
    if not EVENTS_DB.exists(): return {}
    cutoff = time.time() - LOOKBACK_DAYS * 86400
    conn = sqlite3.connect(f"file:{EVENTS_DB}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT payload_json FROM events WHERE type='signal_rejected' AND ts>=? "
        "ORDER BY ts DESC LIMIT 5000",
        (cutoff,),
    ).fetchall()
    conn.close()

    clusters = defaultdict(lambda: {"count": 0, "samples": []})
    for (pj,) in rows:
        try:
            p = json.loads(pj or "{}")
        except Exception:
            continue
        reason = (p.get("reason") or "unknown")
        # Bucket by reason prefix (e.g. "Wilson 0.42 < 0.5" → "Wilson<0.5")
        key = reason.split(":")[0] if ":" in reason else reason
        if "Wilson" in reason:
            key = "wilson_floor"
        elif "long_resolve" in reason or "short_resolve" in reason or "_resolve" in reason:
            key = "resolve_window"
        elif "depth" in reason:
            key = "depth"
        elif "spread" in reason:
            key = "spread"
        elif "specialty_mismatch" in reason:
            key = "specialty_mismatch"
        elif "thesis" in reason:
            key = "thesis_veto"
        elif "lesson" in reason:
            key = "lesson_veto"
        elif "anomaly" in reason:
            key = "anomaly_mute"
        elif "trust" in reason:
            key = "trust_veto"
        elif "correlation" in reason:
            key = "correlation_veto"
        elif "leaderboard" in reason or "not on" in reason:
            key = "off_leaderboard"
        elif "obs_cooldown" in reason or "cooldown" in reason:
            key = "cooldown"
        elif "MAX_COPY_ENTRY" in reason or "entry" in reason.lower():
            key = "entry_band"
        elif "liquidity_trap" in reason:
            key = "liquidity_trap"
        elif "market_cap" in reason:
            key = "market_cap"

        clusters[key]["count"] += 1
        if len(clusters[key]["samples"]) < 2:
            clusters[key]["samples"].append({
                "reason": reason[:120],
                "wallet": (p.get("wallet") or "")[:14],
                "price": p.get("price"),
                "direction": p.get("direction"),
                "stage": p.get("stage", ""),
                "question": (p.get("question") or "")[:80],
            })
    return dict(clusters)


PROMPT = """You audit a copy-trade bot's rejection clusters from the last {days} days.

For each cluster, judge whether the gate is firing CORRECTLY (good rejects) or
TOO STRICTLY (potential false rejects costing edge).

REJECT CLUSTERS:
{clusters}

Output STRICT JSON, no prose. Suggestions ONLY for clusters with apparent over-rejection:
{{
  "suggestions": [
    {{
      "cluster": "<key>",
      "verdict": "tighten|relax|leave",
      "reason": "<<=120 chars>",
      "config_hint": "<env var name + suggested change, or empty>"
    }}
  ]
}}

Rules:
- Default verdict=leave unless evidence of mis-fire.
- relax only if cluster count is LARGE (>50) AND reason looks marginal.
- tighten if cluster count is SMALL (<5) AND consequence appears costly.
- config_hint examples: "MIN_WILSON_SCORE: 0.50 → 0.45", "MAX_RESOLVE_SECS: 3600 → 5400"."""


def _call_ollama(prompt: str) -> dict | None:
    return call_llm(role="tiny", prompt=prompt, timeout=TIMEOUT)



def main():
    clusters = _reject_clusters()
    if not clusters:
        log.warning("No rejects in window — exit"); return
    counts = Counter({k: v["count"] for k, v in clusters.items()})
    log.info(f"Reject clusters: {dict(counts.most_common(10))}")

    prompt = PROMPT.format(days=LOOKBACK_DAYS, clusters=json.dumps(clusters, indent=2))
    log.info(f"Calling {"Qwen3.6-27B-TEE / qwen3:1.7b"}…")
    t0 = time.time()
    out = _call_ollama(prompt)
    log.info(f"LLM returned in {time.time()-t0:.1f}s")
    if not out:
        log.warning("Empty"); return

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "model": "Qwen3.6-27B-TEE / qwen3:1.7b",
        "lookback_days": LOOKBACK_DAYS,
        "cluster_counts": dict(counts),
        "suggestions": out.get("suggestions", []),
    }
    OUT.write_text(json.dumps(payload, indent=2))
    log.info(f"Wrote {len(out.get('suggestions',[]))} suggestions → {OUT}")
    for s in out.get("suggestions", []):
        log.info(f"  [{s.get('verdict')}] {s.get('cluster')}: {s.get('config_hint','')} — {s.get('reason')}")


if __name__ == "__main__":
    main()
