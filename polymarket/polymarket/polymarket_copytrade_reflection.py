"""
Copy-Trade Reflection — daily LLM post-mortem.

Reads last N days of resolved copies via polymarket_copytrade_memory. Sends
W/L breakdown to local Ollama. LLM extracts pattern→lesson observations.

Output: data/copy_lessons.json. Copy-trade reads at signal time, applies
matching lessons as size-mults or vetoes.

Schedule: daily 3am via launchd. Cheap (~30s, one LLM call).

Output schema (copy_lessons.json):
{
  "generated_at": <iso>,
  "lookback_days": 7,
  "stats": <aggregate stats>,
  "lessons": [
    {
      "pattern":   {"category":"...", "entry_band":"...", ...},
      "evidence":  {"n":12,"wr":0.25,"pnl":-8.4},
      "action":    "size_mult|veto|boost",
      "magnitude": 0.5,        # mult, or 1.0 for veto
      "rationale": "..."
    }
  ]
}

Copy-trade matches a signal against `pattern` (subset match) and applies
`action × magnitude`.
"""
from __future__ import annotations
import json
import time
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import polymarket_copytrade_memory as mem
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "copy_lessons.json"

LOOKBACK_DAYS = int(os.environ.get("REFLECT_LOOKBACK_DAYS", "7"))
TIMEOUT = int(os.environ.get("REFLECT_TIMEOUT", "300"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s %(message)s",
)
log = logging.getLogger("reflect")


PROMPT = """You are reviewing a Polymarket copy-trade bot's results. Below are stats from the last {days} days.

OVERALL: {n} trades, {wins} wins ({wr_pct:.0f}%), PnL=${pnl:+.2f}

BY MARKET CATEGORY:
{by_cat}

BY ENTRY PRICE BAND:
{by_band}

BY WHALE-MARKET SPECIALTY MATCH (LLM-tagged whale primary == market category):
{by_specialty}

BY CLUSTER SIZE (N whales hit same market within 60s):
{by_cluster}

SAMPLE LOSING TRADES (worst PnL):
{sample_losses}

SAMPLE WINNING TRADES (best PnL):
{sample_wins}

Output STRICT JSON (no prose) — list of 3-6 actionable LESSONS. For each, identify a
pattern (subset of fields shown) where outcomes are clearly skewed. Use:
  action="veto"      → block any future signal matching pattern (use sparingly; only if WR≤25% and n≥6)
  action="size_mult" → multiply copy_mult by `magnitude` for matching signals (0.3-0.8 to demote, 1.2-1.6 to boost)

Schema:
{{
  "lessons": [
    {{
      "pattern": {{"category": "...", "entry_band": "...", "specialty_match": "match|miss|no_profile", "cluster_n_gte": 2}},
      "evidence": {{"n": 12, "wr": 0.25, "pnl": -8.4}},
      "action": "size_mult",
      "magnitude": 0.5,
      "rationale": "<<=80 chars>"
    }}
  ]
}}

Rules:
- Only include patterns with n ≥ 5 in the data.
- Only include patterns where WR or PnL is clearly skewed (WR ≤30% or ≥70%, or |PnL| > $5).
- Pattern fields are AND-matched. Use only fields you have evidence for; omit irrelevant ones.
- Allowed pattern fields: category, entry_band, specialty_match, cluster_n_gte, whale_style, whale_primary
- Be concrete. No platitudes. No hedging."""


def call_ollama(prompt: str) -> dict | None:
    return call_llm(role="reasoning", prompt=prompt, timeout=TIMEOUT)


def _fmt_breakdown(d: dict, sort_by: str = "n") -> str:
    if not d: return "  (no data)"
    rows = sorted(d.items(), key=lambda x: -x[1].get(sort_by, 0))
    out = []
    for k, v in rows:
        n = v.get("n", 0)
        wr = (v["w"] / n * 100) if n else 0.0
        out.append(f"  {k}: n={n} w={v.get('w',0)} wr={wr:.0f}% pnl=${v.get('pnl',0):+.2f}")
    return "\n".join(out)


def _fmt_sample(trades: list[dict]) -> str:
    return "\n".join(
        f"  {t['category']:14} px={t['entry_price']:.2f} clstr={t['cluster_n']} "
        f"won={t['won']} pnl=${t['pnl']:+.2f} | {t['title'][:60]}"
        for t in trades[:8]
    )


def main():
    cutoff = time.time() - LOOKBACK_DAYS * 86400
    trades = mem.fetch_resolved_trades(cutoff)
    log.info(f"Fetched {len(trades)} resolved trades over {LOOKBACK_DAYS}d")

    if len(trades) < 10:
        log.warning(f"Insufficient data ({len(trades)} < 10) — skipping reflection")
        return

    stats = mem.aggregate_stats(trades)
    losses = sorted([t for t in trades if not t["won"]], key=lambda t: t["pnl"])[:8]
    wins = sorted([t for t in trades if t["won"]], key=lambda t: -t["pnl"])[:8]

    prompt = PROMPT.format(
        days=LOOKBACK_DAYS,
        n=stats["n"], wins=stats["wins"], wr_pct=stats["wr"] * 100, pnl=stats["pnl"],
        by_cat=_fmt_breakdown(stats["by_category"]),
        by_band=_fmt_breakdown(stats["by_entry_band"]),
        by_specialty=_fmt_breakdown(stats["by_specialty"]),
        by_cluster=_fmt_breakdown(stats["by_cluster_n"]),
        sample_losses=_fmt_sample(losses),
        sample_wins=_fmt_sample(wins),
    )

    log.info(f"Calling {"DeepSeek-R1-0528-TEE / qwen3:8b"} (prompt={len(prompt)} chars)…")
    t0 = time.time()
    out = call_ollama(prompt)
    log.info(f"LLM returned in {time.time()-t0:.1f}s")

    lessons = (out or {}).get("lessons", [])
    if not lessons:
        log.warning("No lessons extracted — keeping previous file")
        return

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "lookback_days": LOOKBACK_DAYS,
        "model": "DeepSeek-R1-0528-TEE / qwen3:8b",
        "stats": stats,
        "lessons": lessons,
    }
    OUT.write_text(json.dumps(payload, indent=2))
    log.info(f"Wrote {len(lessons)} lessons → {OUT}")
    for L in lessons:
        log.info(
            f"  [{L.get('action')}={L.get('magnitude')}] "
            f"pattern={L.get('pattern')} "
            f"evidence={L.get('evidence')} "
            f"— {L.get('rationale','')}"
        )


if __name__ == "__main__":
    main()
