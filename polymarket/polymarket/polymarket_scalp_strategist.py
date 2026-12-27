"""
polymarket_scalp_strategist.py — LLM strategist (slow reasoning layer).

The fast brain (polymarket_plan) scores each trade in microseconds — it can't
use an LLM (20s cadence × 40 markets). But a local ollama model IS useful one
level up: hourly, it reviews how the brain's decisions PLAYED OUT and proposes
concrete tuning. Reasoning over aggregates is the LLM's strength; per-trade math
is not.

Pipeline:
  1. Aggregate recent resolved trades + plans into compact, honest stats
     (by category, exit reason, conviction bucket, on-chain-flow agreement).
  2. Ask qwen3 (local) to diagnose what's working/broken and propose SPECIFIC,
     conservative param changes (conviction weights, MIN_CONVICTION, category
     set, TP/SL) — grounded in the stats, no individual-trade hallucination.
  3. Output a structured review → data/scalp_strategy_review.json (advisory;
     shown on dashboard). NOT auto-applied — stats are thin; human/validated
     apply only, like the main bot's analyzer.

CLI:
    python3 -m agents.polymarket.polymarket_scalp_strategist [--model qwen3:8b]
"""

from __future__ import annotations

import argparse
import collections
import json
import logging
import time
from pathlib import Path

log = logging.getLogger("scalp_strategist")
DATA = Path(__file__).parent / "data"
TRADES = DATA / "scalp_trades.jsonl"
PLANS = DATA / "scalp_plans.jsonl"
REVIEW = DATA / "scalp_strategy_review.json"
OLLAMA_URL = "http://localhost:11434/api/generate"
DEFAULT_MODEL = "qwen3:8b"


def _read_jsonl(p: Path, limit: int = 5000) -> list[dict]:
    if not p.exists():
        return []
    out = []
    for ln in p.read_text().splitlines()[-limit:]:
        try:
            out.append(json.loads(ln))
        except Exception:
            continue
    return out


def _db():
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    return db


def gather_stats() -> dict:
    """Compact, honest aggregates of recent brain performance (from DB)."""
    db = _db()
    tr = db.trades()
    plans = db.plans(5000)

    def agg(rows, keyfn):
        d = collections.defaultdict(lambda: [0, 0, 0.0])
        for r in rows:
            k = keyfn(r)
            d[k][0] += 1
            d[k][1] += 1 if (r.get("pnl", 0) or 0) > 0 else 0
            d[k][2] += r.get("pnl", 0) or 0
        return {k: {"n": n, "wr": round(w / n, 3) if n else 0,
                    "pnl": round(p, 2), "mean": round(p / n, 4) if n else 0}
                for k, (n, w, p) in d.items()}

    # conviction bucket
    def conv_bucket(r):
        c = r.get("conviction")
        if c is None:
            return "none"
        return "lo<0.6" if c < 0.6 else ("mid0.6-0.7" if c < 0.7 else "hi>=0.7")

    # on-chain flow agreement (where present)
    def flow_agree(r):
        cf = r.get("chain_flow")
        if cf is None:
            return "no_flow"
        up = cf > 0
        d = r.get("direction")
        return "agree" if ((up and d == "UP") or (not up and d == "DOWN")) else "against"

    n = len(tr)
    wins = sum(1 for r in tr if (r.get("pnl", 0) or 0) > 0)
    pnl = sum(r.get("pnl", 0) or 0 for r in tr)
    plan_dec = collections.Counter(p.get("decision") for p in plans)

    return {
        "n_trades": n,
        "overall": {"wr": round(wins / n, 3) if n else 0,
                    "total_pnl": round(pnl, 2),
                    "mean_pnl": round(pnl / n, 4) if n else 0},
        "by_category": agg(tr, lambda r: r.get("category", "?")),
        "by_exit": agg(tr, lambda r: r.get("exit_reason", "?")),
        "by_conviction": agg(tr, conv_bucket),
        "by_chain_flow": agg(tr, flow_agree),
        "plan_decisions": dict(plan_dec),
        "current_params": {
            "MIN_CONVICTION": 0.50, "MOM_K": 2,
            "SCALP_TP": 0.05, "SCALP_SL": 0.03,
            "MOMENTUM_CATEGORIES": ["esports", "tweet"],
            "OF_VETO": 20.0,
        },
    }


def _build_prompt(stats: dict) -> str:
    return f"""You are a quantitative trading strategist reviewing a momentum scalp bot on Polymarket.

The bot trades 2-tick momentum on short-horizon markets, exits on +5c TP / -3c SL / time-stop.
A rule-based "brain" scores conviction (0-1) per trade and enters only if >= MIN_CONVICTION.
Each trade's PnL is in dollars (size $10). WR < 50% is fine if mean PnL > 0 (asymmetric TP/SL).

Performance stats (recent live paper trades):
{json.dumps(stats, indent=2)}

Analyze and respond in STRICT JSON only (no prose outside JSON):
{{
  "diagnosis": "2-3 sentences: what is working, what is losing money",
  "keep": ["things clearly working - cite the stat"],
  "fix": ["specific problems - cite the stat"],
  "param_suggestions": [
    {{"param": "MIN_CONVICTION", "from": 0.50, "to": 0.55, "reason": "...", "confidence": "low|med|high"}}
  ],
  "caution": "what in this data is too thin/noisy to act on"
}}

Be conservative: small sample => low confidence. Only suggest a change if a stat clearly supports it. Prefer fewer, higher-confidence suggestions."""


def _call_ollama(prompt: str, model: str, timeout: int = 300) -> str:
    import urllib.request
    payload = {"model": model, "prompt": prompt, "stream": False,
               "think": False,
               "options": {"temperature": 0.2, "top_p": 0.9, "num_predict": 1200}}
    req = urllib.request.Request(
        OLLAMA_URL, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode()).get("response", "").strip()


def _extract_json(text: str) -> dict | None:
    i, j = text.find("{"), text.rfind("}")
    if i == -1 or j == -1:
        return None
    try:
        return json.loads(text[i:j + 1])
    except Exception:
        return None


def review(model: str = DEFAULT_MODEL) -> dict:
    stats = gather_stats()
    if stats["n_trades"] < 20:
        out = {"ts": int(time.time()), "status": "insufficient_data",
               "n_trades": stats["n_trades"], "stats": stats}
        _db().set_state("strategy_review", out)
        return out
    try:
        raw = _call_ollama(_build_prompt(stats), model)
        parsed = _extract_json(raw)
    except Exception as e:
        out = {"ts": int(time.time()), "status": "ollama_error",
               "error": str(e)[:200], "stats": stats}
        _db().set_state("strategy_review", out)
        return out
    out = {"ts": int(time.time()), "status": "ok", "model": model,
           "review": parsed, "raw": None if parsed else raw[:2000],
           "stats": stats}
    _db().set_state("strategy_review", out)
    log.info("strategy review written (%d trades)", stats["n_trades"])
    return out


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default=DEFAULT_MODEL)
    a = ap.parse_args()
    r = review(a.model)
    print(json.dumps(r.get("review") or r, indent=2)[:2500])


if __name__ == "__main__":
    main()
