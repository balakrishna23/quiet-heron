"""
Regime Detector — global risk multiplier for the bot.

Reads recent W/L distribution + market activity. LLM outputs a global
risk_mult [0.5, 1.2] applied to every signal's final size.

  1.2 = strong tailwind, lean in
  1.0 = normal
  0.7 = choppy, dim everything
  0.5 = blow-out regime, max defensive

Output: data/global_regime.json. Main agent reads at signal time.

Schedule: daily 5am via launchd.
"""
from __future__ import annotations
import json, time, os, logging
from datetime import datetime, timezone
from pathlib import Path

import polymarket_copytrade_memory as mem
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "global_regime.json"
SHORT_DAYS = int(os.environ.get("REGIME_SHORT_DAYS", "3"))
LONG_DAYS = int(os.environ.get("REGIME_LONG_DAYS", "14"))
TIMEOUT = int(os.environ.get("REGIME_TIMEOUT", "300"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s %(message)s")
log = logging.getLogger("regime")


PROMPT = """You set the global risk multiplier for a Polymarket copy-trade bot.

SHORT (last {short}d):
  n={short_n}, wr={short_wr:.0%}, pnl=${short_pnl:+.2f}

LONG (last {long}d):
  n={long_n}, wr={long_wr:.0%}, pnl=${long_pnl:+.2f}

Recent breakdown by category (short window):
{by_cat}

TASK: choose risk_mult in [0.5, 1.2]:
  1.2 = clear tailwind (short_wr ≥ 65% AND short_pnl > $5)
  1.0 = neutral (short matches long ± noise)
  0.7 = choppy (short_wr < 45% OR short_pnl < -$5)
  0.5 = severe drawdown (short_wr < 35% AND short_pnl < -$10)

Output STRICT JSON, no prose:
{{
  "risk_mult": 0.5-1.2,
  "regime": "tailwind|neutral|choppy|drawdown",
  "rationale": "<<=120 chars>"
}}"""


def _call_ollama(prompt: str) -> dict | None:
    return call_llm(role="batch", prompt=prompt, timeout=TIMEOUT)



def main():
    short = mem.aggregate_stats(mem.fetch_resolved_trades(time.time() - SHORT_DAYS * 86400))
    long_ = mem.aggregate_stats(mem.fetch_resolved_trades(time.time() - LONG_DAYS * 86400))
    if short.get("n", 0) < 5:
        log.warning("Not enough recent trades — default neutral")
        payload = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "risk_mult": 1.0, "regime": "neutral",
            "rationale": "insufficient_data",
        }
        OUT.write_text(json.dumps(payload, indent=2))
        return

    by_cat = "\n".join(
        f"  {k}: n={v['n']} wr={v['w']/max(v['n'],1)*100:.0f}% pnl=${v['pnl']:+.2f}"
        for k, v in short.get("by_category", {}).items()
    )
    prompt = PROMPT.format(
        short=SHORT_DAYS, long=LONG_DAYS,
        short_n=short["n"], short_wr=short["wr"], short_pnl=short["pnl"],
        long_n=long_.get("n",0), long_wr=long_.get("wr",0), long_pnl=long_.get("pnl",0),
        by_cat=by_cat or "  (none)",
    )
    log.info(f"Calling {"Qwen3-235B-TEE / qwen3:8b"}…")
    t0 = time.time()
    out = _call_ollama(prompt)
    log.info(f"LLM returned in {time.time()-t0:.1f}s")
    if not out:
        log.warning("Empty response"); return

    try:
        rm = max(0.5, min(1.2, float(out.get("risk_mult", 1.0))))
    except Exception:
        rm = 1.0
    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "model": "Qwen3-235B-TEE / qwen3:8b",
        "risk_mult": rm,
        "regime": out.get("regime", "neutral"),
        "rationale": (out.get("rationale", "") or "")[:200],
        "stats": {"short": {"n": short["n"], "wr": short["wr"], "pnl": short["pnl"]},
                  "long": {"n": long_.get("n",0), "wr": long_.get("wr",0), "pnl": long_.get("pnl",0)}},
    }
    OUT.write_text(json.dumps(payload, indent=2))
    log.info(f"Regime={payload['regime']} risk_mult={rm:.2f} — {payload['rationale']}")


if __name__ == "__main__":
    main()
