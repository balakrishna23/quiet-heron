"""
Position-Correlation Check — semantic dedup of new signals vs current holdings.

Problem: MAX_MARKET_PCT caps single-CID exposure but cross-market event risk
is invisible. Holding "Trump wins" + new signal "Trump wins Iowa" = duplicate
event risk.

Returns a multiplier in [0.0, 1.0]:
  1.0  = no semantic overlap with holdings; full size
  0.5  = adjacent event (boost holdings, accept smaller add)
  0.0  = pure duplicate / opposing same-event = veto

LLM-driven (Ollama qwen3:8b). Cached per (holdings_set, new_cid) for 60s.
Latency budget: trade-time path; ~1s typical, falls back to 1.0 on timeout.
"""
from __future__ import annotations
import json, time, os, logging, hashlib
from polymarket_copytrade_llm_client import call_llm

TIMEOUT = int(os.environ.get("CORRELATION_TIMEOUT", "5"))
CACHE_TTL = int(os.environ.get("CORRELATION_CACHE_TTL", "60"))
ENABLED = os.environ.get("CORRELATION_ENABLED", "1") not in ("0", "false", "no", "")

log = logging.getLogger("correlation")

_cache: dict[str, tuple[float, dict]] = {}


PROMPT = """You evaluate semantic correlation between a NEW Polymarket trade signal and our CURRENT HOLDINGS.

NEW SIGNAL:
  market: "{new_title}"
  direction: {new_direction}

HOLDINGS:
{holdings_list}

TASK: detect if the NEW signal duplicates or contradicts an event already represented in holdings.

Categories:
- INDEPENDENT: different events; no semantic overlap → mult=1.0
- ADJACENT:    same broader event but different sub-question (e.g. "Trump wins" + "Trump wins Iowa") → mult=0.5
- DUPLICATE:   same event same direction (different markets phrased similarly) → mult=0.2
- CONFLICT:    same event opposing direction (one of holdings must be wrong) → mult=0.0 (veto)

Output STRICT JSON, no prose:
{{
  "category": "independent|adjacent|duplicate|conflict",
  "mult": 0.0-1.0,
  "match_holding": "<title of conflicting holding, or empty>",
  "rationale": "<<=80 chars>"
}}"""


def _key(new_title: str, holdings_titles: list[str]) -> str:
    h = hashlib.md5()
    h.update(new_title.encode("utf-8", "ignore"))
    for t in sorted(holdings_titles):
        h.update(b"|")
        h.update(t.encode("utf-8", "ignore"))
    return h.hexdigest()


def _call_ollama(prompt: str) -> dict | None:
    return call_llm(role="fast", prompt=prompt, timeout=TIMEOUT)



def check(new_title: str, new_direction: str, holdings: list[dict]) -> dict:
    """holdings = [{title, direction}, ...].
    Returns {"mult": 0.0-1.0, "category": str, "rationale": str, "match": str}.
    Defaults to mult=1.0 (no impact) on unavailable / disabled / no-holdings."""
    default = {"mult": 1.0, "category": "independent", "rationale": "no_holdings", "match": ""}
    if not ENABLED or not holdings or not new_title:
        return default

    titles = [h.get("title", "") for h in holdings if h.get("title")]
    if not titles:
        return default

    key = _key(new_title, titles)
    now = time.time()
    cached = _cache.get(key)
    if cached and cached[0] > now:
        return cached[1]

    holdings_str = "\n".join(
        f"  - \"{(h.get('title') or '')[:80]}\" [{h.get('direction','?')}]"
        for h in holdings[:8]
    )
    prompt = PROMPT.format(
        new_title=(new_title or "")[:120],
        new_direction=new_direction or "?",
        holdings_list=holdings_str,
    )
    out = _call_ollama(prompt)
    if not out:
        return default

    try:
        mult = max(0.0, min(1.0, float(out.get("mult", 1.0))))
    except Exception:
        mult = 1.0
    decision = {
        "mult": mult,
        "category": out.get("category", "independent"),
        "rationale": (out.get("rationale", "") or "")[:120],
        "match": (out.get("match_holding", "") or "")[:80],
    }
    _cache[key] = (now + CACHE_TTL, decision)
    return decision
