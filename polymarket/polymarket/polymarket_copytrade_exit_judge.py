"""
Copy-Trade Exit Judge — LLM-aware stop-loss / profit-take override.

Forced exits today (when whale hasn't sold) use static thresholds:
  STOP_LOSS_THRESHOLD=0.50   — sell at 50% drawdown
  PROFIT_TAKE_THRESHOLD=0.80 — sell at 80¢ face

This module consults a local Ollama LLM to refine the decision per position:
  - Whale's profile (typical hold style, primary specialty)
  - Time to resolution remaining
  - Time we've held
  - Market title + recent price drift
  - Lessons accumulated (copy_lessons.json)

Returns: {"action": "hold|cut|take", "rationale": str}
  hold = don't act this cycle (give whale time / let it ride)
  cut  = sell now (stop-loss)
  take = sell now (profit-take)

SAFETY CONTRACT:
  - LLM can DELAY a static threshold action by ONE cycle (15-30s) — caller
    enforces this via `consult_count` arg. Two consecutive holds = forced act.
  - If LLM call fails / times out, return action=mode (default to static rule).
  - 30s response cache per (token_id, mode) to avoid duplicate calls.

Latency budget: ~1-3s (qwen3:8b). Stop-loss loop is 15s, profit-take 30s.
"""
from __future__ import annotations
import json, time, os, logging
from pathlib import Path
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
LESSONS_PATH = ROOT / "data" / "copy_lessons.json"
PROFILES_PATH = ROOT / "data" / "wallet_profiles.json"

TIMEOUT = int(os.environ.get("EXIT_JUDGE_TIMEOUT", "8"))
CACHE_TTL = int(os.environ.get("EXIT_JUDGE_CACHE_TTL", "30"))
ENABLED = os.environ.get("EXIT_JUDGE_ENABLED", "1") not in ("0", "false", "no", "")

log = logging.getLogger("exit_judge")

# Cache: (token_id, mode) -> (expiry_ts, decision_dict)
_cache: dict[tuple[str, str], tuple[float, dict]] = {}


PROMPT_TMPL = """You are an exit-timing judge for a Polymarket copy-trade bot.

Position has hit its STATIC threshold ({mode}) — but you decide whether to ACT or HOLD one cycle.

POSITION:
  market: "{title}"
  category: {category}
  direction: {direction}
  entry_price: {entry_price:.3f}
  current_bid: {current_bid:.3f}  ({pct_of_entry:.0%} of entry)
  shares: {shares:.1f}
  position_value: ${pos_value:.2f}
  unrealized_pnl: ${unrealized:+.2f}

TIMING:
  held_minutes: {held_min:.1f}
  minutes_to_resolution: {ttr_min:.1f}

WHALE (the source we copied):
  name: {whale_name}
  profile_primary: {whale_primary}
  profile_style: {whale_style}
  trajectory: {whale_traj}
  thesis_for_this_bucket: {thesis_mult}    # whale's mult for {category}_{entry_band}; >1 = strong, 0 = veto
  whale_sold_position: {whale_exited}      # if true, whale already sold; we should mirror

LESSONS (recent):
{lessons_summary}

TASK: choose ACTION = "act" (proceed with {mode}) OR "hold" (skip this cycle).

Guidance:
- If whale already sold: ALWAYS act (we mirror).
- Profit-take ({mode}=take):
    HOLD if: ttr_min > 30 AND whale's thesis is strong AND price still climbing
    ACT  if: ttr_min < 10, OR price stalled, OR thesis weak
- Stop-loss ({mode}=cut):
    HOLD if: ttr_min > 30 AND held_minutes < 5 AND price dropped ≤55% (early panic)
    ACT  if: ttr_min < 10, OR price < 40% of entry, OR whale style says "fast scalper" (don't bag-hold)

Output STRICT JSON, no prose:
{{
  "action":  "act|hold",
  "rationale": "<<=80 chars>"
}}"""


def _load_lessons_summary() -> str:
    try:
        if not LESSONS_PATH.exists():
            return "  (none)"
        d = json.load(LESSONS_PATH.open())
        out = []
        for L in (d.get("lessons") or [])[:5]:
            out.append(
                f"  - {L.get('action')}={L.get('magnitude')} pat={L.get('pattern')} "
                f"({L.get('rationale','')})"
            )
        return "\n".join(out) or "  (empty)"
    except Exception:
        return "  (error)"


def _load_whale(addr: str) -> dict:
    try:
        if not PROFILES_PATH.exists():
            return {}
        return (json.load(PROFILES_PATH.open()).get(addr.lower()) or {}).get("tag") or {}
    except Exception:
        return {}


def _entry_band(p: float) -> str:
    if p < 0.30: return "lt30"
    if p < 0.40: return "30_40"
    if p < 0.50: return "40_50"
    if p < 0.60: return "50_60"
    if p < 0.70: return "60_70"
    return "gte70"


def _call_ollama(prompt: str) -> dict | None:
    return call_llm(role="fast", prompt=prompt, timeout=TIMEOUT)



def consult(
    *,
    mode: str,                        # "cut" or "take"
    token_id: str,
    title: str,
    category: str,
    direction: str,
    entry_price: float,
    current_bid: float,
    shares: float,
    held_secs: float,
    ttr_secs: float,
    whale_addr: str,
    whale_name: str = "",
    whale_exited: bool = False,
    consult_count: int = 0,
) -> dict:
    """Returns {"action": "act"|"hold", "rationale": str}.

    SAFETY: caller MUST track consecutive holds. Default is "act" if disabled
    or LLM unavailable, preserving current static behavior.
    """
    default = {"action": "act", "rationale": "static_default"}

    if not ENABLED:
        return default
    if whale_exited:
        return {"action": "act", "rationale": "whale_already_sold"}
    if consult_count >= 1:
        # Already held one cycle on LLM advice; force action now.
        return {"action": "act", "rationale": "consult_count_exhausted"}
    if mode not in ("cut", "take"):
        return default

    cache_key = (token_id, mode)
    now = time.time()
    cached = _cache.get(cache_key)
    if cached and cached[0] > now:
        return cached[1]

    try:
        whale = _load_whale(whale_addr) if whale_addr else {}
        eb = _entry_band(entry_price)
        thesis_mult = (whale.get("mult_by_condition") or {}).get(
            f"{category}_{eb}",
            (whale.get("mult_by_condition") or {}).get("default", 1.0),
        )
        pos_value = current_bid * shares
        cost_basis = entry_price * shares
        unrealized = pos_value - cost_basis

        prompt = PROMPT_TMPL.format(
            mode=mode,
            title=(title or "?")[:80],
            category=category or "other",
            direction=direction or "?",
            entry_price=float(entry_price or 0),
            current_bid=float(current_bid or 0),
            pct_of_entry=(current_bid / entry_price) if entry_price else 0,
            shares=float(shares or 0),
            pos_value=pos_value,
            unrealized=unrealized,
            held_min=max(held_secs, 0) / 60,
            ttr_min=max(ttr_secs, 0) / 60,
            entry_band=eb,
            whale_name=whale_name or whale_addr[:12],
            whale_primary=whale.get("primary", "?"),
            whale_style=whale.get("style", "?"),
            whale_traj=whale.get("trajectory", "?"),
            thesis_mult=thesis_mult,
            whale_exited=str(bool(whale_exited)).lower(),
            lessons_summary=_load_lessons_summary(),
        )

        out = _call_ollama(prompt)
        if not out or "action" not in out:
            return default
        action = out.get("action", "act")
        if action not in ("act", "hold"):
            action = "act"
        decision = {"action": action, "rationale": out.get("rationale", "")[:120]}
    except Exception as e:
        log.debug(f"consult error: {e}")
        return default

    _cache[cache_key] = (now + CACHE_TTL, decision)
    return decision
