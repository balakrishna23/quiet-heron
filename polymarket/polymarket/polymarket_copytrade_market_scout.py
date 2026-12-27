"""
Cross-Market Scout — pre-fetch + categorize new Polymarket listings.

Pulls recently-active markets from Polymarket gamma API. Updates the title
cache (cid_titles.json) so signal-time category lookups are instant. Then
LLM scores each market: are our top whales likely to play it? Output ranked
"watch" list to pre-warm dashboard / alerting.

Schedule: daily 6am via launchd.
"""
from __future__ import annotations
import json, time, os, logging, urllib.request
from datetime import datetime, timezone
from pathlib import Path
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
PROFILES = ROOT / "data" / "wallet_profiles.json"
TITLES_CACHE = ROOT / "data" / "cid_titles.json"
OUT = ROOT / "data" / "market_scout.json"

SCOUT_LIMIT = int(os.environ.get("SCOUT_LIMIT", "25"))
TIMEOUT = int(os.environ.get("SCOUT_TIMEOUT", "240"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s %(message)s")
log = logging.getLogger("scout")


def _gamma_recent_markets(limit: int = 80) -> list[dict]:
    """Pull recently-active open markets via Polymarket gamma API."""
    url = (f"https://gamma-api.polymarket.com/markets?active=true&closed=false"
           f"&order=startDate&ascending=false&limit={limit}")
    req = urllib.request.Request(url, headers={"User-Agent": "paisal-scout/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read())
    except Exception as e:
        log.warning(f"gamma fetch fail: {e}")
        return []


def _category(title: str) -> str:
    t = (title or "").lower()
    if "up or down" in t or "5min" in t: return "crypto-5min"
    if any(k in t for k in ("bitcoin","btc","ethereum","eth","solana","crypto")): return "crypto-other"
    if any(k in t for k in ("election","trump","biden","senate","vote","primary")): return "politics"
    if any(k in t for k in ("nfl","nba","mlb","soccer","tennis","ufc")): return "sports"
    if any(k in t for k in ("temperature","weather","rain")): return "weather"
    if any(k in t for k in ("fed ","cpi","inflation","gdp","unemployment")): return "macro"
    if any(k in t for k in ("oscar","grammy","movie","celeb")): return "pop-culture"
    return "other"


def _whale_specialties() -> dict:
    if not PROFILES.exists(): return {}
    d = json.load(PROFILES.open())
    out = {"primary": {}, "by_addr": {}}
    for addr, p in d.items():
        t = (p.get("tag") or {}) if isinstance(p.get("tag"), dict) else {}
        primary = t.get("primary")
        if primary:
            out["primary"][primary] = out["primary"].get(primary, 0) + 1
            out["by_addr"][addr[:14]] = primary
    return out


PROMPT = """You scout new Polymarket markets for a copy-trade bot.

Our watchlist whales' specialty distribution (count by primary category):
{specialties}

NEW MARKETS:
{markets}

TASK: pick top 20 markets most likely to be played by our whales (specialty match).

Output STRICT JSON, no prose:
{{
  "watch": [
    {{"cid": "<conditionId>", "score": 0-10, "category": "...", "reason": "<<=80 chars>"}}
  ]
}}

Rules:
- score 10 = strong specialty match + clear binary edge
- score 5  = adjacent (specialty exists in distribution but not dominant)
- score <5 = skip (don't include)
- Reason cites which specialty cluster matches."""


def _call_ollama(prompt: str) -> dict | None:
    return call_llm(role="tiny", prompt=prompt, timeout=TIMEOUT)



def main():
    markets = _gamma_recent_markets(SCOUT_LIMIT * 2)
    if not markets:
        log.warning("No markets fetched"); return
    log.info(f"Fetched {len(markets)} markets")

    # Update title cache
    cache = {}
    if TITLES_CACHE.exists():
        try: cache = json.load(TITLES_CACHE.open())
        except Exception: cache = {}
    new_titles = 0
    for m in markets:
        cid = m.get("conditionId") or ""
        title = m.get("question") or ""
        if cid and title and cid not in cache:
            cache[cid] = title
            new_titles += 1
    if new_titles:
        TITLES_CACHE.write_text(json.dumps(cache, indent=0))
        log.info(f"Cache: +{new_titles} titles, total {len(cache)}")

    spec = _whale_specialties()

    rows = []
    for m in markets[:SCOUT_LIMIT]:
        cid = m.get("conditionId") or ""
        title = m.get("question") or ""
        if not cid or not title:
            continue
        rows.append({
            "cid": cid[:20],
            "title": title[:120],
            "category": _category(title),
            "liquidity": round(float(m.get("liquidity") or 0), 1),
            "volume": round(float(m.get("volume") or 0), 1),
            "endDate": (m.get("endDate") or "")[:19],
        })
    if not rows:
        log.warning("No usable rows"); return

    prompt = PROMPT.format(specialties=json.dumps(spec.get("primary", {}), indent=2),
                           markets=json.dumps(rows, indent=1))
    log.info(f"Calling {"Qwen3.6-27B-TEE / qwen3:1.7b"} ({len(rows)} markets, prompt={len(prompt)}c)…")
    t0 = time.time()
    out = _call_ollama(prompt)
    log.info(f"LLM returned in {time.time()-t0:.1f}s")
    if not out:
        log.warning("Empty"); return

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "model": "Qwen3.6-27B-TEE / qwen3:1.7b",
        "n_markets_examined": len(rows),
        "watch": out.get("watch", []),
    }
    OUT.write_text(json.dumps(payload, indent=2))
    log.info(f"Wrote {len(out.get('watch',[]))} watch markets → {OUT}")
    for w in (out.get("watch", []) or [])[:10]:
        log.info(f"  score={w.get('score')} {w.get('category')} {w.get('cid','')[:14]} — {w.get('reason')}")


if __name__ == "__main__":
    main()
