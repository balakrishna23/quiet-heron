"""
polymarket_market_scanner.py — General live-market universe for the scalp engine.

The MR scalp edge is NOT crypto-specific. Backtest on 142 diverse resolved
markets (sports/crypto-strike/futures/other) via CLOB prices-history:
band=0.08 → 73.4% WR +2.05c/trade, band=0.10 → 75.2% WR. Any densely-traded
binary market overshoots and reverts. So scalp every LIQUID active market, not
just BTC/ETH/SOL updown.

Discovers top-N liquid binary markets via gamma, caches the universe to
data/scalp_universe.json with a TTL so the 20s logger/trader loops read the
cache instead of re-scanning gamma every cycle (rate-limit safety).

    get_universe()  -> cached list of {condition_id, tokens, title, asset, tf,
                       end_ts, vol24, liquidity, spread}; refreshes if stale.
    scan()          -> force a fresh scan + cache write.

CLI:
    python3 -m agents.polymarket.polymarket_market_scanner
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

try:
    from . import polymarket_feed as feed
    from .polymarket_constants import GAMMA_HOST
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_feed as feed
    from agents.polymarket.polymarket_constants import GAMMA_HOST

log = logging.getLogger("market_scanner")

UNIVERSE_PATH = Path(__file__).parent / "data" / "scalp_universe.json"
TTL_SEC = 600              # refresh universe at most every 10 min
TOP_N = 40                 # cap markets (bounds book-fetch load per loop)
MIN_VOL24 = 5000           # min 24h volume ($) — liquidity floor for real fills
MIN_LIQUIDITY = 2000       # min resting liquidity ($)
MAX_SPREAD = 0.06          # skip wide books (>6c) — fills unrealistic
MAX_HORIZON_SEC = 86400    # only markets resolving within 24h. MR validated on
                           # short-horizon markets (<2h) that OSCILLATE in-play;
                           # long-dated futures (e.g. "World Cup winner") DRIFT —
                           # exclude them, the edge doesn't hold there.
PAGE = 100                 # gamma page size


HEALTH_PATH = Path(__file__).parent / "data" / "scalp_gamma_health.json"


def _db():
    try:
        from . import polymarket_scalp_db as _d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as _d
    return _d


def _gamma_ok() -> bool:
    """Circuit breaker: one cheap gamma probe; on failure, trip for
    GAMMA_COOLDOWN so the loops skip discovery instead of retry-storming."""
    try:
        h = _db().get_state("gamma_health")
        if h and (time.time() - h.get("fail_ts", 0)) < GAMMA_COOLDOWN:
            return False                     # tripped — still cooling down
    except Exception:
        pass
    ok = bool(feed._get_json(f"{GAMMA_HOST}/markets", params={"limit": 1},
                             timeout=4.0))
    if not ok:
        try:
            _db().set_state("gamma_health", {"fail_ts": int(time.time())})
        except Exception:
            pass
    return ok


def _title_to_asset(q: str) -> str:
    """Short label for the dashboard/logs from a market question."""
    q = (q or "").strip()
    return (q[:24] + "…") if len(q) > 25 else (q or "mkt")


def categorize(title: str) -> str:
    """Classify a market by type. Momentum edge (1969-trade live audit) is
    strong in event-driven in-play markets, weak/negative elsewhere:
      esports +0.239/trade, tweet +0.227  (net-positive after spread)
      crypto  +0.082, sports −0.030, other +0.043  (net-negative after spread)
    """
    a = (title or "").lower()
    if any(w in a for w in ("lol", "dota", "counter-strike", "cs2", " cs ",
                            "bo3", "bo5", "esports", "valorant", "league of",
                            "game ", "- game", "map ")):
        return "esports"
    if "elon" in a or "tweet" in a:
        return "tweet"
    if any(w in a for w in ("up or down", "bitcoin", "btc", "ethereum", "eth",
                            "solana", "price of", "above", "below", "$")):
        return "crypto"
    if any(w in a for w in ("vs.", " vs ", "o/u", "spread:", "handicap",
                            "moneyline", "total:")):
        return "sports"
    return "other"


# Momentum-tradeable categories (net-positive after spread). Others logged but
# not traded by the momentum scalper.
MOMENTUM_CATEGORIES = {"esports", "tweet"}


def scan() -> list[dict]:
    """Fresh scan of liquid active binary markets; writes the cache."""
    out = []
    seen = set()
    # gamma paginates; pull a few pages ordered by 24h volume desc
    for offset in (0, PAGE, 2 * PAGE):
        rows = feed._get_json(
            f"{GAMMA_HOST}/markets",
            params={"active": "true", "closed": "false",
                    "order": "volume24hr", "ascending": "false",
                    "limit": PAGE, "offset": offset},
            timeout=6.0,
        )
        if not rows:
            break
        for m in rows:
            cid = m.get("conditionId") or m.get("condition_id")
            if not cid or cid in seen:
                continue
            try:
                toks = json.loads(m.get("clobTokenIds") or "[]")
            except Exception:
                toks = []
            if len(toks) != 2:        # binary only
                continue
            vol = float(m.get("volume24hr") or 0)
            liq = float(m.get("liquidity") or 0)
            try:
                spread = float(m.get("spread") or 0)
            except Exception:
                spread = 0
            if vol < MIN_VOL24 or liq < MIN_LIQUIDITY:
                continue
            if spread and spread > MAX_SPREAD:
                continue
            end_ts = None
            ed = m.get("endDate") or m.get("end_date_iso")
            if ed:
                try:
                    from datetime import datetime
                    end_ts = int(datetime.fromisoformat(
                        ed.replace("Z", "+00:00")).timestamp())
                except Exception:
                    end_ts = None
            # short-horizon only: must resolve within MAX_HORIZON_SEC (in-play
            # oscillation regime). Drop unknown/long-dated end_ts.
            if end_ts is None or not (0 < (end_ts - time.time()) <= MAX_HORIZON_SEC):
                continue
            seen.add(cid)
            out.append({
                "condition_id": cid, "tokens": toks,
                "title": m.get("question", ""),
                "asset": _title_to_asset(m.get("question", "")),
                "tf": "mkt", "end_ts": end_ts,
                "vol24": round(vol), "liquidity": round(liq),
                "spread": spread,
                "category": categorize(m.get("question", "")),
            })
        time.sleep(0.4)               # gentle: avoid 429 across pages
    out.sort(key=lambda x: -x["vol24"])
    out = out[:TOP_N]
    # NEVER overwrite cache with empty (gamma down) — that poisons the fallback.
    if not out:
        raise RuntimeError("scan empty (gamma down?) — preserving cache")
    _db().set_state("universe", {"ts": int(time.time()), "markets": out})
    log.info("scanned universe: %d liquid markets", len(out))
    return out


def _stale_universe() -> list[dict]:
    try:
        return (_db().get_state("universe") or {}).get("markets", []) or []
    except Exception:
        return []


def get_universe(max_age: int = TTL_SEC) -> list[dict]:
    """Cached universe; rescans only if cache stale/empty. Serves stale on
    scan failure (gamma down). Empty cache is treated as a miss, not a hit."""
    try:
        d = _db().get_state("universe")
        if d:
            if d.get("markets") and (time.time() - d.get("ts", 0)) < max_age:
                return d["markets"]            # fresh + non-empty
    except Exception:
        pass
    try:
        return scan()
    except Exception as e:
        log.warning("scan failed: %s — serving stale", e)
        return _stale_universe()


MARKETS_CACHE = Path(__file__).parent / "data" / "scalp_markets_cache.json"
MARKETS_TTL = 90          # combined-list cache: windows roll every 15min, so
                          # re-discovering every 20s just hammers a slow gamma.
GAMMA_COOLDOWN = 180      # after a failed refresh, serve stale + skip gamma this long


def all_scalp_markets(updown_assets: list[str] | None = None,
                      timeframes: list[str] | None = None,
                      max_age: int = MARKETS_TTL) -> list[dict]:
    """Combined scalp universe: crypto updown + general liquid markets, deduped.
    File-cached (TTL) so logger + trader don't re-hit a slow gamma every 20s
    loop (was causing connect-timeout retry storms). Refreshes when stale."""
    cached = None
    try:
        cached = _db().get_state("markets_cache")
        if cached:
            if (time.time() - cached.get("ts", 0)) < max_age and cached.get("markets"):
                return cached["markets"]            # fresh
            # circuit-breaker: if a recent refresh failed (gamma down), serve
            # stale cache + skip gamma for GAMMA_COOLDOWN to stop retry storms.
            if (cached.get("markets") and
                    (time.time() - cached.get("fail_ts", 0)) < GAMMA_COOLDOWN):
                return cached["markets"]
    except Exception:
        pass
    # gamma circuit breaker: if down, skip discovery (no storm), serve stale
    if not _gamma_ok():
        stale = (cached or {}).get("markets") or _stale_universe()
        if stale:
            log.warning("gamma down (breaker) — serving %d stale markets", len(stale))
        return stale
    try:
        from .polymarket_constants import SCALP_ASSETS, TIMEFRAMES
    except ImportError:
        from agents.polymarket.polymarket_constants import SCALP_ASSETS, TIMEFRAMES
    ua = updown_assets or SCALP_ASSETS
    tfs = timeframes or TIMEFRAMES
    out = []
    seen = set()
    try:
        for m in (feed.discover_markets(ua, tfs) or []):
            cid = m.get("condition_id")
            if cid and cid not in seen:
                seen.add(cid)
                out.append(m)
    except Exception as e:
        log.warning("updown discover failed: %s", e)
    for m in get_universe():
        cid = m.get("condition_id")
        if cid and cid not in seen:
            seen.add(cid)
            out.append(m)
    if out:
        try:
            _db().set_state("markets_cache", {"ts": int(time.time()), "markets": out})
        except Exception:
            pass
        return out
    # rebuild empty (gamma down): mark failure + serve stale cache if we have one
    if cached and cached.get("markets"):
        try:
            cached["fail_ts"] = int(time.time())
            _db().set_state("markets_cache", cached)
        except Exception:
            pass
        log.warning("discovery empty (gamma down?) — serving %d stale markets",
                    len(cached["markets"]))
        return cached["markets"]
    return out


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    u = scan()
    print(f"{len(u)} liquid markets")
    for m in u[:20]:
        print(f"  vol24={m['vol24']:>9} liq={m['liquidity']:>7} "
              f"sp={m['spread']} | {m['title'][:50]}")


if __name__ == "__main__":
    main()
