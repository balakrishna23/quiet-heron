"""
feed.py — Market data ingestion.

Sources:
    - Binance public API (klines, book depth, funding rate)
    - Polymarket Gamma API (markets, resolutions)
    - Polymarket CLOB v2 (orderbook)

All fetches: 3s timeout, 30s in-memory cache, return None on error.
NO retries beyond the shared HTTP session adapter — caller decides.
"""

from __future__ import annotations

import time
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .polymarket_constants import BINANCE_HOST, GAMMA_HOST, CLOB_HOST  # noqa: F401

# Bypass ISP DNS-blocking of Polymarket (resolve *.polymarket.com via Cloudflare
# DoH instead of the poisoned ISP resolver). No-op where DNS isn't hijacked.
try:
    from . import polymarket_dns
    polymarket_dns.install()
except Exception as _e:  # never let DNS-bypass break the feed
    pass

_SESSION = requests.Session()
_SESSION.headers.update({"User-Agent": "polymarket/1.0"})
_adapter = HTTPAdapter(
    pool_connections=6, pool_maxsize=10,
    max_retries=Retry(total=2, backoff_factor=0.3,
                      status_forcelist=[500, 502, 503, 504]),
)
_SESSION.mount("https://", _adapter)

# ─────────────────────────────────────────────────────────────────────────────
# Cache
# ─────────────────────────────────────────────────────────────────────────────
_CACHE: dict[str, tuple[float, Any]] = {}
_CACHE_TTL = 30.0


def _cache_get(key: str) -> Any:
    hit = _CACHE.get(key)
    if not hit:
        return None
    ts, val = hit
    if time.time() - ts > _CACHE_TTL:
        _CACHE.pop(key, None)
        return None
    return val


def _cache_set(key: str, val: Any) -> None:
    _CACHE[key] = (time.time(), val)


def _get_json(url: str, params: dict | None = None, timeout: float = 3.0) -> Any:
    try:
        r = _SESSION.get(url, params=params, timeout=timeout)
        if r.status_code != 200:
            return None
        return r.json()
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Binance
# ─────────────────────────────────────────────────────────────────────────────
def fetch_binance_klines_until(symbol: str, tf: str, end_ts_ms: int,
                               limit: int = 200) -> list[dict] | None:
    """Fetch klines ending at (or before) end_ts_ms.
    Used for historical feature reconstruction at past decision points.
    No cache — each timestamp is unique."""
    data = _get_json(
        f"{BINANCE_HOST}/fapi/v1/klines",
        params={"symbol": symbol, "interval": tf, "limit": limit,
                "endTime": int(end_ts_ms)},
        timeout=10.0,
    )
    if not data:
        return None
    return [
        {
            "open_time": int(k[0]),
            "open": float(k[1]),
            "high": float(k[2]),
            "low": float(k[3]),
            "close": float(k[4]),
            "volume": float(k[5]),
            "close_time": int(k[6]),
            "taker_buy_volume": float(k[9]),
        }
        for k in data
    ]


def fetch_binance_klines(symbol: str, tf: str, limit: int = 200) -> list[dict] | None:
    """Returns list of {open_time, open, high, low, close, volume, close_time}."""
    key = f"klines:{symbol}:{tf}:{limit}"
    cached = _cache_get(key)
    if cached:
        return cached
    data = _get_json(
        f"{BINANCE_HOST}/fapi/v1/klines",
        params={"symbol": symbol, "interval": tf, "limit": limit},
    )
    if not data:
        return None
    out = [
        {
            "open_time": int(k[0]),
            "open": float(k[1]),
            "high": float(k[2]),
            "low": float(k[3]),
            "close": float(k[4]),
            "volume": float(k[5]),
            "close_time": int(k[6]),
            "taker_buy_volume": float(k[9]),
        }
        for k in data
    ]
    _cache_set(key, out)
    return out


def fetch_binance_book(symbol: str, depth: int = 50) -> dict | None:
    """Returns {bids: [[p,q]...], asks: [[p,q]...]} from Binance futures L2."""
    key = f"book:{symbol}:{depth}"
    cached = _cache_get(key)
    if cached:
        return cached
    data = _get_json(
        f"{BINANCE_HOST}/fapi/v1/depth",
        params={"symbol": symbol, "limit": depth},
    )
    if not data:
        return None
    out = {
        "bids": [[float(p), float(q)] for p, q in data.get("bids", [])],
        "asks": [[float(p), float(q)] for p, q in data.get("asks", [])],
    }
    _cache_set(key, out)
    return out


def fetch_funding_rate(symbol: str) -> float | None:
    """Latest funding rate (last paid). Returns float or None."""
    key = f"funding:{symbol}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    data = _get_json(
        f"{BINANCE_HOST}/fapi/v1/premiumIndex",
        params={"symbol": symbol},
    )
    if not data:
        return None
    try:
        rate = float(data.get("lastFundingRate", 0.0))
        _cache_set(key, rate)
        return rate
    except Exception:
        return None


def fetch_funding_history(symbol: str, limit: int = 12) -> list[float] | None:
    """Last N funding rates (chronological). Used to compute funding momentum.
    Default 12 = ~3 funding cycles (8h each)."""
    key = f"funding_hist:{symbol}:{limit}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    data = _get_json(
        f"{BINANCE_HOST}/fapi/v1/fundingRate",
        params={"symbol": symbol, "limit": limit},
    )
    if not isinstance(data, list) or not data:
        return None
    try:
        rates = [float(r.get("fundingRate", 0.0)) for r in data]
        _cache_set(key, rates)
        return rates
    except Exception:
        return None


def fetch_open_interest_hist(symbol: str, period: str = "5m",
                             limit: int = 12) -> list[float] | None:
    """Open interest time series (Binance futures stat).
    period: 5m, 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d.
    Returns OI values chronologically. Used for OI velocity."""
    key = f"oi_hist:{symbol}:{period}:{limit}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    data = _get_json(
        f"{BINANCE_HOST}/futures/data/openInterestHist",
        params={"symbol": symbol, "period": period, "limit": limit},
    )
    if not isinstance(data, list) or not data:
        return None
    try:
        ois = [float(r.get("sumOpenInterest", 0.0)) for r in data]
        _cache_set(key, ois)
        return ois
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Polymarket
# ─────────────────────────────────────────────────────────────────────────────
def fetch_polymarket_book(token_id: str) -> dict | None:
    """Polymarket CLOB v2 orderbook for token_id. Returns {bids,asks} or None."""
    key = f"poly_book:{token_id}"
    cached = _cache_get(key)
    if cached:
        return cached
    data = _get_json(
        f"{CLOB_HOST}/book",
        params={"token_id": token_id},
    )
    if not data:
        return None
    # Polymarket CLOB returns bids ascending (worst first), asks descending (worst first).
    # Normalize to standard L2 convention: bids descending, asks ascending.
    raw_bids = [[float(b.get("price", 0)), float(b.get("size", 0))]
                for b in data.get("bids", [])]
    raw_asks = [[float(a.get("price", 0)), float(a.get("size", 0))]
                for a in data.get("asks", [])]
    out = {
        "bids": sorted(raw_bids, key=lambda x: -x[0]),  # highest bid first
        "asks": sorted(raw_asks, key=lambda x: x[0]),   # lowest ask first
    }
    _cache_set(key, out)
    return out


def fetch_polymarket_price(token_id: str) -> float | None:
    """Mid price for a Polymarket token."""
    book = fetch_polymarket_book(token_id)
    if not book:
        return None
    bid = book["bids"][0][0] if book["bids"] else None
    ask = book["asks"][0][0] if book["asks"] else None
    if bid and ask:
        return (bid + ask) / 2
    return bid or ask


def _parse_iso_ts(s: str | None) -> int:
    if not s:
        return 0
    try:
        from datetime import datetime
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    except Exception:
        return 0


# ─────────────────────────────────────────────────────────────────────────────
# Market discovery (used by main.run_once)
# ─────────────────────────────────────────────────────────────────────────────
def discover_markets(assets: list[str], timeframes: list[str]) -> list[dict]:
    """Discover live Polymarket up/down markets via /events?slug=ASSET-updown-TF-TS.
    PM slugs are timestamp-keyed; need to construct exact slug per window."""
    from datetime import datetime, timezone, timedelta
    from .polymarket_constants import TF_SECONDS
    out = []
    now_utc = datetime.now(timezone.utc)
    tf_minutes = {tf: TF_SECONDS[tf] // 60 for tf in TF_SECONDS}
    for asset in assets:
        slug_prefix = f"{asset.lower()}-updown"
        for tf in timeframes:
            mins = tf_minutes.get(tf)
            if not mins:
                continue
            # Next window boundary
            if tf == "1h":
                window1 = now_utc.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
            else:
                remainder = now_utc.minute % mins
                add_mins = (mins - remainder) if remainder != 0 else mins
                window1 = now_utc.replace(second=0, microsecond=0) + timedelta(minutes=add_mins)
            secs_left = (window1 - now_utc).total_seconds()
            window_total = mins * 60
            # Skip if too late (>70% elapsed)
            if secs_left < window_total * 0.30:
                continue
            # PM slug uses resolution timestamp = window1
            slug = f"{slug_prefix}-{tf}-{int(window1.timestamp())}"
            events = _get_json(f"{GAMMA_HOST}/events", params={"slug": slug})
            if not events:
                continue
            for ev in events:
                ev_slug = ev.get("slug", "")
                if slug_prefix not in ev_slug:
                    continue
                for m in ev.get("markets", []):
                    if not m.get("acceptingOrders", True):
                        continue
                    ids = m.get("clobTokenIds")
                    if isinstance(ids, str):
                        import json as _json
                        try:
                            ids = _json.loads(ids)
                        except Exception:
                            ids = []
                    if not ids or len(ids) < 2:
                        continue
                    out.append({
                        "asset": asset,
                        "tf": tf,
                        "condition_id": m.get("conditionId"),
                        "slug": ev_slug,
                        "question": m.get("question", ""),
                        "end_ts": _parse_iso_ts(m.get("endDate") or ev.get("endDate")),
                        "tokens": ids,
                        "secs_left": secs_left,
                    })
    return out
