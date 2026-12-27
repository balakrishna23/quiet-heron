"""
polymarket_hyperliquid.py — Hyperliquid on-chain perp edge signals.

Hyperliquid is a fully on-chain perp DEX. ALL order flow, positions, funding,
and liquidations are public via free API (no auth). This exposes sophisticated
trader positioning that centralized exchanges hide.

Signals (all free, ~50-200ms latency):
    hl_book_imbalance(coin)    — L2 depth imbalance (10 levels each side), [-1,1]
    hl_taker_flow(coin)        — recent-trades taker buy/sell imbalance, [-1,1]
    hl_funding_premium(coin)   — HL funding + premium (perp vs spot pressure)
    hl_oi_velocity(coin)       — open-interest change vs cached prior, scaled

Why edge: HL order book is thin + informative. Aggressive flow there leads
the broader market because HL traders are latency-sensitive pros. Polymarket
15m binary lags HL microstructure by seconds — we exploit that gap.

All cached 20s (HL moves fast; shorter TTL than other alt-data). Return None on error.

CLI:
    python3 -m agents.polymarket.polymarket_hyperliquid --test
"""

from __future__ import annotations

import json
import logging
import time
import urllib.request

log = logging.getLogger("hyperliquid")

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
_CACHE: dict[str, tuple[float, object]] = {}
_CACHE_TTL = 20.0  # HL moves fast — short cache
_OI_PREV: dict[str, tuple[float, float]] = {}  # coin -> (ts, oi)

# Map our assets to HL coin symbols
ASSET_TO_HL = {"BTC": "BTC", "ETH": "ETH", "SOL": "SOL"}


def _cache_get(key: str):
    hit = _CACHE.get(key)
    if not hit:
        return None
    ts, val = hit
    if time.time() - ts > _CACHE_TTL:
        _CACHE.pop(key, None)
        return None
    return val


def _cache_set(key: str, val) -> None:
    _CACHE[key] = (time.time(), val)


def _hl_post(payload: dict, timeout: float = 5.0):
    """POST to HL info endpoint. Returns parsed JSON or None."""
    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            HL_INFO_URL, data=data,
            headers={"Content-Type": "application/json"}, method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Signals
# ─────────────────────────────────────────────────────────────────────────────
def hl_book_imbalance(coin: str, depth: int = 10) -> float | None:
    """L2 order-book depth imbalance over top `depth` levels each side.
    Returns (bid_sz - ask_sz) / (bid_sz + ask_sz), range [-1, 1].
    Positive = bid-heavy (buy pressure). Negative = ask-heavy (sell pressure)."""
    coin = ASSET_TO_HL.get(coin, coin)
    key = f"book:{coin}:{depth}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    d = _hl_post({"type": "l2Book", "coin": coin})
    if not d or "levels" not in d:
        return None
    levels = d["levels"]
    if len(levels) < 2:
        return None
    try:
        bid_sz = sum(float(b["sz"]) for b in levels[0][:depth])
        ask_sz = sum(float(a["sz"]) for a in levels[1][:depth])
    except (KeyError, ValueError, TypeError):
        return None
    total = bid_sz + ask_sz
    if total <= 0:
        return None
    imb = (bid_sz - ask_sz) / total
    imb = max(-1.0, min(1.0, imb))
    _cache_set(key, imb)
    return imb


def hl_taker_flow(coin: str) -> float | None:
    """Recent-trades taker buy/sell volume imbalance, [-1, 1].
    Positive = aggressive buying dominates. HL tape leads broader market."""
    coin = ASSET_TO_HL.get(coin, coin)
    key = f"taker:{coin}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    d = _hl_post({"type": "recentTrades", "coin": coin})
    if not isinstance(d, list) or not d:
        return None
    try:
        # HL trade side: "B" = buy (taker hit ask), "A" = sell (taker hit bid)
        buys = sum(float(t["sz"]) for t in d if t.get("side") == "B")
        sells = sum(float(t["sz"]) for t in d if t.get("side") == "A")
    except (KeyError, ValueError, TypeError):
        return None
    total = buys + sells
    if total <= 0:
        return None
    flow = (buys - sells) / total
    flow = max(-1.0, min(1.0, flow))
    _cache_set(key, flow)
    return flow


def _meta_ctx(coin: str) -> dict | None:
    """Fetch + cache metaAndAssetCtxs, return ctx dict for coin."""
    coin = ASSET_TO_HL.get(coin, coin)
    key = "metactx"
    cached = _cache_get(key)
    if cached is None:
        d = _hl_post({"type": "metaAndAssetCtxs"})
        if not d or len(d) < 2:
            return None
        cached = d
        _cache_set(key, d)
    meta, ctxs = cached[0], cached[1]
    universe = meta.get("universe", [])
    for i, a in enumerate(universe):
        if a.get("name") == coin and i < len(ctxs):
            return ctxs[i]
    return None


def hl_funding_premium(coin: str) -> float | None:
    """HL funding rate + premium combined signal. Z-scaled.
    Positive = longs paying (bullish crowding → mean-revert short signal).
    Captures perp-vs-spot pressure on the most informed venue."""
    c = _meta_ctx(coin)
    if not c:
        return None
    try:
        funding = float(c.get("funding", 0))
        premium = float(c.get("premium", 0))
    except (ValueError, TypeError):
        return None
    # Combine: funding (~1e-5 scale) + premium (~1e-3 scale). Normalize each.
    fz = funding / 0.00005   # typical funding SD
    pz = premium / 0.001     # typical premium SD
    combined = (fz + pz) / 2.0
    return max(-5.0, min(5.0, combined))


def hl_oi_velocity(coin: str) -> float | None:
    """Open-interest velocity: pct change vs prior poll, scaled.
    Positive = OI building (new positions entering → trend continuation).
    Uses module-level cache of prior OI per coin."""
    coin_hl = ASSET_TO_HL.get(coin, coin)
    c = _meta_ctx(coin)
    if not c:
        return None
    try:
        oi = float(c.get("openInterest", 0))
    except (ValueError, TypeError):
        return None
    if oi <= 0:
        return None
    now = time.time()
    prev = _OI_PREV.get(coin_hl)
    _OI_PREV[coin_hl] = (now, oi)
    if not prev:
        return 0.0  # first observation, no velocity yet
    prev_ts, prev_oi = prev
    if prev_oi <= 0:
        return 0.0
    pct = (oi - prev_oi) / prev_oi
    # Scale ×100 then clip — OI moves are small per-interval
    return max(-1.0, min(1.0, pct * 100))


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def _main():
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", action="store_true")
    ap.add_argument("--coin", default="BTC")
    args = ap.parse_args()
    if args.test:
        for coin in ("BTC", "ETH", "SOL"):
            print(f"=== {coin} ===")
            print(f"  hl_book_imbalance: {hl_book_imbalance(coin)}")
            print(f"  hl_taker_flow:     {hl_taker_flow(coin)}")
            print(f"  hl_funding_premium:{hl_funding_premium(coin)}")
            print(f"  hl_oi_velocity:    {hl_oi_velocity(coin)}")


if __name__ == "__main__":
    _main()
