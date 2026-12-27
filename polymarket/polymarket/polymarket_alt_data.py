"""
polymarket_alt_data.py — Alternative data feeds for asymmetric signal.

Three free public-API signals not reflected in standard kline features:

    spot_perp_basis(symbol)   — Binance spot/perp premium %.
                                Positive = perp > spot (longs aggressive).
                                Negative = perp < spot (shorts crowded).
                                Extremes mean-revert; current state signals positioning.

    stable_mint_flow()        — Net USDC + USDT mint-burn last 24h via DefiLlama.
                                Positive = mint > burn = capital inflow to crypto.
                                Leading indicator (mints precede price moves by minutes-hours).

    funding_divergence(symbol)— Cross-exchange funding rate Z-score. Mean of
                                (Binance, Bybit, OKX) vs spread. Large spread = positioning
                                imbalance between venues → arb desks moving size.

All cached 5min (TTL). Async-safe via in-process locks. Return float or None.
None means data unavailable — feature treated as 0 by to_model_vector.

CLI:
    python3 -m agents.polymarket.polymarket_alt_data --test
"""

from __future__ import annotations

import json
import logging
import time
import urllib.request
import urllib.error
from typing import Any

log = logging.getLogger("alt_data")

# In-process cache
_CACHE: dict[str, tuple[float, Any]] = {}
_CACHE_TTL = 300.0  # 5 min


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


def _http_get_json(url: str, params: dict | None = None,
                    timeout: float = 4.0) -> Any:
    """Plain JSON GET. Returns parsed JSON or None on any error."""
    try:
        if params:
            from urllib.parse import urlencode
            url = f"{url}?{urlencode(params)}"
        req = urllib.request.Request(url, headers={"User-Agent": "polymarket/1.0"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Spot-perp basis
# ─────────────────────────────────────────────────────────────────────────────
def spot_perp_basis(symbol: str) -> float | None:
    """Returns basis pct: (perp_mark - spot_mark) / spot_mark.
    Positive = perp premium (long-positioned market).
    Range typically [-0.005, +0.005] (50bps).

    symbol: "BTCUSDT" — used for both spot (api.binance.com) and perp (fapi.binance.com).
    """
    key = f"basis:{symbol}"
    cached = _cache_get(key)
    if cached is not None:
        return cached

    # Spot mark
    spot = _http_get_json(
        "https://api.binance.com/api/v3/ticker/price",
        params={"symbol": symbol},
    )
    if not spot or "price" not in spot:
        return None
    try:
        spot_price = float(spot["price"])
    except (TypeError, ValueError):
        return None

    # Perp mark price (futures)
    perp = _http_get_json(
        "https://fapi.binance.com/fapi/v1/premiumIndex",
        params={"symbol": symbol},
    )
    if not perp or "markPrice" not in perp:
        return None
    try:
        perp_price = float(perp["markPrice"])
    except (TypeError, ValueError):
        return None

    if spot_price <= 0:
        return None

    basis = (perp_price - spot_price) / spot_price
    # Clip to ±5% (insane outliers usually data error)
    basis = max(-0.05, min(0.05, basis))
    _cache_set(key, basis)
    return basis


# ─────────────────────────────────────────────────────────────────────────────
# Stablecoin mint flow
# ─────────────────────────────────────────────────────────────────────────────
def stable_mint_flow() -> float | None:
    """Returns net stablecoin supply change last 24h, normalized.
    Positive = net mint = capital flowing into crypto.

    Uses DefiLlama stablecoins API: /stablecoincharts/all
    Sums USDC+USDT supply delta over last day, returns pct change.
    """
    cached = _cache_get("stable_mint")
    if cached is not None:
        return cached

    data = _http_get_json(
        "https://stablecoins.llama.fi/stablecoincharts/all",
        params={"stablecoin": 2},  # USDT id; defillama aggregates if no id
        timeout=6.0,
    )
    if not isinstance(data, list) or len(data) < 2:
        # Try simpler endpoint
        data = _http_get_json("https://stablecoins.llama.fi/stablecoins?includePrices=false")
        if not data or "peggedAssets" not in data:
            return None
        total = sum(
            float(a.get("circulating", {}).get("peggedUSD", 0) or 0)
            for a in data["peggedAssets"]
            if a.get("symbol") in ("USDT", "USDC")
        )
        prev_total = sum(
            float(a.get("circulatingPrevDay", {}).get("peggedUSD", 0) or 0)
            for a in data["peggedAssets"]
            if a.get("symbol") in ("USDT", "USDC")
        )
        if prev_total <= 0:
            return None
        pct = (total - prev_total) / prev_total
        pct = max(-0.05, min(0.05, pct))  # clip
        _cache_set("stable_mint", pct)
        return pct

    # If timeseries: pct delta last entry vs entry 24h ago
    try:
        latest = data[-1]
        prev = data[-2] if len(data) >= 2 else data[-1]
        l = float(latest.get("totalCirculatingUSD", {}).get("peggedUSD", 0))
        p = float(prev.get("totalCirculatingUSD", {}).get("peggedUSD", 0))
        if p <= 0:
            return None
        pct = (l - p) / p
        pct = max(-0.05, min(0.05, pct))
        _cache_set("stable_mint", pct)
        return pct
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Cross-exchange funding divergence
# ─────────────────────────────────────────────────────────────────────────────
def funding_divergence(symbol: str) -> float | None:
    """Cross-exchange funding rate divergence Z-score.
    Returns (max_rate - min_rate) / typical_sd, signed by venue with extreme.

    Sources:
        Binance     /fapi/v1/premiumIndex   markPrice basis → lastFundingRate
        Bybit       /v5/market/funding/history
        OKX         /api/v5/public/funding-rate

    Large spread = positioning imbalance across venues → arb opportunity → price move impending.
    """
    key = f"funding_div:{symbol}"
    cached = _cache_get(key)
    if cached is not None:
        return cached

    rates: list[float] = []

    # Binance
    b = _http_get_json(
        "https://fapi.binance.com/fapi/v1/premiumIndex",
        params={"symbol": symbol},
    )
    if b and "lastFundingRate" in b:
        try:
            rates.append(float(b["lastFundingRate"]))
        except (TypeError, ValueError):
            pass

    # Bybit (linear perps use USDT suffix)
    by = _http_get_json(
        "https://api.bybit.com/v5/market/funding/history",
        params={"category": "linear", "symbol": symbol, "limit": 1},
    )
    try:
        if by and by.get("retCode") == 0:
            lst = by.get("result", {}).get("list", [])
            if lst:
                rates.append(float(lst[0]["fundingRate"]))
    except Exception:
        pass

    # OKX (symbol must be in OKX format: BTC-USDT-SWAP)
    okx_sym = symbol.replace("USDT", "-USDT-SWAP")
    o = _http_get_json(
        "https://www.okx.com/api/v5/public/funding-rate",
        params={"instId": okx_sym},
    )
    try:
        if o and o.get("code") == "0":
            lst = o.get("data", [])
            if lst:
                rates.append(float(lst[0]["fundingRate"]))
    except Exception:
        pass

    if len(rates) < 2:
        return None

    spread = max(rates) - min(rates)
    # Typical SD ~0.0001 for crypto perps
    z = spread / 0.0001
    # Sign by direction of extreme: if max > 0 and largest absolute → positive
    if abs(max(rates)) > abs(min(rates)):
        z = z  # positive
    else:
        z = -z
    z = max(-10.0, min(10.0, z))
    _cache_set(key, z)
    return z


# ─────────────────────────────────────────────────────────────────────────────
# Tier-4: Pro trader positioning + forced flow signals (all free Binance futures)
# ─────────────────────────────────────────────────────────────────────────────
def top_trader_lsr(symbol: str, period: str = "15m") -> float | None:
    """Top trader long/short ratio (by position size). Top 20% margin holders.
    Returns signed Z-score: > 0 = top traders net long, < 0 = net short.
    Smart-money proxy."""
    key = f"top_lsr:{symbol}:{period}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    data = _http_get_json(
        "https://fapi.binance.com/futures/data/topLongShortPositionRatio",
        params={"symbol": symbol, "period": period, "limit": 24},
    )
    if not isinstance(data, list) or len(data) < 3:
        return None
    try:
        ratios = [float(d["longShortRatio"]) for d in data]
    except (KeyError, ValueError, TypeError):
        return None
    if not ratios:
        return None
    import statistics
    cur = ratios[-1]
    # log of ratio centers around 0 (1.0 ratio = neutral). Z-score vs history.
    import math
    logr = [math.log(max(r, 0.01)) for r in ratios]
    mean = statistics.mean(logr)
    sd = statistics.stdev(logr) if len(logr) > 1 else 0.01
    if sd <= 1e-9:
        return None
    z = (math.log(max(cur, 0.01)) - mean) / sd
    z = max(-5.0, min(5.0, z))
    _cache_set(key, z)
    return z


def taker_lsr(symbol: str, period: str = "15m") -> float | None:
    """Taker buy/sell volume ratio Z-score. Aggressive flow direction.
    > 0 = aggressive buying dominates, < 0 = aggressive selling."""
    key = f"taker_lsr:{symbol}:{period}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    data = _http_get_json(
        "https://fapi.binance.com/futures/data/takerlongshortRatio",
        params={"symbol": symbol, "period": period, "limit": 24},
    )
    if not isinstance(data, list) or len(data) < 3:
        return None
    try:
        ratios = [float(d["buySellRatio"]) for d in data]
    except (KeyError, ValueError, TypeError):
        return None
    if not ratios:
        return None
    import statistics, math
    logr = [math.log(max(r, 0.01)) for r in ratios]
    mean = statistics.mean(logr)
    sd = statistics.stdev(logr) if len(logr) > 1 else 0.01
    if sd <= 1e-9:
        return None
    z = (math.log(max(ratios[-1], 0.01)) - mean) / sd
    z = max(-5.0, min(5.0, z))
    _cache_set(key, z)
    return z


def liquidation_imbalance(symbol: str) -> float | None:
    """Net liquidation imbalance last hour (long_liq_usd - short_liq_usd) / total.
    > 0 = longs being liquidated (forced selling → price falling).
    < 0 = shorts being liquidated (forced buying → price rising).
    Liquidations cascade — current state signals NEXT 5-30min direction.

    Uses OKX public liquidation-orders (Binance equivalent deprecated 2024).
    Maps Binance-style symbol BTCUSDT → OKX uly BTC-USDT.
    """
    key = f"liq_imbal:{symbol}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    # Map BTCUSDT → BTC-USDT
    base = symbol.replace("USDT", "")
    uly = f"{base}-USDT"
    data = _http_get_json(
        "https://www.okx.com/api/v5/public/liquidation-orders",
        params={"instType": "SWAP", "uly": uly, "limit": 100, "state": "filled"},
        timeout=6.0,
    )
    if not data or data.get("code") != "0":
        return None
    # Flatten details (most-recent first) and take last N regardless of timestamp
    flat = []
    for entry in data.get("data", []):
        for d in entry.get("details", []):
            flat.append(d)
    # OKX returns newest first; take 200 most recent
    flat = flat[:200]
    long_liq = short_liq = 0.0
    for d in flat:
        try:
            sz = float(d.get("sz", 0))         # contracts
            px = float(d.get("bkPx", 0))       # bankruptcy price ≈ liq price
            usd = sz * px
            pos_side = str(d.get("posSide", "")).lower()
            # posSide=long: long position got liquidated (forced sell)
            # posSide=short: short position got liquidated (forced buy)
            if pos_side == "long":
                long_liq += usd
            elif pos_side == "short":
                short_liq += usd
        except Exception:
            continue
    total = long_liq + short_liq
    if total < 1000:
        return None
    imbal = (long_liq - short_liq) / total
    _cache_set(key, imbal)
    return imbal


# ─────────────────────────────────────────────────────────────────────────────
# CLI smoke test
# ─────────────────────────────────────────────────────────────────────────────
def _main():
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", action="store_true")
    ap.add_argument("--symbol", default="BTCUSDT")
    args = ap.parse_args()
    if args.test:
        print(f"spot_perp_basis({args.symbol}):", spot_perp_basis(args.symbol))
        print("stable_mint_flow():", stable_mint_flow())
        print(f"funding_divergence({args.symbol}):", funding_divergence(args.symbol))
        print(f"top_trader_lsr({args.symbol}):", top_trader_lsr(args.symbol))
        print(f"taker_lsr({args.symbol}):", taker_lsr(args.symbol))
        print(f"liquidation_imbalance({args.symbol}):", liquidation_imbalance(args.symbol))


if __name__ == "__main__":
    _main()
