"""
Honest practice-mode fills for the copy trader.

A practice BUY only counts if the live order book could have filled it at that
moment, at the prices actually on offer, including Polymarket's taker fee.
Anything else is a miss. Treating every order as filled makes practice results
look far better than real ones, most of all for bids placed below the market.
"""
from __future__ import annotations

import os

# Highest published taker rate (docs.polymarket.com, Dec 2026); some categories
# pay 0.01 or nothing. Fee = shares * rate * price * (1 - price).
TAKER_FEE_RATE = float(os.getenv("TAKER_FEE_RATE", "0.05"))


def taker_fee(shares: float, price: float, rate: float = TAKER_FEE_RATE) -> float:
    return shares * rate * price * (1.0 - price)


def simulate_buy(asks, limit: float, usd: float, rate: float = TAKER_FEE_RATE) -> dict | None:
    """Fill a `usd` BUY against `asks` [(price, size), ...] up to `limit`.

    Returns {shares, avg_price, fee, cost} (cost includes the fee), or None if the
    book is missing or too thin to fill the whole order at or below the limit.
    """
    left, shares, fee = float(usd), 0.0, 0.0
    for px, size in sorted((float(a[0]), float(a[1])) for a in (asks or [])):
        if px > limit + 1e-9 or left <= 1e-9:
            break
        if px <= 0:
            continue
        take = min(size, left / px)
        shares += take
        fee += taker_fee(take, px, rate)
        left -= take * px
    if left > 1e-6 or shares <= 0:
        return None
    return {"shares": shares, "avg_price": usd / shares, "fee": fee, "cost": usd + fee}
