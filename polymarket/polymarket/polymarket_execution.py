"""
execution.py — Polymarket CLOB v2 order placement + resolution check.

Wraps py_clob_client_v2. Falls back gracefully when client unavailable
(allows paper-trade mode + tests without keys).

Public surface:
    init_client()                              -> ClobClient | None
    place_market_buy(client, token_id, size_usd)
    check_resolutions(condition_ids)           -> list[{condition_id, won_side}]
    diagnose_failure(err_msg)                  -> human reason string
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from typing import Any

import requests

from .polymarket_constants import GAMMA_HOST

# CLOB v2 (preferred), fall back to v1
HAS_CLOB = False
ClobClient = None  # type: ignore
MarketOrderArgs = None  # type: ignore
OrderArgs = None  # type: ignore
OrderType = None  # type: ignore
try:
    from py_clob_client_v2 import ClobClient as _ClobV2
    from py_clob_client_v2.clob_types import (
        MarketOrderArgs as _MOA, OrderType as _OT,
    )
    ClobClient, MarketOrderArgs, OrderType = _ClobV2, _MOA, _OT
    try:
        from py_clob_client_v2.clob_types import OrderArgs as _OA
        OrderArgs = _OA
    except ImportError:
        pass
    HAS_CLOB = True
except ImportError:
    try:
        from py_clob_client.client import ClobClient as _ClobV1
        from py_clob_client.clob_types import (
            MarketOrderArgs as _MOA, OrderType as _OT,
        )
        ClobClient, MarketOrderArgs, OrderType = _ClobV1, _MOA, _OT
        try:
            from py_clob_client.clob_types import OrderArgs as _OA
            OrderArgs = _OA
        except ImportError:
            pass
        HAS_CLOB = True
    except ImportError:
        HAS_CLOB = False


HOST = "https://clob.polymarket.com"
CHAIN_ID = 137


@dataclass
class OrderResult:
    success: bool
    order_id: str
    filled: float
    avg_price: float
    error: str = ""


# ─────────────────────────────────────────────────────────────────────────────
# Client init
# ─────────────────────────────────────────────────────────────────────────────
def init_client() -> Any:
    """Initialize CLOB client from env. Returns None if CLOB unavailable / no key."""
    if not HAS_CLOB:
        return None
    pk = os.environ.get("POLYMARKET_PRIVATE_KEY", "").strip()
    funder = os.environ.get("POLYMARKET_FUNDER", "").strip()
    sig_type = int(os.environ.get("POLY_SIG_TYPE", "2"))
    if not pk or not funder:
        return None
    try:
        client = ClobClient(
            HOST, key=pk, chain_id=CHAIN_ID,
            signature_type=sig_type, funder=funder,
        )
        # v2 renamed create_or_derive_api_creds → create_or_derive_api_key
        try:
            creds = client.create_or_derive_api_key()
        except AttributeError:
            creds = client.create_or_derive_api_creds()
        client.set_api_creds(creds)
        return client
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Orders
# ─────────────────────────────────────────────────────────────────────────────
def place_market_buy(client: Any, token_id: str, size_usd: float) -> OrderResult:
    """Market buy (FOK taker). Crosses the spread — pays the 'Optimism Tax'
    (~−1.12%/trade per 72M-trade analysis). Prefer place_limit_buy (maker)."""
    if client is None:
        return OrderResult(False, "", 0, 0, "no_client")
    try:
        args = MarketOrderArgs(token_id=token_id, amount=float(size_usd))
        signed = client.create_market_order(args)
        resp = client.post_order(signed, OrderType.FOK)
        ok = bool(resp.get("success")) if isinstance(resp, dict) else False
        oid = (resp.get("orderID") or resp.get("orderId") or "") if isinstance(resp, dict) else ""
        return OrderResult(ok, str(oid), size_usd if ok else 0, 0)
    except Exception as e:
        return OrderResult(False, "", 0, 0, str(e)[:200])


def place_limit_buy(client: Any, token_id: str, price: float,
                    size_usd: float) -> OrderResult:
    """MAKER limit buy at `price` (GTC). Posts on the bid side, does NOT cross
    the spread → earns the spread instead of paying it (+~1.12%/trade edge).

    price : limit price in [0.01, 0.99] (token cents/100). Should be <= best_ask
            and ideally <= best_bid (pure maker). Caller computes from book.
    size_usd : notional; shares = size_usd / price.
    Returns OrderResult; order may rest unfilled (maker) — caller polls fill.
    """
    if client is None:
        return OrderResult(False, "", 0, 0, "no_client")
    if OrderArgs is None:
        # SDK lacks limit OrderArgs — cannot post maker; signal caller.
        return OrderResult(False, "", 0, 0, "no_limit_order_support")
    try:
        price = max(0.01, min(0.99, round(float(price), 2)))
        shares = round(float(size_usd) / price, 2)
        args = OrderArgs(token_id=token_id, price=price, size=shares, side="BUY")
        signed = client.create_order(args)
        resp = client.post_order(signed, OrderType.GTC)
        ok = bool(resp.get("success")) if isinstance(resp, dict) else False
        oid = (resp.get("orderID") or resp.get("orderId") or "") if isinstance(resp, dict) else ""
        return OrderResult(ok, str(oid), size_usd if ok else 0, price)
    except Exception as e:
        return OrderResult(False, "", 0, 0, str(e)[:200])


def maker_buy_price(best_bid: float | None, best_ask: float | None) -> float | None:
    """Compute a maker (non-crossing) buy price from the book.
    Join the bid (best_bid) — or 1 tick above if spread is wide — without
    crossing the ask. Returns None if no book."""
    if best_bid is None and best_ask is None:
        return None
    if best_bid is None:
        return round(max(0.01, (best_ask or 0.5) - 0.01), 2)
    if best_ask is None:
        return round(best_bid, 2)
    spread = best_ask - best_bid
    if spread <= 0.01:
        return round(best_bid, 2)  # tight book: join bid
    # Wide book: post 1 tick inside the bid (still maker, better queue)
    return round(min(best_bid + 0.01, best_ask - 0.01), 2)


# ─────────────────────────────────────────────────────────────────────────────
# Resolutions
# ─────────────────────────────────────────────────────────────────────────────
def _parse_outcome(m: dict) -> str | None:
    """Parse outcomePrices/outcomes from a market dict. Returns 'UP', 'DOWN', or None."""
    prices = m.get("outcomePrices")
    outs = m.get("outcomes")
    if isinstance(prices, str):
        try: prices = json.loads(prices)
        except Exception: return None
    if isinstance(outs, str):
        try: outs = json.loads(outs)
        except Exception: return None
    if not prices or not outs:
        return None
    winner = next((i for i, p in enumerate(prices) if float(p) == 1.0), None)
    if winner is None:
        return None
    outcome_str = str(outs[winner]).lower()
    if outcome_str.startswith("up"):
        return "UP"
    if outcome_str.startswith("down"):
        return "DOWN"
    return None


def check_resolutions(condition_ids: list[str],
                       trade_meta: list[dict] | None = None) -> list[dict]:
    """
    Check which condition_ids have resolved. Returns:
        [{condition_id, won_side ('UP'|'DOWN'), resolved_ts}, ...]

    Gamma API `?condition_id=X` ignores the param. Correct path:
    derive slug `{asset}-updown-{tf}-{end_ts}` and query `/events?slug=...`.

    Args:
        condition_ids: list of condition_ids to resolve
        trade_meta: optional list of {condition_id, asset, tf, ts} dicts; if absent,
                    falls back to scanning v2 store for metadata.
    """
    # Build metadata index
    meta_idx = {}
    if trade_meta:
        for m in trade_meta:
            meta_idx[m["condition_id"]] = m
    else:
        # Fallback: query v2 store
        try:
            from .polymarket_store import Store
            st = Store()
            with st._conn() as cx:
                rows = cx.execute(
                    f"""SELECT condition_id, asset, tf, ts FROM trades
                        WHERE condition_id IN ({','.join('?' * len(condition_ids))})""",
                    condition_ids
                ).fetchall()
                for r in rows:
                    meta_idx[r["condition_id"]] = dict(r)
        except Exception:
            pass

    out = []
    tf_secs = {"15m": 900, "1h": 3600}
    for cid in condition_ids:
        meta = meta_idx.get(cid)
        if not meta:
            continue
        asset = str(meta["asset"]).lower()
        tf = meta["tf"]
        ts = int(meta["ts"])
        sec = tf_secs.get(tf, 900)
        # End of the window the trade was placed in
        end_ts = ((ts // sec) + 1) * sec
        slug = f"{asset}-updown-{tf}-{end_ts}"
        try:
            r = requests.get(
                f"{GAMMA_HOST}/events",
                params={"slug": slug},
                timeout=5.0,
            )
            if r.status_code != 200:
                continue
            data = r.json()
            if not isinstance(data, list) or not data:
                continue
            event = data[0]
            for m in (event.get("markets") or []):
                if (m.get("conditionId") or "").lower() != cid.lower():
                    continue
                if not m.get("closed"):
                    continue
                won = _parse_outcome(m)
                if won:
                    out.append({
                        "condition_id": cid,
                        "won_side": won,
                        "resolved_ts": int(time.time()),
                    })
                break
        except Exception:
            continue
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Diagnostics
# ─────────────────────────────────────────────────────────────────────────────
def diagnose_failure(err_msg: str) -> str:
    """Map a CLOB error string to a human reason."""
    s = (err_msg or "").lower()
    if "version_mismatch" in s:
        return "clob_version_mismatch (upgrade py_clob_client_v2)"
    if "insufficient" in s and "balance" in s:
        return "insufficient_balance"
    if "size" in s and ("min" in s or "below" in s):
        return "size_below_minimum"
    if "price" in s and ("min" in s or "max" in s):
        return "price_out_of_range"
    if "not_enough_liq" in s or "liquidity" in s:
        return "insufficient_book_liquidity"
    return "unknown"
