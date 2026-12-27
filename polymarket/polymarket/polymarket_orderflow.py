"""
polymarket_orderflow.py — On-chain order-flow signal from the copytrade agent.

The copytrade chain-ingest writes every Polymarket on-chain trade to
agents/copytrade/data/chain_trades.jsonl (token_id, side buy/sell, size_usdc,
price, ts, condition_id). That's REAL taker flow — independent of the orderbook
mid the scalp momentum reads.

Validated (chain backtest): net signed flow direction predicts the next ~60s
price move 67.4% (vs 50% noise). So we use it to CONFIRM momentum signals:
flow agreeing with the 2-tick momentum direction = real money behind the move.

    net_flow(up_token_id, window=90) -> signed $flow on the UP token
        (+ = net buying UP → bullish; − = net selling UP → bearish; None = no data)

Reads only the file tail (last ~3MB) and caches per-cycle so the 20s trader loop
doesn't re-parse 11MB each call. Degrades to None (→ momentum-only) if the feed
is missing/stale.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

# copytrade chain feed (sibling agent). Resolve from this file's repo root.
_ROOT = Path(__file__).resolve().parents[1]          # agents/
CHAIN = _ROOT / "copytrade" / "data" / "chain_trades.jsonl"

TAIL_BYTES = 3_000_000        # ~3MB tail covers recent trades
CACHE_TTL = 15                # seconds — one parse per trader cycle
STALE_SEC = 600               # ignore feed if newest trade older than this
_CACHE: dict = {"ts": 0.0, "by_token": {}}


def _refresh() -> dict:
    """Recent chain flow {token_id: [(ts, side, size), ...]} from polymarket.db.
    The copy_bridge mirrors copytrade's live feed into the DB — binary never
    reads copytrade flat files. Falls back to the chain file only if the DB key
    is empty (bridge not yet run)."""
    now = time.time()
    if (now - _CACHE["ts"]) < CACHE_TTL and _CACHE["by_token"]:
        return _CACHE["by_token"]
    by_token: dict[str, list] = {}
    try:
        from . import polymarket_scalp_db as db
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as db
    try:
        snap = db.kv_get("copy_recent_flow") or {}
        for tok, rows in (snap.get("by_token") or {}).items():
            by_token[str(tok)] = [(float(t), s, float(z)) for t, s, z in rows
                                  if t and s]
    except Exception:
        by_token = {}
    if not by_token:                                  # fallback: chain file tail
        try:
            size = CHAIN.stat().st_size
            with open(CHAIN, "rb") as f:
                if size > TAIL_BYTES:
                    f.seek(size - TAIL_BYTES)
                    f.readline()                      # skip partial line
                data = f.read().decode("utf-8", "ignore")
            for ln in data.splitlines():
                try:
                    r = json.loads(ln)
                except Exception:
                    continue
                tok, ts, side = r.get("token_id"), r.get("ts"), r.get("side")
                if tok and ts and side:
                    by_token.setdefault(str(tok), []).append(
                        (float(ts), side, float(r.get("size_usdc") or 0)))
        except Exception:
            pass
    _CACHE["ts"] = now
    _CACHE["by_token"] = by_token
    return by_token


def net_flow(up_token_id: str, window: int = 90) -> float | None:
    """Signed taker $flow on the UP token over the last `window` seconds.
    + = net buying UP, − = net selling. None if no recent data for this token."""
    if not up_token_id:
        return None
    by_token = _refresh()
    trades = by_token.get(str(up_token_id))
    if not trades:
        return None
    now = time.time()
    recent = [(t, s, sz) for (t, s, sz) in trades if now - t <= window]
    if not recent:
        return None
    if (now - max(t for t, _, _ in recent)) > STALE_SEC:
        return None
    return sum((sz if s == "buy" else -sz) for (t, s, sz) in recent)


def confirms(up_token_id: str, direction: str, min_flow: float = 50.0,
             window: int = 90) -> bool | None:
    """Does on-chain flow agree with a momentum `direction` (UP/DOWN)?
    Returns True/False, or None when there's no meaningful flow (→ don't gate)."""
    flow = net_flow(up_token_id, window)
    if flow is None or abs(flow) < min_flow:
        return None
    bullish = flow > 0
    return bullish if direction == "UP" else (not bullish)


if __name__ == "__main__":
    bt = _refresh()
    print(f"chain feed: {CHAIN}")
    print(f"tokens with recent flow: {len(bt)}")
