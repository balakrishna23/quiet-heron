"""
polymarket_copy_bridge.py — Fold copytrade's live output into polymarket.db.

Binary's edge path = mirror proven copytrade wallets (the only thing that
survived honest measurement: +12% ROI on real copies). Binary must NOT read
copytrade flat files directly — this bridge ingests the two slices binary needs
into polymarket.db, so every consumer (orderflow, smart_money, copymirror)
reads from the DB:

    1. QUALIFIED WALLETS — copytrade's ml-scorer copyable_pool/ranked
       → kv_set("copy_qualified_wallets")
    2. RECENT CHAIN FLOW — last FLOW_WINDOW_S of on-chain trades (per token,
       and per qualified wallet) → kv_set("copy_recent_flow") +
       log_add("copy_wallet_trades") for qualified-wallet fills (the mirror
       trigger feed).

copytrade's own internal stores stay as-is; this only mirrors the needed slice.

CLI:
    python3 -m agents.polymarket.polymarket_copy_bridge          # one sync
    python3 -m agents.polymarket.polymarket_copy_bridge --daemon # loop
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

try:
    from . import polymarket_scalp_db as db
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_scalp_db as db

log = logging.getLogger("copy_bridge")

_COPY = Path(__file__).resolve().parents[1] / "copytrade" / "data"
LEADERBOARD = _COPY / "ai_leaderboard.json"
CHAIN = _COPY / "chain_trades.jsonl"

FLOW_WINDOW_S = 600          # recent flow window kept in DB
TAIL_BYTES = 3_000_000       # ~3MB tail of chain feed per sync
SYNC_INTERVAL = 15           # daemon cadence (matches orderflow cache TTL)


def sync_qualified() -> int:
    """Copy the scorer's copyable wallets into the DB."""
    try:
        d = json.loads(LEADERBOARD.read_text())
    except Exception as e:
        log.warning("leaderboard read failed: %s", e)
        return 0
    pool = d.get("copyable_pool") or d.get("ranked") or []
    wallets = []
    for r in pool:
        addr = (r.get("addr") or r.get("wallet") or "").lower()
        if not addr:
            continue
        wallets.append({
            "addr": addr,
            "own_wr": r.get("own_win_rate"),
            "own_pnl": r.get("own_realized_pnl_usdc"),
            "own_n": r.get("own_n_resolved"),
            "score": r.get("ml_score") or r.get("score"),
            "archetype": r.get("archetype_label"),
        })
    db.kv_set("copy_qualified_wallets", {
        "ts": int(time.time()),
        "generated_at": d.get("generated_at"),
        "n": len(wallets),
        "wallets": wallets,
    })
    log.info("synced %d qualified wallets → DB", len(wallets))
    return len(wallets)


def _tail_chain() -> list[dict]:
    if not CHAIN.exists():
        return []
    try:
        size = CHAIN.stat().st_size
        with open(CHAIN, "rb") as f:
            if size > TAIL_BYTES:
                f.seek(size - TAIL_BYTES)
                f.readline()
            data = f.read().decode("utf-8", "ignore")
    except Exception:
        return []
    out = []
    for ln in data.splitlines():
        try:
            out.append(json.loads(ln))
        except Exception:
            continue
    return out


def sync_flow() -> dict:
    """Mirror recent chain flow into the DB: a compact per-token net-flow
    snapshot (for orderflow) + the qualified wallets' fills (mirror trigger)."""
    now = time.time()
    cutoff = now - FLOW_WINDOW_S
    rows = [r for r in _tail_chain() if (r.get("ts") or 0) >= cutoff]

    # per-token recent trades for orderflow (token → [(ts, side, size)])
    by_token: dict[str, list] = {}
    for r in rows:
        tok = r.get("token_id")
        if tok:
            by_token.setdefault(str(tok), []).append(
                [r.get("ts"), r.get("side"), r.get("size_usdc") or 0])
    db.kv_set("copy_recent_flow", {"ts": int(now), "by_token": by_token})

    # qualified wallets' fills → mirror trigger feed (dedup by tx_hash)
    qual = {w["addr"] for w in (db.kv_get("copy_qualified_wallets") or {}).get("wallets", [])}
    n_q = 0
    if qual:
        seen = {t.get("tx_hash") for t in db.log_read("copy_wallet_trades")[-2000:]}
        for r in rows:
            w = (r.get("maker") or "").lower()
            if w in qual and r.get("tx_hash") not in seen:
                db.log_add("copy_wallet_trades", {
                    "ts": r.get("ts"), "wallet": w,
                    "token_id": r.get("token_id"),
                    "condition_id": r.get("condition_id"),
                    "side": r.get("side"), "price": r.get("price"),
                    "size_usdc": r.get("size_usdc"), "role": r.get("role"),
                    "tx_hash": r.get("tx_hash"), "question": r.get("question"),
                })
                n_q += 1
    return {"tokens": len(by_token), "qualified_fills": n_q}


def sync_once() -> dict:
    nq = sync_qualified()
    flow = sync_flow()
    return {"qualified_wallets": nq, **flow}


def daemon(interval: int = SYNC_INTERVAL):
    log.info("copy bridge daemon — interval %ds → polymarket.db", interval)
    while True:
        try:
            r = sync_once()
            log.info("bridge sync: %s", r)
        except Exception as e:
            log.warning("bridge error: %s", e)
        time.sleep(interval)


def main():
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--interval", type=int, default=SYNC_INTERVAL)
    a = ap.parse_args()
    if a.daemon:
        daemon(a.interval)
    else:
        print(json.dumps(sync_once(), indent=2))


if __name__ == "__main__":
    main()
