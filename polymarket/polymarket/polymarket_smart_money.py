"""
polymarket_smart_money.py — Smart-money conviction signal.

REUSES the copytrade agent's maintained wallet leaderboard
(agents/copytrade/data/ai_leaderboard.json — ML + Wilson scored, refreshed
continuously). Does NOT rebuild wallet scoring (copytrade owns that).

Live signal for a polymarket updown market: net size-weighted direction of
high-quality wallets currently positioned on that market, read from the
on-chain trade store (trades.db). One more parallel voter for conviction.

CLI:
    python3 -m agents.polymarket.polymarket_smart_money --smartset
    python3 -m agents.polymarket.polymarket_smart_money --signal <condition_id>
"""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
import sys
from collections import Counter
from pathlib import Path

log = logging.getLogger("smart_money")

POLY_DB = Path(__file__).parent.parent / "copytrade" / "data" / "trades.db"
LEADERBOARD = Path(__file__).parent.parent / "copytrade" / "data" / "ai_leaderboard.json"

# Quality filters for the "smart set" (consume copytrade's scores)
MIN_WIN_RATE = 0.55
MIN_WILSON = 0.50
MIN_TRADES = 10


def load_smart_wallets() -> set[str]:
    """Read copytrade leaderboard; return high-quality wallet addresses."""
    if not LEADERBOARD.exists():
        return set()
    try:
        d = json.loads(LEADERBOARD.read_text())
    except Exception:
        return set()
    ranked = d.get("ranked") or d.get("ranked_by_wilson") or []
    smart = set()
    for w in ranked:
        if not isinstance(w, dict) or w.get("disqualified"):
            continue
        wr = w.get("win_rate") or w.get("own_win_rate") or 0
        wilson = w.get("wilson_score") or 0
        n = w.get("trade_count") or w.get("own_n_resolved") or 0
        copyable = w.get("copyable_flag", True)
        if copyable and wr >= MIN_WIN_RATE and wilson >= MIN_WILSON and n >= MIN_TRADES:
            addr = w.get("addr")
            if addr:
                smart.add(addr.lower())
    return smart


def smart_money_signal(condition_id: str, lookback_sec: int = 3600) -> dict:
    """Net size-weighted direction of smart wallets on this market.
    Returns {direction: 'BULL'/'BEAR'/None, score, n_smart_trades}."""
    smart = load_smart_wallets()
    if not smart:
        return {"direction": None, "score": 0.0, "n_smart_trades": 0,
                "reason": "no_leaderboard"}
    if not POLY_DB.exists():
        return {"direction": None, "score": 0.0, "n_smart_trades": 0,
                "reason": "no_db"}
    poly = sqlite3.connect(f"file:{POLY_DB}?mode=ro", uri=True)
    rows = poly.execute(
        "SELECT wallet, token_id, price, size_usdc, ts FROM trades "
        "WHERE condition_id=? ORDER BY ts DESC LIMIT 1000", (condition_id,)
    ).fetchall()
    poly.close()
    if not rows:
        return {"direction": None, "score": 0.0, "n_smart_trades": 0,
                "reason": "no_market_trades"}

    up_tok = Counter(r[1] for r in rows).most_common(1)[0][0]
    now = max(int(r[4]) for r in rows)
    cutoff = now - lookback_sec
    up_usd = down_usd = 0.0
    n_smart = 0
    for wallet, tok, price, size, ts in rows:
        if (wallet or "").lower() not in smart or int(ts) < cutoff:
            continue
        n_smart += 1
        size = float(size or 0)
        if tok == up_tok:
            up_usd += size
        else:
            down_usd += size
    total = up_usd + down_usd
    if total <= 0 or n_smart == 0:
        return {"direction": None, "score": 0.0, "n_smart_trades": n_smart,
                "reason": "no_smart_flow"}
    net = (up_usd - down_usd) / total
    direction = "BULL" if net > 0.3 else ("BEAR" if net < -0.3 else None)
    return {"direction": direction, "score": round(net, 4),
            "n_smart_trades": n_smart,
            "smart_up_usd": round(up_usd, 2), "smart_down_usd": round(down_usd, 2)}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--smartset", action="store_true")
    ap.add_argument("--signal", type=str, default=None)
    args = ap.parse_args()
    if args.smartset:
        s = load_smart_wallets()
        print(f"smart wallets: {len(s)}")
        for w in list(s)[:15]:
            print(f"  {w}")
    elif args.signal:
        print(json.dumps(smart_money_signal(args.signal), indent=2))
    else:
        print("Specify --smartset or --signal <cid>")


if __name__ == "__main__":
    main()
