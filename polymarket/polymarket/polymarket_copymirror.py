"""
polymarket_copymirror.py — Paper mirror executor (binary's only validated edge).

Thesis (from honest measurement): every PREDICT/SIGNAL approach is coinflip or a
fill artifact at our speed. The one thing that survived real fills is MIRRORING
proven wallets' FULL round-trip — copy their entry, copy their exit. +12% ROI /
61% WR on 174 real resolved copies. Borrow the edge, don't build it.

Mechanics that matter:
  - TAKER entry/exit (cross the spread). Maker can't fill the winners — that was
    the scalp fill-artifact lesson. The +12% was real (taker-ish) fills.
  - Full round-trip: enter on a qualified wallet's BUY, exit when THEY sell
    (mirror their exit) — fallback time-stop if they never close in-window.
  - Size by wallet conviction (own WR/PnL), capped.

Inputs (ALL from polymarket.db via the bridge — never copytrade files):
    copy_qualified_wallets (kv)   — who to mirror
    copy_wallet_trades (log)      — their on-chain fills (entry/exit triggers)
Outputs (ALL to polymarket.db):
    copymirror_open (kv)          — open paper positions
    copymirror_trades (log)       — closed paper trades w/ PnL
    copymirror_plans (log)        — per-decision rationale

⚠️ PAPER ONLY. Real-money copy = financial action; user triggers live themselves.

CLI:
    python3 -m agents.polymarket.polymarket_copymirror            # one cycle
    python3 -m agents.polymarket.polymarket_copymirror --daemon
    python3 -m agents.polymarket.polymarket_copymirror --stats
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path

try:
    from . import polymarket_scalp_db as db
    from . import polymarket_feed as feed
except ImportError:
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_scalp_db as db
    from agents.polymarket import polymarket_feed as feed

log = logging.getLogger("copymirror")

# ── params ───────────────────────────────────────────────────────────────────
START_BANKROLL   = 500.0
SIZE_USD         = 10.0       # base mirror size
MAX_OPEN         = 8
MAX_TRADE_AGE_S  = 90         # only mirror a wallet fill this fresh (copy lag)
HOLD_SEC         = 6 * 3600   # fallback time-stop if wallet never closes
MAX_ENTRY_SPREAD = 0.06       # skip wide books (taker cost too high)
MIN_PX, MAX_PX   = 0.05, 0.95
# Taker fee = shares * rate * price * (1 - price). 0.05 is the highest published
# rate (docs.polymarket.com, Dec 2026); some categories pay 0.01 or nothing.
TAKER_FEE_RATE   = 0.05
# risk
DAILY_LOSS_LIMIT = 25.0
MAX_DRAWDOWN     = 100.0
MAX_EXPOSURE     = 80.0


def _qualified() -> dict:
    return {w["addr"]: w
            for w in (db.kv_get("copy_qualified_wallets") or {}).get("wallets", [])}


def _wallet_fills(since_ts: float) -> list[dict]:
    return [t for t in db.log_read("copy_wallet_trades")
            if (t.get("ts") or 0) >= since_ts]


def _book(token_id: str):
    try:
        b = feed.fetch_polymarket_book(token_id)
        if not b:
            return None, None, None
        bid = b["bids"][0][0] if b.get("bids") else None
        ask = b["asks"][0][0] if b.get("asks") else None
        mid = ((bid + ask) / 2) if (bid and ask) else (bid or ask)
        return mid, bid, ask
    except Exception:
        return None, None, None


def _settled_price(token_id, condition_id) -> float | None:
    """Final payout per share (1.0, 0.0, or 0.5 for a split) once the market has
    resolved. None if it is still open or the lookup failed."""
    if not condition_id:
        return None
    try:
        rows = feed._get_json(f"{feed.GAMMA_HOST}/markets",
                              params={"condition_ids": condition_id, "closed": "true"})
        for m in rows or []:
            if not m.get("closed"):
                continue
            toks, pxs = m.get("clobTokenIds"), m.get("outcomePrices")
            toks = json.loads(toks) if isinstance(toks, str) else toks
            pxs = json.loads(pxs) if isinstance(pxs, str) else pxs
            for t, p in zip(toks or [], pxs or []):
                if str(t) == str(token_id):
                    p = float(p)
                    if p >= 0.99:
                        return 1.0
                    if p <= 0.01:
                        return 0.0
                    return 0.5 if p == 0.5 else None
    except Exception as e:  # noqa: BLE001
        log.warning("settlement lookup failed for %s: %s", str(token_id)[-6:], e)
    return None


def _taker_fee(shares: float, price: float) -> float:
    return shares * TAKER_FEE_RATE * price * (1.0 - price)


def _size_for(w: dict) -> float:
    """Conviction sizing: scale base by own WR over 0.55..0.75 → 1.0..2.0x."""
    wr = w.get("own_wr") or 0.55
    mult = 1.0 + max(0.0, min(1.0, (wr - 0.55) / 0.20))
    return round(SIZE_USD * mult, 2)


# ── persistence ──────────────────────────────────────────────────────────────
def _load_open() -> list[dict]:
    return db.kv_get("copymirror_open", []) or []


def _save_open(p: list[dict]) -> None:
    db.kv_set("copymirror_open", p)


def _record(rec: dict) -> None:
    db.log_add("copymirror_trades", rec)


def _realized_pnl(since_ts: float = 0.0) -> float:
    return sum(t.get("pnl", 0.0) for t in db.log_read("copymirror_trades")
               if (t.get("exit_ts") or 0) >= since_ts)


def risk_state() -> dict:
    day = time.time() - (time.time() % 86400)
    today = _realized_pnl(day)
    total = _realized_pnl(0.0)
    opens = _load_open()
    expo = sum(o.get("size_usd", 0) for o in opens)
    halted = None
    if today <= -DAILY_LOSS_LIMIT:
        halted = "daily_loss"
    elif total <= -MAX_DRAWDOWN:
        halted = "max_drawdown"
    elif expo >= MAX_EXPOSURE:
        halted = "exposure_cap"
    return {"open": len(opens), "exposure": expo, "today_pnl": round(today, 2),
            "total_pnl": round(total, 2), "equity": round(START_BANKROLL + total, 2),
            "halted": halted}


# ── core cycle ───────────────────────────────────────────────────────────────
def _manage_open(opens: list[dict], recent_fills: list[dict]) -> list[dict]:
    """Exit a position when its wallet SELLs the token (mirror exit) or time-stop."""
    now = time.time()
    still = []
    for pos in opens:
        tok, wal = pos["token_id"], pos["wallet"]
        # mirror exit: same wallet sold this token after our entry
        sell = next((f for f in recent_fills
                     if (f.get("wallet") == wal and str(f.get("token_id")) == str(tok)
                         and f.get("side") == "SELL"
                         and (f.get("ts") or 0) > pos["entry_ts"])), None)
        exit_reason = exit_px = None
        if sell:
            _, bid, _ = _book(tok)
            exit_px = bid or sell.get("price") or pos["entry_px"]
            exit_reason = "mirror_exit"
        elif (now - pos["entry_ts"]) >= HOLD_SEC:
            _, bid, _ = _book(tok)
            settled = None if bid else _settled_price(tok, pos.get("condition_id"))
            if bid:
                exit_px, exit_reason = bid, "time_stop"
            elif settled is not None:
                exit_px, exit_reason = settled, "settled"
            else:
                # No buyer and no result yet. Booking this at entry price would
                # record a likely loser as break-even, so keep it open.
                log.warning("cannot price %s: no bid, not settled; still open", tok[-6:])
        if exit_reason:
            # taker both sides; settlement itself is free (fee is 0 at price 0 or 1)
            fees = _taker_fee(pos["shares"], pos["entry_px"])
            if exit_reason != "settled":
                fees += _taker_fee(pos["shares"], exit_px)
            pnl = (exit_px - pos["entry_px"]) * pos["shares"] - fees
            _record({**pos, "exit_ts": int(now), "exit_px": round(exit_px, 4),
                     "exit_reason": exit_reason, "fees": round(fees, 4),
                     "pnl": round(pnl, 4),
                     "won": int(pnl > 0)})
            log.info("EXIT %s %s @ %.3f (%s) pnl=$%.2f",
                     wal[:10], tok[-6:], exit_px, exit_reason, pnl)
            try:
                from agents import event_bus as _EB
                _EB.publish("trade", agent="copytrade:copymirror", symbol=tok,
                            title=f"EXIT mirror {wal[:10]} {exit_reason}",
                            detail=f"pnl=${pnl:.2f} @ {exit_px:.3f}", level="info")
            except Exception:  # noqa: BLE001
                pass
        else:
            still.append(pos)
    return still


def _scan_entries(opens: list[dict], recent_fills: list[dict], rs: dict) -> list[dict]:
    if rs["halted"]:
        return opens
    # combined budget across scalp + copy books (shared risk authority)
    try:
        from . import polymarket_unified_risk as urisk
    except ImportError:
        from agents.polymarket import polymarket_unified_risk as urisk
    ch = urisk.halted("copy")   # global OR copy-team envelope
    if ch:
        log.warning("COPY-TEAM RISK HALT — no mirror entries: %s", ch)
        return opens
    qual = _qualified()
    if not qual:
        return opens
    held = {(o["wallet"], str(o["token_id"])) for o in opens}
    done = {(t.get("wallet"), str(t.get("token_id")), t.get("entry_tx"))
            for t in db.log_read("copymirror_trades")[-3000:]}
    now = time.time()
    for f in recent_fills:
        if len(opens) >= MAX_OPEN:
            break
        w = f.get("wallet")
        tok = str(f.get("token_id"))
        if (f.get("side") != "BUY" or w not in qual
                or (w, tok) in held
                or (now - (f.get("ts") or 0)) > MAX_TRADE_AGE_S):
            continue
        if (w, tok, f.get("tx_hash")) in done:
            continue
        mid, bid, ask = _book(tok)
        if ask is None or bid is None:
            continue
        if (ask - bid) > MAX_ENTRY_SPREAD or not (MIN_PX <= ask <= MAX_PX):
            continue
        size = _size_for(qual[w])
        shares = round(size / ask, 2)
        pos = {
            "wallet": w, "token_id": tok, "condition_id": f.get("condition_id"),
            "entry_ts": int(now), "entry_px": round(ask, 4),   # taker = pay ask
            "shares": shares, "size_usd": size,
            "wallet_entry_px": f.get("price"), "entry_tx": f.get("tx_hash"),
            "question": f.get("question"), "fill": "taker",
        }
        opens.append(pos)
        held.add((w, tok))
        db.log_add("copymirror_plans", {
            "ts": int(now), "decision": "MIRROR", "wallet": w,
            "token_id": tok, "entry_px": pos["entry_px"], "size_usd": size,
            "rationale": f"mirror {w[:10]} BUY @ {f.get('price')} "
                         f"(own_wr={qual[w].get('own_wr')}); taker fill @ {ask:.3f}",
        })
        log.info("MIRROR %s BUY %s taker@%.3f size=$%.0f", w[:10], tok[-6:], ask, size)
        try:
            from agents import event_bus as _EB
            _EB.publish("trade", agent="copytrade:copymirror", symbol=tok,
                        title=f"MIRROR BUY {w[:10]}",
                        detail=f"taker@{ask:.3f} size=${size:.0f}", level="info")
        except Exception:  # noqa: BLE001
            pass
    return opens


def run_once() -> dict:
    rs = risk_state()
    opens = _load_open()
    # look back far enough to catch exits of older positions
    recent = _wallet_fills(time.time() - max(HOLD_SEC, 7200))
    opens = _manage_open(opens, recent)
    opens = _scan_entries(opens, recent, rs)
    _save_open(opens)
    # Refresh the honest forward/walk-forward measurement (DB kv) — fail-soft, cheap.
    try:
        from . import polymarket_copymirror_measure as MEAS
        MEAS.measure()
    except Exception:  # noqa: BLE001 — measurement must never break the mirror cycle
        pass
    return {**risk_state(), "qualified": len((db.kv_get("copy_qualified_wallets") or {}).get("wallets", []))}


def daemon(interval: int = 20):
    log.info("copymirror daemon (PAPER) — interval %ds → polymarket.db", interval)
    while True:
        try:
            r = run_once()
            if r["open"] or r["qualified"]:
                log.info("cycle: %s", r)
        except Exception as e:
            log.warning("cycle error: %s", e)
        time.sleep(interval)


def stats() -> dict:
    tr = db.log_read("copymirror_trades")
    if not tr:
        return {"trades": 0, **risk_state()}
    n = len(tr); wins = sum(t.get("won", 0) for t in tr)
    pnl = sum(t.get("pnl", 0.0) for t in tr)
    return {"trades": n, "wins": wins, "wr": round(wins / n, 3),
            "total_pnl": round(pnl, 2), "mean_pnl": round(pnl / n, 4),
            **risk_state()}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--interval", type=int, default=20)
    a = ap.parse_args()
    if a.stats:
        import json
        print(json.dumps(stats(), indent=2))
    elif a.daemon:
        daemon(a.interval)
    else:
        import json
        print(json.dumps(run_once(), indent=2))


if __name__ == "__main__":
    main()
