"""
polymarket_scalp_trader.py — Paper execution loop for the scalp strategy.

Polls live markets, runs the markov-confirmed scalp_signal, opens paper
positions at MAKER entry, manages them intra-window (take-profit / stop-loss /
time-stop), and records results to scalp_trades.jsonl.

This is what turns the scalp + Markov engine from "computes signals" into
"actually trades (on paper) so we can measure wins/losses."

Exit rules (intra-window, never holds to binary resolution):
    - target hit → win
    - stop hit → loss
    - time-stop (window > TIME_STOP_FRAC elapsed) → exit at current mid

Each open scalp is tracked in-memory; loop re-polls its market's mid every
cycle and closes when an exit triggers.

CLI:
    python3 -m agents.polymarket.polymarket_scalp_trader --daemon --interval 20
    python3 -m agents.polymarket.polymarket_scalp_trader --once
    python3 -m agents.polymarket.polymarket_scalp_trader --stats
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

try:
    from . import polymarket_feed as feed
    from . import polymarket_scalp as scalp
    from . import polymarket_scalp_meta as scalp_meta
    from . import polymarket_orderflow as orderflow
    from . import polymarket_plan as trade_plan
    from . import polymarket_scalp_db as db
    from . import polymarket_execution as execution
    from .polymarket_constants import ASSET_TO_BINANCE, TIMEFRAMES, SCALP_ASSETS
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_feed as feed
    from agents.polymarket import polymarket_scalp as scalp
    from agents.polymarket import polymarket_scalp_meta as scalp_meta
    from agents.polymarket import polymarket_orderflow as orderflow
    from agents.polymarket import polymarket_plan as trade_plan
    from agents.polymarket import polymarket_scalp_db as db
    from agents.polymarket import polymarket_execution as execution
    from agents.polymarket.polymarket_constants import ASSET_TO_BINANCE, TIMEFRAMES, SCALP_ASSETS

log = logging.getLogger("scalp_trader")

TRADES_PATH = Path(__file__).parent / "data" / "scalp_trades.jsonl"
OPEN_PATH   = Path(__file__).parent / "data" / "scalp_open.json"
PENDING_PATH = Path(__file__).parent / "data" / "scalp_pending.json"
SIZE_USD = 10.0          # paper notional per scalp
MAX_OPEN = 6             # concurrent scalp positions cap (6 assets × updown TFs)
META_MIN_PWIN = 0.60     # meta-labeling filter: skip MR signals below this P(win)
SCALP_HOLD_SEC = 1800    # max hold for general (non-updown) scalps → time-stop
# ── Pro risk controls (24/7 unattended) ──────────────────────────────────────
START_BANKROLL = 500.0   # paper bankroll baseline
DAILY_LOSS_LIMIT = 25.0  # halt new entries if today's realized PnL <= -this
MAX_DRAWDOWN = 100.0     # halt if cumulative PnL <= -this (kill switch)
MAX_TOTAL_EXPOSURE = 60.0  # cap sum of open notional ($)
SCALP_TP = 0.05          # take-profit — asymmetric trend-follow (let winners run)
SCALP_SL = 0.03          # stop-loss (cut losers fast). Validated @20s momentum.
MOM_K = 2                # momentum lookback: k consecutive ticks → follow
FILL_TIMEOUT_SEC = 40    # honest fills: cancel a maker order unfilled this long
OF_WINDOW = 300          # on-chain order-flow lookback (s) from copytrade feed
OF_VETO = 20.0           # skip if opposing on-chain net $flow exceeds this (real money)
MIN_ENTRY_PX = 0.10      # entry-price band: skip unfillable extremes (<10c)
MAX_ENTRY_PX = 0.90      #                   and (>90c)
MAX_ENTRY_SPREAD = 0.06  # book-sanity: skip if ask-bid > 6c (broken/illiquid)
TIME_STOP_FRAC = scalp.TIME_STOP_FRAC


def _load_open() -> list[dict]:
    return db.get_state("open", []) or []


def _save_open(positions: list[dict]) -> None:
    db.set_state("open", positions)


def _load_pending() -> list[dict]:
    return db.get_state("pending", []) or []


def _save_pending(pend: list[dict]) -> None:
    db.set_state("pending", pend)


def _resolve_pending(pending: list[dict], positions: list[dict]) -> tuple[list, list]:
    """Honest maker fills: a pending BUY-limit at `limit` fills only if the side
    token's ask comes down to <= limit (a seller crosses to us). If it never
    does before FILL_TIMEOUT, it's a MISS (no trade) — this is what kills the
    momentum fill-artifact. Returns (still_pending, positions+newly_filled)."""
    now = int(time.time())
    still = []
    for p in pending:
        mid, bid, ask = _market_mid(p["token_id"])
        filled = ask is not None and ask <= p["limit"] + 1e-9
        if filled:
            positions.append({
                "open_ts": now, "cid": p["cid"], "asset": p["asset"],
                "tf": p["tf"], "token_id": p["token_id"],
                "direction": p["direction"], "entry": p["limit"],
                "target": p["target"], "stop": p["stop"],
                "size_usd": p["size_usd"], "start_ts": p["start_ts"],
                "end_ts": p["end_ts"], "strat": p.get("strat"),
                "category": p.get("category"), "chain_flow": p.get("chain_flow"),
                "conviction": p.get("conviction"), "rationale": p.get("rationale"),
                "meta_pwin": p.get("meta_pwin"), "fill": "maker",
                "wait_secs": now - p["created_ts"],
            })
            log.info("FILL  %s/%s %s @ %.3f (waited %ds)", p["asset"], p["tf"],
                     p["direction"], p["limit"], now - p["created_ts"])
        elif (now - p["created_ts"]) >= FILL_TIMEOUT_SEC:
            log.info("MISS  %s/%s %s limit=%.3f never filled (%ds)", p["asset"],
                     p["tf"], p["direction"], p["limit"], now - p["created_ts"])
            # record the miss for honest fill-rate accounting
            _record({"closed_ts": now, "open_ts": p["created_ts"],
                     "asset": p["asset"], "tf": p["tf"], "cid": p["cid"],
                     "direction": p["direction"], "entry": p["limit"],
                     "exit": p["limit"], "exit_reason": "unfilled", "pnl": 0.0,
                     "won": 0, "fill": "miss", "category": p.get("category"),
                     "conviction": p.get("conviction"), "size_usd": 0,
                     "exit_ts": now})
        else:
            still.append(p)
    return still, positions


def _record(rec: dict) -> None:
    db.add_trade(rec)


def _market_mid(token_id: str) -> tuple:
    """Return (mid, bid, ask) for a token, or (None,None,None)."""
    book = feed.fetch_polymarket_book(token_id)
    if not book:
        return None, None, None
    bid = book["bids"][0][0] if book.get("bids") else None
    ask = book["asks"][0][0] if book.get("asks") else None
    mid = ((bid + ask) / 2) if (bid and ask) else (bid or ask)
    return mid, bid, ask


def _side_token(market: dict, direction: str) -> str | None:
    tokens = market.get("tokens") or []
    if len(tokens) < 2:
        return None
    return tokens[0] if direction == "UP" else tokens[1]


# ─────────────────────────────────────────────────────────────────────────────
# Manage open positions
# ─────────────────────────────────────────────────────────────────────────────
def _manage_open(positions: list[dict]) -> list[dict]:
    """Re-price each open scalp; close on TP/SL/time-stop. Returns survivors."""
    now = int(time.time())
    survivors = []
    for p in positions:
        mid, bid, ask = _market_mid(p["token_id"])
        elapsed_frac = (now - p["start_ts"]) / max(p["end_ts"] - p["start_ts"], 1)
        exit_reason = None
        exit_price = None
        if mid is None:
            # lost book — keep until time-stop
            if elapsed_frac >= 1.0:
                exit_reason, exit_price = "expired_nobook", p["entry"]
        else:
            if mid >= p["target"]:
                exit_reason, exit_price = "target", p["target"]
            elif mid <= p["stop"]:
                exit_reason, exit_price = "stop", p["stop"]
            elif elapsed_frac >= TIME_STOP_FRAC:
                exit_reason, exit_price = "time_stop", mid
        if exit_reason:
            pnl_per_share = exit_price - p["entry"]
            shares = p["size_usd"] / max(p["entry"], 0.01)
            pnl = pnl_per_share * shares
            _record({
                "closed_ts": now, "open_ts": p["open_ts"],
                "asset": p["asset"], "tf": p["tf"], "cid": p["cid"],
                "direction": p["direction"], "entry": p["entry"],
                "exit": round(exit_price, 4), "exit_reason": exit_reason,
                "pnl": round(pnl, 4), "won": 1 if pnl > 0 else 0,
                "markov_confirmed": p.get("markov_confirmed", False),
                "meta_pwin": p.get("meta_pwin"),
                "strat": p.get("strat"),
                "category": p.get("category"),
                "chain_flow": p.get("chain_flow"),
                "conviction": p.get("conviction"),
                "fill": p.get("fill", "maker"),
                "size_usd": p.get("size_usd"),
                "exit_ts": now,
                "hold_secs": now - p["open_ts"],
            })
            log.info("CLOSE %s/%s %s entry=%.3f exit=%.3f %s pnl=$%.2f",
                     p["asset"], p["tf"], p["direction"], p["entry"],
                     exit_price, exit_reason, pnl)
        else:
            survivors.append(p)
    return survivors


# ─────────────────────────────────────────────────────────────────────────────
# Scan for new entries
# ─────────────────────────────────────────────────────────────────────────────
def _scan_entries(positions: list[dict], pending: list[dict]) -> tuple[list, list]:
    """Find new scalp signals; post PENDING maker orders (not instant fills)."""
    if len(positions) + len(pending) >= MAX_OPEN:
        return positions, pending
    open_cids = {p["cid"] for p in positions} | {p["cid"] for p in pending}
    try:
        from . import polymarket_market_scanner as scanner
    except ImportError:
        from agents.polymarket import polymarket_market_scanner as scanner
    markets = scanner.all_scalp_markets() or []
    now = int(time.time())
    for m in markets:
        if len(positions) + len(pending) >= MAX_OPEN:
            break
        cid = m.get("condition_id")
        if not cid or cid in open_cids:
            continue
        asset, tf = m["asset"], m["tf"]
        # Category routing: momentum edge is net-positive (after spread) only in
        # esports + tweet markets (1969-trade audit). Skip others.
        category = m.get("category") or scanner.categorize(m.get("title", asset))
        if category not in scanner.MOMENTUM_CATEGORIES:
            continue
        tokens = m.get("tokens") or []
        if not tokens:
            continue
        # Signal from LOGGER series (no per-market book call → no timeout storm).
        # up_mid = latest logged mid. Book fetched only at actual entry below.
        recent = scalp._recent_prices_for_cid(cid, max_n=20)
        if len(recent) < MOM_K + 1:
            continue
        up_mid = recent[-1]
        win = 900 if tf == "15m" else 3600
        end_ts = m.get("end_ts") or 0
        ctx = {
            "market_start_ts": (end_ts - win) if end_ts else 0,
            "market_end_ts": end_ts,
            "condition_id": cid,
        }
        # Primary: MOMENTUM (trend-follow) — the edge that survives our 20s poll
        # cadence. MR (fade) only works at sub-5s tick density and lost live;
        # audit (downsample test) showed momentum is the right sign at 20s.
        sig = scalp.momentum_signal(up_mid, recent, k=MOM_K,
                                    tp=SCALP_TP, sl=SCALP_SL)
        strat = "momentum"
        pwin = None  # meta-model predicts P(MR wins) — not applicable to momentum
        if sig.get("action") != "SCALP":
            continue
        direction = sig["direction"]
        # On-chain order-flow (copytrade chain feed) on the UP token. Validated
        # 67% predictive of next move. Used as a VETO against trading into strong
        # OPPOSING real-money flow (coverage too sparse to hard-confirm). Recorded
        # for telemetry. None when no recent flow → momentum-only.
        up_tok = (m.get("tokens") or [None])[0]
        chain_flow = orderflow.net_flow(str(up_tok), window=OF_WINDOW) if up_tok else None
        if chain_flow is not None and abs(chain_flow) >= OF_VETO:
            flow_up = chain_flow > 0
            against = (flow_up and direction == "DOWN") or (not flow_up and direction == "UP")
            if against:
                log.info("SKIP  %s/%s %s vs on-chain flow $%.0f",
                         asset, tf, direction, chain_flow)
                continue
        side_tok = _side_token(m, direction)
        if not side_tok:
            continue
        # Maker entry on the chosen side
        _, sbid, sask = _market_mid(side_tok)
        # GUARD 1: book sanity — both sides present, spread not blown out.
        # Kills broken-book fantasy fills (e.g. bid 0.03 / ask 0.84).
        if sbid is None or sask is None or (sask - sbid) > MAX_ENTRY_SPREAD:
            log.info("SKIP  %s/%s %s bad_book bid=%s ask=%s",
                     asset, tf, direction, sbid, sask)
            continue
        maker_px = execution.maker_buy_price(sbid, sask) or sig["entry"]
        # GUARD 2: entry-price band — skip unfillable extremes.
        if not (MIN_ENTRY_PX <= maker_px <= MAX_ENTRY_PX):
            log.info("SKIP  %s/%s %s entry_oob px=%.3f",
                     asset, tf, direction, maker_px)
            continue
        # FIX 3: TP/SL from the ACTUAL fill price, not the signal mid (the two
        # were on different scales → fake multi-x PnL). Recompute consistently.
        sig_target = round(min(maker_px + SCALP_TP, 0.99), 4)
        sig_stop = round(max(maker_px - SCALP_SL, 0.01), 4)
        # ── BRAIN: build + score a trade plan, only enter if it says ENTER ──
        rs = risk_state()
        mom_mag = abs(recent[-1] - recent[-1 - MOM_K]) if len(recent) > MOM_K else 0.0
        plan = trade_plan.build_plan({
            "asset": asset, "tf": tf, "cid": cid, "category": category,
            "direction": direction, "momentum_k": MOM_K, "mom_magnitude": mom_mag,
            "entry": round(maker_px, 4), "target": sig_target, "stop": sig_stop,
            "size_usd": SIZE_USD, "spread": round(sask - sbid, 4),
            "chain_flow": chain_flow, "exposure": rs["exposure"],
            "max_exposure": MAX_TOTAL_EXPOSURE, "today_pnl": rs["today_pnl"],
            "halted": rs["halted"],
        })
        trade_plan.log_plan(plan)
        if plan["decision"] != "ENTER":
            log.info("PLAN SKIP %s/%s %s — %s", asset, tf, direction,
                     plan["rationale"])
            continue
        log.info("PLAN %s", plan["rationale"])
        # Scalp hold window: updown uses the real market window; general markets
        # (tf='mkt', far-future/0 end_ts) use a synthetic SCALP_HOLD_SEC window
        # so the time-stop fires on scalp horizon, not the market's resolution.
        m_start, m_end = ctx["market_start_ts"], ctx["market_end_ts"]
        if tf == "mkt" or not m_end or (m_end - now) > SCALP_HOLD_SEC:
            m_start, m_end = now, now + SCALP_HOLD_SEC
        # HONEST FILLS: don't open instantly. Post a PENDING maker limit at the
        # bid; it only becomes a position if price actually returns to the limit
        # (a seller crosses to us) within FILL_TIMEOUT — else it's a MISS. This
        # kills the momentum fill-artifact (chasing → bid never fills the winners).
        pending.append({
            "created_ts": now, "cid": cid, "asset": asset, "tf": tf,
            "token_id": side_tok, "direction": direction,
            "limit": round(maker_px, 4),
            "target": sig_target, "stop": sig_stop,
            "size_usd": SIZE_USD, "start_ts": m_start, "end_ts": m_end,
            "strat": strat, "category": category,
            "chain_flow": round(chain_flow, 2) if chain_flow is not None else None,
            "conviction": plan["conviction"], "rationale": plan["rationale"],
            "meta_pwin": round(pwin, 4) if pwin is not None else None,
        })
        open_cids.add(cid)
        log.info("PEND  %s/%s %s limit=%.3f [%s] conv=%.2f",
                 asset, tf, direction, maker_px, strat, plan["conviction"])
    return positions, pending


def _realized_pnl(since_ts: float = 0.0) -> float:
    """Sum realized PnL ($) from resolved trades (DB), optionally since a ts."""
    tot = 0.0
    for r in db.trades():
        if (r.get("exit_ts") or r.get("closed_ts") or 0) >= since_ts:
            tot += r.get("pnl", 0.0)
    return tot


def risk_state() -> dict:
    """Pro risk snapshot + whether new entries are halted."""
    now = time.time()
    day_start = now - (now % 86400)            # UTC midnight
    today = _realized_pnl(day_start)
    total = _realized_pnl(0.0)
    opens = _load_open()
    exposure = sum(p.get("size_usd", 0) for p in opens)
    halt = None
    if total <= -MAX_DRAWDOWN:
        halt = f"max_drawdown(${total:.2f}<=-{MAX_DRAWDOWN})"
    elif today <= -DAILY_LOSS_LIMIT:
        halt = f"daily_loss(${today:.2f}<=-{DAILY_LOSS_LIMIT})"
    return {"today_pnl": round(today, 2), "total_pnl": round(total, 2),
            "equity": round(START_BANKROLL + total, 2),
            "exposure": round(exposure, 2), "open": len(opens),
            "halted": halt}


# Serializes the load→mutate→save state cycle so the MAS PositionAgent (exits)
# and ExecutionAgent (entries) can own separate phases without clobbering the
# shared kv open/pending state. RLock = same-thread run_once() re-entry is safe.
import threading
_STATE_LOCK = threading.RLock()


def _combined_halt() -> str | None:
    try:
        from . import polymarket_unified_risk as urisk
    except ImportError:
        from agents.polymarket import polymarket_unified_risk as urisk
    return urisk.halted("scalp")   # global OR scalp-team envelope


def manage_positions() -> dict:
    """PositionAgent phase: manage/exit open positions + resolve pending fills.
    Never opens new risk. Always runs (open risk must be managed even when halted)."""
    with _STATE_LOCK:
        positions = _load_open()
        pending = _load_pending()
        positions = _manage_open(positions)
        pending, positions = _resolve_pending(pending, positions)
        _save_open(positions)
        _save_pending(pending)
    return {"open": len(positions), "pending": len(pending)}


def scan_new_entries() -> dict:
    """ExecutionAgent phase: open NEW entries only, gated by the shared risk
    authority. No-ops (and drops stale pending) when halted."""
    with _STATE_LOCK:
        positions = _load_open()
        pending = _load_pending()
        rs = risk_state()
        ch = _combined_halt()
        before = len(positions)
        if rs["halted"]:
            log.warning("RISK HALT — no new entries: %s", rs["halted"])
            pending = []
            reason = rs["halted"]
        elif ch:
            log.warning("COMBINED RISK HALT — no new entries: %s", ch)
            pending = []
            reason = ch
        elif rs["exposure"] >= MAX_TOTAL_EXPOSURE:
            log.info("exposure cap $%.0f reached — no new entries", rs["exposure"])
            reason = "exposure_cap"
        else:
            positions, pending = _scan_entries(positions, pending)
            reason = None
        _save_open(positions)
        _save_pending(pending)
    return {"entered": len(positions) - before, "open": len(positions),
            "pending": len(pending), "halted": reason, **rs}


def run_once() -> dict:
    """Atomic full cycle (CLI / standalone). MAS splits this into
    manage_positions() + scan_new_entries() across two specialized agents."""
    with _STATE_LOCK:
        m = manage_positions()
        s = scan_new_entries()
    return {"open": s["open"], "pending": s["pending"],
            "entered": s.get("entered", 0), "halted": s.get("halted")}


def daemon(interval: int = 20):
    log.info("scalp trader daemon — interval %ds", interval)
    while True:
        try:
            run_once()
        except Exception as e:
            log.warning("loop error: %s", e)
        time.sleep(interval)


def stats() -> dict:
    n = wins = 0
    pnl = 0.0
    mk_n = mk_wins = 0
    for r in db.trades():
        n += 1; wins += r.get("won", 0); pnl += r.get("pnl", 0.0)
        if r.get("markov_confirmed"):
            mk_n += 1; mk_wins += r.get("won", 0)
    if n == 0:
        return {"trades": 0, "note": "no scalp trades yet"}
    return {
        "trades": n, "wins": wins,
        "wr": round(wins / n, 4) if n else 0.0,
        "total_pnl": round(pnl, 2),
        "markov_confirmed_trades": mk_n,
        "markov_confirmed_wr": round(mk_wins / mk_n, 4) if mk_n else None,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--interval", type=int, default=20)
    args = ap.parse_args()
    if args.daemon:
        daemon(interval=args.interval)
    elif args.once:
        print(json.dumps(run_once(), indent=2))
    elif args.stats:
        print(json.dumps(stats(), indent=2))
    else:
        print("Specify --daemon, --once, or --stats")


if __name__ == "__main__":
    main()
