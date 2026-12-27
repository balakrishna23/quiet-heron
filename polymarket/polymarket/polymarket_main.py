"""
main.py — Orchestrator.

run_once():
    state ← store.load_state()
    if risk.should_halt(state): return
    markets ← feed.discover_markets()
    for market in markets:
        features ← features.compute(market_ctx, klines)
        decision ← strategy.decide(features, model, state, market_ctx)
        store.log_decision(decision, features)
        if decision.action == "TRADE":
            order ← execution.place_market_buy(...)
            store.log_trade(order)
    resolutions ← execution.check_resolutions(open_condition_ids)
    for r in resolutions: store.log_outcome(r)
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from . import polymarket_execution as execution, polymarket_feed as feed, polymarket_features as features, polymarket_model as model_mod, polymarket_risk as risk, polymarket_strategy as strategy
from .polymarket_constants import (
    ASSETS, TIMEFRAMES, ASSET_TO_BINANCE,
    CONFIG_VERSION, tf_seconds, htf_for,
)
from .polymarket_store import Decision as DBDecision, Outcome, Store, Trade
from .polymarket_strategy import Decision as StratDecision

log = logging.getLogger("polymarket")

RETRAIN_EVERY_N_OUTCOMES = 50

DEFAULT_COPYTRADE_DB = os.environ.get(
    "COPYTRADE_DB_PATH",
    str(Path(__file__).parent.parent / "copytrade" / "data" / "copytrade.db"),
)


def _hour_utc() -> int:
    return datetime.now(timezone.utc).hour


def _today_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _maybe_daily_reset(st: Store) -> None:
    """Reset daily counters at midnight UTC. Snapshot bankroll for daily-drawdown halt."""
    today = _today_utc()
    last = st.get_state("last_reset_day", "")
    if last != today:
        st.set_state("daily_trade_count", 0)
        st.set_state("daily_pnl", 0.0)
        st.set_state("last_reset_day", today)
        # Snapshot bankroll at day open so daily-drawdown halt has a baseline
        current_bankroll = st.get_state("bankroll", 6.0)
        st.set_state("day_open_bankroll", current_bankroll)
        log.info("daily reset — %s (day_open_bankroll=%.2f)", today, current_bankroll)


def _market_ctx_from_book(book: dict | None) -> dict:
    if not book:
        return {"best_bid": None, "best_ask": None}
    bid = book["bids"][0][0] if book.get("bids") else None
    ask = book["asks"][0][0] if book.get("asks") else None
    return {"best_bid": bid, "best_ask": ask}


def _enrich_state_with_opens(state: dict, st: Store) -> dict:
    opens = st.open_trades()
    state["open_positions"] = [
        {"asset": o["asset"], "direction": o["direction"], "size_usd": o["size_usd"]}
        for o in opens
    ]
    return state


def _build_context(asset: str, tf: str, market: dict, htf_klines,
                   poly_prev: tuple[float, int] | None = None) -> dict:
    tokens = market.get("tokens") or []
    up_token = tokens[0] if tokens else None
    down_token = tokens[1] if len(tokens) > 1 else None
    ctx = {
        "asset": asset,
        "tf": tf,
        "hour_utc": _hour_utc(),
        "binance_symbol": ASSET_TO_BINANCE.get(asset),
        "up_token_id": up_token,
        "down_token_id": down_token,
        "condition_id": market.get("condition_id"),  # for whale_tracker
        "market_start_ts": market.get("end_ts", 0) - tf_seconds(tf),
        "market_end_ts": market.get("end_ts", 0),
        "htf_klines": htf_klines,
        "copytrade_db_path": DEFAULT_COPYTRADE_DB,
    }
    if poly_prev is not None:
        prev_price, age = poly_prev
        ctx["poly_price_prev"] = prev_price
        ctx["poly_price_prev_ts"] = int(time.time()) - int(age)
    return ctx


def _maybe_retrain(st: Store, mdl: model_mod.Model | model_mod.RegimeModel,
                   paper: bool) -> model_mod.Model | model_mod.RegimeModel:
    """Auto-retrain when 50+ new outcomes accumulated since last retrain.

    Returns updated model (new if retrained, same object if not).
    Does NOT retrain in live mode if fewer than 200 total training rows.
    """
    last_retrain_ts = st.get_state("last_retrain_ts", 0)
    new_count = st.new_outcomes_since(int(last_retrain_ts))
    if new_count < RETRAIN_EVERY_N_OUTCOMES:
        return mdl

    log.info("AUTO-RETRAIN: %d new outcomes since last retrain — retraining...", new_count)
    rows = st.decisions_for_training(since_ts=0)
    train_rows = []
    n_skipped_histback = 0
    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        # Skip histback rows — won=1 by construction skews regime label distribution
        cid = r.get("condition_id") or ""
        if cid.startswith("histback_"):
            n_skipped_histback += 1
            continue
        won = int(r["won"])
        bet_up = (r.get("direction") == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
        train_rows.append({
            "features": json.loads(r["features_json"]),
            "context": json.loads(r.get("context_json") or "{}"),
            "actual_up": actual_up,
        })
    if n_skipped_histback:
        log.info("excluded %d histback rows from training", n_skipped_histback)

    if len(train_rows) < 50:
        log.info("AUTO-RETRAIN skipped — only %d labeled rows", len(train_rows))
        return mdl

    try:
        new_mdl = model_mod.train_regime_models(train_rows)
        new_mdl.save()
        st.set_state("last_retrain_ts", int(time.time()))
        specialists = len(new_mdl.regime_models) if hasattr(new_mdl, 'regime_models') else 0
        log.info("AUTO-RETRAIN done: n=%d specialists=%d v=%s",
                 new_mdl.n_train, specialists, new_mdl.version[:8])
        return new_mdl
    except Exception as e:
        log.warning("AUTO-RETRAIN failed: %s", e)
        return mdl


def run_once(st: Store, mdl: model_mod.Model, paper: bool = True,
             client=None) -> dict:
    """One full decision cycle. Returns summary dict."""
    _maybe_daily_reset(st)
    state = st.load_state()
    state = _enrich_state_with_opens(state, st)

    # Apply auto-applied analyzer recommendations (param tunes etc.)
    from . import polymarket_overrides as ovr
    ovr.apply_overrides()

    halt, reason = risk.should_halt(state)
    if halt:
        # should_halt may have mutated state (set halt_until_ts cooldown, cleared streak after expiry).
        # Persist so the cooldown survives subsequent cycles and eventually expires.
        st.save_state(state)
        log.warning("HALT: %s", reason)
        return {"halted": True, "reason": reason, "decisions": 0}
    # Even when not halted, should_halt may have cleared expired-cooldown state.
    # Persist to commit the reset.
    st.save_state(state)

    markets = feed.discover_markets(ASSETS, TIMEFRAMES)
    log.info("Discovered %d markets", len(markets))

    n_decisions = 0
    n_trades = 0
    for m in markets:
        asset = m["asset"]
        tf = m["tf"]
        symbol = ASSET_TO_BINANCE.get(asset)
        if not symbol:
            continue
        klines = feed.fetch_binance_klines(symbol, tf, limit=200)
        if not klines:
            continue
        htf_klines = feed.fetch_binance_klines(symbol, htf_for(tf), limit=120)

        # fetch poly book early so we can stash mid-price + supply prev for velocity
        tokens = m.get("tokens") or []
        up_tok_pre = tokens[0] if tokens else None
        book = feed.fetch_polymarket_book(up_tok_pre) if up_tok_pre else None
        poly_prev = st.get_token_price_prev(up_tok_pre) if up_tok_pre else None
        if up_tok_pre and book:
            bid = book["bids"][0][0] if book.get("bids") else None
            ask = book["asks"][0][0] if book.get("asks") else None
            cur_mid = ((bid + ask) / 2) if (bid and ask) else (bid or ask)
            if cur_mid is not None:
                st.set_token_price(up_tok_pre, cur_mid)

        ctx = _build_context(asset, tf, m, htf_klines, poly_prev=poly_prev)
        feats = features.compute_all(klines, ctx)

        # market book ctx (UP side)
        up_tok = ctx.get("up_token_id")
        up_book_ctx = _market_ctx_from_book(book)
        market_ctx = {
            "asset": asset, "tf": tf,
            "hour_utc": ctx["hour_utc"],
            **up_book_ctx,
        }

        decision: StratDecision = strategy.decide(
            feats, mdl, state, market_ctx, config_version=CONFIG_VERSION
        )

        db_dec = DBDecision(
            ts=int(time.time()),
            asset=asset, tf=tf,
            condition_id=m.get("condition_id", ""),
            p_up=decision.p_up,
            edge=decision.edge,
            action=decision.action,
            direction=decision.direction,
            reason=decision.reason,
            gates_passed=",".join(decision.gates_passed),
            gates_failed=",".join(decision.gates_failed),
            model_version=decision.model_version,
            config_version=decision.config_version,
        )
        decision_id = st.log_decision(db_dec, features=feats, context=ctx)
        n_decisions += 1

        if decision.action != "TRADE":
            log.info("%s/%s SKIP p=%.3f reason=%s", asset, tf,
                     decision.p_up, decision.reason)
            continue

        # Size — use each side's own book. MAKER economics: enter at the bid
        # (or 1 tick inside), NOT the ask. Crossing the spread pays the
        # ~−1.12%/trade "Optimism Tax"; posting maker earns it instead.
        if decision.direction == "UP":
            side_token = up_tok
            side_bid = market_ctx.get("best_bid")
            side_ask = market_ctx.get("best_ask")
        else:
            side_token = ctx.get("down_token_id")
            down_book = feed.fetch_polymarket_book(side_token) if side_token else None
            dn_ctx = _market_ctx_from_book(down_book)
            side_bid = dn_ctx.get("best_bid")
            side_ask = dn_ctx.get("best_ask")
        if not side_token or not side_ask:
            log.warning("%s/%s TRADE skipped — no token/ask", asset, tf)
            continue
        # Maker entry price (does not cross spread)
        maker_price = execution.maker_buy_price(side_bid, side_ask)
        entry_px = maker_price if maker_price else side_ask
        size_usd = risk.kelly_size(
            p=(decision.p_up if decision.direction == "UP" else 1 - decision.p_up),
            price=entry_px,
            balance=float(state.get("bankroll", 6.0)),
        )
        if size_usd <= 0:
            log.info("%s/%s skip — kelly=0", asset, tf)
            continue

        # Place — maker (limit) order; falls back to market only if maker unsupported
        if paper or client is None:
            order_id = f"paper_{int(time.time())}"
            order_ok = True
            err = ""
        else:
            res = execution.place_limit_buy(client, side_token, entry_px, size_usd)
            if not res.success and res.error == "no_limit_order_support":
                res = execution.place_market_buy(client, side_token, size_usd)
                entry_px = side_ask  # taker fill → record ask
            order_ok = res.success
            order_id = res.order_id
            err = res.error

        trade = Trade(
            ts=int(time.time()),
            decision_id=decision_id,
            asset=asset, tf=tf,
            condition_id=m.get("condition_id", ""),
            token_id=side_token,
            direction=decision.direction,
            entry_price=entry_px,
            size_usd=size_usd,
            status="OPEN" if order_ok else "FAILED",
            order_id=order_id,
            model_version=decision.model_version,
            config_version=CONFIG_VERSION,
        )
        st.log_trade(trade)
        if order_ok:
            n_trades += 1
            log.info("%s/%s TRADE %s p=%.3f size=$%.2f", asset, tf,
                     decision.direction, decision.p_up, size_usd)
        else:
            log.warning("%s/%s ORDER FAIL: %s", asset, tf,
                        execution.diagnose_failure(err))

    # Resolutions
    unresolved = st.unresolved_trades()
    unresolved_cids = list({u["condition_id"] for u in unresolved if u.get("condition_id")})
    resolutions = execution.check_resolutions(unresolved_cids) if unresolved_cids else []
    for r in resolutions:
        for t in unresolved:
            if t["condition_id"] != r["condition_id"]:
                continue
            won = 1 if t["direction"] == r["won_side"] else 0
            # PnL: paid entry_price * size_usd / entry_price ≈ size_usd as shares;
            # on win, payout = 1.00 per share, so PnL = size_usd * (1/entry - 1) if won
            # on loss, PnL = -size_usd.
            entry = max(float(t["entry_price"]), 0.001)
            size_usd = float(t["size_usd"])
            shares = size_usd / entry
            pnl = (shares * 1.0 - size_usd) if won else -size_usd
            st.log_outcome(Outcome(
                trade_id=t["id"], won=won, pnl=pnl,
                exit_price=1.0 if won else 0.0,
                resolved_ts=r["resolved_ts"], source="oracle",
            ))
            st.update_trade_status(t["id"], "CLOSED")
            # update state streak & cooldown
            state = (risk.on_win(state) if won
                     else risk.on_loss(state, t["asset"]))
            state = risk.record_pnl(state, pnl)
            state["bankroll"] = float(state.get("bankroll", 6.0)) + pnl

    state["daily_trade_count"] = int(state.get("daily_trade_count", 0)) + n_trades
    st.save_state(state)
    st.prune_token_prices()  # keep token_prices table lean

    return {
        "halted": False, "decisions": n_decisions,
        "trades": n_trades, "resolutions": len(resolutions),
    }


def main_loop(paper: bool = True, interval: int = 60):
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    st = Store()
    mdl = model_mod.load_latest() or model_mod.empty_model()
    client = None if paper else execution.init_client()
    while True:
        try:
            res = run_once(st, mdl, paper=paper, client=client)
            log.info("cycle: %s", res)
            # auto-retrain check after every cycle
            mdl = _maybe_retrain(st, mdl, paper=paper)
        except KeyboardInterrupt:
            log.info("interrupt — exiting")
            break
        except Exception as e:
            log.exception("cycle error: %s", e)
        time.sleep(interval)
