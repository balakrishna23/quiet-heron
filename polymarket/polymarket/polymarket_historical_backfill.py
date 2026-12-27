"""
historical_backfill.py — Reconstruct training rows from past Polymarket resolutions
+ Binance historical klines.

Approach:
    1. Pull resolved BTC/ETH/SOL Up/Down markets from Gamma API.
    2. For each, derive market_start_ts = end_ts - tf_seconds.
    3. Fetch klines ending at start_ts (200 bars + HTF 120 bars + BTC for relative strength).
    4. Compute the kline-derivable subset of v2 features (~16 of 28).
       Lost features (set to 0): book_*, poly_*, smart_money, news_blackout,
                                  funding_*, oi_delta (point-in-time data unavailable).
    5. Write to v2 store as labeled training row with condition_id = histback_<sha>.

This gives us tens of thousands of REAL labeled rows with REAL feature values for
the kline-side signals — far better than the polarity-leaking JSONL imports.

CLI:
    python3 -m agents.polymarket.polymarket_historical_backfill --days 30
    python3 -m agents.polymarket.polymarket_historical_backfill --days 90 --assets BTC,ETH
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
import time
from pathlib import Path
from typing import Iterable

try:
    from . import polymarket_features as ft
    from . import polymarket_feed as feed
    from .polymarket_constants import ASSET_TO_BINANCE, TF_SECONDS, HTF_FOR_TF, GAMMA_HOST
    from .polymarket_store import Decision, Outcome, Store, Trade
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_features as ft, polymarket_feed as feed
    from agents.polymarket.polymarket_constants import (
        ASSET_TO_BINANCE, TF_SECONDS, HTF_FOR_TF, GAMMA_HOST,
    )
    from agents.polymarket.polymarket_store import Decision, Outcome, Store, Trade

log = logging.getLogger("historical_backfill")

# Pacing
BINANCE_REQ_SLEEP_SEC = 0.05   # 20 req/s ceiling; well under 1200/min limit
GAMMA_REQ_SLEEP_SEC = 0.12     # ~8 req/s — Gamma /events tolerates this
PER_MARKET_LOG_EVERY = 100


# ─────────────────────────────────────────────────────────────────────────────
# Gamma fetch — direct slug per boundary timestamp
# ─────────────────────────────────────────────────────────────────────────────
def _fetch_event(slug: str) -> dict | None:
    """Pull one event by its exact slug. Returns the first event dict or None."""
    data = feed._get_json(f"{GAMMA_HOST}/events", params={"slug": slug},
                          timeout=8.0)
    if not isinstance(data, list) or not data:
        return None
    return data[0]


def _parse_resolution(market: dict) -> str | None:
    """Read outcomePrices/outcomes from a market dict. Returns 'UP', 'DOWN', or None."""
    outcome_prices = market.get("outcomePrices")
    outcomes = market.get("outcomes")
    if isinstance(outcome_prices, str):
        try: outcome_prices = json.loads(outcome_prices)
        except Exception: return None
    if isinstance(outcomes, str):
        try: outcomes = json.loads(outcomes)
        except Exception: return None
    if not outcome_prices or not outcomes:
        return None
    winner_idx = next(
        (i for i, p in enumerate(outcome_prices) if float(p) == 1.0),
        None,
    )
    if winner_idx is None:
        return None
    won_str = str(outcomes[winner_idx]).upper()
    if won_str.startswith("UP"):
        return "UP"
    if won_str.startswith("DOWN"):
        return "DOWN"
    return None


def pull_resolved_markets(asset: str, tf: str,
                          start_ts: int, end_ts: int) -> list[dict]:
    """Iterate every TF boundary between start_ts and end_ts, query Gamma /events
    for exact slug, collect resolved markets. Skip unresolved (current/recent)."""
    tf_sec = TF_SECONDS.get(tf, 900)
    # Snap start_ts down + end_ts down to the previous tf boundary
    start_b = (start_ts // tf_sec) * tf_sec
    end_b = (end_ts // tf_sec) * tf_sec
    # Exclude the most recent 2 windows (likely unresolved yet)
    end_b -= tf_sec * 2
    out: list[dict] = []
    n_checked = 0
    n_unresolved = 0
    n_no_event = 0
    ts = start_b
    while ts <= end_b:
        slug = f"{asset.lower()}-updown-{tf}-{ts}"
        event = _fetch_event(slug)
        time.sleep(GAMMA_REQ_SLEEP_SEC)
        n_checked += 1
        if not event:
            n_no_event += 1
            ts += tf_sec
            continue
        markets = event.get("markets") or []
        for m in markets:
            won_side = _parse_resolution(m)
            if not won_side:
                n_unresolved += 1
                continue
            out.append({
                "condition_id": m.get("conditionId") or slug,
                "slug": slug,
                "end_ts": ts,
                "start_ts": ts - tf_sec,
                "won_side": won_side,
                "asset": asset,
                "tf": tf,
            })
            break  # one market per event
        ts += tf_sec
        if n_checked % 500 == 0:
            log.info("    %s/%s probed %d boundaries, found %d resolved",
                     asset, tf, n_checked, len(out))
    log.info("    %s/%s probed=%d  found=%d  no_event=%d  unresolved=%d",
             asset, tf, n_checked, len(out), n_no_event, n_unresolved)
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Feature reconstruction for a market
# ─────────────────────────────────────────────────────────────────────────────
def _features_at_decision(asset: str, tf: str, start_ts: int) -> dict | None:
    """Compute v2 features as they would have been at market_start_ts.
    Returns features dict, or None if data unavailable.

    Reconstructible from klines: rsi/macd/bb/obv/cvd divergences, vwap_fade,
    htf_rsi/macd/bb, liq_cluster, rel_strength_btc, ofi, realized_vol,
    regime, htf_align, time_elapsed_pct.

    NOT reconstructible (set to 0/None): book_*, poly_*, funding_extreme,
    funding_momentum, oi_delta, smart_money, news_blackout."""
    symbol = ASSET_TO_BINANCE.get(asset)
    if not symbol:
        return None
    # Klines ending AT start_ts (decision point) — endTime is exclusive in Binance,
    # so use start_ts in ms.
    end_ms = int(start_ts) * 1000
    kl = feed.fetch_binance_klines_until(symbol, tf, end_ms, limit=200)
    time.sleep(BINANCE_REQ_SLEEP_SEC)
    if not kl or len(kl) < 30:
        return None
    htf = feed.fetch_binance_klines_until(symbol, HTF_FOR_TF.get(tf, "1h"),
                                          end_ms, limit=120)
    time.sleep(BINANCE_REQ_SLEEP_SEC)
    btc_kl = None
    if asset != "BTC":
        btc_kl = feed.fetch_binance_klines_until("BTCUSDT", tf, end_ms, limit=200)
        time.sleep(BINANCE_REQ_SLEEP_SEC)

    ctx = {
        "asset": asset,
        "tf": tf,
        "hour_utc": int((start_ts // 3600) % 24),
        # NOTE: binance_symbol intentionally omitted so book_imbalance, book_depth_ratio,
        # book_wall, funding_extreme, funding_momentum, oi_delta all return None.
        # Those features depend on live state we can't reconstruct at historical timestamps.
        "market_start_ts": start_ts,
        "market_end_ts": start_ts + TF_SECONDS.get(tf, 900),
        "htf_klines": htf,
        "btc_klines": btc_kl,
        # Empty book stubs so compute_all's pre-fetch sees them already populated
        "binance_book": {"bids": [], "asks": []},
        "poly_book": {"bids": [], "asks": []},
        # No up_token_id so poly_* features short-circuit to None
    }
    feats = ft.compute_all(kl, ctx)
    # Defense in depth: force-zero any feature that requires point-in-time data
    # we can't reconstruct, even if a fn accidentally returned a live value.
    LEAK_PRONE = (
        "book_imbalance", "book_depth_ratio", "book_wall",
        "funding_extreme", "funding_momentum", "oi_delta",
        "poly_velocity", "poly_implied_p", "poly_spread_pct", "poly_book_imbalance",
        "smart_money", "news_blackout",
    )
    for k in LEAK_PRONE:
        if k in feats:
            feats[k] = None if k == "smart_money" else 0.0
    return feats


# ─────────────────────────────────────────────────────────────────────────────
# Main loop
# ─────────────────────────────────────────────────────────────────────────────
def backfill(days: int = 30,
             assets: Iterable[str] = ("BTC", "ETH", "SOL"),
             tfs: Iterable[str] = ("15m", "1h"),
             max_markets: int | None = None) -> dict:
    """End-to-end historical backfill. Writes to v2 Store."""
    st = Store()

    # Pre-collect existing condition_ids to dedupe
    existing: set[str] = set()
    with st._conn() as cx:
        rows = cx.execute(
            "SELECT condition_id FROM decisions WHERE condition_id LIKE 'histback_%'"
        ).fetchall()
        for r in rows:
            existing.add(r["condition_id"])

    now = int(time.time())
    start_ts = now - (days * 86400)
    end_ts = now

    # Phase 1: pull resolved market list
    log.info("phase 1 — gamma pull (%d days, assets=%s, tfs=%s)",
             days, ",".join(assets), ",".join(tfs))
    all_markets: list[dict] = []
    for a in assets:
        for tf in tfs:
            log.info("  pulling %s/%s ...", a, tf)
            ms = pull_resolved_markets(a, tf, start_ts, end_ts)
            log.info("    got %d resolved markets", len(ms))
            all_markets.extend(ms)
    log.info("total resolved markets: %d", len(all_markets))

    if max_markets:
        all_markets = all_markets[:max_markets]
        log.info("capped to %d markets", len(all_markets))

    # Phase 2: per-market feature reconstruction + store insert
    log.info("phase 2 — feature reconstruction + insert")
    n_imported = n_dup = n_skip_klines = 0
    by_asset: dict = {}
    for i, m in enumerate(all_markets):
        cid_hash = hashlib.sha1((m.get("condition_id") or m["slug"]).encode()).hexdigest()[:16]
        cid = f"histback_{cid_hash}"
        if cid in existing:
            n_dup += 1
            continue
        feats = _features_at_decision(m["asset"], m["tf"], m["start_ts"])
        if feats is None:
            n_skip_klines += 1
            continue
        existing.add(cid)

        actual_up = 1 if m["won_side"] == "UP" else 0
        # Match historical labeling: we "bet" the side that won so won=1.
        # Direction is recorded as the actual outcome (lets WF reconstruct actual_up).
        direction = m["won_side"]
        ctx_dict = {
            "asset": m["asset"], "tf": m["tf"],
            "hour_utc": int((m["start_ts"] // 3600) % 24),
        }

        dec = Decision(
            ts=int(m["start_ts"]),
            asset=m["asset"], tf=m["tf"],
            condition_id=cid,
            p_up=0.5, edge=0.0,
            action="TRADE", direction=direction,
            reason="historical_backfill",
            gates_passed="", gates_failed="",
            model_version="histback",
            config_version="histback",
        )
        decision_id = st.log_decision(dec, features=feats, context=ctx_dict)
        t = Trade(
            ts=int(m["start_ts"]),
            decision_id=decision_id,
            asset=m["asset"], tf=m["tf"],
            condition_id=cid,
            token_id="histback",
            direction=direction,
            entry_price=0.5, size_usd=1.0,
            status="CLOSED",
            order_id="histback",
            model_version="histback",
            config_version="histback",
        )
        trade_id = st.log_trade(t)
        st.log_outcome(Outcome(
            trade_id=trade_id,
            won=1,                            # by construction (we labeled the winner)
            pnl=1.0,
            exit_price=1.0,
            resolved_ts=int(m["end_ts"]),
            source="histback",
        ))
        n_imported += 1
        by_asset[m["asset"]] = by_asset.get(m["asset"], 0) + 1
        if (i + 1) % PER_MARKET_LOG_EVERY == 0:
            log.info("  progress %d/%d imported=%d dup=%d skip=%d",
                     i + 1, len(all_markets), n_imported, n_dup, n_skip_klines)

    return {
        "markets_seen": len(all_markets),
        "imported": n_imported,
        "duplicates": n_dup,
        "skipped_klines": n_skip_klines,
        "by_asset": by_asset,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--assets", default="BTC,ETH,SOL")
    ap.add_argument("--tfs", default="15m,1h")
    ap.add_argument("--max-markets", type=int, default=None)
    args = ap.parse_args()

    result = backfill(
        days=args.days,
        assets=[a.strip().upper() for a in args.assets.split(",")],
        tfs=[t.strip() for t in args.tfs.split(",")],
        max_markets=args.max_markets,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
