"""
helper_polymarket.py — Polymarket market discovery, order execution,
position management (sell / redeem / sweep), and CLOB client cache.

Depends on: helper_config, helper_indicators
"""

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import re, time, json, requests
from datetime import datetime, timezone, timedelta

from helpers.helper_config import (
    HOST, GAMMA_HOST, CHAIN_ID, PRIVATE_KEY, FUNDER, SIG_TYPE,
    MIN_SECS_REMAINING, ENTRY_WINDOW_PCT,
    STOP_LOSS_FLOOR, MID_WINDOW_LOCK, TAKE_PROFIT, STOP_LOSS,
    BET_MIN,
    log, journal_entry,
)
from helpers.helper_indicators import api_get, _SESSION

try:
    from py_clob_client.client import ClobClient
    from py_clob_client.clob_types import (
        MarketOrderArgs, OrderArgs, OrderType, BalanceAllowanceParams, AssetType
    )
    HAS_CLOB = True
except ImportError:
    HAS_CLOB = False


# ═══════════════════════════════════════════════════════════════════════════════
# CLOB CLIENT CACHE
# ═══════════════════════════════════════════════════════════════════════════════

_clob_cache = {"client": None, "created_at": 0}
_CLOB_TTL   = 1800  # re-auth every 30 minutes


def _get_clob_client(force_refresh=False):
    """Get or create a cached ClobClient. Re-creates only if TTL expired or forced."""
    now = time.time()
    if (not force_refresh
            and _clob_cache["client"]
            and (now - _clob_cache["created_at"]) < _CLOB_TTL):
        return _clob_cache["client"]

    client = ClobClient(HOST, key=PRIVATE_KEY, chain_id=CHAIN_ID,
                        signature_type=SIG_TYPE, funder=FUNDER)
    creds = None
    for _auth_attempt in range(1, 4):
        try:
            creds = client.create_or_derive_api_creds()
            break
        except Exception as _auth_err:
            if _auth_attempt < 3:
                log.warning(f"Auth attempt {_auth_attempt}/3 failed ({_auth_err}); "
                            f"retrying in {_auth_attempt * 5}s…")
                time.sleep(_auth_attempt * 5)
            else:
                raise
    client.set_api_creds(creds)
    log.info(f"Auth OK  api_key={creds.api_key[:14]}...")
    _clob_cache["client"]     = client
    _clob_cache["created_at"] = now
    return client


def _purge_stale_connections():
    """Clear idle keepalive sockets that the server already closed (prevents CLOSE_WAIT)."""
    try:
        for prefix in ("https://", "http://"):
            adapter = _SESSION.get_adapter(prefix)
            if hasattr(adapter, 'poolmanager'):
                adapter.poolmanager.clear()
        if _clob_cache.get("client"):
            try:
                client = _clob_cache["client"]
                if hasattr(client, '_session'):
                    for prefix in ("https://", "http://"):
                        adapter = client._session.get_adapter(prefix)
                        if hasattr(adapter, 'poolmanager'):
                            adapter.poolmanager.clear()
            except Exception:
                pass
    except Exception:
        pass


# ═══════════════════════════════════════════════════════════════════════════════
# UTILITIES
# ═══════════════════════════════════════════════════════════════════════════════

def parse_ids(raw):
    if isinstance(raw, list): return raw
    if isinstance(raw, str):  return json.loads(raw)
    return []


# ═══════════════════════════════════════════════════════════════════════════════
# MARKET RESOLUTION LOOKUP
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_market_resolution(slug: str) -> str | None:
    """
    Query Gamma API for a resolved market.
    Returns "Up", "Down", or None if not yet resolved.
    """
    try:
        r = api_get(f"{GAMMA_HOST}/events", params={"slug": slug}, timeout=10)
        events = r.json()
        for ev in events:
            for m in ev.get("markets", []):
                if m.get("resolved"):
                    winner = m.get("winner") or m.get("winnerOutcome") or ""
                    if winner:
                        return str(winner)
                    ids = parse_ids(m.get("clobTokenIds") or [])
                    outcomes = m.get("outcomes", [])
                    if len(ids) >= 2 and len(outcomes) >= 2:
                        return None
    except Exception as e:
        log.debug(f"fetch_market_resolution({slug}): {e}")
    return None


def fetch_window_candle_ohlc(resolution_ts: int, interval: str = "5m",
                              symbol: str = "BTCUSDT") -> tuple:
    """
    Fetch the specific candle for the window ending at resolution_ts.
    Works for BTC, ETH, SOL and any Binance symbol — pass symbol= accordingly.
    Works for 5m, 15m, 1h intervals.
    Returns (open_price, close_price) or (None, None) on failure.
    """
    from helpers.helper_config import BINANCE_KLINE, BINANCE_FUTURES_KLINE
    window_secs    = {"1h": 3600, "15m": 900}.get(interval, 300)
    window_open_ms = (resolution_ts - window_secs) * 1000
    window_end_ms  = resolution_ts * 1000
    params = {
        "symbol": symbol, "interval": interval,
        "startTime": window_open_ms, "endTime": window_end_ms,
        "limit": 1
    }
    for url in [BINANCE_KLINE, BINANCE_FUTURES_KLINE]:
        try:
            r = _SESSION.get(url, params=params, timeout=6)
            if r.status_code == 200:
                data = r.json()
                if data:
                    o, c = float(data[0][1]), float(data[0][4])
                    log.debug(f"  Window candle [{resolution_ts}]: open={o:.2f} close={c:.2f}")
                    return o, c
        except Exception:
            pass
    return None, None


# ═══════════════════════════════════════════════════════════════════════════════
# MARKET DISCOVERY
# ═══════════════════════════════════════════════════════════════════════════════

MAX_WINDOW_SECS_15M = 1080   # 15m: within ~18 min
MAX_WINDOW_SECS_1H  = 3720   # 1h:  within ~62 min


def find_active_market(slug_prefix: str, interval: str) -> dict | None:
    """
    Generic market finder for any asset (BTC/ETH/SOL) and interval (15m/1h).

    Tries TWO windows in priority order:
      1. CURRENT window (window0) — the in-progress candle right now.
      2. NEXT window (window1) — the upcoming candle.

    slug_prefix examples: "btc-updown", "eth-updown", "sol-updown"
    interval examples: "15m", "1h"
    """
    interval_mins_map = {"15m": 15, "1h": 60}
    max_secs_map      = {"15m": MAX_WINDOW_SECS_15M, "1h": MAX_WINDOW_SECS_1H}

    interval_mins = interval_mins_map.get(interval, 15)
    max_secs      = max_secs_map.get(interval, MAX_WINDOW_SECS_15M)
    now_utc       = datetime.now(timezone.utc)

    if interval == "1h":
        window1 = now_utc.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    else:
        remainder = now_utc.minute % interval_mins
        add_mins  = (interval_mins - remainder) if remainder != 0 else interval_mins
        window1   = now_utc.replace(second=0, microsecond=0) + timedelta(minutes=add_mins)

    secs_left = (window1 - now_utc).total_seconds()
    if secs_left < MIN_SECS_REMAINING or secs_left > max_secs:
        log.debug(f"  [{slug_prefix}][{interval}] out of range ({secs_left:.0f}s) — skipping")
        return None

    window_total_secs  = interval_mins * 60
    min_secs_for_entry = window_total_secs * (1.0 - ENTRY_WINDOW_PCT)
    if secs_left < min_secs_for_entry:
        pct_elapsed = (1.0 - secs_left / window_total_secs) * 100
        log.debug(f"  [{slug_prefix}][{interval}] too late to enter — {pct_elapsed:.0f}% elapsed "
                  f"({secs_left:.0f}s left, need >= {min_secs_for_entry:.0f}s) — skipping")
        return None

    # ── Attempt 1: CURRENT in-progress window ────────────────────────────────
    if interval != "1h":
        window0_start = window1 - timedelta(minutes=interval_mins)
        slug0 = f"{slug_prefix}-{interval}-{int(window0_start.timestamp())}"
        log.debug(f"  [{slug_prefix}][{interval}] Trying CURRENT window {slug0[-16:]} ({secs_left:.0f}s left)")
        try:
            r0 = api_get(f"{GAMMA_HOST}/events", params={"slug": slug0}, timeout=10)
            events0 = r0.json()
            if events0:
                result0 = _parse_market_event(events0,
                                              slug_pattern=f"{slug_prefix}-{interval}",
                                              require_within_secs=max_secs)
                if result0:
                    result0["interval"] = interval
                    log.info(f"  [{slug_prefix}][{interval}] CURRENT window open ({secs_left:.0f}s left) ✓")
                    return result0
        except Exception as e:
            log.debug(f"  [{slug_prefix}][{interval}] current window failed: {e}")

    # ── Attempt 2: NEXT window (standard fallback) ────────────────────────────
    slug1 = f"{slug_prefix}-{interval}-{int(window1.timestamp())}"
    log.debug(f"  [{slug_prefix}][{interval}] Trying NEXT window {slug1[-16:]}")
    try:
        r = api_get(f"{GAMMA_HOST}/events", params={"slug": slug1}, timeout=10)
        events = r.json()
        if events:
            result = _parse_market_event(events,
                                         slug_pattern=f"{slug_prefix}-{interval}",
                                         require_within_secs=max_secs)
            if result:
                result["interval"] = interval
                return result
    except Exception as e:
        log.debug(f"  [{slug_prefix}][{interval}] next window failed: {e}")

    return None


def _parse_market_event(events: list, slug_pattern: str = "btc-updown-15m",
                         require_within_secs: int = MAX_WINDOW_SECS_15M) -> dict | None:
    """
    Generic parser for Up/Down events.
    Returns market info ONLY if it resolves within require_within_secs from now.
    Rejects far-future (pre-listed) markets.
    """
    if not events:
        return None
    now = datetime.now(timezone.utc)

    for ev in events:
        slug = ev.get("slug", "")
        if slug_pattern not in slug:
            continue
        for m in ev.get("markets", []):
            if not m.get("acceptingOrders", True):
                continue
            ids = parse_ids(m.get("clobTokenIds") or [])
            if len(ids) < 2:
                continue

            end_ts = None
            for key in ("endDate", "endDateIso"):
                end_str = m.get(key) or ev.get(key) or ""
                if end_str:
                    try:
                        end_ts = datetime.fromisoformat(end_str.replace("Z", "+00:00"))
                        break
                    except Exception:
                        pass

            if end_ts is None:
                continue

            secs_left = (end_ts - now).total_seconds()
            if secs_left < 0:
                log.debug(f"  Market already resolved ({slug})")
                continue
            if secs_left > require_within_secs:
                log.warning(f"  REJECTED far-future market: {slug} resolves in {secs_left/3600:.1f}h")
                continue

            outcomes  = m.get("outcomes", [])
            up_idx, down_idx = 0, 1
            if isinstance(outcomes, list) and len(outcomes) >= 2:
                for i, o in enumerate(outcomes):
                    ol = (o.lower() if isinstance(o, str) else "")
                    if ol in ("up", "yes", "higher"):   up_idx = i
                    elif ol in ("down", "no", "lower"): down_idx = i

            bid = float(m.get("bestBid") or 0)
            ask = float(m.get("bestAsk") or 0)

            log.info(f"  FOUND live market: {m.get('question','?')} | "
                     f"resolves in {secs_left:.0f}s | bid={bid} ask={ask}")

            return {
                "event": ev, "market": m,
                "up_token_id":   ids[up_idx],
                "down_token_id": ids[down_idx],
                "question":   m.get("question") or ev.get("title", "BTC Up/Down"),
                "slug":       slug,
                "condition_id": m.get("conditionId") or "",
                "end_ts":     end_ts,
                "secs_left":  secs_left,
                "bid": bid, "ask": ask, "outcomes": outcomes,
            }

    return None


# ═══════════════════════════════════════════════════════════════════════════════
# ORDER EXECUTION
# ═══════════════════════════════════════════════════════════════════════════════

def _try_sell(client, token_id: str, size: float) -> dict | None:
    """Attempt a market SELL (FOK). Returns response or None."""
    try:
        args = MarketOrderArgs(token_id=token_id, amount=size, side="SELL", order_type=OrderType.FOK)
        return client.post_order(client.create_market_order(args), OrderType.FOK)
    except Exception as e:
        log.error(f"  _try_sell: {e}")
        return None


def _try_redeem(client, condition_id: str) -> dict | None:
    """
    Attempt to redeem resolved position via CLOB /redeem endpoint (L2 HMAC auth).
    Falls back gracefully if endpoint returns 404.
    """
    try:
        import json as _json, time as _time
        from py_clob_client.signing.hmac import build_hmac_signature

        creds = getattr(client, "creds", None)
        if creds is None:
            log.warning("  _try_redeem: client.creds not set — skipping")
            return None

        body       = {"conditionId": condition_id}
        serialized = _json.dumps(body, separators=(",", ":"), ensure_ascii=False)
        timestamp  = str(int(_time.time()))
        sig = build_hmac_signature(
            secret=creds.api_secret,
            timestamp=timestamp,
            method="POST",
            requestPath="/redeem",
            body=serialized,
        )
        headers = {
            "POLY_ADDRESS":    FUNDER,
            "POLY_SIGNATURE":  sig,
            "POLY_TIMESTAMP":  timestamp,
            "POLY_API_KEY":    creds.api_key,
            "POLY_PASSPHRASE": creds.api_passphrase,
            "Content-Type":    "application/json",
        }

        resp = requests.post(f"{HOST}/redeem", headers=headers, data=serialized, timeout=12)

        if resp.status_code == 200:
            result = resp.json()
            log.info(f"  _try_redeem OK: {result}")
            return result
        elif resp.status_code == 404:
            log.info("  _try_redeem: /redeem endpoint not available (404) — check_and_sell fallback will claim next cycle")
            return None
        else:
            log.warning(f"  _try_redeem HTTP {resp.status_code}: {resp.text[:200]}")
            return None

    except Exception as e:
        log.warning(f"  _try_redeem: {e}")

    return None


def _classify_order_error(err_str: str) -> tuple[str, bool]:
    """Classify a Polymarket order error → (error_class, is_recoverable)."""
    e = err_str.lower()
    if "max accuracy" in e or "decimal" in e:    return "DECIMAL_PRECISION", True
    if "min size" in e or "minimum" in e:         return "MIN_SIZE", True
    if "fully filled" in e or "fok" in e:         return "FOK_NO_FILL", True
    if "insufficient" in e or "balance" in e:     return "INSUFFICIENT_BALANCE", False
    if "no orderbook" in e or "404" in e:         return "NO_ORDERBOOK", False
    if "rate limit" in e or "429" in e:           return "RATE_LIMIT", True
    if "timeout" in e or "timed out" in e:        return "TIMEOUT", True
    if "nonce" in e:                              return "NONCE_ERROR", True
    return "UNKNOWN", False


def place_buy(client, token_id: str, amount: float, max_price: float = None):
    """
    Place a BUY order as a GTC limit order at max_price (ask + 2c buffer).
    Returns dict with Polymarket response on success, or failure dict on error.
    """
    try:
        if max_price and max_price > 0 and max_price < 1.0:
            max_price = float(f"{min(max_price + 0.02, 0.99):.2f}")
            size      = max(1, int(amount / max_price))
            usdc_cost = float(f"{size * max_price:.2f}")
            while usdc_cost < 1.0 and max_price > 0:
                size += 1
                usdc_cost = float(f"{size * max_price:.2f}")
            if size < 5:
                size = 5
                usdc_cost = float(f"{size * max_price:.2f}")
            log.info(f"  place_buy: price={max_price:.2f} size={size} usdc=${usdc_cost:.2f}")
            args = OrderArgs(token_id=token_id, price=max_price, size=float(size), side="BUY")
            signed = client.create_order(args)
            resp = client.post_order(signed, OrderType.GTC)
            log.info(f"  Limit BUY (GTC): {size} contracts @ {max_price:.2f} (${usdc_cost:.2f})")
            return resp
        else:
            log.warning("  place_buy: no max_price set — using market order")
            args = MarketOrderArgs(token_id=token_id, amount=amount,
                                   side="BUY", order_type=OrderType.FOK)
            return client.post_order(client.create_market_order(args), OrderType.FOK)
    except Exception as e:
        err_str = str(e)
        log.error(f"place_buy: {e}")
        error_class, recoverable = _classify_order_error(err_str)
        return {
            "success":          False,
            "error":            err_str,
            "error_class":      error_class,
            "price":            max_price or 0,
            "size":             size if 'size' in dir() else 0,
            "usdc_cost":        usdc_cost if 'usdc_cost' in dir() else 0,
            "amount_requested": amount,
            "recoverable":      recoverable,
        }


def diagnose_and_retry(client, resp, token_id, amount, max_price, label, state):
    """
    Post-trade failure analysis. Examines a failed place_buy response, logs a
    structured diagnostic, records the failure in state, and — for recoverable
    errors — attempts a single intelligent retry.
    Returns the retry response (or None if no retry / retry also failed).
    """
    if not isinstance(resp, dict) or resp.get("success") is not False:
        return None

    err_class   = resp.get("error_class", "UNKNOWN")
    err_str     = resp.get("error", "")
    price       = resp.get("price", 0)
    size        = resp.get("size", 0)
    usdc_cost   = resp.get("usdc_cost", 0)
    recoverable = resp.get("recoverable", False)

    log.warning(
        f"  [DIAGNOSIS] {label} | class={err_class} | recoverable={recoverable}\n"
        f"    price={price:.2f} size={size} usdc=${usdc_cost:.2f} amount_req=${amount:.2f}\n"
        f"    error: {err_str[:120]}"
    )

    failures = state.setdefault("order_failures", [])
    failures.append({
        "time":  datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "class": err_class,
        "price": price,
        "size":  size,
        "label": label,
    })
    state["order_failures"] = failures[-50:]

    recent = [f for f in failures[-10:] if f["class"] == err_class]
    if len(recent) >= 3:
        log.error(f"  [PATTERN] {err_class} has occurred {len(recent)} times in last 10 attempts "
                  f"— likely a code-level bug, not transient")

    if not recoverable:
        log.info(f"  [DIAGNOSIS] {err_class} is NOT recoverable — no retry")
        return None

    retry_resp = None

    if err_class == "DECIMAL_PRECISION":
        new_price = float(f"{(max_price + 0.02):.2f}") if max_price else 0
        new_size  = max(2, int(amount / new_price)) if new_price > 0 else 0
        log.info(f"  [RETRY] DECIMAL fix: price={new_price:.2f} size={new_size} (was {price:.2f}/{size})")
        retry_resp = place_buy(client, token_id, new_size * new_price, max_price=new_price - 0.02)

    elif err_class == "MIN_SIZE":
        _min_match    = re.search(r"minimum:\s*(\d+)", err_str)
        _min_contracts = int(_min_match.group(1)) if _min_match else 5
        new_amount    = max(1.10, _min_contracts * (max_price or 0.50) * 1.05)
        log.info(f"  [RETRY] MIN_SIZE fix: amount=${new_amount:.2f} min_contracts={_min_contracts} (was ${amount:.2f})")
        retry_resp = place_buy(client, token_id, new_amount, max_price=max_price)

    elif err_class == "FOK_NO_FILL":
        new_price = float(f"{min((max_price or 0.50) + 0.02, 0.99):.2f}")
        log.info(f"  [RETRY] FOK_NO_FILL: widening price to {new_price:.2f} (was {price:.2f})")
        retry_resp = place_buy(client, token_id, amount, max_price=new_price - 0.02)

    elif err_class == "RATE_LIMIT":
        log.info("  [RETRY] RATE_LIMIT: waiting 2s then retrying same params")
        time.sleep(2)
        retry_resp = place_buy(client, token_id, amount, max_price=max_price)

    elif err_class == "TIMEOUT":
        log.info("  [RETRY] TIMEOUT: retrying same params")
        retry_resp = place_buy(client, token_id, amount, max_price=max_price)

    elif err_class == "NONCE_ERROR":
        log.info("  [RETRY] NONCE_ERROR: waiting 1s for nonce sync")
        time.sleep(1)
        retry_resp = place_buy(client, token_id, amount, max_price=max_price)

    if retry_resp and isinstance(retry_resp, dict):
        if retry_resp.get("success"):
            log.info(f"  [RETRY SUCCESS] {err_class} recovered on retry!")
            state.setdefault("order_recoveries", []).append({
                "time":           datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                "original_class": err_class,
            })
            state["order_recoveries"] = state.get("order_recoveries", [])[-20:]
        elif retry_resp.get("success") is False:
            log.warning(f"  [RETRY FAILED] {err_class} → "
                        f"{retry_resp.get('error_class', '?')}: {retry_resp.get('error', '')[:80]}")

    return retry_resp


# ═══════════════════════════════════════════════════════════════════════════════
# POSITION MANAGEMENT
# ═══════════════════════════════════════════════════════════════════════════════

def _is_recent_position(title: str, max_age_minutes: int = 30) -> bool:
    """Return True if the position's market window is within max_age_minutes of now."""
    try:
        m = re.search(
            r'-\s*([A-Z][a-z]+ \d{1,2},\s*\d{1,2}:\d{2}[AP]M)\s*-\s*(\d{1,2}:\d{2}[AP]M)\s*ET',
            title)
        if not m:
            return False
        date_part = m.group(1).rsplit(',', 1)[0].strip()
        time_part = m.group(2).strip()
        year = datetime.now().year
        dt   = datetime.strptime(f"{date_part} {year} {time_part}", "%B %d %Y %I:%M%p")
        age  = datetime.now() - dt
        return age.total_seconds() <= max_age_minutes * 60
    except Exception:
        return False


def _book_settled_trade_from_exit(state: dict, _trade: dict, correct: bool,
                                   realized_pnl: float, method: str):
    """
    When a settlement fires inside check_and_sell, mirror the resolution into
    completed_trades and remove the pending entry so resolve_pending_outcomes
    cannot double-count it later.
    """
    if not _trade:
        return
    tid = _trade.get("id")
    state["pending_outcomes"] = [
        t for t in state.get("pending_outcomes", []) if t.get("id") != tid
    ]
    _cond_id = _trade.get("condition_id") or ""
    _ls = state.get("_last_settle_log", {})
    for _k in [_cond_id, f"autosettle:{_cond_id}"]:
        if _k and _k in _ls:
            _ls.pop(_k, None)

    completed = state.setdefault("completed_trades", [])
    completed.append({
        "id":           tid,
        "asset":        _trade.get("asset", "BTC"),
        "interval":     _trade.get("interval", "15m"),
        "direction":    _trade.get("direction", ""),
        "signals":      _trade.get("signals", []),
        "confidence":   _trade.get("confidence", 0),
        "entry_ask":    _trade.get("entry_ask", 0.5),
        "predicted_p":  _trade.get("predicted_p"),
        "raw_wr":       _trade.get("raw_wr"),
        "chop":         _trade.get("chop_at_entry", 50.0),
        "strategy":     _trade.get("strategy", ""),
        "correct":      correct,
        "method":       method,
        "settled_via":  "check_and_sell",
        "realized_pnl": round(float(realized_pnl), 4),
    })
    state["completed_trades"] = completed[-100:]

    sig_acc = state.setdefault("signal_accuracy", {})
    for sig in _trade.get("signals", []):
        sig_acc.setdefault(sig, {"wins": 0, "total": 0})
        sig_acc[sig]["total"] += 1
        if correct:
            sig_acc[sig]["wins"] += 1

    hourly = state.setdefault("hourly_stats", {})
    hk = str(_trade.get("hour", 12))
    hourly.setdefault(hk, {"wins": 0, "total": 0})
    hourly[hk]["total"] += 1
    if correct:
        hourly[hk]["wins"] += 1
        state["wins"] = state.get("wins", 0) + 1
        state["consecutive_losses"] = 0
        state["per_strategy_losses"] = {}
    else:
        state["losses"] = state.get("losses", 0) + 1
        state["consecutive_losses"] = state.get("consecutive_losses", 0) + 1
        _strat = _trade.get("strategy", "unknown")
        _sl = state.setdefault("per_strategy_losses", {})
        _sl[_strat] = _sl.get(_strat, 0) + 1


def redeem_winning_sweep(client, state: dict):
    """
    Proactive sweep: fetch ALL positions for the FUNDER wallet and immediately
    redeem any that are resolved winners (curPrice >= 0.95).
    """
    try:
        r = api_get("https://data-api.polymarket.com/positions",
                    params={"user": FUNDER, "sizeThreshold": "0.001"})
        positions = r.json()
    except Exception as e:
        log.warning(f"  redeem_winning_sweep: positions fetch failed: {e}")
        return

    if not isinstance(positions, list):
        log.warning(f"  redeem_winning_sweep: unexpected response: {positions}")
        return

    _SWEEP_ASSETS = {"bitcoin", "btc", "ethereum", "eth", "solana", "sol"}
    winners = []
    for p in positions:
        _t = (p.get("title") or "").lower()
        _is_updown = "up or down" in _t and any(a in _t for a in _SWEEP_ASSETS)
        if (float(p.get("curPrice", 0) or 0) >= 0.95
                and float(p.get("size", 0) or 0) >= 0.001
                and _is_updown
                and _is_recent_position(p.get("title", ""), max_age_minutes=30)):
            winners.append(p)

    if not winners:
        return

    log.info(f"  [REDEEM SWEEP] {len(winners)} winning position(s) to claim:")
    claimed = 0
    for pos in winners:
        title        = pos.get("title", "?")[:55]
        outcome      = pos.get("outcome", "?")
        size         = float(pos.get("size", 0) or 0)
        avg_p        = float(pos.get("avgPrice", 0) or 0)
        cur_p        = float(pos.get("curPrice", 0) or 0)
        token_id     = pos.get("asset", "")
        condition_id = pos.get("conditionId") or pos.get("condition_id") or ""

        log.info(f"    {outcome} | {title} | size={size:.4f} | cur={cur_p:.2f}")
        settled = False

        if token_id and cur_p > 0.02:
            resp = _try_sell(client, token_id, size)
            if resp and resp.get("success"):
                realized = size * (cur_p - avg_p) if avg_p > 0 else size * cur_p
                state["realized_pnl"] = state.get("realized_pnl", 0) + realized
                journal_entry("SETTLE",
                    f"SWEEP SELL | {outcome} | {title} | size={size:.4f} "
                    f"exit={cur_p:.4f} realized=${realized:+.4f}")
                log.info(f"    → SOLD via CLOB  realized=${realized:+.4f}")
                settled = True; claimed += 1

        if not settled and condition_id:
            rdm = _try_redeem(client, condition_id)
            if rdm:
                realized = size * (1.0 - avg_p) if avg_p > 0 else size
                state["realized_pnl"] = state.get("realized_pnl", 0) + realized
                journal_entry("SETTLE",
                    f"SWEEP REDEEM | {outcome} | {title} | size={size:.4f} "
                    f"redeemed=$1.00 realized=${realized:+.4f}")
                log.info(f"    → REDEEMED  realized=${realized:+.4f}  resp={rdm}")
                settled = True; claimed += 1

        if not settled:
            log.warning(f"    → Could not claim — Polymarket will auto-settle")
            journal_entry("SETTLE",
                f"SWEEP SKIP (auto-settle pending) | {outcome} | {title} | "
                f"size={size:.4f} cur={cur_p:.4f} condId={condition_id[:20] if condition_id else 'n/a'}")

    if claimed:
        log.info(f"  [REDEEM SWEEP] Claimed {claimed}/{len(winners)} positions")


def check_and_sell(client, state: dict):
    """
    Review ALL open Up/Down positions (BTC, ETH, SOL) each cycle.
    Three triggers for exit:
      1. TAKE PROFIT: current price >= entry + TAKE_PROFIT%
      2. STOP LOSS:   current price <= entry - STOP_LOSS%
      3. SETTLEMENT:  market has resolved (curPrice near $1.00 or $0.00)
    """
    try:
        r = api_get("https://data-api.polymarket.com/positions",
                    params={"user": FUNDER, "sizeThreshold": "0.001"})
        positions = r.json()
    except Exception as e:
        log.warning(f"Positions fetch failed: {e}")
        return

    _TRADE_ASSETS = {"bitcoin", "btc", "ethereum", "eth", "solana", "sol"}
    open_pos = []
    for p in positions:
        title = (p.get("title") or "").lower()
        has_up_down = "up or down" in title or ("up" in title and "down" in title)
        has_asset   = any(a in title for a in _TRADE_ASSETS)
        if has_up_down and has_asset:
            open_pos.append(p)

    open_pos = [p for p in open_pos
                if _is_recent_position(p.get("title", ""), max_age_minutes=30)]

    if not open_pos:
        log.info("No open Up/Down positions (or all older than 30m).")
        return

    log.info(f"Open Up/Down positions ({len(open_pos)}):")
    for pos in open_pos:
        title      = pos.get("title", "?")[:60]
        outcome    = pos.get("outcome", "?")
        size       = float(pos.get("size", 0) or 0)
        avg_p      = float(pos.get("avgPrice", 0) or 0)
        cur_p      = float(pos.get("curPrice", 0) or 0)
        token_id   = pos.get("asset", "")
        condition_id = pos.get("conditionId") or pos.get("condition_id") or ""
        resolved   = pos.get("resolved") or pos.get("isResolved") or False

        if size < 0.001 or avg_p <= 0:
            continue

        pnl = ((cur_p - avg_p) / avg_p) if cur_p > 0 else 0

        _pending = state.get("pending_outcomes", [])
        _trade   = next((t for t in _pending if t.get("token_id") == token_id), None)
        if _trade is not None:
            if cur_p >= 0.50:
                _trade["crossed_50"] = True
            _crossed_50 = _trade.get("crossed_50", False)
        else:
            _crossed_50 = cur_p >= 0.50

        _trade_iv = _trade.get("interval", "15m") if _trade else "15m"
        _is_short = (_trade_iv == "15m")

        _last_logged = state.setdefault("_last_settle_log", {})
        _cond_key = condition_id or f"{outcome}:{title}"
        _sig = f"{round(cur_p, 2)}|{round(size, 2)}|{int(bool(_crossed_50))}|{int(bool(resolved))}"
        if _last_logged.get(_cond_key) != _sig:
            log.info(f"  {outcome} {title}  size={size:.2f}  "
                     f"entry={avg_p:.4f}  now={cur_p:.4f}  P&L={pnl:+.1%}  "
                     f"iv={_trade_iv}  crossed_50={_crossed_50}  resolved={resolved}")
            _last_logged[_cond_key] = _sig

        action = None

        if resolved or cur_p >= 0.85 or cur_p <= 0.05:
            if cur_p >= 0.95:
                action = f"SETTLE WIN (price={cur_p:.4f} ≈ $1)"
            elif cur_p <= 0.05:
                action = f"SETTLE LOSS (price={cur_p:.4f} ≈ $0)"
            elif resolved:
                action = "SETTLE RESOLVED"

        elif cur_p <= STOP_LOSS_FLOOR:
            action = f"STOP LOSS FLOOR (cur={cur_p:.2f} ≤ {STOP_LOSS_FLOOR} — exit before $0)"

        elif not _is_short:
            if cur_p >= MID_WINDOW_LOCK and not resolved:
                action = f"MID-WINDOW LOCK (cur={cur_p:.3f} ≥ {MID_WINDOW_LOCK}, P&L={pnl:+.1%})"
            elif pnl >= TAKE_PROFIT:
                action = f"TAKE PROFIT ({pnl:+.1%})"
            elif _crossed_50 and cur_p <= avg_p:
                action = f"BREAKEVEN EXIT (crossed 50¢, now {cur_p:.3f} ≤ entry {avg_p:.3f})"
            elif pnl <= -STOP_LOSS:
                action = f"STOP LOSS ({pnl:+.1%})"

        if not action:
            continue

        log.info(f"  -> {action}")
        settled = False

        if token_id and cur_p > 0.02:
            resp = _try_sell(client, token_id, size)
            if resp and resp.get("success"):
                realized = size * avg_p * (cur_p / avg_p - 1) if avg_p > 0 else size * cur_p
                state["realized_pnl"] = state.get("realized_pnl", 0) + realized
                journal_entry("SETTLE",
                    f"{action} | {outcome} | {title} | size={size:.2f} "
                    f"entry={avg_p:.4f} exit={cur_p:.4f} P&L={pnl:+.1%} "
                    f"realized=${realized:+.4f}")
                log.info(f"  SETTLED via SELL  realized=${realized:+.4f}")
                _book_settled_trade_from_exit(
                    state, _trade,
                    correct=(cur_p > avg_p),
                    realized_pnl=realized,
                    method=f"CheckAndSell/CLOB-sell {action} exit={cur_p:.3f}")
                settled = True

        if not settled and (resolved or cur_p >= 0.95) and condition_id:
            log.info(f"  CLOB sell failed — attempting redemption (conditionId={condition_id[:20]}...)")
            rdm = _try_redeem(client, condition_id)
            if rdm:
                realized = size * (1.0 - avg_p)
                state["realized_pnl"] = state.get("realized_pnl", 0) + realized
                journal_entry("SETTLE",
                    f"REDEEM WIN | {outcome} | {title} | size={size:.2f} "
                    f"entry={avg_p:.4f} redeemed=$1.00 realized=${realized:+.4f}")
                log.info(f"  REDEEMED  realized=${realized:+.4f}  resp={rdm}")
                _book_settled_trade_from_exit(
                    state, _trade,
                    correct=True,
                    realized_pnl=realized,
                    method=f"CheckAndSell/REDEEM resolved={resolved}")
                settled = True

        if not settled:
            _as_key = f"autosettle:{_cond_key}"
            _as_sig = f"{round(cur_p, 2)}|{round(size, 2)}"
            if _last_logged.get(_as_key) != _as_sig:
                journal_entry("SETTLE",
                    f"AUTO-SETTLE pending | {outcome} | {title} | size={size:.2f} "
                    f"entry={avg_p:.4f} cur={cur_p:.4f} — Polymarket will auto-settle")
                log.info("  Polymarket will auto-settle this position.")
                _last_logged[_as_key] = _as_sig
            if cur_p <= 0.05 and _trade is not None:
                _loss = -(size * avg_p)
                state["realized_pnl"] = state.get("realized_pnl", 0) + _loss
                _book_settled_trade_from_exit(
                    state, _trade,
                    correct=False,
                    realized_pnl=_loss,
                    method=f"AutoSettle cur={cur_p:.3f} ≈ $0 (forced loss)")
