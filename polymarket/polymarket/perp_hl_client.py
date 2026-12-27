"""
perp_hl_client.py — Hyperliquid client for the XYZ equity perp dex.

Two halves:

1. MARKET DATA (read-only, no auth) — dex-scoped wrappers over the HL info API.
   Same endpoint the binary bot uses, but every call carries ``dex="xyz"`` and
   coins are namespaced ``xyz:<TICKER>``. Provides universe, mids, books,
   funding/asset-ctx. Cached 5s (equity oracle updates are slower than crypto).

2. EXECUTION — a PaperBroker that simulates Phantom-Terminal market orders
   (taker fills at the touch + fee) and marks positions to live mid. A LiveBroker
   stub mirrors the same interface; it stays disabled until a signing key is
   wired (user chose export-Phantom-key, to be added at go-live). Both expose:
       open(coin, side, notional_usd, lev) -> position dict
       mark(position) -> unrealized pnl
       close(position, mid) -> realized pnl

CLI:
    python3 -m agents.polymarket.perp_hl_client --universe
    python3 -m agents.polymarket.perp_hl_client --mids
"""

from __future__ import annotations

import json
import logging
import time
import urllib.request

try:
    from . import perp_constants as C
except ImportError:
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_constants as C

log = logging.getLogger("perp_hl")

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
_CACHE: dict[str, tuple[float, object]] = {}
_CACHE_TTL = 5.0


def _cache_get(key: str):
    hit = _CACHE.get(key)
    if not hit:
        return None
    ts, val = hit
    if time.time() - ts > _CACHE_TTL:
        _CACHE.pop(key, None)
        return None
    return val


def _cache_set(key: str, val) -> None:
    _CACHE[key] = (time.time(), val)


def _post(payload: dict, timeout: float = 6.0):
    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            HL_INFO_URL, data=data,
            headers={"Content-Type": "application/json"}, method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        log.debug("info post failed: %s", e)
        return None


def coin(ticker: str) -> str:
    """Namespaced asset id, e.g. AAPL -> xyz:AAPL (idempotent)."""
    return ticker if ticker.startswith(C.COIN_PREFIX) else C.COIN_PREFIX + ticker


def base(coin_id: str) -> str:
    """Strip the dex prefix: xyz:AAPL -> AAPL."""
    return coin_id.split(":", 1)[1] if ":" in coin_id else coin_id


# ─────────────────────────────────────────────────────────────────────────────
# Market data
# ─────────────────────────────────────────────────────────────────────────────
def dex_meta() -> dict | None:
    key = "meta"
    c = _cache_get(key)
    if c is not None:
        return c
    d = _post({"type": "meta", "dex": C.PERP_DEX})
    if d and "universe" in d:
        _cache_set(key, d)
    return d


def robinhood_agent_stock_universe() -> list[dict]:
    """Live single-name equity markets in the xyz dex.

    Returns dicts {base, coin, maxLeverage, szDecimals}. Excludes delisted and
    anything in NON_STOCK (commodities/FX/indices/ETFs)."""
    meta = dex_meta()
    if not meta:
        return []
    out = []
    for a in meta.get("universe", []):
        if a.get("isDelisted"):
            continue
        b = base(a["name"])
        if b in C.NON_STOCK:
            continue
        out.append({
            "base": b, "coin": a["name"],
            "maxLeverage": a.get("maxLeverage", 1),
            "szDecimals": a.get("szDecimals", 2),
        })
    return out


_SZDEC_CACHE: dict[str, int] = {}


def sz_decimals(ticker: str) -> int:
    """Per-asset size precision required by HL (orders with wrong decimals are
    rejected). Cached from dex meta."""
    b = base(coin(ticker))
    if b in _SZDEC_CACHE:
        return _SZDEC_CACHE[b]
    meta = dex_meta()
    if meta:
        for a in meta.get("universe", []):
            _SZDEC_CACHE[base(a["name"])] = a.get("szDecimals", 2)
    return _SZDEC_CACHE.get(b, 2)


def all_mids() -> dict:
    """{coin_id: mid_float} across the xyz dex."""
    key = "mids"
    c = _cache_get(key)
    if c is not None:
        return c
    d = _post({"type": "allMids", "dex": C.PERP_DEX})
    if not isinstance(d, dict):
        return {}
    out = {}
    for k, v in d.items():
        try:
            out[k] = float(v)
        except (ValueError, TypeError):
            continue
    _cache_set(key, out)
    return out


def mid(ticker: str) -> float | None:
    return all_mids().get(coin(ticker))


def book_top(ticker: str) -> tuple[float | None, float | None]:
    """(best_bid, best_ask) for a coin. Not cached — used at fill time."""
    d = _post({"type": "l2Book", "coin": coin(ticker)})
    if not d or "levels" not in d or len(d["levels"]) < 2:
        return None, None
    lv = d["levels"]
    try:
        bid = float(lv[0][0]["px"]) if lv[0] else None
        ask = float(lv[1][0]["px"]) if lv[1] else None
    except (KeyError, ValueError, TypeError, IndexError):
        return None, None
    return bid, ask


def spread_bps(ticker: str) -> float | None:
    bid, ask = book_top(ticker)
    if not bid or not ask or bid <= 0:
        return None
    return (ask - bid) / ((ask + bid) / 2) * 1e4


def book_imbalance(ticker: str, depth: int = 5) -> float | None:
    """Depth imbalance over top `depth` levels each side, [-1, 1].
    Positive = bid-heavy (buy pressure). Not cached — used at signal time."""
    d = _post({"type": "l2Book", "coin": coin(ticker)})
    if not d or "levels" not in d or len(d["levels"]) < 2:
        return None
    lv = d["levels"]
    try:
        bid_sz = sum(float(x["sz"]) for x in lv[0][:depth])
        ask_sz = sum(float(x["sz"]) for x in lv[1][:depth])
    except (KeyError, ValueError, TypeError):
        return None
    tot = bid_sz + ask_sz
    if tot <= 0:
        return None
    return max(-1.0, min(1.0, (bid_sz - ask_sz) / tot))


_NATIVE_INTERVALS = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800,
                     "1h": 3600, "2h": 7200, "4h": 14400, "1d": 86400}

# Non-native intervals built by aggregating a native source. Order matters
# (source must itself be native).
_AGG_INTERVALS = {"20m": ("5m", 4)}    # 4× 5m bars → 1× 20m bar


def _aggregate(src: list[dict], group_n: int) -> list[dict]:
    """Roll up `group_n` consecutive native bars into one larger OHLCV bar.
    Anchored from the END so the most recent partial bucket is dropped (we
    only emit *closed* aggregated bars — same convention TOS uses)."""
    if not src or group_n < 2:
        return src
    n = len(src)
    keep = (n // group_n) * group_n
    if keep == 0:
        return []
    sliced = src[-keep:]
    out = []
    for i in range(0, keep, group_n):
        g = sliced[i:i + group_n]
        out.append({
            "t": g[0]["t"], "T": g[-1]["T"],
            "o": g[0]["o"], "c": g[-1]["c"],
            "h": max(b["h"] for b in g),
            "l": min(b["l"] for b in g),
            "v": sum(b["v"] for b in g),
            "n": sum(b["n"] for b in g),
        })
    return out


# Candle cache: keyed by (coin, interval, lookback). TTL scales with the bar
# size — a 1h bar only changes hourly, so re-pulling every 15s daemon cycle is
# wasteful (and rate-limit risk). TTL = max(15s, bar_secs/4). Big win: SPY/QQQ
# macro proxies fetched once per cycle instead of once per ticker.
_CANDLE_CACHE: dict[tuple, tuple[float, list]] = {}


def candles(ticker: str, interval: str = "5m", lookback_bars: int = 600) -> list[dict]:
    """OHLCV candles for a ticker on the xyz dex. Returns list of dicts with
    keys: t (ms start), T (ms end), o,h,l,c (floats), v (float), n (int).

    Handles native HL intervals (1m/5m/15m/30m/1h/2h/4h/1d) directly and
    synthesises non-native intervals (e.g. ``20m`` from 4×5m) by aggregation.
    Cached per (coin, interval, lookback) with a bar-size-scaled TTL."""
    if interval in _AGG_INTERVALS:
        src_iv, group_n = _AGG_INTERVALS[interval]
        src = candles(ticker, src_iv, (lookback_bars + 2) * group_n)
        return _aggregate(src, group_n)

    iv_secs = _NATIVE_INTERVALS.get(interval, 300)
    ckey = (coin(ticker), interval, lookback_bars)
    hit = _CANDLE_CACHE.get(ckey)
    ttl = max(15.0, iv_secs / 4.0)
    if hit and (time.time() - hit[0]) < ttl:
        return hit[1]

    now_ms = int(time.time() * 1000)
    start = now_ms - (lookback_bars + 5) * iv_secs * 1000
    d = _post({"type": "candleSnapshot",
               "req": {"coin": coin(ticker), "interval": interval,
                       "startTime": start, "endTime": now_ms}})
    if not isinstance(d, list):
        return []
    out = []
    for r in d:
        try:
            out.append({
                "t": int(r["t"]), "T": int(r["T"]),
                "o": float(r["o"]), "h": float(r["h"]),
                "l": float(r["l"]), "c": float(r["c"]),
                "v": float(r.get("v", 0)), "n": int(r.get("n", 0)),
            })
        except (KeyError, ValueError, TypeError):
            continue
    _CANDLE_CACHE[ckey] = (time.time(), out)
    return out


def asset_ctxs() -> dict:
    """{base: ctx} from metaAndAssetCtxs for the xyz dex (funding, oi, oracle)."""
    key = "ctxs"
    c = _cache_get(key)
    if c is not None:
        return c
    d = _post({"type": "metaAndAssetCtxs", "dex": C.PERP_DEX})
    if not d or len(d) < 2:
        return {}
    meta, ctxs = d[0], d[1]
    out = {}
    for i, a in enumerate(meta.get("universe", [])):
        if i < len(ctxs):
            out[base(a["name"])] = ctxs[i]
    _cache_set(key, out)
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Execution — paper
# ─────────────────────────────────────────────────────────────────────────────
class PaperBroker:
    """Simulates Phantom-Terminal market orders. Taker fill at the touch + fee."""

    mode = "paper"

    def open(self, ticker: str, side: str, notional_usd: float,
             lev: int) -> dict | None:
        """side: LONG buys at ask, SHORT sells at bid. notional = position size
        in USD (margin × lev). Returns a position dict or None if unfillable."""
        bid, ask = book_top(ticker)
        if bid is None or ask is None:
            return None
        fill = ask if side == "LONG" else bid
        if fill <= 0:
            return None
        size = notional_usd / fill                 # contracts
        fee = notional_usd * C.TAKER_FEE
        return {
            "ticker": ticker, "coin": coin(ticker), "side": side,
            "entry": fill, "size": size, "notional": notional_usd,
            "lev": lev, "open_fee": fee, "mode": self.mode,
        }

    def mark(self, pos: dict, px: float | None = None) -> float:
        """Unrealized PnL at px (default live mid), gross of close fee."""
        m = px if px is not None else (mid(pos["ticker"]) or pos["entry"])
        diff = (m - pos["entry"]) if pos["side"] == "LONG" else (pos["entry"] - m)
        return diff * pos["size"]

    def close(self, pos: dict, px: float | None = None) -> tuple[float, float]:
        """Close at px (default mid). Returns (realized_pnl_net, exit_px)."""
        bid, ask = book_top(pos["ticker"])
        if px is not None:
            exit_px = px
        else:
            # taker exit: LONG sells at bid, SHORT buys at ask
            exit_px = (bid if pos["side"] == "LONG" else ask) or pos["entry"]
        diff = ((exit_px - pos["entry"]) if pos["side"] == "LONG"
                else (pos["entry"] - exit_px))
        gross = diff * pos["size"]
        close_fee = abs(exit_px * pos["size"]) * C.TAKER_FEE
        net = gross - pos.get("open_fee", 0.0) - close_fee
        return net, exit_px


class LiveBroker(PaperBroker):
    """Real HL order placement via hyperliquid-python-sdk on the xyz HIP-3 dex.

    Requires env var ``HL_PRIVATE_KEY`` (the exported Phantom ETH private key,
    or — strongly preferred — an HL agent wallet key created via approve_agent
    so a leak can't withdraw funds). Optional ``HL_ACCOUNT_ADDRESS`` if the
    signer differs from the funded account (e.g. when using an agent wallet).

    Submits market orders with bounded slippage. Mark/close math inherited from
    PaperBroker (live position state is read back via Info on demand)."""

    mode = "live"
    MAINNET_URL = "https://api.hyperliquid.xyz"

    def __init__(self):
        import os
        from eth_account import Account
        from hyperliquid.exchange import Exchange
        from hyperliquid.info import Info

        pk = os.environ.get("HL_PRIVATE_KEY")
        if not pk:
            raise RuntimeError(
                "HL_PRIVATE_KEY not set. Export the Phantom ETH key (or an HL "
                "agent wallet key) before enabling live mode.")
        wallet = Account.from_key(pk)
        account = os.environ.get("HL_ACCOUNT_ADDRESS") or wallet.address
        self._wallet = wallet
        self._account = account
        self._info = Info(self.MAINNET_URL, skip_ws=True, perp_dexs=[C.PERP_DEX])
        self._exch = Exchange(
            wallet, base_url=self.MAINNET_URL,
            account_address=account, perp_dexs=[C.PERP_DEX])
        self._lev_set: set[str] = set()
        log.info("LiveBroker armed account=%s dex=%s", account, C.PERP_DEX)

    # taker market orders only — Phantom Terminal is also market-order-only
    SLIPPAGE = 0.01     # 1% bound on the px the SDK will accept
    RETRIES = 2

    @staticmethod
    def _parse_fill(res, ref: float, sz: float):
        """Parse an HL order response. Returns (fill_px, fill_sz, error_str).
        error_str is None on success. Critically: detects 'error' status so a
        rejected order is NOT silently treated as a fill at the ref price."""
        try:
            if res.get("status") != "ok":
                return None, None, f"status={res.get('status')}: {str(res)[:160]}"
            statuses = res.get("response", {}).get("data", {}).get("statuses", [])
            if not statuses:
                return None, None, "no_statuses"
            st = statuses[0]
            if "error" in st:
                return None, None, str(st["error"])[:160]
            if "filled" in st:
                f = st["filled"]
                return float(f.get("avgPx", ref)), float(f.get("totalSz", sz)), None
            if "resting" in st:
                # market order rested (shouldn't with IOC) — treat as unfilled
                return None, None, "resting_unexpected"
            return None, None, f"unknown_status:{str(st)[:120]}"
        except Exception as e:
            return None, None, f"parse_error:{e}"

    def _ensure_leverage(self, ticker: str, lev: int) -> None:
        c = coin(ticker)
        if c in self._lev_set:
            return
        try:
            self._exch.update_leverage(lev, c, is_cross=True)
            self._lev_set.add(c)
        except Exception as e:
            log.warning("LIVE set leverage %s x%d failed: %s", ticker, lev, e)

    def open(self, ticker: str, side: str, notional_usd: float,
             lev: int) -> dict | None:
        bid, ask = book_top(ticker)
        if bid is None or ask is None:
            log.warning("LIVE open: no book for %s", ticker)
            return None
        ref = ask if side == "LONG" else bid
        if ref <= 0:
            return None
        # CRITICAL: round size to the asset's szDecimals or HL rejects the order
        szdec = sz_decimals(ticker)
        sz = round(notional_usd / ref, szdec)
        if sz <= 0:
            log.warning("LIVE open: size rounds to 0 for %s (notional=%.2f)",
                        ticker, notional_usd)
            return None
        self._ensure_leverage(ticker, lev)

        last_err = None
        for attempt in range(self.RETRIES + 1):
            try:
                res = self._exch.market_open(
                    name=coin(ticker), is_buy=(side == "LONG"),
                    sz=sz, slippage=self.SLIPPAGE)
            except Exception as e:
                last_err = f"exception:{e}"
                continue
            fill_px, fill_sz, err = self._parse_fill(res, ref, sz)
            if err is None:
                slippage_bps = (fill_px - ref) / ref * 1e4 * (1 if side == "LONG" else -1)
                fee = fill_px * fill_sz * C.TAKER_FEE
                log.info("LIVE FILL %s %s sz=%s @ %.4f (ref %.4f, slip %.1fbps)",
                         ticker, side, fill_sz, fill_px, ref, slippage_bps)
                return {
                    "ticker": ticker, "coin": coin(ticker), "side": side,
                    "entry": fill_px, "size": fill_sz,
                    "notional": fill_px * fill_sz,
                    "lev": lev, "open_fee": fee, "mode": self.mode,
                    "ref_px": ref, "slippage_bps": round(slippage_bps, 2),
                }
            last_err = err
            log.warning("LIVE open %s attempt %d failed: %s", ticker, attempt + 1, err)
        log.error("LIVE open %s ABORTED after retries: %s", ticker, last_err)
        return None

    def close(self, pos: dict, px: float | None = None) -> tuple[float, float]:
        last_err = None
        for attempt in range(self.RETRIES + 1):
            try:
                res = self._exch.market_close(
                    coin=pos["coin"], sz=pos["size"], slippage=self.SLIPPAGE)
            except Exception as e:
                last_err = f"exception:{e}"
                continue
            fill_px, _fsz, err = self._parse_fill(res, pos["entry"], pos["size"])
            if err is None:
                diff = ((fill_px - pos["entry"]) if pos["side"] == "LONG"
                        else (pos["entry"] - fill_px))
                gross = diff * pos["size"]
                close_fee = abs(fill_px * pos["size"]) * C.TAKER_FEE
                net = gross - pos.get("open_fee", 0.0) - close_fee
                log.info("LIVE CLOSE %s @ %.4f net=$%.4f", pos["ticker"], fill_px, net)
                return net, fill_px
            last_err = err
            log.warning("LIVE close %s attempt %d failed: %s",
                        pos["ticker"], attempt + 1, err)
        # ALL retries failed — position is STILL OPEN on the exchange. Alert and
        # return the mark so local state at least reflects an estimate; the
        # reconciler will catch the drift next cycle and re-attempt management.
        log.error("LIVE close %s ABORTED — POSITION STILL OPEN: %s",
                  pos["ticker"], last_err)
        try:
            from . import perp_ops as ops
        except ImportError:
            from agents.polymarket import perp_ops as ops
        ops.alert(f"close_failed_{pos['ticker']}", "critical",
                  f"LIVE close failed for {pos['ticker']} — position still open: {last_err}")
        return super().close(pos, px)


def get_broker(mode: str = "paper"):
    return LiveBroker() if mode == "live" else PaperBroker()


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def _main():
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--universe", action="store_true")
    ap.add_argument("--mids", action="store_true")
    args = ap.parse_args()
    if args.universe:
        u = robinhood_agent_stock_universe()
        print(f"{len(u)} stock perps:")
        for a in u:
            print(f"  {a['base']:8s} lev≤{a['maxLeverage']:<3d} szDec={a['szDecimals']}")
    if args.mids:
        m = all_mids()
        for a in robinhood_agent_stock_universe():
            print(f"  {a['base']:8s} {m.get(a['coin'])}")


if __name__ == "__main__":
    _main()
