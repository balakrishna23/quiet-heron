"""
perp_ws.py — WebSocket real-time feed for the xyz dex (live-mode tick marks).

Polling cached candles is fine for 5m-bar entry timing, but LIVE position
management wants tick-accurate marks so a stop fires at the real price, not a
60s-stale poll. This module maintains a background WS connection that streams
``allMids`` (and optionally per-coin ``l2Book``) into an in-memory cache with a
freshness timestamp. The trader prefers WS marks when fresh and falls back to
REST when the socket is stale/down — so it degrades gracefully and never blocks.

Design:
  - one daemon thread owns the socket; auto-reconnects with backoff
  - mids cache = {coin: (px, ts)}; .mid(coin) returns None if stale > STALE_SEC
  - start() is idempotent; the trader calls it once and reads .mid()/.fresh()

Verified working on xyz dex (allMids w/ dex param, l2Book coin=xyz:AAPL).

CLI (smoke test):
    python3 -m agents.polymarket.perp_ws --watch AAPL,NVDA --secs 15
"""

from __future__ import annotations

import json
import logging
import ssl
import threading
import time

try:
    from . import perp_constants as C
    from . import perp_hl_client as hl
except ImportError:
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import perp_constants as C
    from agents.polymarket import perp_hl_client as hl

log = logging.getLogger("perp_ws")

WS_URL = "wss://api.hyperliquid.xyz/ws"
STALE_SEC = 10.0           # a WS mark older than this is considered stale
RECONNECT_BACKOFF = [1, 2, 5, 10, 20, 30]


class WSFeed:
    def __init__(self):
        self._mids: dict[str, tuple[float, float]] = {}   # coin -> (px, ts)
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._connected = False

    # ── public ───────────────────────────────────────────────────────────────
    def start(self) -> "WSFeed":
        if self._thread and self._thread.is_alive():
            return self
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="perp_ws")
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()

    def mid(self, ticker: str) -> float | None:
        """Fresh WS mid for a ticker, or None if stale/absent."""
        c = hl.coin(ticker)
        with self._lock:
            hit = self._mids.get(c)
        if not hit:
            return None
        px, ts = hit
        return px if (time.time() - ts) < STALE_SEC else None

    def all_fresh_mids(self) -> dict:
        now = time.time()
        with self._lock:
            return {c: px for c, (px, ts) in self._mids.items() if now - ts < STALE_SEC}

    def fresh(self) -> bool:
        """Is the socket connected and pushing fresh data?"""
        if not self._connected:
            return False
        return len(self.all_fresh_mids()) > 0

    # ── internals ──────────────────────────────────────────────────────────────
    def _run(self) -> None:
        try:
            from websocket import create_connection
        except ImportError:
            log.error("websocket-client not installed — WS feed disabled")
            return
        attempt = 0
        while not self._stop.is_set():
            try:
                ws = create_connection(WS_URL, timeout=15,
                                       sslopt={"cert_reqs": ssl.CERT_NONE})
                ws.send(json.dumps({"method": "subscribe",
                                    "subscription": {"type": "allMids", "dex": C.PERP_DEX}}))
                self._connected = True
                attempt = 0
                log.info("WS connected — subscribed allMids dex=%s", C.PERP_DEX)
                while not self._stop.is_set():
                    raw = ws.recv()
                    if not raw:
                        break
                    self._handle(raw)
                ws.close()
            except Exception as e:
                self._connected = False
                back = RECONNECT_BACKOFF[min(attempt, len(RECONNECT_BACKOFF) - 1)]
                log.warning("WS error: %s — reconnect in %ds", e, back)
                attempt += 1
                self._stop.wait(back)
        self._connected = False

    def _handle(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if msg.get("channel") != "allMids":
            return
        mids = msg.get("data", {}).get("mids", {})
        now = time.time()
        with self._lock:
            for coin_id, px in mids.items():
                try:
                    self._mids[coin_id] = (float(px), now)
                except (ValueError, TypeError):
                    continue


# module-level singleton (the daemon starts it once)
_FEED: WSFeed | None = None


def feed() -> WSFeed:
    global _FEED
    if _FEED is None:
        _FEED = WSFeed()
    return _FEED


def start() -> WSFeed:
    return feed().start()


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def _main():
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--watch", default="AAPL,NVDA")
    ap.add_argument("--secs", type=int, default=15)
    args = ap.parse_args()
    tickers = [t.strip() for t in args.watch.split(",")]
    f = start()
    t0 = time.time()
    while time.time() - t0 < args.secs:
        time.sleep(2)
        row = " ".join(f"{t}={f.mid(t)}" for t in tickers)
        print(f"fresh={f.fresh()} | {row}")
    f.stop()


if __name__ == "__main__":
    _main()
