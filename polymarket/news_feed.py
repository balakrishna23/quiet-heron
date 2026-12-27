#!/usr/bin/env python3
"""
news_feed.py — Background news poller for the MoneyMachine ecosystem.

Fetches headlines via yfinance for open positions + fixed market symbols.
Publishes to event_bus as type='news'. Deduplicates by URL hash in-process.

Run:  python3 -m agents.news_feed
      python3 -m agents.news_feed --once   (single poll, exit)
Env:  NEWS_POLL_INTERVAL  seconds between polls (default 300)
      NEWS_SYMBOLS        comma-separated extra symbols (default SPY,QQQ,BTC-USD,ETH-USD,SOL-USD)
"""
from __future__ import annotations

import argparse
import hashlib
import logging
import os
import time
from datetime import datetime, timezone

log = logging.getLogger("news_feed")

POLL_INTERVAL = int(os.getenv("NEWS_POLL_INTERVAL", "300"))
_EXTRA = os.getenv("NEWS_SYMBOLS", "SPY,QQQ,BTC-USD,ETH-USD,SOL-USD").split(",")
_MAX_PER_SYM = 5
_MAX_AGE_S = 86400  # skip articles older than 24h

_seen: set[str] = set()


def _url_hash(url: str) -> str:
    return hashlib.sha1(url.encode()).hexdigest()[:16]


def _rh_symbols() -> list[str]:
    try:
        from agents.robinhood import robinhood_agent_store as S
        syms: list[str] = []
        for mode in ("live", "paper"):
            for p in (S.open_positions(mode=mode) or []):
                if p.get("symbol"):
                    syms.append(p["symbol"])
        return list(dict.fromkeys(syms))  # dedup, preserve order
    except Exception:
        return []


def _parse_ts(pub_date: str) -> float:
    try:
        return datetime.strptime(pub_date, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        ).timestamp()
    except Exception:
        return time.time()


def _fetch(sym: str) -> list[dict]:
    try:
        import yfinance as yf
        raw = yf.Ticker(sym).news or []
        out = []
        for article in raw[:_MAX_PER_SYM]:
            c = article.get("content", {})
            if not c:
                # old API shape: title/link/publisher/providerPublishTime at top level
                c = article
                url = c.get("link") or c.get("url") or ""
                title = c.get("title") or ""
                publisher = c.get("publisher") or ""
                pub_ts = float(c.get("providerPublishTime") or time.time())
            else:
                url = (c.get("canonicalUrl") or {}).get("url") or (c.get("clickThroughUrl") or {}).get("url") or ""
                title = c.get("title") or ""
                publisher = (c.get("provider") or {}).get("displayName") or ""
                pub_ts = _parse_ts(c.get("pubDate") or "")
            if not url or not title:
                continue
            out.append({"url": url, "title": title, "publisher": publisher, "ts": pub_ts, "sym": sym})
        return out
    except Exception as e:
        log.debug("fetch %s: %s", sym, e)
        return []


def _publish(a: dict) -> bool:
    h = _url_hash(a["url"])
    if h in _seen:
        return False
    age = time.time() - a["ts"]
    if age > _MAX_AGE_S:
        _seen.add(h)  # mark so we don't re-check stale articles
        return False
    _seen.add(h)
    try:
        from agents import event_bus as EB
        sym = a["sym"]
        pub = a["publisher"]
        title = a["title"]
        EB.publish(
            "news",
            agent=f"news:{pub.lower().replace(' ', '')[:20] or 'market'}",
            symbol=sym if sym not in ("SPY", "QQQ") else None,
            title=f"{title[:120]}",
            detail=f"{pub} · {a['url'][:200]}",
            level="info",
            ts=a["ts"],
            url=a["url"],
        )
    except Exception as e:
        log.debug("publish: %s", e)
        return False
    return True


def poll_once() -> int:
    syms = list(dict.fromkeys(_rh_symbols() + _EXTRA))
    new_count = 0
    for sym in syms:
        articles = _fetch(sym)
        for a in articles:
            if _publish(a):
                new_count += 1
                log.info("NEWS [%s] %s — %s", sym, a["publisher"], a["title"][:70])
    return new_count


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="single poll then exit")
    args = ap.parse_args()

    log.info("news-feed starting poll_interval=%ds symbols=%s", POLL_INTERVAL, _EXTRA)
    n = poll_once()
    log.info("initial poll: %d new articles", n)

    if args.once:
        return

    while True:
        time.sleep(POLL_INTERVAL)
        try:
            n = poll_once()
            if n:
                log.info("poll: %d new articles", n)
        except Exception as e:
            log.error("poll error: %s", e)


if __name__ == "__main__":
    main()
