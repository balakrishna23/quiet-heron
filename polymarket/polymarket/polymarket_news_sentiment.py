"""
polymarket_news_sentiment.py — Background Qwen daemon scoring crypto news.

Fetches news every 5min from CryptoPanic-style RSS / Reddit, scores via Qwen3,
writes to state DB as `news_sentiment` (BTC/ETH/SOL per-asset, [-1,1]) +
`macro_event_imminent` (binary).

features.news_blackout / a new news_sentiment feature reads from this cache.

CLI:
    python3 -m agents.polymarket.polymarket_news_sentiment --daemon
    python3 -m agents.polymarket.polymarket_news_sentiment --once
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import urllib.request
from pathlib import Path

try:
    from .polymarket_store import Store
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store

log = logging.getLogger("news_sentiment")

OLLAMA_URL = "http://localhost:11434/api/generate"
DEFAULT_MODEL = "qwen3:8b"
POLL_INTERVAL_SEC = 300  # 5 min
CRYPTOPANIC_RSS = "https://cryptopanic.com/news/rss/"


def _fetch_news_headlines(limit: int = 20) -> list[str]:
    """Pull recent crypto headlines from CryptoPanic RSS. Returns list of titles."""
    try:
        req = urllib.request.Request(
            CRYPTOPANIC_RSS,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        with urllib.request.urlopen(req, timeout=8.0) as r:
            xml = r.read().decode("utf-8", errors="replace")
    except Exception as e:
        log.warning("RSS fetch failed: %s", e)
        return []
    # Minimal XML title extraction (no full parser dependency)
    import re
    titles = re.findall(r"<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</title>", xml)
    # First title = feed title, skip
    return [t.strip() for t in titles[1:limit + 1] if t.strip()]


def _score_with_qwen(headlines: list[str], model: str = DEFAULT_MODEL) -> dict:
    """Send headlines to Qwen, parse JSON response.
    Returns {btc_sentiment, eth_sentiment, sol_sentiment, macro_imminent}."""
    if not headlines:
        return {"btc_sentiment": 0.0, "eth_sentiment": 0.0,
                "sol_sentiment": 0.0, "macro_imminent": 0}

    headlines_str = "\n".join(f"- {h}" for h in headlines[:15])
    prompt = f"""Analyze these recent crypto news headlines and rate sentiment per asset.

Headlines:
{headlines_str}

Output ONLY a JSON object (no markdown, no commentary):
{{"btc_sentiment": -1.0 to 1.0, "eth_sentiment": -1.0 to 1.0, "sol_sentiment": -1.0 to 1.0, "macro_imminent": 0 or 1}}

Where:
- sentiment = +1 (very bullish news this hour) to -1 (very bearish). 0 if no news on that asset.
- macro_imminent = 1 if FOMC/CPI/major-event/exchange-hack/regulation-news in next 2h, else 0."""

    payload = {
        "model": model, "prompt": prompt, "stream": False, "think": False,
        "format": "json",
        "options": {"temperature": 0.1, "num_predict": 200},
    }
    try:
        req = urllib.request.Request(
            OLLAMA_URL, data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST",
        )
        with urllib.request.urlopen(req, timeout=60) as r:
            resp = json.loads(r.read().decode("utf-8"))
            text = resp.get("response", "").strip()
    except Exception as e:
        log.warning("Qwen call failed: %s", e)
        return {"btc_sentiment": 0.0, "eth_sentiment": 0.0,
                "sol_sentiment": 0.0, "macro_imminent": 0}

    try:
        parsed = json.loads(text)
        return {
            "btc_sentiment": float(parsed.get("btc_sentiment", 0.0)),
            "eth_sentiment": float(parsed.get("eth_sentiment", 0.0)),
            "sol_sentiment": float(parsed.get("sol_sentiment", 0.0)),
            "macro_imminent": int(parsed.get("macro_imminent", 0)),
        }
    except Exception:
        log.warning("Qwen JSON parse failed: %s", text[:200])
        return {"btc_sentiment": 0.0, "eth_sentiment": 0.0,
                "sol_sentiment": 0.0, "macro_imminent": 0}


def run_once(model: str = DEFAULT_MODEL) -> dict:
    """One iteration: fetch news, score, write to state."""
    headlines = _fetch_news_headlines(limit=20)
    if not headlines:
        log.warning("no headlines fetched")
        return {}
    log.info("scoring %d headlines via %s...", len(headlines), model)
    scores = _score_with_qwen(headlines, model=model)
    scores["updated_ts"] = int(time.time())
    scores["n_headlines"] = len(headlines)

    st = Store()
    st.set_state("news_sentiment", scores)
    log.info("written: %s", scores)
    return scores


def daemon(model: str = DEFAULT_MODEL, interval: int = POLL_INTERVAL_SEC):
    """Continuous loop. Use as launchd service or background process."""
    while True:
        try:
            run_once(model=model)
        except Exception as e:
            log.exception("iteration failed: %s", e)
        time.sleep(interval)


def read_current_sentiment(asset: str, max_age_sec: int = 1800) -> dict | None:
    """Helper for features.py — reads cached sentiment. Returns None if stale."""
    st = Store()
    scores = st.get_state("news_sentiment")
    if not scores or not isinstance(scores, dict):
        return None
    updated = scores.get("updated_ts", 0)
    if (int(time.time()) - updated) > max_age_sec:
        return None
    asset_l = asset.lower()
    return {
        "sentiment": scores.get(f"{asset_l}_sentiment", 0.0),
        "macro_imminent": scores.get("macro_imminent", 0),
        "age_sec": int(time.time()) - updated,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--model", default=DEFAULT_MODEL)
    ap.add_argument("--interval", type=int, default=POLL_INTERVAL_SEC)
    args = ap.parse_args()
    if args.daemon:
        daemon(model=args.model, interval=args.interval)
    elif args.once:
        result = run_once(model=args.model)
        print(json.dumps(result, indent=2))
    else:
        print("Specify --once or --daemon")


if __name__ == "__main__":
    main()
