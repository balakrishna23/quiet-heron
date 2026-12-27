#!/usr/bin/env python3
"""
Wallet Profiler — LLM tagging of copy-trade watchlist + candidates.

For each wallet:
  - Pull last N trades from trades.db
  - Pull market titles from events.db (best-effort by condition_id)
  - Group by category (heuristic + LLM cleanup)
  - Send last 100 (market_title, side, price, size, pnl_proxy) to Ollama
  - Output JSON tag: primary/secondary specialty, weak categories, style, stake_size

Result: data/wallet_profiles.json keyed by lowercased addr.
Copy-trade reads at signal-time (zero latency, cached).

Run: hourly via launchd. ~5-10 min for ~100 wallets on qwen3:8b.
"""
from __future__ import annotations
import json, sqlite3, time, urllib.request, urllib.error, urllib.parse, os, sys, logging
from pathlib import Path
from collections import defaultdict
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent
DATA = ROOT.parent / "data"
TRADES_DB = DATA / "trades.db"
EVENTS_DB = DATA / "events.db"
LEADER = DATA / "wilson_leader.json"
COPY_SCORES = DATA / "copy_scores.json"
OUT = DATA / "wallet_profiles.json"
TITLES_CACHE = DATA / "cid_titles.json"  # cid -> title cache (Polymarket gamma)
GAMMA_BATCH = 5                          # gamma rejects >5 condition_ids per req
GAMMA_TIMEOUT = 15
GAMMA_UA = "paisal-profiler/1.0"

N_TRADES = int(os.environ.get("PROFILER_N_TRADES", "100"))
TIMEOUT = int(os.environ.get("PROFILER_TIMEOUT", "60"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s %(message)s",
)
log = logging.getLogger("profiler")


# ── Title cache (Polymarket gamma) ──────────────────────────────────────────
_titles_mem: dict[str, str] = {}


def _load_titles_cache() -> dict[str, str]:
    global _titles_mem
    if _titles_mem:
        return _titles_mem
    if TITLES_CACHE.exists():
        try:
            _titles_mem = json.load(TITLES_CACHE.open())
        except Exception:
            _titles_mem = {}
    return _titles_mem


def _save_titles_cache():
    if _titles_mem:
        TITLES_CACHE.write_text(json.dumps(_titles_mem, indent=0))


def _gamma_fetch_titles(missing_cids: list[str]) -> dict[str, str]:
    """Fetch titles for cids in batches of GAMMA_BATCH. Returns new mappings only."""
    found = {}
    for i in range(0, len(missing_cids), GAMMA_BATCH):
        chunk = missing_cids[i : i + GAMMA_BATCH]
        qs = "&".join(f"condition_ids={c}" for c in chunk) + f"&closed=true&limit={GAMMA_BATCH}"
        url = f"https://gamma-api.polymarket.com/markets?{qs}"
        req = urllib.request.Request(url, headers={"User-Agent": GAMMA_UA})
        try:
            with urllib.request.urlopen(req, timeout=GAMMA_TIMEOUT) as r:
                rows = json.loads(r.read())
            for m in rows:
                cid = m.get("conditionId") or ""
                title = m.get("question") or ""
                if cid and title:
                    found[cid] = title
        except Exception as e:
            log.debug(f"gamma batch {i//GAMMA_BATCH} fail: {e}")
        # Polite pacing
        time.sleep(0.05)
    return found


def resolve_titles(cids: list[str], ev: sqlite3.Connection) -> dict[str, str]:
    """events.db first → cached → gamma API for misses."""
    cache = _load_titles_cache()
    out: dict[str, str] = {}
    missing: list[str] = []
    for c in cids:
        if c in cache:
            out[c] = cache[c]
        else:
            missing.append(c)
    # events.db pass over missing
    if missing:
        try:
            qm = ",".join("?" * len(missing))
            for cid, payload in ev.execute(
                f"SELECT condition_id, payload_json FROM events "
                f"WHERE condition_id IN ({qm}) "
                f"AND type IN ('signal_generated','signal_rejected','market_resolved','copy_resting') "
                f"LIMIT 20000",
                missing,
            ):
                if cid in out:
                    continue
                try:
                    p = json.loads(payload or "{}")
                    title = p.get("question") or p.get("market_title") or p.get("title") or ""
                    if title:
                        out[cid] = title
                        cache[cid] = title
                except Exception:
                    pass
        except Exception as e:
            log.debug(f"events title err: {e}")
    # Gamma API for still-missing
    still = [c for c in missing if c not in out]
    if still:
        log.info(f"  gamma fetch: {len(still)} cids in {(len(still)+GAMMA_BATCH-1)//GAMMA_BATCH} batches")
        new = _gamma_fetch_titles(still)
        out.update(new)
        cache.update(new)
        _save_titles_cache()
    return out


# ── Heuristic category from market title ────────────────────────────────────
def heuristic_category(title: str) -> str:
    t = (title or "").lower()
    if "up or down" in t or "5-min" in t or "5min" in t:
        return "crypto-5min"
    if any(k in t for k in ["bitcoin", "btc", "ethereum", "eth", "solana", "sol ", "crypto"]):
        return "crypto-other"
    if any(k in t for k in ["election", "trump", "biden", "president", "senate", "congress", "vote", "primary"]):
        return "politics"
    if any(k in t for k in ["nfl", "nba", "mlb", "nhl", "soccer", "football", "basketball", "tennis", "ufc", "boxing"]):
        return "sports"
    if any(k in t for k in ["temperature", "weather", "rain", "snow"]):
        return "weather"
    if any(k in t for k in ["fed ", "rate cut", "rate hike", "cpi", "inflation", "gdp", "unemployment"]):
        return "macro"
    if any(k in t for k in ["movie", "oscar", "grammy", "song", "album", "celeb"]):
        return "pop-culture"
    return "other"


# ── Load wallet list (watchlist + top candidates) ───────────────────────────
def load_target_wallets() -> list[str]:
    wallets = set()
    try:
        if LEADER.exists():
            d = json.load(LEADER.open())
            for r in (d.get("ranked") or []):
                a = (r.get("addr") or r.get("wallet") or "").lower()
                if a:
                    wallets.add(a)
            for r in (d.get("ranked_by_wilson") or [])[:50]:
                a = (r.get("addr") or r.get("wallet") or "").lower()
                if a:
                    wallets.add(a)
    except Exception as e:
        log.warning(f"leader read failed: {e}")
    try:
        if COPY_SCORES.exists():
            cs = json.load(COPY_SCORES.open())
            for addr in cs.keys():
                wallets.add(addr.lower())
    except Exception as e:
        log.warning(f"copy_scores read failed: {e}")
    return sorted(wallets)


# ── Build trade summary for LLM ─────────────────────────────────────────────
def _entry_band(price: float) -> str:
    if price < 0.30: return "lt30"
    if price < 0.40: return "30_40"
    if price < 0.50: return "40_50"
    if price < 0.60: return "50_60"
    if price < 0.70: return "60_70"
    return "gte70"


def build_summary(addr: str, tr: sqlite3.Connection, ev: sqlite3.Connection) -> dict:
    rows = tr.execute(
        "SELECT condition_id, side, price, size_usdc, ts "
        "FROM trades WHERE wallet=? ORDER BY ts DESC LIMIT ?",
        (addr.lower(), N_TRADES * 2),
    ).fetchall()
    if not rows:
        return {}

    cids = list({r[0] for r in rows if r[0]})
    titles = resolve_titles(cids, ev) if cids else {}

    # Aggregate by (category × entry_band) for per-bucket pnl proxy.
    cat_counts = defaultdict(lambda: {"n": 0, "spent": 0.0, "recv": 0.0})
    bucket_counts = defaultdict(lambda: {"n": 0, "spent": 0.0, "recv": 0.0})  # (cat,band) -> stats
    hour_counts = defaultdict(lambda: {"n": 0, "spent": 0.0, "recv": 0.0})    # UTC hour
    sample = []
    spent = recv = 0.0
    n_buy = n_sell = 0
    sum_price = 0.0
    sum_size = 0.0
    # Trajectory split: recent 30 vs prior
    half_idx = 30
    recent = {"spent": 0.0, "recv": 0.0, "n": 0}
    prior = {"spent": 0.0, "recv": 0.0, "n": 0}

    import datetime as _dt
    for i, (cid, side, price, size, ts) in enumerate(rows[:N_TRADES]):
        title = titles.get(cid, "")
        cat = heuristic_category(title)
        size = size or 0.0
        price = price or 0.0
        sum_price += price
        sum_size += size
        band = _entry_band(price)
        bkey = f"{cat}_{band}"
        try:
            hr = _dt.datetime.fromtimestamp(ts, tz=_dt.timezone.utc).hour
        except Exception:
            hr = -1
        bucket = "any"
        if side == "BUY":
            spent += size
            cat_counts[cat]["spent"] += size
            bucket_counts[bkey]["spent"] += size
            hour_counts[hr]["spent"] += size
            (recent if i < half_idx else prior)["spent"] += size
            n_buy += 1
        elif side == "SELL":
            recv += size
            cat_counts[cat]["recv"] += size
            bucket_counts[bkey]["recv"] += size
            hour_counts[hr]["recv"] += size
            (recent if i < half_idx else prior)["recv"] += size
            n_sell += 1
        cat_counts[cat]["n"] += 1
        bucket_counts[bkey]["n"] += 1
        hour_counts[hr]["n"] += 1
        (recent if i < half_idx else prior)["n"] += 1
        if len(sample) < 25:
            sample.append({
                "title": title[:80] if title else f"<cid {cid[:10]}>",
                "side": side, "px": round(price, 3), "sz": round(size, 2),
                "cat": cat, "band": band, "hr": hr,
            })

    n = len(rows[:N_TRADES])

    def _pack(d):
        return {k: {"n": v["n"], "spent": round(v["spent"], 1),
                    "recv": round(v["recv"], 1),
                    "pnl": round(v["recv"] - v["spent"], 1)}
                for k, v in d.items()}

    return {
        "addr": addr,
        "n_trades": n,
        "n_buy": n_buy,
        "n_sell": n_sell,
        "spent": round(spent, 2),
        "received": round(recv, 2),
        "pnl_proxy": round(recv - spent, 2),
        "avg_price": round(sum_price / max(n, 1), 3),
        "avg_size": round(sum_size / max(n, 1), 2),
        "categories": _pack(cat_counts),
        "buckets": _pack(bucket_counts),
        "by_hour_utc": _pack(hour_counts),
        "trajectory": {
            "recent30_pnl": round(recent["recv"] - recent["spent"], 2),
            "prior_pnl":    round(prior["recv"] - prior["spent"], 2),
            "recent30_n":   recent["n"],
            "prior_n":      prior["n"],
        },
        "sample_trades": sample,
    }


# ── Ollama call ─────────────────────────────────────────────────────────────
PROMPT_TMPL = """You are a Polymarket wallet analyst. Build a TRADE THESIS from a wallet's recent history. The output drives a copy-trade bot's per-signal sizing.

Wallet: {addr}
Stats: {n_trades} trades, {n_buy} BUY / {n_sell} SELL, avg_price={avg_price}, avg_size=${avg_size}, pre-redemption PnL=${pnl_proxy}

Per-CATEGORY (pnl=recv−spent, pre-redemption):
{categories}

Per-CATEGORY × ENTRY-BAND (the actual conditional buckets we'll size on):
{buckets}

Per-UTC-HOUR (timing edge):
{by_hour_utc}

TRAJECTORY (recent 30 trades vs prior, PnL):
recent30_n={recent30_n} pnl=${recent30_pnl}  |  prior_n={prior_n} pnl=${prior_pnl}

Sample trades (first 15):
{sample}

Output ONE strict JSON object, no prose. Schema:
{{
  "primary":   "<best-edge category — politics, sports, crypto-5min, crypto-other, macro, weather, pop-culture, other>",
  "secondary": "<second category, or null>",
  "weak":      ["<categories where wallet loses>"],
  "style":     "<longshot-sniper | mid-band | hf-scalper | news-driven | market-maker | mixed>",
  "stake_size":"<dust | micro | mid | whale>",
  "trajectory":"<improving | stable | declining>",
  "confidence": <0-10>,
  "mult_by_condition": {{
    "<category>_<entry_band>": <0.0-1.6>,
    "default": <0.0-1.5>
  }},
  "notes": "<<=120 chars thesis>"
}}

Rules for mult_by_condition:
- Keys are "<category>_<band>" e.g. "politics_30_40", "crypto-5min_50_60". Bands: lt30, 30_40, 40_50, 50_60, 60_70, gte70.
- Value 0.0 = veto (we won't copy this bucket). 1.0 = default size. >1.0 = boost (max 1.6).
- Only include buckets where the wallet has clear evidence (n>=3 in that bucket from data above).
- Use "default" for buckets without evidence.
- If wallet's primary is X but they trade weak categories at full size, downsize the weak buckets.
- If trajectory=declining, default<=0.7. If improving, default>=1.0."""


def call_ollama(prompt: str) -> dict | None:
    return call_llm(role="batch", prompt=prompt, timeout=TIMEOUT)


# ── Main ────────────────────────────────────────────────────────────────────
def main():
    if not TRADES_DB.exists():
        log.error(f"trades db missing: {TRADES_DB}")
        sys.exit(1)
    targets = load_target_wallets()
    log.info(f"Targets: {len(targets)} wallets | model={"Qwen3-235B-TEE / qwen3:8b"}")
    if not targets:
        log.warning("No target wallets — exit")
        return

    # Existing profiles (refresh stale only)
    existing = {}
    if OUT.exists():
        try:
            existing = json.load(OUT.open())
        except Exception:
            existing = {}
    refresh_after = time.time() - 24 * 3600  # refresh older than 24h

    tr = sqlite3.connect(f"file:{TRADES_DB}?mode=ro", uri=True)
    ev = sqlite3.connect(f"file:{EVENTS_DB}?mode=ro", uri=True)

    out = dict(existing)
    new_calls = skipped = errors = 0
    t0 = time.time()
    for i, addr in enumerate(targets):
        cur = existing.get(addr) or {}
        if cur and cur.get("ts", 0) > refresh_after:
            skipped += 1
            continue

        summary = build_summary(addr, tr, ev)
        if not summary or summary.get("n_trades", 0) < 5:
            out[addr] = {
                "addr": addr,
                "ts": time.time(),
                "tag": None,
                "reason": "insufficient_trades",
                "n_trades": summary.get("n_trades", 0),
            }
            errors += 1
            continue

        traj = summary.get("trajectory", {}) or {}
        prompt = PROMPT_TMPL.format(
            addr=addr,
            n_trades=summary["n_trades"],
            n_buy=summary["n_buy"],
            n_sell=summary["n_sell"],
            avg_price=summary["avg_price"],
            avg_size=summary["avg_size"],
            pnl_proxy=summary["pnl_proxy"],
            categories=json.dumps(summary["categories"], indent=2),
            buckets=json.dumps(summary.get("buckets", {}), indent=2),
            by_hour_utc=json.dumps(summary.get("by_hour_utc", {}), indent=2),
            recent30_n=traj.get("recent30_n", 0),
            recent30_pnl=traj.get("recent30_pnl", 0),
            prior_n=traj.get("prior_n", 0),
            prior_pnl=traj.get("prior_pnl", 0),
            sample=json.dumps(summary["sample_trades"][:15], indent=2),
        )

        log.info(f"[{i+1}/{len(targets)}] {addr[:14]} n={summary['n_trades']} pnl=${summary['pnl_proxy']:+.0f}")
        tag = call_ollama(prompt)
        if tag is None:
            errors += 1
            out[addr] = {
                "addr": addr,
                "ts": time.time(),
                "tag": None,
                "reason": "llm_fail",
                "stats": summary,
            }
            continue
        new_calls += 1
        out[addr] = {
            "addr": addr,
            "ts": time.time(),
            "tag": tag,
            "stats": {
                "n_trades": summary["n_trades"],
                "pnl_proxy": summary["pnl_proxy"],
                "avg_price": summary["avg_price"],
                "avg_size": summary["avg_size"],
                "categories": summary["categories"],
            },
        }

        # Periodic flush (in case of crash)
        if (i + 1) % 10 == 0:
            OUT.write_text(json.dumps(out, indent=2))

    OUT.write_text(json.dumps(out, indent=2))
    dt = time.time() - t0
    log.info(
        f"Done in {dt:.1f}s — new={new_calls} skipped(fresh)={skipped} errors={errors} "
        f"total_profiles={len(out)} → {OUT}"
    )


if __name__ == "__main__":
    main()
