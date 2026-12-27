#!/usr/bin/env python3
"""
extract_patterns.py — Behavioral pattern fingerprints for Polymarket wallets.

Purpose
-------
Identify the *patterns* profitable wallets exhibit (not abstract strategy labels)
so the scorer can filter new candidates by similarity to known winners.

Pipeline
--------
1. Pick reference set:
     - `top` : current wilson_leader.json `ranked_by_wilson` (live winners)
     - `profitable` : copy_scores.json wallets with copy_pnl > 0
     - `file` : explicit address list (newline-delimited)
2. Stream chain_trades.jsonl ONCE, filter to reference addresses.
3. Per wallet, compute feature vector:
     - trade_count, unique_markets, active_hours
     - trades_per_hour, size_mean, size_cv
     - buy_ratio, maker_ratio
     - price_bucket_pct: fraction in [0-0.15,0.15-0.35,0.35-0.65,0.65-0.85,0.85-1.0]
     - avg_entry_price
     - hold_time_median_min (per cid: last_sell_ts - first_buy_ts)
     - category_mix: crypto_pct, sports_pct, politics_pct, other_pct (question keyword)
     - trade_cadence_cv: std/mean of inter-trade gaps (burstiness)
4. Aggregate into pattern envelope: per-feature (p10, p25, median, p75, p90).
5. Emit `data/winner_patterns.json` — consumable by scorer pattern_match gate.

Run
---
    python3 extract_patterns.py --ref top
    python3 extract_patterns.py --ref profitable --min-pnl 5
    python3 extract_patterns.py --ref file --file ./addrs.txt
"""

import argparse
import gzip
import json
import math
import re
import statistics
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
AGENT_DIR = HERE.parent
DATA_DIR = AGENT_DIR / "data"
CHAIN_FILE = DATA_DIR / "chain_trades.jsonl"
OUT_FILE = DATA_DIR / "winner_patterns.json"

EXCHANGE_PREFIXES = ("0x4bfb41d5", "0xc5d563a3")

# Price buckets. Edges exclusive on upper side except last.
PRICE_EDGES = [0.0, 0.15, 0.35, 0.65, 0.85, 1.0]
PRICE_LABELS = ["deep_longshot", "longshot", "coin_flip", "favorite", "deep_favorite"]

# Question keyword → category. First match wins.
CATEGORY_RULES = [
    ("crypto",   re.compile(r"bitcoin|ethereum|solana|dogecoin|xrp|btc|eth|sol|doge|bnb|avax|ada|up or down", re.I)),
    ("sports",   re.compile(r"nba|nfl|mlb|nhl|soccer|tennis|ufc|boxing|match|game|vs\.?\s|esports|valorant|league|champion", re.I)),
    ("politics", re.compile(r"president|election|senate|congress|trump|biden|harris|putin|vote|poll|approval|primary", re.I)),
    ("earnings", re.compile(r"earnings|beat|quarterly|Q[1-4]|revenue|eps", re.I)),
    ("weather",  re.compile(r"temperature|rain|hurricane|storm|weather", re.I)),
]


# ------------------------------------------------------------ feature types --

class WalletFeatures:
    """Per-wallet streaming accumulator; finalize() yields the fingerprint dict."""

    __slots__ = ("addr", "ts_list", "sizes", "prices", "sides", "roles",
                 "cids", "questions", "maker_ct", "taker_ct",
                 "cid_first_buy_ts", "cid_last_sell_ts")

    def __init__(self, addr: str):
        self.addr = addr
        self.ts_list: list[float] = []
        self.sizes: list[float] = []
        self.prices: list[float] = []
        self.sides: list[str] = []
        self.roles: list[str] = []
        self.cids: list[str] = []
        self.questions: list[str] = []
        self.maker_ct = 0
        self.taker_ct = 0
        self.cid_first_buy_ts: dict[str, float] = {}
        self.cid_last_sell_ts: dict[str, float] = {}

    def add(self, r: dict[str, Any]) -> None:
        try:
            size = float(r.get("size_usdc") or 0.0)
            price = float(r.get("price") or 0.0)
            ts = float(r.get("ts") or 0.0)
        except (TypeError, ValueError):
            return
        if size <= 0 or price <= 0 or price >= 1.0 or ts <= 0:
            return
        side = r.get("side")
        cid = r.get("condition_id")
        if not cid or side not in ("BUY", "SELL"):
            return
        role = r.get("role") or "unknown"
        q = r.get("question") or ""

        self.ts_list.append(ts)
        self.sizes.append(size)
        self.prices.append(price)
        self.sides.append(side)
        self.roles.append(role)
        self.cids.append(cid)
        self.questions.append(q)
        if role == "maker":
            self.maker_ct += 1
        elif role == "taker":
            self.taker_ct += 1
        if side == "BUY":
            if cid not in self.cid_first_buy_ts or ts < self.cid_first_buy_ts[cid]:
                self.cid_first_buy_ts[cid] = ts
        else:
            if cid not in self.cid_last_sell_ts or ts > self.cid_last_sell_ts[cid]:
                self.cid_last_sell_ts[cid] = ts

    def finalize(self) -> dict[str, Any] | None:
        n = len(self.ts_list)
        if n < 5:
            return None

        # Sort by ts for cadence analysis
        idx = sorted(range(n), key=lambda i: self.ts_list[i])
        ts_sorted = [self.ts_list[i] for i in idx]
        sizes = [self.sizes[i] for i in idx]
        prices = [self.prices[i] for i in idx]
        sides = [self.sides[i] for i in idx]

        ts_min, ts_max = ts_sorted[0], ts_sorted[-1]
        active_hours = max((ts_max - ts_min) / 3600.0, 0.0)

        # Price bucket distribution
        bucket_counts = [0] * len(PRICE_LABELS)
        for p in prices:
            for k in range(len(PRICE_EDGES) - 1):
                if p >= PRICE_EDGES[k] and (p < PRICE_EDGES[k + 1] or k == len(PRICE_EDGES) - 2):
                    bucket_counts[k] += 1
                    break
        bucket_pct = {lbl: bucket_counts[k] / n for k, lbl in enumerate(PRICE_LABELS)}

        # Side ratios
        buys = sum(1 for s in sides if s == "BUY")
        buy_ratio = buys / n
        maker_tagged = self.maker_ct + self.taker_ct
        maker_ratio = self.maker_ct / maker_tagged if maker_tagged > 0 else None

        # Size stats
        size_mean = statistics.mean(sizes)
        size_std = statistics.pstdev(sizes) if n > 1 else 0.0
        size_cv = size_std / size_mean if size_mean > 0 else 0.0

        # Cadence
        trades_per_hour = n / active_hours if active_hours > 0 else float(n)
        gaps = [ts_sorted[i + 1] - ts_sorted[i] for i in range(n - 1)] if n > 1 else []
        gap_mean = statistics.mean(gaps) if gaps else 0.0
        gap_std = statistics.pstdev(gaps) if len(gaps) > 1 else 0.0
        cadence_cv = gap_std / gap_mean if gap_mean > 0 else 0.0

        # Hold time per closed cid (first BUY → last SELL)
        holds_min: list[float] = []
        for cid, buy_ts in self.cid_first_buy_ts.items():
            sell_ts = self.cid_last_sell_ts.get(cid)
            if sell_ts and sell_ts > buy_ts:
                holds_min.append((sell_ts - buy_ts) / 60.0)
        hold_med = statistics.median(holds_min) if holds_min else None
        hold_p90 = statistics.quantiles(holds_min, n=10)[-1] if len(holds_min) >= 10 else (max(holds_min) if holds_min else None)

        # Category mix
        cat_counts = defaultdict(int)
        for q in self.questions:
            matched = False
            for lbl, rgx in CATEGORY_RULES:
                if rgx.search(q):
                    cat_counts[lbl] += 1
                    matched = True
                    break
            if not matched:
                cat_counts["other"] += 1
        cat_pct = {k: v / n for k, v in cat_counts.items()}

        unique_cids = len(set(self.cids))
        unique_cids_ratio = unique_cids / n

        return {
            "addr": self.addr,
            "trade_count": n,
            "unique_markets": unique_cids,
            "unique_markets_ratio": round(unique_cids_ratio, 4),
            "active_hours": round(active_hours, 2),
            "trades_per_hour": round(trades_per_hour, 3),
            "size_mean_usdc": round(size_mean, 3),
            "size_cv": round(size_cv, 3),
            "buy_ratio": round(buy_ratio, 3),
            "maker_ratio": round(maker_ratio, 3) if maker_ratio is not None else None,
            "avg_entry_price": round(statistics.mean(prices), 4),
            "price_bucket_pct": {k: round(v, 3) for k, v in bucket_pct.items()},
            "hold_time_median_min": round(hold_med, 2) if hold_med is not None else None,
            "hold_time_p90_min": round(hold_p90, 2) if hold_p90 is not None else None,
            "cadence_cv": round(cadence_cv, 3),
            "category_mix": {k: round(v, 3) for k, v in cat_pct.items()},
            "closed_cids": len([1 for c in self.cid_first_buy_ts if c in self.cid_last_sell_ts]),
        }


# ------------------------------------------------------------ streaming --

def stream_chain(ref_addrs: set[str], chain_path: Path,
                 archives: list[Path] | None = None) -> dict[str, WalletFeatures]:
    accumulators: dict[str, WalletFeatures] = {a: WalletFeatures(a) for a in ref_addrs}
    files = list(archives or []) + [chain_path]
    t0 = time.time()
    total = 0
    hits = 0

    for fp in files:
        if not fp.exists():
            print(f"[skip] {fp} not found", file=sys.stderr)
            continue
        opener = gzip.open if fp.suffix == ".gz" else open
        print(f"[read] {fp}  ({fp.stat().st_size / 1e6:.0f} MB)", flush=True)
        with opener(fp, "rt") as f:
            for line in f:
                total += 1
                if total % 1_000_000 == 0:
                    print(f"  [{time.time()-t0:.0f}s] scanned {total:,} rows, "
                          f"hits={hits:,}", flush=True)
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                m = (r.get("maker") or "").lower()
                if m in ref_addrs:
                    accumulators[m].add(r)
                    hits += 1
    print(f"[done] rows={total:,} hits={hits:,} elapsed={time.time()-t0:.0f}s", flush=True)
    return accumulators


# ------------------------------------------------------------ envelope --

def build_envelope(fingerprints: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate winner fingerprints into percentile bands (pattern envelope)."""
    if not fingerprints:
        return {}

    def pct(xs: list[float], q: float) -> float | None:
        xs = [x for x in xs if x is not None]
        if not xs:
            return None
        xs_sorted = sorted(xs)
        k = max(0, min(len(xs_sorted) - 1, int(q * (len(xs_sorted) - 1))))
        return xs_sorted[k]

    numeric_keys = ["trade_count", "unique_markets", "unique_markets_ratio",
                    "trades_per_hour", "size_mean_usdc", "size_cv",
                    "buy_ratio", "maker_ratio", "avg_entry_price",
                    "hold_time_median_min", "hold_time_p90_min", "cadence_cv"]

    envelope: dict[str, Any] = {}
    for k in numeric_keys:
        vals = [fp.get(k) for fp in fingerprints]
        envelope[k] = {
            "p10": pct(vals, 0.10),
            "p25": pct(vals, 0.25),
            "median": pct(vals, 0.50),
            "p75": pct(vals, 0.75),
            "p90": pct(vals, 0.90),
        }

    # Average price_bucket_pct and category_mix across winners
    bucket_agg = defaultdict(list)
    for fp in fingerprints:
        for lbl, pcti in (fp.get("price_bucket_pct") or {}).items():
            bucket_agg[lbl].append(pcti)
    envelope["price_bucket_pct_median"] = {
        k: round(statistics.median(v), 3) for k, v in bucket_agg.items() if v
    }

    cat_agg = defaultdict(list)
    for fp in fingerprints:
        for lbl, pcti in (fp.get("category_mix") or {}).items():
            cat_agg[lbl].append(pcti)
    envelope["category_mix_median"] = {
        k: round(statistics.median(v), 3) for k, v in cat_agg.items() if v
    }
    return envelope


# ------------------------------------------------------------ main --

def load_ref(kind: str, min_pnl: float, explicit_file: Path | None) -> list[str]:
    if kind == "top":
        p = DATA_DIR / "wilson_leader.json"
        d = json.load(open(p))
        addrs = [w["addr"].lower() for w in d.get("ranked_by_wilson", [])]
        return addrs
    if kind == "profitable":
        p = DATA_DIR / "copy_scores.json"
        d = json.load(open(p))
        return [a.lower() for a, w in d.items() if (w.get("copy_pnl") or 0) >= min_pnl]
    if kind == "file":
        assert explicit_file is not None
        return [ln.strip().lower() for ln in open(explicit_file) if ln.strip() and not ln.startswith("#")]
    raise ValueError(f"unknown ref kind: {kind}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ref", choices=("top", "profitable", "file"), default="top")
    ap.add_argument("--min-pnl", type=float, default=5.0)
    ap.add_argument("--file", type=Path, default=None)
    ap.add_argument("--include-archives", action="store_true")
    ap.add_argument("--out", type=Path, default=OUT_FILE)
    args = ap.parse_args()

    addrs = load_ref(args.ref, args.min_pnl, args.file)
    print(f"reference addresses: {len(addrs)}")
    if not addrs:
        print("no reference addresses — aborting", file=sys.stderr)
        return 2

    archives = []
    if args.include_archives:
        archives = sorted(DATA_DIR.glob("chain_trades_*.jsonl.gz"))
        print(f"archives: {len(archives)}")

    accum = stream_chain(set(addrs), CHAIN_FILE, archives)

    fingerprints = []
    for a in addrs:
        fp = accum[a].finalize()
        if fp is not None:
            fingerprints.append(fp)
        else:
            print(f"[nodata] {a}  (fewer than 5 trades in scanned files)", file=sys.stderr)

    envelope = build_envelope(fingerprints)

    out = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "ref": args.ref,
        "ref_count": len(addrs),
        "fingerprint_count": len(fingerprints),
        "envelope": envelope,
        "fingerprints": fingerprints,
    }
    args.out.write_text(json.dumps(out, indent=2))
    print(f"[write] {args.out}  fingerprints={len(fingerprints)}")

    # Pretty-print one-line-per-wallet summary
    print("\n── Winner fingerprints ─────────────────────────────────────")
    for fp in fingerprints:
        hp = fp.get("hold_time_median_min")
        hp_s = f"{hp:.1f}m" if hp is not None else "n/a"
        mr = fp.get("maker_ratio")
        mr_s = f"{mr:.2f}" if mr is not None else "n/a"
        top_cat = max(fp["category_mix"].items(), key=lambda x: x[1])[0] if fp.get("category_mix") else "?"
        top_bkt = max(fp["price_bucket_pct"].items(), key=lambda x: x[1])[0] if fp.get("price_bucket_pct") else "?"
        print(f"  {fp['addr'][:14]}  n={fp['trade_count']:5d} "
              f"mkt={fp['unique_markets']:4d} "
              f"t/hr={fp['trades_per_hour']:>6.2f} "
              f"size=${fp['size_mean_usdc']:>6.1f} cv={fp['size_cv']:>4.2f} "
              f"buy={fp['buy_ratio']:.2f} mkr={mr_s} "
              f"entry={fp['avg_entry_price']:.2f}({top_bkt}) "
              f"hold={hp_s} "
              f"cat={top_cat}")
    print("\n── Envelope medians (pattern signature of winners) ────────")
    em = envelope
    for k in ["trades_per_hour", "size_mean_usdc", "size_cv", "buy_ratio",
             "maker_ratio", "avg_entry_price", "hold_time_median_min", "cadence_cv"]:
        v = em.get(k, {}).get("median")
        if v is not None:
            print(f"  {k:>28}  p25={em[k]['p25']}  median={v}  p75={em[k]['p75']}")
    print(f"  price_bucket_pct_median = {em.get('price_bucket_pct_median')}")
    print(f"  category_mix_median    = {em.get('category_mix_median')}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
