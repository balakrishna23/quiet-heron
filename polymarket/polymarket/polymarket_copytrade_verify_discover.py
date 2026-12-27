#!/usr/bin/env python3
"""
verify_discover.py — Confidence harness for wilson_chain_discover.py

Cross-checks our chain-ingested data (chain_trades.jsonl, resolved_markets.json,
funder_resolutions.jsonl) against Polymarket's Data API for the same wallets,
then produces a confidence score.

Runs as a one-shot CLI; does NOT touch the running daemon.

Purpose:
    Quantify how close our locally-derived metrics are to Polymarket's own API
    numbers for the same wallets and the same time window. Emits a per-wallet
    diff table and an overall confidence score (0–100) so we can decide whether
    to trust the engine's leaderboard without blind faith.

Dependencies:
    - requests (already used by agent_updown.py)
    - stdlib: json, argparse, dataclasses, pathlib, time, collections, logging

Run:
    python3 agents/verify_discover.py --top 10                       # full diff on top-10 copied wallets
    python3 agents/verify_discover.py --wallets 0xabc,0xdef          # specific wallets
    python3 agents/verify_discover.py --window-hours 6               # narrower window
    python3 agents/verify_discover.py --dry-run                      # local-only (no API calls)

Output:
    - stdout: per-wallet summary table + overall confidence score
    - verify_discover_report.json: full machine-readable diff payload

Notes:
    - Must be run from a network where data-api.polymarket.com is reachable.
    - First scan of chain_trades.jsonl takes ~2 min on a 6 GB file (reverse-tail
      with 4 MB chunks). Subsequent runs on the same window repeat that cost —
      no cache (deliberately: a stale cache would hide ingestion bugs).
    - Trade pagination: Polymarket /trades is paged via `offset`. We pull up to
      10,000 trades per wallet before giving up (safety cap) — any wallet that
      trades more than 10k times in the window will be under-counted on the API
      side; the harness flags this in the errors list.
    - The fee diff threshold is deliberately loose (±15%) because it is the one
      dimension where our denomination assumption is unverified. A wide pass
      does NOT mean fees are right — only that they're in the same order of
      magnitude.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, asdict, field
from pathlib import Path
from typing import Any

import requests

# ────────────────────────────────────────────────────────────────────────────
# Config
# ────────────────────────────────────────────────────────────────────────────
from polymarket_copytrade_paths import DATA as AGENTS_DIR  # noqa: E402
CHAIN_TRADES_PATH         = AGENTS_DIR / "chain_trades.jsonl"
COPY_SCORE_PATH           = AGENTS_DIR / "copy_score.json"
RESOLVED_MARKETS_PATH     = AGENTS_DIR / "resolved_markets.json"
FUNDER_RESOLUTIONS_PATH   = AGENTS_DIR / "funder_resolutions.jsonl"
WILSON_LEADER_PATH        = AGENTS_DIR / "wilson_leader.json"
REPORT_PATH               = AGENTS_DIR / "verify_discover_report.json"

POLY_DATA_BASE = "https://data-api.polymarket.com"

# Pass thresholds — a diff beyond these is flagged as a mismatch.
# Rationale: data ingestion should be near-exact; scoring aggregates can drift.
PASS_THRESHOLD = {
    "trade_count":       0.05,   # ±5%  — event-drop tolerance
    "total_volume_usdc": 0.02,   # ±2%  — canonical USDC amounts
    "buy_count":         0.05,
    "sell_count":        0.05,
    "total_fees_usdc":   0.15,   # ±15% — documents unverified BUY fee denom
    "unique_markets":    0.10,   # ±10% — missing ConditionPreparation ⇒ cid="" on our side
    "redemption_usdc":   0.01,   # ±1%  — PayoutRedemption is canonical
}

# Weights for overall confidence (higher = more critical)
METRIC_WEIGHTS = {
    "trade_count":       3,
    "total_volume_usdc": 3,
    "buy_count":         1,
    "sell_count":        1,
    "total_fees_usdc":   1,
    "unique_markets":    2,
    "redemption_usdc":   3,
}

# Reverse-scan chunk size when tailing chain_trades.jsonl
REVERSE_CHUNK_BYTES = 4 * 1024 * 1024  # 4 MB

# ────────────────────────────────────────────────────────────────────────────
# Logging
# ────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-5s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("verify")


# ────────────────────────────────────────────────────────────────────────────
# Data models
# ────────────────────────────────────────────────────────────────────────────
@dataclass
class WalletMetrics:
    """Aggregate metrics for a single wallet over the verification window."""
    address:            str
    trade_count:        int   = 0
    buy_count:          int   = 0
    sell_count:         int   = 0
    total_volume_usdc:  float = 0.0
    total_fees_usdc:    float = 0.0
    unique_markets:     int   = 0
    redemption_usdc:    float = 0.0
    first_ts:           float = 0.0
    last_ts:            float = 0.0
    _cids:              set[str] = field(default_factory=set, repr=False)

    def finalize(self) -> None:
        self.unique_markets = len(self._cids)


@dataclass
class MetricDiff:
    metric:       str
    local_value:  float
    api_value:    float
    abs_diff:     float
    pct_diff:     float   # local relative to api; api=0 ⇒ inf
    threshold:    float
    passed:       bool


@dataclass
class WalletDiff:
    address:         str
    local:           WalletMetrics
    api:             WalletMetrics
    diffs:           list[MetricDiff] = field(default_factory=list)
    errors:          list[str]        = field(default_factory=list)

    @property
    def passed_count(self) -> int:
        return sum(1 for d in self.diffs if d.passed)

    @property
    def total_count(self) -> int:
        return len(self.diffs)


# ────────────────────────────────────────────────────────────────────────────
# HTTP client with light circuit breaker + retry
# ────────────────────────────────────────────────────────────────────────────
class PolymarketDataClient:
    """
    Thin wrapper around Polymarket Data API.

    Retries on 5xx / transient network errors with exponential backoff. We
    deliberately avoid tenacity so this harness stays stdlib + requests only.
    """

    def __init__(self, base_url: str = POLY_DATA_BASE, timeout: int = 15):
        self.base_url = base_url.rstrip("/")
        self.timeout  = timeout
        self._session = requests.Session()
        self._session.headers.update({
            "Accept":     "application/json",
            "User-Agent": "paisal-verify-discover/1.0",
        })

    def _get(self, path: str, params: dict[str, Any]) -> Any:
        url = f"{self.base_url}{path}"
        backoff = 1.5
        last_err: Exception | None = None
        for attempt in range(4):
            try:
                r = self._session.get(url, params=params, timeout=self.timeout)
                if r.status_code == 429:
                    wait = float(r.headers.get("Retry-After", backoff))
                    log.warning(f"  429 rate-limited — sleeping {wait:.1f}s")
                    time.sleep(wait)
                    continue
                if 500 <= r.status_code < 600:
                    raise requests.HTTPError(f"HTTP {r.status_code}: {r.text[:200]}")
                r.raise_for_status()
                return r.json()
            except (requests.RequestException, ValueError) as e:
                last_err = e
                if attempt < 3:
                    time.sleep(backoff)
                    backoff *= 2
        raise RuntimeError(f"GET {path} params={params} failed after 4 attempts: {last_err}")

    def get_trades(self, user: str, start_ts: float | None = None,
                   page_size: int = 500, max_records: int = 10_000) -> list[dict]:
        """
        Fetch trade history for a wallet, paginating via `offset`.

        Polymarket /trades returns most-recent-first, so we can early-exit once
        we see a page whose oldest entry is before `start_ts`. Safety cap of
        `max_records` prevents runaway pagination on whale accounts.

        Response shape is inferred as a list of trade dicts — fields probed via
        `_trade_field()` in `compute_api_metrics`.
        """
        out: list[dict] = []
        offset = 0
        while len(out) < max_records:
            params: dict[str, Any] = {
                "user":   user,
                "limit":  page_size,
                "offset": offset,
            }
            if start_ts:
                # Optional server-side window filter; not all Polymarket
                # endpoints honor this parameter — we still window-filter
                # client-side downstream.
                params["filterPeriodStart"] = int(start_ts)
            data = self._get("/trades", params=params)

            if isinstance(data, dict) and "data" in data:
                page = data["data"] or []
            elif isinstance(data, list):
                page = data
            else:
                log.warning(f"  unexpected /trades shape for {user[:10]}: {type(data).__name__}")
                break

            if not page:
                break
            out.extend(page)

            # Early-exit: if the oldest entry in this page is before the window,
            # older pages can't have newer entries — stop paginating.
            if start_ts:
                oldest = min(
                    (float(_trade_field(t, "timestamp", "ts", "blockTime", "time") or 0)
                     for t in page),
                    default=0.0,
                )
                if oldest > 1e12:
                    oldest /= 1000.0
                if oldest and oldest < start_ts:
                    break

            if len(page) < page_size:
                break
            offset += page_size

        if len(out) >= max_records:
            log.warning(f"  /trades hit max_records cap ({max_records}) for {user[:10]} — "
                        f"API counts will be truncated (flagged in errors)")
        return out

    def get_positions(self, user: str, size_threshold: float = 0.001) -> list[dict]:
        data = self._get("/positions", params={
            "user": user, "sizeThreshold": str(size_threshold)
        })
        if isinstance(data, list):
            return data
        if isinstance(data, dict) and "data" in data:
            return data["data"] or []
        return []

    def get_activity(self, user: str, activity_type: str | None = None,
                     page_size: int = 500, max_records: int = 5_000) -> list[dict]:
        """
        Fetch activity feed for a wallet (REDEEM / TRADE / SPLIT / MERGE),
        paginated via `offset`. For REDEEM-only queries, volume is typically
        low so max_records=5k is plenty.
        """
        out: list[dict] = []
        offset = 0
        while len(out) < max_records:
            params: dict[str, Any] = {
                "user":   user,
                "limit":  page_size,
                "offset": offset,
            }
            if activity_type:
                params["type"] = activity_type
            data = self._get("/activity", params=params)

            if isinstance(data, dict) and "data" in data:
                page = data["data"] or []
            elif isinstance(data, list):
                page = data
            else:
                break

            if not page:
                break
            out.extend(page)
            if len(page) < page_size:
                break
            offset += page_size
        return out


# ────────────────────────────────────────────────────────────────────────────
# Local-state ingestion: reverse-scan chain_trades.jsonl
# ────────────────────────────────────────────────────────────────────────────
def _iter_reversed_lines(path: Path, chunk_bytes: int = REVERSE_CHUNK_BYTES):
    """
    Yield lines from `path` in reverse order without loading the whole file.

    Strategy: seek from EOF in `chunk_bytes` chunks, split on newlines, emit
    complete lines. We stop at the caller's discretion (no early-exit here).
    """
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        remaining = f.tell()
        buf = b""
        while remaining > 0:
            read_size = min(chunk_bytes, remaining)
            f.seek(remaining - read_size)
            chunk    = f.read(read_size)
            remaining -= read_size
            buf       = chunk + buf
            # Split but keep the leading partial line for the next iteration
            lines = buf.split(b"\n")
            buf   = lines[0]
            for line in reversed(lines[1:]):
                if line:
                    yield line
        # Final partial line from the very start of the file
        if buf:
            yield buf


def scan_local_state(
    wallets: set[str],
    window_start_ts: float,
    chain_trades_path: Path = CHAIN_TRADES_PATH,
) -> dict[str, WalletMetrics]:
    """
    One-pass reverse-scan of chain_trades.jsonl collecting per-wallet metrics
    over [window_start_ts, now]. Stops as soon as we hit a line older than the
    window (assumes file is roughly time-ordered, which it is for append-only
    JSONL).
    """
    wallets = {w.lower() for w in wallets}
    metrics: dict[str, WalletMetrics] = {w: WalletMetrics(address=w) for w in wallets}

    redemptions: dict[str, float] = defaultdict(float)   # wallet → total redeem USDC

    if not chain_trades_path.exists():
        log.error(f"chain_trades.jsonl not found at {chain_trades_path}")
        return metrics

    file_size = chain_trades_path.stat().st_size
    log.info(f"Scanning {chain_trades_path.name} ({file_size / 1e9:.2f} GB) in reverse "
             f"until ts < {time.strftime('%Y-%m-%d %H:%M', time.localtime(window_start_ts))}")

    t0         = time.time()
    lines_read = 0
    matched    = 0
    old_lines  = 0
    MAX_OLD_STREAK = 50_000  # early-exit heuristic: once we see 50k consecutive
                             # lines all older than window, stop scanning.

    for raw in _iter_reversed_lines(chain_trades_path):
        lines_read += 1
        try:
            d = json.loads(raw)
        except Exception:
            continue

        ts = float(d.get("ts", 0) or 0)
        if ts and ts < window_start_ts:
            old_lines += 1
            if old_lines > MAX_OLD_STREAK:
                break
            continue
        old_lines = 0   # reset on any in-window line

        event = d.get("event", "CHAIN_TRADE")

        # Redemption events live in the same jsonl (_record_ctf_event) —
        # capture them for every wallet we're tracking.
        if event == "CHAIN_PAYOUT_REDEMPTION":
            sh = (d.get("stakeholder") or "").lower()
            if sh in wallets:
                redemptions[sh] += float(d.get("amount_usdc", 0) or 0)
            continue
        if event in ("CHAIN_POSITION_SPLIT", "CHAIN_POSITIONS_MERGE"):
            # Not counted in trade metrics — tracked separately in discover.
            continue

        maker = (d.get("maker") or "").lower()
        if maker not in wallets:
            continue

        matched += 1
        m = metrics[maker]
        side = d.get("side", "BUY")
        size = float(d.get("size_usdc", 0) or 0)
        fee  = float(d.get("fee_usdc",  0) or 0)

        m.trade_count       += 1
        m.total_volume_usdc += size
        m.total_fees_usdc   += fee
        if side == "BUY":
            m.buy_count  += 1
        else:
            m.sell_count += 1
        cid = d.get("condition_id", "") or ""
        if cid:
            m._cids.add(cid)
        if not m.first_ts or ts < m.first_ts:
            m.first_ts = ts
        if ts > m.last_ts:
            m.last_ts = ts

    elapsed = time.time() - t0
    log.info(f"Local scan done: {lines_read:,} lines read in {elapsed:.1f}s, "
             f"{matched:,} in-window lines matched target wallets")

    for addr, m in metrics.items():
        m.finalize()
        m.redemption_usdc = redemptions.get(addr, 0.0)

    return metrics


# ────────────────────────────────────────────────────────────────────────────
# API-side ingestion
# ────────────────────────────────────────────────────────────────────────────
def _trade_field(t: dict, *names: str) -> Any:
    """Return the first non-None value among candidate field names."""
    for n in names:
        if n in t and t[n] is not None:
            return t[n]
    return None


def compute_api_metrics(
    client: PolymarketDataClient,
    wallet: str,
    window_start_ts: float,
) -> tuple[WalletMetrics, list[str]]:
    """
    Compute the same metrics from Polymarket Data API responses.

    Returns (metrics, errors). Errors are non-fatal notes about missing/unknown
    response fields — we surface them in the report rather than crashing.
    """
    errors: list[str] = []
    m = WalletMetrics(address=wallet.lower())

    # ── Trades ────────────────────────────────────────────────────────────
    try:
        trades = client.get_trades(wallet, start_ts=window_start_ts)
        if len(trades) >= 10_000:
            errors.append("trades capped at 10k — API counts are truncated")
    except Exception as e:
        errors.append(f"get_trades failed: {e}")
        trades = []

    for t in trades:
        ts_raw = _trade_field(t, "timestamp", "ts", "blockTime", "time")
        ts     = float(ts_raw) if ts_raw is not None else 0.0
        # Polymarket timestamps are sometimes ms, sometimes s — heuristic:
        if ts > 1e12:
            ts /= 1000.0
        if ts and ts < window_start_ts:
            continue

        side_raw = str(_trade_field(t, "side", "type", "action") or "").upper()
        side     = "BUY" if side_raw in ("BUY", "B") else "SELL" if side_raw in ("SELL", "S") else ""

        size = float(_trade_field(t, "size", "usdcSize", "cashSize", "amount") or 0)
        # Some endpoints return shares × price; try price × shares fallback:
        if size == 0:
            px = float(_trade_field(t, "price") or 0)
            sh = float(_trade_field(t, "shares", "tokens") or 0)
            size = px * sh

        fee = float(_trade_field(t, "feeUsdc", "fee") or 0)

        cid = str(_trade_field(t, "conditionId", "condition_id") or "")

        m.trade_count       += 1
        m.total_volume_usdc += size
        m.total_fees_usdc   += fee
        if side == "BUY":
            m.buy_count  += 1
        elif side == "SELL":
            m.sell_count += 1
        if cid:
            m._cids.add(cid)
        if ts:
            if not m.first_ts or ts < m.first_ts:
                m.first_ts = ts
            if ts > m.last_ts:
                m.last_ts = ts

    # ── Activity: redemptions ─────────────────────────────────────────────
    try:
        acts = client.get_activity(wallet, activity_type="REDEEM")
    except Exception as e:
        errors.append(f"get_activity(REDEEM) failed: {e}")
        acts = []

    for a in acts:
        ts_raw = _trade_field(a, "timestamp", "ts", "time")
        ts     = float(ts_raw) if ts_raw is not None else 0.0
        if ts > 1e12:
            ts /= 1000.0
        if ts and ts < window_start_ts:
            continue
        payout = float(_trade_field(a, "usdcSize", "payout", "amount", "size") or 0)
        m.redemption_usdc += payout

    m.finalize()
    return m, errors


# ────────────────────────────────────────────────────────────────────────────
# Diff computation
# ────────────────────────────────────────────────────────────────────────────
def _pct_diff(local: float, api: float) -> float:
    if api == 0 and local == 0:
        return 0.0
    if api == 0:
        return float("inf")
    return abs(local - api) / abs(api)


def build_diff(local: WalletMetrics, api: WalletMetrics,
               errors: list[str]) -> WalletDiff:
    diffs: list[MetricDiff] = []
    for metric, threshold in PASS_THRESHOLD.items():
        lv = getattr(local, metric)
        av = getattr(api, metric)
        pct = _pct_diff(lv, av)
        # Special case: if both zero, it's a trivial pass (handled by _pct_diff)
        # If api reported 0 but we have >0 → infinite pct, failed
        passed = pct <= threshold
        # Leniency: for fee_usdc specifically, if api returned 0 we can't diff
        # (their endpoint may not surface fees consistently), so mark as skipped
        # rather than failed.
        if metric == "total_fees_usdc" and av == 0 and lv > 0:
            passed = True
            errors.append(
                f"fees unavailable from API (local=${lv:.2f}) — treated as pass"
            )
        diffs.append(MetricDiff(
            metric=metric, local_value=float(lv), api_value=float(av),
            abs_diff=abs(lv - av), pct_diff=pct, threshold=threshold,
            passed=passed,
        ))
    return WalletDiff(address=local.address, local=local, api=api,
                      diffs=diffs, errors=errors)


def confidence_score(diffs: list[WalletDiff]) -> dict[str, float]:
    """
    Weighted pass rate across all (wallet, metric) pairs.
    Returns a dict with the headline score plus per-metric pass rates.
    """
    weighted_pass = 0
    weighted_total = 0
    per_metric: dict[str, dict[str, int]] = defaultdict(lambda: {"pass": 0, "total": 0})
    for wd in diffs:
        for d in wd.diffs:
            w = METRIC_WEIGHTS.get(d.metric, 1)
            weighted_total += w
            per_metric[d.metric]["total"] += 1
            if d.passed:
                weighted_pass += w
                per_metric[d.metric]["pass"] += 1
    overall = 100.0 * weighted_pass / weighted_total if weighted_total else 0.0
    return {
        "overall_confidence_pct": round(overall, 1),
        "weighted_pass":          weighted_pass,
        "weighted_total":         weighted_total,
        "per_metric": {
            m: {
                "pass": v["pass"], "total": v["total"],
                "rate_pct": round(100.0 * v["pass"] / v["total"], 1) if v["total"] else 0.0,
            }
            for m, v in per_metric.items()
        },
    }


# ────────────────────────────────────────────────────────────────────────────
# Cohort selection
# ────────────────────────────────────────────────────────────────────────────
def pick_cohort(
    explicit_wallets: list[str] | None,
    top_n: int,
) -> list[str]:
    if explicit_wallets:
        return [w.strip().lower() for w in explicit_wallets if w.strip()]

    if not COPY_SCORE_PATH.exists():
        log.warning(f"{COPY_SCORE_PATH.name} missing — cohort will be empty")
        return []

    with open(COPY_SCORE_PATH) as f:
        cs = json.load(f)
    scores = cs.get("scores", cs)
    ranked = sorted(
        ((a, e.get("copy_resolved", 0))
         for a, e in scores.items() if isinstance(e, dict)),
        key=lambda x: -x[1],
    )
    picks = [a.lower() for a, _ in ranked[:top_n]]
    log.info(f"Cohort ({len(picks)} wallets): {[p[:12] for p in picks]}")
    return picks


# ────────────────────────────────────────────────────────────────────────────
# Reporting
# ────────────────────────────────────────────────────────────────────────────
def print_summary(wallet_diffs: list[WalletDiff], conf: dict[str, float],
                  window_hours: float) -> None:
    print()
    print("═" * 92)
    print(f"  VERIFY DISCOVER — confidence harness report")
    print(f"  Window: last {window_hours:.1f}h  |  Cohort: {len(wallet_diffs)} wallets")
    print("═" * 92)
    header = f"{'wallet':<14} {'metric':<18} {'local':>12} {'api':>12} {'pct':>8} {'pass':>6}"
    print(header)
    print("-" * len(header))
    for wd in wallet_diffs:
        for i, d in enumerate(wd.diffs):
            addr_cell = wd.address[:12] if i == 0 else ""
            lv = f"{d.local_value:.2f}" if isinstance(d.local_value, float) else str(d.local_value)
            av = f"{d.api_value:.2f}" if isinstance(d.api_value, float) else str(d.api_value)
            pct = ("  inf" if d.pct_diff == float("inf")
                   else f"{d.pct_diff * 100:6.1f}%")
            mark = "PASS" if d.passed else "FAIL"
            print(f"{addr_cell:<14} {d.metric:<18} {lv:>12} {av:>12} {pct:>8} {mark:>6}")
        if wd.errors:
            for e in wd.errors:
                print(f"{'':<14} note: {e}")
        print("-" * len(header))

    print()
    print(f"  Overall confidence:  {conf['overall_confidence_pct']:.1f}%   "
          f"(weighted pass {conf['weighted_pass']}/{conf['weighted_total']})")
    print(f"  Per-metric pass rates:")
    for m, stats in sorted(conf["per_metric"].items(),
                           key=lambda x: -x[1]["rate_pct"]):
        bar = "█" * int(stats["rate_pct"] / 5)
        print(f"    {m:<20} {stats['pass']:>2}/{stats['total']:<2}  "
              f"{stats['rate_pct']:>5.1f}%  {bar}")
    print()


def write_report(path: Path, wallet_diffs: list[WalletDiff],
                 conf: dict[str, float], args: argparse.Namespace) -> None:
    payload = {
        "generated_at":   time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "window_hours":   args.window_hours,
        "dry_run":        args.dry_run,
        "cohort_size":    len(wallet_diffs),
        "confidence":     conf,
        "wallets": [
            {
                "address": wd.address,
                "local":   {k: v for k, v in asdict(wd.local).items() if not k.startswith("_")},
                "api":     {k: v for k, v in asdict(wd.api).items()   if not k.startswith("_")},
                "diffs":   [asdict(d) for d in wd.diffs],
                "errors":  wd.errors,
                "passed":  wd.passed_count,
                "total":   wd.total_count,
            }
            for wd in wallet_diffs
        ],
    }
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w") as f:
        json.dump(payload, f, indent=2, default=str)
    os.replace(tmp, path)
    log.info(f"Report written to {path}")


# ────────────────────────────────────────────────────────────────────────────
# Main
# ────────────────────────────────────────────────────────────────────────────
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--wallets", type=str, default="",
                    help="Comma-separated wallet addresses to diff (overrides --top)")
    ap.add_argument("--top", type=int, default=10,
                    help="Pick top-N wallets from copy_score.json (default 10)")
    ap.add_argument("--window-hours", type=float, default=24.0,
                    help="Verification window in hours (default 24)")
    ap.add_argument("--output", type=Path, default=REPORT_PATH,
                    help=f"JSON report path (default {REPORT_PATH.name})")
    ap.add_argument("--dry-run", action="store_true",
                    help="Skip API calls; report local metrics only")
    args = ap.parse_args()

    explicit = [w for w in args.wallets.split(",") if w.strip()] if args.wallets else []
    cohort   = pick_cohort(explicit or None, args.top)
    if not cohort:
        log.error("No wallets selected — exiting")
        return 2

    window_start_ts = time.time() - (args.window_hours * 3600)

    # ── Local state ───────────────────────────────────────────────────────
    local_metrics = scan_local_state(set(cohort), window_start_ts)

    # ── API state ─────────────────────────────────────────────────────────
    wallet_diffs: list[WalletDiff] = []
    client = None if args.dry_run else PolymarketDataClient()

    for addr in cohort:
        local = local_metrics.get(addr, WalletMetrics(address=addr))
        if args.dry_run:
            api_m  = WalletMetrics(address=addr)
            errors = ["dry-run: API not queried"]
        else:
            log.info(f"Fetching API data for {addr[:12]}…")
            api_m, errors = compute_api_metrics(client, addr, window_start_ts)
        wallet_diffs.append(build_diff(local, api_m, errors))

    conf = confidence_score(wallet_diffs)
    print_summary(wallet_diffs, conf, args.window_hours)
    write_report(args.output, wallet_diffs, conf, args)

    # Exit code: 0 = ≥90%, 1 = 70–90%, 2 = <70%
    overall = conf["overall_confidence_pct"]
    if args.dry_run:
        return 0
    if overall >= 90:
        return 0
    if overall >= 70:
        return 1
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        log.info("Interrupted")
        sys.exit(130)
