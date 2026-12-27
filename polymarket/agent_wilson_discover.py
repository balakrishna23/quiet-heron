#!/usr/bin/env python3
"""
agent_wilson_discover.py — Wilson scoring agent (lean snapshot v2)

Part 2 of the 2-process Wilson discovery architecture:
  • Loads trades from chain_trades.jsonl at startup (~15s).
  • Reads lean snapshot v2 (wilson_snapshot.pkl.gz) every 60s from
    agent_wilson_discover_chain_ingest.py — contains state, deltas,
    and pre-computed MM evicted set (~6K addrs, ~5-8 MB).
  • Merges snapshot deltas into in-memory trades_by_maker.
  • Runs Wilson scoring with MM eviction from snapshot (no 31-min scan).
  • Writes wilson_leader.json for the copy-trade agent.

Benefit: eliminates 31-min MM eviction cold start. Scoring ~2-5 min.

Usage:
  python3 agent_wilson_discover.py                        # foreground
  launchctl kickstart gui/$(id -u)/com.paisal.wilson-scorer  # via launchd
"""

import gc
import gzip
import json
import logging
import math
import os
import pickle
import re
import sys
import time
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

try:
    import orjson
except ImportError:
    orjson = None

# ── Logging ──────────────────────────────────────────────────────────────────
os.environ["PYTHONUNBUFFERED"] = "1"
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(line_buffering=True)

from logging.handlers import RotatingFileHandler

_SCRIPT_DIR = Path(__file__).resolve().parent
_LOG_DIR    = _SCRIPT_DIR.parent / "logs"
_LOG_DIR.mkdir(parents=True, exist_ok=True)
_LOG_FILE   = str(_LOG_DIR / "wilson_scorer.log")

class _FlushRotatingHandler(RotatingFileHandler):
    """RotatingFileHandler that flushes after every emit."""
    def emit(self, record):
        super().emit(record)
        self.flush()

_file_handler = _FlushRotatingHandler(_LOG_FILE, maxBytes=2 * 1024 * 1024, backupCount=3)
_file_handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))

class _FlushHandler(logging.StreamHandler):
    def emit(self, record):
        super().emit(record)
        self.flush()

_stdout_handler = _FlushHandler(sys.stdout)
_stdout_handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s %(message)s",
    handlers=[_stdout_handler, _file_handler],
)
log = logging.getLogger("wilson_scorer")


# ── Configuration ────────────────────────────────────────────────────────────
SCORING_WINDOW_HOURS  = 24
SCORE_INTERVAL_SEC    = 300   # re-score every 5 minutes
WILSON_MIN_RESOLVED   = int(os.getenv("WILSON_MIN_RESOLVED", "10"))
ACTIVE_WINDOW_HOURS   = int(os.getenv("ACTIVE_WINDOW_HOURS", "6"))
ACTIVE_MIN_TRADES     = int(os.getenv("ACTIVE_MIN_TRADES", "8"))
LEADERBOARD_SIZE      = 50
MM_BOTH_SIDE_RATIO    = 0.30
MM_BOTH_SIDE_MIN      = 15
MM_BUY_RATIO_MIN_SAMPLE = int(os.getenv("MM_BUY_RATIO_MIN_SAMPLE", "20"))
SD_MAX_RESOLVE_SECS   = 3600

# Paths
_SNAPSHOT_PATH        = _SCRIPT_DIR / "wilson_snapshot.pkl.gz"
_LEADER_PATH          = _SCRIPT_DIR / "wilson_leader.json"
_COPY_SCORE_FILE      = _SCRIPT_DIR / "copy_score.json"
_GRADUATES_PATH       = _SCRIPT_DIR / "copy_graduates.json"
_DQ_LOG_PATH          = _SCRIPT_DIR / "disqualifications.jsonl"
_CB_SKIPPED_PATH      = _SCRIPT_DIR / "cb_skipped.json"
_CB_SKIP_WINDOW_SEC   = 3600.0

# ── R9: Copy Graduates sticky list ──────────────────────────────────────────
# A wallet that has demonstrated *realized* copy edge graduates onto a sticky
# list and is force-included in the copy-trade watchlist even if Wilson scoring
# later demotes it (e.g. trades infrequently for a few hours, decays off the
# leaderboard). Only hard-block disqualifications (MM, spread-bet, perfect-WR,
# random-plunger, or an active CB-3 skip) can evict a graduate.
GRAD_PROMOTE_MIN_RESOLVED = int(os.getenv("GRAD_PROMOTE_MIN_RESOLVED", "10"))
GRAD_PROMOTE_MIN_ROI_PCT  = float(os.getenv("GRAD_PROMOTE_MIN_ROI_PCT", "5.0"))
GRAD_PROMOTE_MIN_PNL_USD  = float(os.getenv("GRAD_PROMOTE_MIN_PNL_USD", "5.0"))
GRAD_DEMOTE_WINDOW        = int(os.getenv("GRAD_DEMOTE_WINDOW", "10"))
GRAD_DEMOTE_ROI_PCT       = float(os.getenv("GRAD_DEMOTE_ROI_PCT", "0.0"))
GRAD_MAX                  = int(os.getenv("GRAD_MAX", "20"))
# Disq-reason prefixes that hard-block graduate status. Other reasons (inactive,
# neg_sharpe, edge_decay) are NOT blockers — those are exactly the cases where
# the sticky list should preserve a proven copy earner.
_GRAD_HARD_BLOCK_REASONS = ("mm_skip", "mm_balance", "spread_bet",
                            "perfect_wr", "random_plunger")

# NOTE: MM eviction is now computed by chain_ingest and delivered via
# the snapshot v2. Scorer loads trades from JSONL but skips the 31-min
# MM eviction scan — uses mm_evicted_addrs from the snapshot instead.
_mm_evicted_addrs_from_snapshot: set[str] = set()


# ── Trade record (Perf #27: __slots__ class replaces 7-key dicts) ─────────
# Memory per object: ~112 bytes vs ~232 bytes for a dict.
# 6.65M trades → saves ~800 MB RAM, eliminates swap thrashing.
class Trade:
    """Compact, mutable trade record with attribute access."""
    __slots__ = ("token_id", "condition_id", "price", "size_usdc",
                 "shares", "fee_usdc", "ts", "side")

    def __init__(self, token_id: str, condition_id: str, price: float,
                 size_usdc: float, shares: float, fee_usdc: float,
                 ts: float, side: str):
        self.token_id = token_id
        self.condition_id = condition_id
        self.price = price
        self.size_usdc = size_usdc
        self.shares = shares
        self.fee_usdc = fee_usdc
        self.ts = ts
        self.side = side
_TRADE_STORE_PATH     = _SCRIPT_DIR / "chain_trades.jsonl"


# ── Trade store loader (reads chain_trades.jsonl directly) ──────────────────
def _load_trade_store():
    """Load trades from disk at startup.

    The scorer loads trade data directly from chain_trades.jsonl (shared
    with the chain_ingest helper). MM eviction is NOT done here — the
    snapshot v2 delivers the pre-computed mm_evicted_addrs set from
    chain_ingest, eliminating the 31-min cold-start MM scan.
    """
    log.info(f"  📦 Loading trades from {_TRADE_STORE_PATH.name} ...")
    if not _TRADE_STORE_PATH.exists():
        log.warning(f"  📦 Trade store not found: {_TRADE_STORE_PATH}")
        return
    cutoff = time.time() - (SCORING_WINDOW_HOURS * 3600)
    loaded = 0
    try:
        with open(_TRADE_STORE_PATH, "rb") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = orjson.loads(line)
                    ts = rec.get("ts", 0)
                    if ts < cutoff:
                        continue
                    ev = rec.get("event", "")

                    # CTF lifecycle events (stakeholder-keyed, no maker)
                    if ev in ("CHAIN_PAYOUT_REDEMPTION", "CHAIN_POSITION_SPLIT"):
                        st  = rec.get("stakeholder", "").lower()
                        cid = rec.get("condition_id", "")
                        amt = float(rec.get("amount_usdc", 0.0))
                        if st and cid:
                            if ev == "CHAIN_PAYOUT_REDEMPTION":
                                prev = redemptions_by_wallet[st].get(cid, 0.0)
                                redemptions_by_wallet[st][cid] = prev + amt
                            else:
                                prev = splits_by_wallet[st].get(cid, 0.0)
                                splits_by_wallet[st][cid] = prev + amt
                        continue

                    # Exchange trades (maker-keyed)
                    maker = rec.get("maker", "").lower()
                    if not maker:
                        continue
                    cid = rec.get("condition_id", "")
                    trades_by_maker[maker].append(Trade(
                        token_id=rec.get("token_id", ""),
                        condition_id=cid,
                        price=float(rec.get("price", 0)),
                        size_usdc=float(rec.get("size_usdc", 0)),
                        shares=float(rec.get("shares", 0)),
                        fee_usdc=float(rec.get("fee_usdc", 0.0)),
                        ts=float(ts),
                        side=rec.get("side", "BUY"),
                    ))
                    loaded += 1
                    if cid and cid not in resolved_markets and cid not in pending_markets:
                        pending_markets[cid] = {
                            "question": rec.get("question", ""),
                            "first_seen": float(ts),
                        }
                except Exception:
                    continue
    except Exception as e:
        log.warning(f"  Trade store load failed: {e}")
    redeemer_count = sum(1 for w in redemptions_by_wallet if redemptions_by_wallet[w])
    if loaded:
        log.info(
            f"  📦 Restored {loaded:,} trades from disk "
            f"({len(trades_by_maker):,} wallets, {redeemer_count:,} with redemption records)"
        )


# ── Incremental scoring state ────────────────────────────────────────────────
_dirty_wallets: set[str] = set()
_dirty_cids: set[str] = set()
_scoring_cycle_count: int = 0
_FULL_RESCORE_INTERVAL: int = 6
_last_scored_results: list[dict] = []

# ── Persistent pre-filter index (Perf #23) ──────────────────────────────────
# Survives across scoring cycles. Full rebuild on cycle 1 and every
# _FULL_RESCORE_INTERVAL; incremental update (dirty wallets + new resolved
# CID wallets) on all other cycles. Eliminates 9s full scan on incremental.
_pf_eligible_addrs: set[str] = set()
_pf_wallets_with_resolved: set[str] = set()
_pf_wallets_with_sell: set[str] = set()
_pf_known_resolved_cids: set[str] = set()  # resolved CIDs last time we built index

# ── Expired-market cache ─────────────────────────────────────────────────────
_expired_market_data: dict[str, dict] = {}
_EXPIRED_FETCH_BATCH: int = 30
_EXPIRED_CACHE_TTL: float = 3600.0

def _fetch_clob_market(condition_id: str) -> dict | None:
    """Fetch market data from CLOB API. Returns parsed dict or None on failure."""
    try:
        url = f"https://clob.polymarket.com/markets/{condition_id}"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=8) as r:
            return json.loads(r.read())
    except Exception:
        return None

def _parse_end_date(iso_str: str) -> float:
    """Parse ISO 8601 date string to unix timestamp. Returns 0 on failure."""
    if not iso_str:
        return 0.0
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        return dt.timestamp()
    except Exception:
        return 0.0

def _build_expired_unresolved_set(
    candidate_cids: set[str],
    all_resolved_cids: set[str],
) -> dict[str, dict]:
    """For CIDs not yet resolved on-chain, check CLOB to see if market has expired."""
    global _expired_market_data
    _now = time.time()
    expired_set: dict[str, dict] = {}
    _to_fetch: list[str] = []
    for cid in candidate_cids:
        if cid in all_resolved_cids:
            continue
        cached = _expired_market_data.get(cid)
        if cached:
            if cached.get("expired"):
                expired_set[cid] = cached
            if (_now - cached.get("fetched_at", 0)) < _EXPIRED_CACHE_TTL:
                continue
        _to_fetch.append(cid)
    _to_fetch = _to_fetch[:_EXPIRED_FETCH_BATCH]
    _fetched = 0
    _expired_new = 0
    for cid in _to_fetch:
        data = _fetch_clob_market(cid)
        if not data:
            _expired_market_data[cid] = {"expired": False, "fetched_at": _now}
            _fetched += 1
            continue
        end_ts = _parse_end_date(data.get("end_date_iso", ""))
        is_closed = data.get("closed", False)
        is_expired = bool(end_ts and end_ts < _now and is_closed)
        token_prices: dict[str, float] = {}
        winning_tid = ""
        if is_expired:
            for tok in (data.get("tokens") or []):
                tid = str(tok.get("token_id", ""))
                price = float(tok.get("price", 0))
                if tid:
                    token_prices[tid] = price
                    if price >= 0.95:
                        winning_tid = tid
        entry = {
            "expired": is_expired, "end_date_ts": end_ts, "closed": is_closed,
            "token_prices": token_prices, "winning_tid": winning_tid,
            "question": data.get("question", ""), "fetched_at": _now,
        }
        _expired_market_data[cid] = entry
        if is_expired:
            expired_set[cid] = entry
            _expired_new += 1
        _fetched += 1
    if _fetched or expired_set:
        log.info(f"  Expired-market check: {_fetched} fetched, {_expired_new} new expired, "
                 f"{len(expired_set)} total expired-unresolved")
    return expired_set


# ── Funder address (our wallet) ──────────────────────────────────────────────
_FUNDER_RESOLUTIONS_PATH = _SCRIPT_DIR / "funder_resolutions.jsonl"
_FUNDER_ADDR = ""
_FUNDER_SIGNER_ADDR = ""
_env_file = Path.home() / ".config" / "paisal" / "agents.env"
if _env_file.exists():
    _pk_raw = ""
    for _line in _env_file.read_text().splitlines():
        if _line.startswith("POLYMARKET_FUNDER="):
            _FUNDER_ADDR = _line.split("=", 1)[1].strip().strip('"').strip("'").lower()
        elif _line.startswith("POLYMARKET_PRIVATE_KEY="):
            _pk_raw = _line.split("=", 1)[1].strip().strip('"').strip("'")
    if _pk_raw:
        try:
            from eth_account import Account as _EthAccount
            _FUNDER_SIGNER_ADDR = _EthAccount.from_key(_pk_raw).address.lower()
        except Exception:
            pass
_FUNDER_ADDRS: set[str] = {a for a in [_FUNDER_ADDR, _FUNDER_SIGNER_ADDR] if a}
_funder_resolved_keys: set = set()
_funder_stats: dict = {}


# ── Short Duration market detection ──────────────────────────────────────────
_TIME_RANGE_RE = re.compile(
    r"(\d{1,2}:\d{2})\s*(AM|PM)?\s*(?:–|-|to)\s*(\d{1,2}:\d{2})\s*(AM|PM)?",
    re.IGNORECASE,
)

def _is_sd_market(question: str) -> bool:
    """Return True for any short-duration market (≤30 min window)."""
    m = _TIME_RANGE_RE.search(question)
    if not m:
        return False
    try:
        from dateutil import parser as _dp
        t1 = _dp.parse(m.group(1) + (" " + m.group(2) if m.group(2) else ""))
        t2 = _dp.parse(m.group(3) + (" " + m.group(4) if m.group(4) else ""))
        diff = abs((t2 - t1).total_seconds())
        if diff == 0:
            diff = 86400
        return diff <= 1800
    except Exception:
        return False


# ── Wilson Score ─────────────────────────────────────────────────────────────
def wilson_score(wins: int, total: int, z: float = 1.96) -> float:
    """Lower bound of Wilson Score confidence interval (95% CI)."""
    if total == 0:
        return 0.0
    p      = wins / total
    z2     = z * z
    denom  = 1.0 + z2 / total
    centre = p + z2 / (2 * total)
    margin = z * math.sqrt((p * (1.0 - p) + z2 / (4 * total)) / total)
    return max(0.0, (centre - margin) / denom)


# ── Wallet-strength GBT model ───────────────────────────────────────────────
_WSM_PATH = _SCRIPT_DIR / "wallet_strength_model.pkl"
_WSM_FEATURES = [
    "trade_count", "buy_count", "sell_count", "buy_sell_ratio",
    "unique_markets", "total_volume_usdc", "total_fees_usdc", "fee_ratio",
    "mean_size_usdc", "std_size_usdc", "cv_size",
    "active_hours", "trades_per_hour",
]
_WSM_CACHE: dict = {"loaded": False, "model": None, "meta": None, "error": None}
WALLET_STRENGTH_MIN = float(os.getenv("WALLET_STRENGTH_MIN", "0.357"))
WALLET_STRENGTH_ENABLED = os.getenv("WALLET_STRENGTH_ENABLED", "1") != "0"

def _load_wsm() -> tuple[object | None, dict | None]:
    """Lazy-load the wallet-strength GBT model."""
    if _WSM_CACHE["loaded"]:
        return _WSM_CACHE["model"], _WSM_CACHE["meta"]
    _WSM_CACHE["loaded"] = True
    try:
        import pickle as _pkl
        with open(_WSM_PATH, "rb") as f:
            payload = _pkl.load(f)
        _WSM_CACHE["model"] = payload["model"]
        _WSM_CACHE["meta"] = payload.get("meta", {})
        log.info(
            f"wallet-strength GBT loaded: {_WSM_PATH.name}  "
            f"n_train={_WSM_CACHE['meta'].get('n_train', '?')}  "
            f"AUC_in={_WSM_CACHE['meta'].get('auc_in_sample', 0):.3f}  "
            f"score_min={WALLET_STRENGTH_MIN:.3f}"
        )
    except FileNotFoundError:
        _WSM_CACHE["error"] = "model_missing"
        log.warning(f"wallet-strength GBT not found at {_WSM_PATH} — gate disabled")
    except Exception as exc:
        _WSM_CACHE["error"] = f"load_fail:{type(exc).__name__}:{exc}"
        log.warning(f"wallet-strength GBT load failed ({exc}) — gate disabled")
    return _WSM_CACHE["model"], _WSM_CACHE["meta"]

def _wsm_features_from_trades(trades: list[dict]) -> list[float]:
    """Compute the 13 GBT feature values from a wallet's trade list."""
    n = len(trades)
    if n == 0:
        return []
    buys = 0
    vol = 0.0
    fees = 0.0
    sum_sz = 0.0
    sum_sz_sq = 0.0
    ts_min = float("inf")
    ts_max = float("-inf")
    cids: set = set()
    for t in trades:
        try:
            sz = float(t.size_usdc or 0.0)
            fe = float(t.fee_usdc or 0.0)
        except (TypeError, ValueError):
            continue
        if t.side == "BUY":
            buys += 1
        vol += sz
        fees += fe
        sum_sz += sz
        sum_sz_sq += sz * sz
        cid = t.condition_id
        if cid:
            cids.add(cid)
        ts = t.ts
        if isinstance(ts, (int, float)) and ts > 0:
            if ts < ts_min:
                ts_min = ts
            if ts > ts_max:
                ts_max = ts
    sells = n - buys
    buy_sell_ratio = buys / max(1, sells)
    mean_sz = sum_sz / n if n else 0.0
    var_sz = max(0.0, sum_sz_sq / n - mean_sz * mean_sz) if n else 0.0
    std_sz = math.sqrt(var_sz)
    cv_sz = std_sz / mean_sz if mean_sz > 0 else 0.0
    active_hrs = (ts_max - ts_min) / 3600.0 if ts_max > ts_min else 0.0
    tph = n / active_hrs if active_hrs > 0 else float(n)
    fee_ratio = fees / vol if vol > 0 else 0.0
    return [
        float(n), float(buys), float(sells), buy_sell_ratio,
        float(len(cids)), vol, fees, fee_ratio,
        mean_sz, std_sz, cv_sz, active_hrs, tph,
    ]

def wallet_strength_score(trades: list[dict]) -> float | None:
    """Return GBT probability-of-strong for a wallet given its trade list."""
    if not WALLET_STRENGTH_ENABLED:
        return None
    model, _meta = _load_wsm()
    if model is None:
        return None
    feats = _wsm_features_from_trades(trades)
    if not feats:
        return None
    try:
        import numpy as _np
        X = _np.asarray([feats], dtype=float)
        X = _np.nan_to_num(X, nan=0.0, posinf=0.0, neginf=0.0)
        return float(model.predict_proba(X)[0, 1])
    except Exception as exc:
        log.warning(f"wallet_strength_score failed: {exc} — skipping gate")
        return None


# ── Polymarket username fetch ────────────────────────────────────────────────
def _fetch_polymarket_username(addr: str) -> str:
    """Fetch Polymarket username for a given address. Returns '' on failure."""
    try:
        url = f"https://polymarket.com/api/profile/{addr}"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=5) as r:
            data = json.loads(r.read())
        return data.get("username", "") or data.get("name", "") or ""
    except Exception:
        return ""


# ── CB-3 skip state ─────────────────────────────────────────────────────────
def _load_cb_skipped_addrs() -> set:
    """Return lowercased set of addresses currently in the CB-3 skip window."""
    try:
        if not _CB_SKIPPED_PATH.exists():
            return set()
        with open(_CB_SKIPPED_PATH) as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return set()
        now = time.time()
        return {
            str(addr).lower()
            for addr, ts in data.items()
            if isinstance(ts, (int, float)) and (now - float(ts)) < _CB_SKIP_WINDOW_SEC
        }
    except Exception:
        return set()


# ── Simplified token lookup (snapshot-based, no RPC) ─────────────────────────
# The chain ingest helper maintains _cid_to_tokens; we read it from the snapshot.
# No RPC fallback — if the mapping is missing, skip the condition_id.
_cid_to_tokens: dict[str, dict] = {}

def _find_outcome_tokens_for_cid(condition_id: str) -> list[str]:
    """Look up outcome token pair from snapshot cache. No RPC fallback."""
    pair = _cid_to_tokens.get(condition_id)
    if pair:
        return [pair.get(0, ""), pair.get(1, "")]
    return []


# ── Username cache (loaded from snapshot, saved locally) ─────────────────────
_username_cache: dict[str, str] = {}
_USERNAME_CACHE_FILE = _SCRIPT_DIR / "username_cache.json"

def _save_username_cache():
    try:
        tmp = _USERNAME_CACHE_FILE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(_username_cache))
        tmp.replace(_USERNAME_CACHE_FILE)
    except Exception as e:
        log.warning(f"  username_cache save failed: {e}")


# ── Stats ────────────────────────────────────────────────────────────────────
_stats: dict = {
    "blocks_processed": 0, "events_total": 0, "events_sd": 0,
    "events_non_sd": 0, "unique_wallets": 0, "cache_hits": 0,
    "cache_misses": 0, "resolutions": 0, "preparations": 0,
}


# ── Snapshot reader ──────────────────────────────────────────────────────────
_last_snapshot_ts: float = 0.0  # track to avoid re-reading same snapshot

def _read_snapshot() -> dict | None:
    """Read the binary snapshot written by chain_ingest helper.

    Returns the snapshot dict or None if not available/stale.
    """
    global _last_snapshot_ts
    if not _SNAPSHOT_PATH.exists():
        return None
    try:
        t0 = time.time()
        with gzip.open(str(_SNAPSHOT_PATH), "rb") as f:
            snap = pickle.load(f)
        snap_ts = snap.get("snapshot_ts", 0)
        if snap_ts <= _last_snapshot_ts:
            return None  # already processed this snapshot
        _last_snapshot_ts = snap_ts
        elapsed = time.time() - t0
        log.info(f"  Snapshot loaded: "
                 f"{len(snap.get('resolved_markets', {})):,} resolved, "
                 f"{len(snap.get('pending_markets', {})):,} pending in {elapsed:.1f}s")
        return snap
    except Exception as e:
        log.error(f"  Snapshot read failed: {type(e).__name__}: {e}")
        return None


# ── Global state populated from snapshot ─────────────────────────────────────
trades_by_maker: defaultdict[str, list[dict]] = defaultdict(list)
resolved_markets: dict[str, dict] = {}
splits_by_wallet: defaultdict[str, dict[str, float]] = defaultdict(dict)
redemptions_by_wallet: defaultdict[str, dict[str, float]] = defaultdict(dict)
pending_markets: dict[str, dict] = {}
_token_to_cid: dict[str, str] = {}

def _unpack_snapshot(snap: dict):
    """Populate module globals from snapshot v2.

    Snapshot v2 contains state + pre-computed MM evicted set + deltas.
    Trade data is loaded from chain_trades.jsonl at startup; snapshot
    only updates state and merges new trade deltas.
    """
    global resolved_markets, pending_markets, _token_to_cid
    global _cid_to_tokens, _username_cache
    global _mm_evicted_addrs_from_snapshot
    global _dirty_wallets, _dirty_cids

    _t0_unpack = time.time()
    _snap_version = snap.get("snapshot_version", 1)
    log.info(f"  📋 Unpacking snapshot v{_snap_version} "
             f"({len(snap.get('resolved_markets', {})):,} resolved, "
             f"{len(snap.get('token_to_cid', {})):,} token→cid mappings)...")

    # ── State ───────────────────────────────────────────────────────────
    prev_resolved_count = len(resolved_markets)
    resolved_markets = snap.get("resolved_markets", {})
    pending_markets = snap.get("pending_markets", {})
    _token_to_cid = snap.get("token_to_cid", {})
    _cid_to_tokens = snap.get("cid_to_tokens", {})
    snap_usernames = snap.get("username_cache", {})
    for k, v in snap_usernames.items():
        if k not in _username_cache:
            _username_cache[k] = v

    new_resolved = len(resolved_markets) - prev_resolved_count
    if new_resolved > 0:
        log.info(f"  📋 {new_resolved:,} new resolved markets from snapshot")

    # ── Pre-computed MM eviction from chain_ingest ──────────────────────
    _mm_evicted_addrs_from_snapshot = set(snap.get("mm_evicted_addrs", []))
    log.info(f"  🤖 MM evicted from snapshot: {len(_mm_evicted_addrs_from_snapshot):,} addrs")

    # ── Dirty wallet tracking for incremental scoring ───────────────────
    snap_dirty = set(snap.get("dirty_wallets", []))
    snap_dirty_cids = set(snap.get("dirty_cids", []))
    _dirty_wallets.update(snap_dirty)
    _dirty_cids.update(snap_dirty_cids)

    # ── Retroactive cid patch: fix empty condition_ids in loaded trades ──
    _patched = 0
    for _addr, _tlist in trades_by_maker.items():
        for _t in _tlist:
            if not _t.condition_id and _t.token_id:
                resolved_cid = _token_to_cid.get(_t.token_id, "")
                if resolved_cid:
                    _t.condition_id = resolved_cid
                    _patched += 1
    log.info(f"  🔧 Retroactive cid patch: {_patched:,} trades fixed")

    # ── Delta merge: ingest new trades/CTF events from snapshot ─────────
    _merged_trades = 0
    for trec in snap.get("new_trades", []):
        maker = trec.get("maker", "").lower()
        if not maker:
            continue
        trades_by_maker[maker].append(Trade(
            token_id=trec.get("token_id", ""),
            condition_id=trec.get("condition_id", ""),
            price=float(trec.get("price", 0)),
            size_usdc=float(trec.get("size_usdc", 0)),
            shares=float(trec.get("shares", 0)),
            fee_usdc=float(trec.get("fee_usdc", 0.0)),
            ts=float(trec.get("ts", 0)),
            side=trec.get("side", "BUY"),
        ))
        _merged_trades += 1

    _merged_ctf = 0
    for crec in snap.get("new_ctf_events", []):
        ev  = crec.get("event", "")
        st  = crec.get("stakeholder", "").lower()
        cid = crec.get("condition_id", "")
        amt = float(crec.get("amount_usdc", 0.0))
        if st and cid:
            if ev == "CHAIN_PAYOUT_REDEMPTION":
                prev = redemptions_by_wallet[st].get(cid, 0.0)
                redemptions_by_wallet[st][cid] = prev + amt
            elif ev == "CHAIN_POSITION_SPLIT":
                prev = splits_by_wallet[st].get(cid, 0.0)
                splits_by_wallet[st][cid] = prev + amt
            _merged_ctf += 1

    if _merged_trades or _merged_ctf:
        log.info(f"  📡 Delta merge: {_merged_trades:,} trades + {_merged_ctf:,} CTF events")
    log.info(f"  📋 Snapshot unpack complete ({time.time()-_t0_unpack:.1f}s)"
    )


# ── Funder resolution tracking ──────────────────────────────────────────────
def _load_funder_resolved_keys():
    """Populate dedup set from existing funder_resolutions.jsonl on startup."""
    if not _FUNDER_RESOLUTIONS_PATH.exists():
        return
    try:
        for line in open(_FUNDER_RESOLUTIONS_PATH):
            line = line.strip()
            if not line:
                continue
            try:
                entry = orjson.loads(line)
                cid = entry.get("condition_id", "")
                tid = entry.get("token_id", "")
                if cid and tid:
                    _funder_resolved_keys.add(f"{cid}:{tid}")
            except Exception:
                continue
        log.info(f"  Funder resolutions: loaded {len(_funder_resolved_keys)} existing keys")
    except Exception as e:
        log.warning(f"  Failed to load funder resolution keys: {e}")


def _check_funder_resolutions() -> int:
    """Check if any newly resolved markets involve our funder's positions.
    Write outcomes to funder_resolutions.jsonl for the copy agent to consume.
    Returns count of new outcomes written."""
    if not _FUNDER_ADDRS:
        return 0

    funder_trades = list(trades_by_maker.get(_FUNDER_ADDR, []))
    if _FUNDER_SIGNER_ADDR and _FUNDER_SIGNER_ADDR != _FUNDER_ADDR:
        funder_trades = funder_trades + list(trades_by_maker.get(_FUNDER_SIGNER_ADDR, []))
    if not funder_trades:
        return 0

    written = 0
    entries = []

    positions: dict[str, dict[str, dict]] = defaultdict(lambda: defaultdict(
        lambda: {"buy_shares": 0.0, "buy_cost": 0.0, "sell_shares": 0.0, "sell_proceeds": 0.0}
    ))
    for t in list(funder_trades):
        cid  = t.condition_id
        tid  = t.token_id
        side = t.side
        if not cid or cid not in resolved_markets:
            continue
        dedup_key = f"{cid}:{tid}"
        if dedup_key in _funder_resolved_keys:
            continue
        if side == "BUY":
            positions[cid][tid]["buy_shares"] += t.shares
            positions[cid][tid]["buy_cost"]   += t.size_usdc
        else:
            positions[cid][tid]["sell_shares"]   += t.shares
            positions[cid][tid]["sell_proceeds"] += t.size_usdc

    for cid, token_positions in positions.items():
        resolution = resolved_markets.get(cid)
        if not resolution:
            continue
        winning_token = resolution.get("winning_token", "")
        if not winning_token:
            if "winning_idx" in resolution:
                ot = _find_outcome_tokens_for_cid(cid)
                widx = resolution["winning_idx"]
                if widx < len(ot):
                    winning_token = ot[widx]
        if not winning_token:
            continue

        question = resolution.get("question", "")

        for tid, pos in token_positions.items():
            dedup_key = f"{cid}:{tid}"
            if dedup_key in _funder_resolved_keys:
                continue
            if pos["buy_shares"] <= 0:
                continue

            net_shares = max(pos["buy_shares"] - pos["sell_shares"], 0.0)
            is_win = (tid == winning_token)
            payout_val = 1.0 if is_win else 0.0
            pnl = pos["sell_proceeds"] + (net_shares * payout_val) - pos["buy_cost"]

            entry = {
                "ts": time.time(),
                "condition_id": cid,
                "token_id": tid,
                "winning_token": winning_token,
                "is_win": is_win,
                "buy_cost": round(pos["buy_cost"], 4),
                "sell_proceeds": round(pos["sell_proceeds"], 4),
                "net_shares": round(net_shares, 4),
                "pnl": round(pnl, 4),
                "question": question,
                "resolved_at": resolution.get("resolved_at", 0),
            }
            entries.append(entry)
            _funder_resolved_keys.add(dedup_key)
            written += 1

            icon = "OK" if is_win else "XX"
            label = "WIN" if is_win else "LOSS"
            log.info(
                f"  {icon} Funder {label}: "
                f"{question[:50] or cid[:20]} pnl=${pnl:.2f}"
            )

    if entries:
        try:
            with open(_FUNDER_RESOLUTIONS_PATH, "a") as f:
                for e in entries:
                    f.write(orjson.dumps(e).decode() + "\n")
        except Exception as err:
            log.error(f"  Failed to write funder resolutions: {err}")

    return written


# ── Copy feedback loader ─────────────────────────────────────────────────────
def _load_copy_feedback() -> tuple[set, dict, dict]:
    """Load copy_score.json and return (blocked_addrs, copy_wins, copy_resolved)."""
    blocked = set()
    copy_wins: dict[str, int] = {}
    copy_resolved: dict[str, int] = {}
    try:
        if not _COPY_SCORE_FILE.exists():
            return blocked, copy_wins, copy_resolved
        with open(_COPY_SCORE_FILE, "rb") as f:
            cs = orjson.loads(f.read())
        now = time.time()
        scores = cs.get("scores", cs)
        for addr, entry in scores.items():
            if not isinstance(entry, dict):
                continue
            addr_lc = addr.lower()
            cooldown_until = entry.get("cooldown_until", 0.0)
            if cooldown_until and cooldown_until > now:
                mins_left = int((cooldown_until - now) / 60)
                until_str = datetime.fromtimestamp(cooldown_until, tz=timezone.utc).strftime("%H:%M UTC")
                log.info(f"  Cooldown: {addr[:12]} — {mins_left}m left (until {until_str})")
                blocked.add(addr_lc)
                continue
            _cw = entry.get("copy_wins", 0)
            _cr = entry.get("copy_resolved", 0)
            if _cr > 0:
                copy_wins[addr_lc] = _cw
                copy_resolved[addr_lc] = _cr
    except Exception:
        pass
    return blocked, copy_wins, copy_resolved


# ── Utility: prune old trades ────────────────────────────────────────────────
# R11 telemetry — reduce log noise by only logging purges that actually
# freed something on quiet cycles. Tracks cumulative savings across uptime.
_purge_stats = {"cumulative_wallets": 0, "cumulative_trades": 0}


def _purge_unscorable_wallets(min_trades: int = None):
    """Evict wallets that cannot possibly pass Wilson min-resolved gate.

    A wallet with fewer than WILSON_MIN_RESOLVED trades in the scoring
    window is mathematically unscoreable: you cannot have more resolved
    CIDs than trades. Their trade data is dead weight in ``trades_by_maker``.

    Evicted wallets will re-enter via snapshot deltas from chain_ingest
    if/when they trade again — so this is a soft eviction, not a permanent
    blocklist.

    Measured impact (R11, 2026-04-18): 79k wallets / 6.3M trades →
    ~15-25k wallets / ~2-3M trades. RSS: 1.8 GB → ~700 MB.

    Args:
        min_trades: threshold below which wallets get purged. Defaults to
            WILSON_MIN_RESOLVED (mathematically-safe floor).
    """
    if min_trades is None:
        min_trades = WILSON_MIN_RESOLVED
    purged_wallets = 0
    purged_trades = 0
    for addr in list(trades_by_maker.keys()):
        n = len(trades_by_maker[addr])
        if n < min_trades:
            purged_trades += n
            purged_wallets += 1
            del trades_by_maker[addr]
    if purged_wallets:
        _purge_stats["cumulative_wallets"] += purged_wallets
        _purge_stats["cumulative_trades"] += purged_trades
        log.info(
            f"  🗑 Purged {purged_wallets:,} unscorable wallets "
            f"({purged_trades:,} trades, <{min_trades} each) — "
            f"{len(trades_by_maker):,} wallets / "
            f"{sum(len(v) for v in trades_by_maker.values()):,} trades retained "
            f"[cumulative: {_purge_stats['cumulative_wallets']:,} wallets, "
            f"{_purge_stats['cumulative_trades']:,} trades]"
        )


def _prune_old_trades():
    """Remove trades outside the scoring window + evict unscorable wallets.

    Two-pass cleanup:
      1. Drop trades older than SCORING_WINDOW_HOURS.
      2. Drop wallets whose remaining trade count < WILSON_MIN_RESOLVED
         (mathematically unscoreable — R11 memory fix).

    Triggers gc.collect() + malloc arena release after mutations so RSS
    actually returns to the OS instead of staying high due to fragmentation.
    """
    cutoff = time.time() - (SCORING_WINDOW_HOURS * 3600)
    for addr in list(trades_by_maker.keys()):
        trades_by_maker[addr] = [
            t for t in trades_by_maker[addr] if t.ts >= cutoff
        ]
        if not trades_by_maker[addr]:
            del trades_by_maker[addr]
    # R11: drop wallets that cannot possibly score (saves ~1 GB RSS)
    _purge_unscorable_wallets()
    # Force arena release — Python returns pages to OS only when arena empty.
    # Without this, dict fragmentation keeps RSS pinned at historical peak.
    gc.collect()


# ═══════════════════════════════════════════════════════════════════════════════
#  SCORING ENGINE
# ═══════════════════════════════════════════════════════════════════════════════

def score_wallets() -> list[dict]:
    """Score wallets using lean snapshot v2 architecture.

    Trades are loaded from chain_trades.jsonl at startup and kept
    current via snapshot deltas. MM eviction set comes pre-computed
    from chain_ingest (no 31-min cold-start scan).

    Pipeline:
      1. MM eviction filter (from snapshot)
      2. Pre-filter index: only score wallets with ≥1 resolved CID
      3. Path D expired-market check
      4. Per-wallet Wilson scoring
    """
    global _scoring_cycle_count, _last_scored_results

    _prune_old_trades()

    # Truncate discovery_trades.jsonl to reflect current 24h window
    discovery_trades_path = _LOG_DIR / "discovery_trades.jsonl"
    try:
        discovery_trades_path.unlink(missing_ok=True)
    except Exception as e:
        log.warning(f"  Failed to truncate discovery_trades.jsonl: {e}")

    cutoff = time.time() - (SCORING_WINDOW_HOURS * 3600)
    results = []

    # ── Determine if this is a full or incremental cycle ───────────
    _scoring_cycle_count += 1
    _is_full_rescore = (
        _scoring_cycle_count % _FULL_RESCORE_INTERVAL == 1
        or not _last_scored_results
    )
    # Dirty wallets/cids come from the snapshot (set by _unpack_snapshot)
    _cycle_dirty_wallets = set(_dirty_wallets)
    _cycle_dirty_cids = set(_dirty_cids)
    _dirty_wallets.clear()
    _dirty_cids.clear()

    # Direct references — scoring loop is read-only on trade data.
    # Avoids allocating 88K-entry dict copies per cycle.
    snapshot = trades_by_maker
    splits_snap = splits_by_wallet
    redeems_snap = redemptions_by_wallet

    # ── MM eviction — pre-computed by chain_ingest ─────────────────
    mm_evicted_addrs = _mm_evicted_addrs_from_snapshot
    funder_addrs_lc = {a.lower() for a in _FUNDER_ADDRS} if _FUNDER_ADDRS else set()
    log.info(f"  MM filter (from snapshot): {len(mm_evicted_addrs):,} evicted, "
             f"{len(snapshot):,} eligible wallets in snapshot")

    # ── Build incremental scoring set ──────────────────────────────
    if not _is_full_rescore and _last_scored_results:
        _cid_affected_wallets: set[str] = set()
        if _cycle_dirty_cids:
            for _addr, _tlist in snapshot.items():
                for _t in _tlist:
                    if _t.condition_id in _cycle_dirty_cids:
                        _cid_affected_wallets.add(_addr)
                        break
        _incremental_addrs = _cycle_dirty_wallets | _cid_affected_wallets | funder_addrs_lc
        log.info(f"  Incremental scoring: {len(_cycle_dirty_wallets):,} dirty + "
                 f"{len(_cid_affected_wallets):,} cid-affected + "
                 f"{len(funder_addrs_lc)} funder = {len(_incremental_addrs):,} to re-score "
                 f"(cycle #{_scoring_cycle_count})")
    else:
        _incremental_addrs = None
        log.info(f"  Full re-score cycle #{_scoring_cycle_count}")

    # ── Resolved conditions ──────────────────────────────────────────
    all_resolved_cids: set[str] = set()
    sd_resolved_cids: set[str] = set()
    for _cid, _r in resolved_markets.items():
        _ra = _r.get("resolved_at", 0)
        _fs = _r.get("first_seen", 0)
        _wt = _r.get("winning_token", "")
        if not _wt:
            continue
        all_resolved_cids.add(_cid)
        if _fs and _ra:
            if (_ra - _fs) <= SD_MAX_RESOLVE_SECS:
                sd_resolved_cids.add(_cid)
        else:
            sd_resolved_cids.add(_cid)
    log.info(f"  Scoring: {len(all_resolved_cids):,} resolved conditions "
             f"({len(sd_resolved_cids):,} SD <={SD_MAX_RESOLVE_SECS//3600}h)")

    _funnel_total = 0
    _funnel_empty = 0
    _funnel_mm = 0
    _funnel_prefilter_skip = 0
    _funnel_scored = 0

    # ── Pre-filter index (Perf #23: incremental) ────────────────────
    # Full rebuild on first cycle or every _FULL_RESCORE_INTERVAL.
    # Incremental: only scan dirty wallets + wallets with newly-resolved CIDs.
    global _pf_eligible_addrs, _pf_wallets_with_resolved
    global _pf_wallets_with_sell, _pf_known_resolved_cids

    _t0_prefilter = time.monotonic()
    _unresolved_cids_with_buys: set[str] = set()
    _new_resolved_cids = all_resolved_cids - _pf_known_resolved_cids

    if _is_full_rescore or not _pf_eligible_addrs:
        # Full rebuild
        _pf_wallets_with_resolved = set()
        _pf_wallets_with_sell = set()
        for _addr, _tlist in snapshot.items():
            for _t in _tlist:
                _cid = _t.condition_id
                if not _cid:
                    continue
                if _cid in all_resolved_cids:
                    _pf_wallets_with_resolved.add(_addr)
                else:
                    _unresolved_cids_with_buys.add(_cid)
                if _t.side == "SELL":
                    _pf_wallets_with_sell.add(_addr)
        _pf_known_resolved_cids = set(all_resolved_cids)
        _pf_mode = "full"
    else:
        # Incremental: only scan dirty wallets + wallets touched by new resolutions
        _addrs_to_scan = set(_cycle_dirty_wallets)
        if _new_resolved_cids:
            for _addr, _tlist in snapshot.items():
                for _t in _tlist:
                    if _t.condition_id in _new_resolved_cids:
                        _addrs_to_scan.add(_addr)
                        break
        for _addr in _addrs_to_scan:
            _tlist = snapshot.get(_addr, [])
            for _t in _tlist:
                _cid = _t.condition_id
                if not _cid:
                    continue
                if _cid in all_resolved_cids:
                    _pf_wallets_with_resolved.add(_addr)
                else:
                    _unresolved_cids_with_buys.add(_cid)
                if _t.side == "SELL":
                    _pf_wallets_with_sell.add(_addr)
        _pf_known_resolved_cids = set(all_resolved_cids)
        _pf_mode = f"incr({len(_addrs_to_scan):,})"

    _eligible_addrs = _pf_wallets_with_resolved | _pf_wallets_with_sell | funder_addrs_lc
    _pf_eligible_addrs = _eligible_addrs
    _prefilter_elapsed = time.monotonic() - _t0_prefilter
    log.info(f"  Pre-filter {_pf_mode} ({_prefilter_elapsed:.1f}s): "
             f"{len(_pf_wallets_with_resolved):,} resolved + "
             f"{len(_pf_wallets_with_sell):,} sell = "
             f"{len(_eligible_addrs):,} eligible / {len(snapshot):,} total")

    # ── Path D: Expired-market eligibility ──────────────────────────
    _expired_cids = _build_expired_unresolved_set(_unresolved_cids_with_buys, all_resolved_cids)

    # ── Flat metadata lookups ──────────────────────────────────────
    _winning_token_by_cid: dict[str, str] = {}
    _resolved_at_by_cid: dict[str, float] = {}
    _first_seen_by_cid: dict[str, float] = {}
    for _cid, _r in resolved_markets.items():
        _wt = _r.get("winning_token", "")
        if _wt:
            _winning_token_by_cid[_cid] = _wt
        _ra = _r.get("resolved_at", 0)
        if _ra:
            _resolved_at_by_cid[_cid] = _ra
        _fs = _r.get("first_seen", 0)
        if _fs:
            _first_seen_by_cid[_cid] = _fs

    # ── Main scoring loop ────────────────────────────────────────────
    # P2: iterate only the pre-computed eligible set (typically 200–2K wallets)
    # instead of the full ~88K snapshot. Funnel stats are derived from set
    # arithmetic so dashboards see the same numbers.
    # P6: accumulate discovery_trades records across the whole pass and flush
    # them with one write. The old per-wallet `open()` in the hot loop was
    # costing an fsync per wallet on the journal FS.
    _all_discovery_trades: list[dict] = []
    _funnel_total = len(snapshot)
    _candidate_addrs: set[str] = _eligible_addrs | funder_addrs_lc
    # Exclude MM-evicted wallets (never drop funders).
    _scoring_addrs: set[str] = {
        a for a in _candidate_addrs
        if a in funder_addrs_lc or a not in mm_evicted_addrs
    }
    _funnel_mm = len(_candidate_addrs) - len(_scoring_addrs)
    _funnel_prefilter_skip = _funnel_total - len(_candidate_addrs)
    if _incremental_addrs is not None:
        _pre_inc = len(_scoring_addrs)
        _scoring_addrs = _scoring_addrs & _incremental_addrs
        _funnel_prefilter_skip += (_pre_inc - len(_scoring_addrs))

    for addr in _scoring_addrs:
        trades = snapshot.get(addr, [])
        if not trades:
            _funnel_empty += 1
            continue

        _addr_lc_loop = addr.lower() if addr else addr
        is_funder = bool(_FUNDER_ADDRS) and _addr_lc_loop in funder_addrs_lc

        wins = 0
        losses = 0
        closed_pnl = 0.0
        total_stake = 0.0
        market_ids = set()
        entry_prices = []
        win_sizes = []
        loss_sizes = []
        recent_form = []
        pct_returns = []
        trade_pnls = []
        trade_times: list[float] = []   # per-closed-position exit ts (for time-weighted ROI)
        discovery_trades = []
        buy_tids_by_cid: dict[str, set] = defaultdict(set)

        # ── Aggregate per-cid scoring ────────────────────────────
        _addr_lc = addr.lower()
        _addr_splits   = splits_snap.get(_addr_lc, {})
        _addr_redeems  = redeems_snap.get(_addr_lc, {})
        positions_agg: dict[str, dict] = {}

        def _pos(_cid: str) -> dict:
            if _cid not in positions_agg:
                positions_agg[_cid] = {
                    "in_usd": 0.0, "out_usd": 0.0,
                    "shares_by_tid": {}, "buy_cost_by_tid": {},
                    "buy_shares_total": 0.0,
                    "first_ts": None, "last_ts": 0, "question": "",
                }
            return positions_agg[_cid]

        # 1. Exchange fills
        for _t in trades:
            cid    = _t.condition_id
            tid    = _t.token_id
            if not cid or not tid:
                continue
            side   = _t.side
            size   = _t.size_usdc
            shares = _t.shares
            fee    = _t.fee_usdc
            ts     = _t.ts
            if shares <= 0:
                continue
            p = _pos(cid)
            if p["first_ts"] is None or ts < p["first_ts"]:
                p["first_ts"] = ts
            if ts > p["last_ts"]:
                p["last_ts"] = ts
            if not p["question"]:
                p["question"] = resolved_markets.get(cid, {}).get("question", "")
            if side == "BUY":
                p["in_usd"] += size + fee
                p["shares_by_tid"][tid]   = p["shares_by_tid"].get(tid, 0.0) + shares
                p["buy_cost_by_tid"][tid] = p["buy_cost_by_tid"].get(tid, 0.0) + (size + fee)
                p["buy_shares_total"]    += shares
                buy_tids_by_cid[cid].add(tid)
            else:
                p["out_usd"] += max(size - fee, 0.0)
                p["shares_by_tid"][tid] = p["shares_by_tid"].get(tid, 0.0) - shares

        # 2. PositionSplit
        _FAKE_CID_PREFIX = "0x0000000000000000000000002791"
        for _cid, _split_usdc in _addr_splits.items():
            if not _cid or _cid.startswith(_FAKE_CID_PREFIX):
                continue
            if _split_usdc <= 0:
                continue
            _outcome_tokens = _find_outcome_tokens_for_cid(_cid)
            if len(_outcome_tokens) < 2 or not all(_outcome_tokens):
                continue
            p = _pos(_cid)
            p["in_usd"] += _split_usdc
            for _otid in _outcome_tokens:
                p["shares_by_tid"][_otid] = p["shares_by_tid"].get(_otid, 0.0) + _split_usdc

        # 3. PayoutRedemption
        for _cid, _redeem_usdc in _addr_redeems.items():
            if not _cid or _cid.startswith(_FAKE_CID_PREFIX):
                continue
            if _redeem_usdc <= 0:
                continue
            _res = resolved_markets.get(_cid) or {}
            _wt = _res.get("winning_token", "")
            if not _wt and "winning_idx" in _res:
                _ot = _find_outcome_tokens_for_cid(_cid)
                _widx = _res.get("winning_idx", -1)
                if 0 <= _widx < len(_ot):
                    _wt = _ot[_widx]
            if not _wt:
                continue
            p = _pos(_cid)
            p["out_usd"] += _redeem_usdc
            p["shares_by_tid"][_wt] = p["shares_by_tid"].get(_wt, 0.0) - _redeem_usdc

        # 4. Residual closure at resolution
        for cid, p in positions_agg.items():
            _wt = _winning_token_by_cid.get(cid, "")
            if not _wt:
                _res = resolved_markets.get(cid)
                if not _res:
                    continue
                if "winning_idx" in _res:
                    _ot = _find_outcome_tokens_for_cid(cid)
                    _widx = _res.get("winning_idx", -1)
                    if 0 <= _widx < len(_ot):
                        _wt = _ot[_widx]
                if not _wt:
                    continue
            for _tid, _shares in list(p["shares_by_tid"].items()):
                if _shares <= 1e-6:
                    continue
                if _tid == _wt:
                    p["out_usd"] += _shares
                p["shares_by_tid"][_tid] = 0.0
            _resolved_at = _resolved_at_by_cid.get(cid, 0)
            if _resolved_at > p["last_ts"]:
                p["last_ts"] = _resolved_at

        # 4b. Expired-market closure (path D)
        for cid, p in positions_agg.items():
            if cid in all_resolved_cids:
                continue
            _exp_data = _expired_cids.get(cid)
            if not _exp_data:
                continue
            _exp_wt = _exp_data.get("winning_tid", "")
            _exp_prices = _exp_data.get("token_prices", {})
            if not _exp_wt and not _exp_prices:
                continue
            for _tid, _shares in list(p["shares_by_tid"].items()):
                if _shares <= 1e-6:
                    continue
                if _exp_wt and _tid == _exp_wt:
                    p["out_usd"] += _shares
                elif _exp_prices.get(_tid, 0) >= 0.95:
                    p["out_usd"] += _shares
                p["shares_by_tid"][_tid] = 0.0
            _exp_end_ts = _exp_data.get("end_date_ts", 0)
            if _exp_end_ts > p["last_ts"]:
                p["last_ts"] = _exp_end_ts

        # 5. Score each cid as ONE trade when closed
        _REALIZED_EXIT_THRESHOLD = 0.50
        closed_positions: list[tuple] = []
        for cid, p in positions_agg.items():
            if p["in_usd"] <= 1e-6 or p["buy_shares_total"] <= 1e-6:
                continue
            _resolved = cid in all_resolved_cids
            _expired = cid in _expired_cids
            if not _resolved and not _expired and p["out_usd"] < p["in_usd"] * 0.05:
                continue
            _residual = sum(s for s in p["shares_by_tid"].values() if s > 1e-6)
            _fully_closed = _residual <= max(1e-3, 1e-3 * p["buy_shares_total"])
            _exit_ratio = p["out_usd"] / p["in_usd"] if p["in_usd"] > 0 else 0
            if _resolved:
                if not _fully_closed:
                    continue
            elif _expired and _fully_closed:
                _stats["expired_market_positions"] = _stats.get("expired_market_positions", 0) + 1
            elif _fully_closed:
                if cid in resolved_markets:
                    continue
            elif _exit_ratio >= _REALIZED_EXIT_THRESHOLD:
                if cid in resolved_markets:
                    continue
                _stats["realized_exit_positions"] = _stats.get("realized_exit_positions", 0) + 1
            else:
                continue
            # Phantom-share filter
            _phantom_tids = sum(1 for _s in p["shares_by_tid"].values() if _s < -1e-3)
            if _phantom_tids > 0:
                _stats["phantom_share_skips"] = _stats.get("phantom_share_skips", 0) + 1
                continue
            _pnl = p["out_usd"] - p["in_usd"]
            _avg_entry = p["in_usd"] / p["buy_shares_total"]
            _dom_tid = (max(p["buy_cost_by_tid"].items(), key=lambda x: x[1])[0]
                         if p["buy_cost_by_tid"] else "")
            closed_positions.append((cid, _dom_tid, p, _pnl, _avg_entry))

        closed_positions.sort(key=lambda x: x[2]["last_ts"])

        for cid, tid, p, pnl, avg_entry in closed_positions:
            winning_token = _winning_token_by_cid.get(cid, "")
            if not winning_token and cid in _expired_cids:
                winning_token = _expired_cids[cid].get("winning_tid", "")
            direction_correct = (tid == winning_token) if winning_token else False
            first_seen = _first_seen_by_cid.get(cid, 0)
            resolved_at = _resolved_at_by_cid.get(cid, 0) or p["last_ts"]
            is_win = pnl > 0
            if cid in all_resolved_cids:
                _exit_type = "resolution"
            elif cid in _expired_cids:
                _exit_type = "expired_market"
            elif sum(s for s in p["shares_by_tid"].values() if s > 1e-6) <= max(1e-3, 1e-3 * p["buy_shares_total"]):
                _exit_type = "pre_resolution_sell"
            else:
                _exit_type = "realized_exit"
            _residual_shares = sum(s for s in p["shares_by_tid"].values() if s > 1e-6)
            discovery_trades.append({
                "wallet": addr, "condition_id": cid, "token_id": tid,
                "is_win": is_win, "direction_correct": direction_correct,
                "entry_price": round(avg_entry, 6),
                "buy_cost": round(p["in_usd"], 4),
                "sell_proceeds": round(p["out_usd"], 4),
                "net_shares": round(_residual_shares, 4),
                "exit_value": round(p["out_usd"], 4),
                "pnl": round(pnl, 4),
                "roi_pct": round((pnl / p["in_usd"]) * 100, 2),
                "resolve_delta": (resolved_at - first_seen) if first_seen and resolved_at else 0,
                "resolved_at": resolved_at,
                "question": p["question"] or resolved_markets.get(cid, {}).get("question", "") or _expired_cids.get(cid, {}).get("question", ""),
                "exit_type": _exit_type,
            })
            market_ids.add(cid)
            if _exit_type == "pre_resolution_sell":
                _stats["pre_resolution_exits"] = _stats.get("pre_resolution_exits", 0) + 1
            elif _exit_type == "realized_exit":
                _stats["realized_exits"] = _stats.get("realized_exits", 0) + 1
            elif _exit_type == "expired_market":
                _stats["expired_market_exits"] = _stats.get("expired_market_exits", 0) + 1
            entry_prices.append(round(avg_entry, 6))
            if is_win:
                wins += 1
                win_sizes.append(pnl)
                recent_form.append("W")
            else:
                losses += 1
                loss_sizes.append(abs(pnl))
                recent_form.append("L")
            closed_pnl += pnl
            total_stake += p["in_usd"]
            trade_pnls.append(pnl)
            pct_returns.append(pnl / p["in_usd"])
            trade_times.append(float(resolved_at) if resolved_at else float(p.get("last_ts") or 0))

        total = wins + losses
        if total < WILSON_MIN_RESOLVED and not is_funder:
            continue

        unique_markets = len(market_ids)

        # P6: defer the write until end of score_wallets — one fsync instead of N.
        if discovery_trades:
            _all_discovery_trades.extend(discovery_trades)

        wr = wins / total if total else 0
        ws = wilson_score(wins, total)
        avg_entry   = sum(entry_prices) / len(entry_prices) if entry_prices else 0
        avg_win     = sum(win_sizes) / len(win_sizes) if win_sizes else 0
        avg_loss    = sum(loss_sizes) / len(loss_sizes) if loss_sizes else 0
        size_ratio  = avg_win / avg_loss if avg_loss > 0 else float("inf")
        avg_stake   = total_stake / total if total else 0
        ev_per_trade = closed_pnl / total if total else 0
        avg_roi_pct  = (sum(pct_returns) / len(pct_returns) * 100.0) if pct_returns else 0

        pnl_mean = sum(trade_pnls) / len(trade_pnls) if trade_pnls else 0
        pnl_var  = sum((x - pnl_mean) ** 2 for x in trade_pnls) / len(trade_pnls) if trade_pnls else 0
        pnl_std  = math.sqrt(pnl_var) if pnl_var > 0 else 0
        down_var = sum((x - pnl_mean) ** 2 for x in trade_pnls if x < pnl_mean) / len(trade_pnls) if trade_pnls else 0
        down_std = math.sqrt(down_var) if down_var > 0 else 0
        sharpe  = pnl_mean / pnl_std if pnl_std > 0 else 0
        sortino = pnl_mean / down_std if down_std > 0 else 0
        profit_factor = sum(win_sizes) / sum(loss_sizes) if loss_sizes and sum(loss_sizes) > 0 else float("inf")
        kelly = (wr - (1 - wr) / (avg_win / avg_loss)) if avg_loss > 0 and avg_win > 0 else 0
        form_str = "".join(recent_form[-15:])

        # ── Robust ROI metrics (R1-v2) ────────────────────────────────
        # avg_roi_pct remains the copy-trading-relevant headline metric
        # (fixed-stake copier's expected per-trade ROI). But it is
        # vulnerable to outlier domination: one +2000% win can carry a
        # wallet that otherwise loses 10/11 trades. The four metrics
        # below harden the gate against this failure mode.
        if pct_returns:
            _sorted_roi = sorted(pct_returns)
            _n_roi = len(_sorted_roi)
            # Median — immune to tail outliers by construction.
            if _n_roi % 2 == 1:
                median_roi_pct = _sorted_roi[_n_roi // 2] * 100.0
            else:
                median_roi_pct = ((_sorted_roi[_n_roi // 2 - 1] + _sorted_roi[_n_roi // 2]) / 2.0) * 100.0
            # Winsorized mean — clamps to 5th/95th percentile, keeping
            # central tendency but stripping the lottery-ticket tail.
            if _n_roi >= 3:
                _p5_idx  = max(0, int(math.floor(0.05 * (_n_roi - 1))))
                _p95_idx = min(_n_roi - 1, int(math.ceil(0.95 * (_n_roi - 1))))
                _p5  = _sorted_roi[_p5_idx]
                _p95 = _sorted_roi[_p95_idx]
                _winsor = [max(_p5, min(_p95, r)) for r in pct_returns]
                winsor_roi_pct = (sum(_winsor) / _n_roi) * 100.0
            else:
                winsor_roi_pct = avg_roi_pct
            # Profit rate — what % of closed trades were individually profitable.
            # A <40% profit rate = long losing streaks, unsuitable for copying
            # even if expected value is positive.
            profit_rate = sum(1 for r in pct_returns if r > 0) / _n_roi
            # Time-weighted ROI — 6h half-life decay. A wallet whose edge
            # has decayed (big win 23h ago, last 5h all losses) will show
            # a significantly lower weighted_avg_roi than avg_roi.
            _now_ts_roi = time.time()
            _weights_sum = 0.0
            _weighted_roi_sum = 0.0
            for _r, _ts in zip(pct_returns, trade_times):
                _age_h = max(0.0, (_now_ts_roi - _ts) / 3600.0) if _ts else SCORING_WINDOW_HOURS
                _w = math.exp(-_age_h / 6.0)   # 6-hour half-life
                _weights_sum += _w
                _weighted_roi_sum += _w * _r
            weighted_avg_roi_pct = (
                (_weighted_roi_sum / _weights_sum) * 100.0
                if _weights_sum > 0 else avg_roi_pct
            )
        else:
            median_roi_pct = 0.0
            winsor_roi_pct = 0.0
            profit_rate = 0.0
            weighted_avg_roi_pct = 0.0

        # Dollar-weighted return — what the wallet actually made as a
        # fraction of staked capital. Not the copy-trading signal, but
        # a useful ranking multiplier (and necessary for the neg_realized
        # gate below).
        dwr = closed_pnl / total_stake if total_stake > 0 else 0.0

        # ── Disqualification checks ──────────────────────────────────
        # P9: once `disq` flips to True, every subsequent check short-
        # circuits on `not disq`. This prevents (a) later checks from
        # overwriting a more-informative `disq_reason`, (b) redundant
        # work on already-doomed wallets. The expensive tails — the
        # per-trade _mkt_counts pass and the wallet_strength_score
        # call — are deferred until we know the wallet isn't already
        # disqualified upstream.
        #
        # Ordering is rough cheapest → most expensive so the common
        # disq cases (low ROI, inactivity) trip before we bother
        # building histograms or running the strength scorer.
        disq = False
        disq_reason = ""

        # ── R1-v3 composite ROI gate (grinder-aware) ─────────────────
        # User-intent: copy trader with FIXED per-trade stake (7–10% of
        # portfolio). Copy PnL ≈ stake × n × avg_roi, so a consistent
        # grinder at +4% across 30 trades beats a cowboy at +60% on one.
        # Prior v2 gate hard-killed at avg<10% and was filtering ~87% of
        # the population, including 281 positive-median, ≥55%-profit-rate
        # grinders. New tiered logic:
        #
        #   avg < 2%  → hard reject (slippage floor; copy EV won't clear it)
        #   2 ≤ avg < 10 → require grinder-consistency to pass
        #     (median≥2%, profit_rate≥0.55, weighted_avg≥0, sharpe≥0.5)
        #   avg ≥ 10% → pass; co-gates (neg_median/outlier_carried) catch
        #               lottery-driven cases
        #
        # Outlier_carried is also made RELATIVE — winsor must be at least
        # half of avg (so a +60% avg with winsor +3% is caught, but a
        # +4% grinder with winsor +3.5% passes).
        # R5: floor raised 2% → 10%. MMs structurally can't produce
        # 10%+ avg_roi at micro-stakes — spread capture is bounded by
        # the bid-ask (1-5¢ on a ~50¢ mid = 2-10% max). 10%+ avg_roi
        # requires directional price risk, which is not MM strategy.
        # No upper ceiling: outlier_carried / perfect_wr / lossy_majority
        # already catch lottery-ticket patterns from the top side.
        _GRINDER_AVG_LO = 10.0    # MM-skip floor (was 2.0)
        _GRINDER_AVG_HI = 10.0    # grinder band is now empty — weak_grinder inert

        if avg_roi_pct < _GRINDER_AVG_LO:
            disq = True
            disq_reason = f"mm_skip={avg_roi_pct:.1f}%(<{_GRINDER_AVG_LO:.0f}%)"

        # R4.2: Sharpe dropped from weak_grinder composite entirely.
        # In binary-outcome markets a single -100% miss blows up pnl
        # stdev regardless of strategy quality, so Sharpe is a poor
        # discriminator at the grinder scale. The remaining three
        # conditions — median≥2%, profit_rate≥55%, weighted_avg≥0 —
        # already triangulate a genuine grinder: consistent per-trade
        # edge, majority-profitable, and edge hasn't decayed. Standalone
        # low_sharpe gate below still catches truly degenerate PnL.
        if (not disq
                and _GRINDER_AVG_LO <= avg_roi_pct < _GRINDER_AVG_HI
                and not (
                    median_roi_pct       >= 2.0
                    and profit_rate      >= 0.55
                    and weighted_avg_roi_pct >= 0.0
                )):
            disq = True
            disq_reason = (
                f"weak_grinder=avg{avg_roi_pct:.1f}%"
                f"/med{median_roi_pct:.1f}%"
                f"/pr{profit_rate:.0%}"
                f"/war{weighted_avg_roi_pct:.1f}%"
            )

        if not disq and median_roi_pct < 0.0:
            # Immune to outliers — kills "1 big win + 10 losers".
            disq = True
            disq_reason = f"neg_median_roi={median_roi_pct:.1f}%"

        # Relative outlier check — winsor must retain at least half the
        # avg_roi signal (protects grinders whose winsor naturally sits
        # below a fixed 5% floor while still catching lottery-carried avgs).
        _winsor_floor = max(2.0, 0.5 * avg_roi_pct)
        if not disq and winsor_roi_pct < _winsor_floor:
            disq = True
            disq_reason = (
                f"outlier_carried=winsor{winsor_roi_pct:.1f}%"
                f"<{_winsor_floor:.1f}%(avg{avg_roi_pct:.1f}%)"
            )

        if not disq and total >= 10 and profit_rate < 0.40:
            # Long losing streaks are psychologically and operationally
            # unsuitable for copying even when EV is positive.
            disq = True
            disq_reason = f"lossy_majority={profit_rate:.0%}_profitable"

        if not disq and total >= 10 and weighted_avg_roi_pct < 0.0:
            # Edge-decay: recent trades are worse than the average
            # (6h half-life). Captures wallets whose big win is stale.
            disq = True
            disq_reason = f"edge_decay=w_avg{weighted_avg_roi_pct:.1f}%"

        if not disq and total_stake > 0:
            realized_roi_pct = dwr * 100.0
            if realized_roi_pct < 0.0:
                disq = True
                disq_reason = (
                    f"neg_realized_roi={realized_roi_pct:.1f}%"
                    f"(pnl={closed_pnl:.0f}/stake={total_stake:.0f})"
                )
        else:
            realized_roi_pct = 0.0

        # Perfect-WR: tightened from total>=25 to total>=10. A wallet
        # with 10/0 at micro-stakes is a market-maker signature, not
        # directional edge — MMs sit on both sides harvesting the spread,
        # so their "win rate" reflects liquidity provision, not prediction.
        # Copying an MM = paying the spread they're harvesting, which
        # inverts the EV. High Sharpe at 100% WR makes it MORE likely
        # to be an MM (consistent spread capture), not less.
        # `avg_stake < $50` catches the micro-stake pattern typical of
        # quote-stuffing / spread-hunting; large-stake 10/0 wallets with
        # few positions (n<25) still pass as legitimate conviction bets.
        if not disq and wr == 1.0 and total >= 10:
            _perfect_is_suspicious = (avg_stake < 50.0) or (total >= 25)
            if _perfect_is_suspicious:
                disq = True
                disq_reason = f"perfect_wr_{total}t_stake${avg_stake:.0f}"

        # Active-window filter — O(len(trades)), but needed for a freshness signal.
        _now_ts        = time.time()
        _active_cutoff = _now_ts - (ACTIVE_WINDOW_HOURS * 3600)
        if not disq:
            recent_count = sum(1 for t in trades if t.ts >= _active_cutoff)
            if recent_count < ACTIVE_MIN_TRADES:
                disq = True
                disq_reason = f"inactive_{recent_count}/{ACTIVE_MIN_TRADES}_in_{ACTIVE_WINDOW_HOURS}h"
        else:
            recent_count = 0  # not computed; retained for result dict below

        # R6: low_coverage gate REMOVED. It was anti-selection: penalized
        # patient edge traders who place many orders but convert selectively
        # (e.g. cancel/replace on unfilled limit orders, passive MM-ing
        # with selective aggression). Wallets reaching this gate have
        # already passed the 8-trades-in-6h activity filter — they ARE
        # active. Removing this unblocks ~46 high-performing wallets
        # (ΣPnL ~$6.7k in the snapshot). MM patterns are still caught
        # by mm_skip (avg_roi<10%), perfect_wr, mm_balance, spread_bet.
        #
        # Entry-price spread — O(len(entry_prices)).
        if not disq and entry_prices:
            out_of_range = sum(1 for ep in entry_prices if ep > 0.90 or ep < 0.30)
            oor_pct = out_of_range / len(entry_prices)
            if oor_pct > 0.40:
                disq = True
                disq_reason = f"oor_entry={oor_pct:.0%}(>{0.90}or<{0.30})"

        # Spread-betting check — builds cid_sides dict, O(len(buy_tids_by_cid)).
        if not disq:
            cid_sides = {cid: tids for cid, tids in buy_tids_by_cid.items() if cid in market_ids}
            two_sided = sum(1 for sides in cid_sides.values() if len(sides) > 1)
            if unique_markets > 0 and two_sided / unique_markets > 0.20:
                disq = True
                disq_reason = f"spread_bet={two_sided}/{unique_markets}"

        # MM buy/sell-ratio — another O(len(trades)) pass.
        if not disq:
            total_raw = len(trades)
            if total_raw >= MM_BUY_RATIO_MIN_SAMPLE:
                n_buys  = sum(1 for t in trades if t.side == "BUY")
                n_sells = total_raw - n_buys
                buy_ratio = n_buys / total_raw if total_raw > 0 else 0.5
                if 0.35 <= buy_ratio <= 0.65:
                    disq = True
                    disq_reason = f"mm_balance={n_buys}b/{n_sells}s({buy_ratio:.0%}buy)"

        # R3: Bimodal market-concentration — keep specialists, drop plungers.
        # OLD gate rejected any wallet >40% concentrated, which disqualified
        # the highest-alpha cohort: domain specialists who repeatedly bet
        # one narrow SD market. NEW semantics: only reject "random plungers"
        # (high concentration + small trade count = someone who stumbled
        # onto one market and got lucky). Specialists — high concentration
        # WITH many trades AND positive ROI — pass through; their edge is
        # real domain knowledge.
        _top_mkt_pct = 0.0
        _mkt_top_n = 0
        if not disq:
            _mkt_counts: dict[str, int] = defaultdict(int)
            for _t in trades:
                _mc = _t.condition_id
                if _mc:
                    _mkt_counts[_mc] += 1
            if _mkt_counts and trades:
                _mkt_top_n = max(_mkt_counts.values())
                _top_mkt_pct = _mkt_top_n / len(trades)
            # Only disq if concentration is extreme AND trade count is low.
            # Specialists (len(trades) >= 20) are preserved even at high %.
            if unique_markets > 0 and _top_mkt_pct > 0.60 and len(trades) < 20:
                disq = True
                disq_reason = f"random_plunger={_top_mkt_pct:.0%}({_mkt_top_n}/{len(trades)})"

        # Low-Sharpe gate — R4.2 tightened to require literally negative
        # Sharpe (sharpe < 0.0) with n≥15. Rationale: binary markets
        # collapse every miss to -100% of stake, bloating pnl stdev
        # regardless of strategy quality. A wallet with avg_roi > 0 but
        # Sharpe in [0.0, 0.15] is NOT degenerate — it's variance-heavy
        # but EV-positive, and the 7-10% fixed-stake architecture caps
        # downside. Only outright negative Sharpe (per-trade pnl mean
        # below zero on vol-adjusted basis) signals a non-copyable
        # wallet. Prior R4.1 at 0.15 was still removing grinders with
        # 91% profit_rate + Sharpe 0.05.
        if not disq and total >= 15 and sharpe < 0.0:
            disq = True
            disq_reason = f"neg_sharpe={sharpe:.2f}(<0.0,n={total})"

        # Most expensive: wallet-strength model. Already gated — leave last.
        _wsm_score = None
        if not disq and WALLET_STRENGTH_ENABLED:
            _wsm_score = wallet_strength_score(trades)
            if _wsm_score is not None and _wsm_score < WALLET_STRENGTH_MIN:
                disq = True
                disq_reason = (
                    f"gbt_score={_wsm_score:.3f}<{WALLET_STRENGTH_MIN:.3f}"
                )

        # ── Independent gate-trip log (R10 prep) ──────────────────────
        # Captures every gate's standalone boolean outcome regardless of
        # short-circuit order. Foundation for future backtest harness:
        # "which gate combinations best predict next-hour copy PnL?"
        # Cheap gates only — we don't re-run the GBT for logging.
        _gate_trips = {
            "low_avg_roi":     avg_roi_pct < _GRINDER_AVG_LO,
            "weak_grinder":    (_GRINDER_AVG_LO <= avg_roi_pct < _GRINDER_AVG_HI) and not (
                median_roi_pct >= 2.0
                and profit_rate >= 0.55
                and weighted_avg_roi_pct >= 0.0
            ),
            "neg_median":      median_roi_pct < 0.0,
            "outlier_carried": winsor_roi_pct < max(2.0, 0.5 * avg_roi_pct),
            "lossy_majority":  total >= 10 and profit_rate < 0.40,
            "edge_decay":      total >= 10 and weighted_avg_roi_pct < 0.0,
            "neg_realized":    (total_stake > 0) and (dwr < 0.0),
            "perfect_wr":      wr == 1.0 and total >= 10 and (avg_stake < 50.0 or total >= 25),
            "low_sharpe":      total >= 15 and sharpe < 0.0,
            "random_plunger":  (unique_markets > 0) and (_top_mkt_pct > 0.60) and (len(trades) < 20),
            "gbt_fail":        (_wsm_score is not None) and (_wsm_score < WALLET_STRENGTH_MIN),
        }

        _funnel_scored += 1
        results.append({
            "addr": addr,
            "name": addr[:12],
            "sd_score": round(ws, 4),
            "wins": wins,
            "losses": losses,
            "total": total,
            "win_rate": round(wr, 4),
            "closed_pnl": round(closed_pnl, 4),
            "total_pnl": round(closed_pnl, 4),
            "pos_pnl": 0.0,
            "sharpe": round(sharpe, 4),
            "sortino": round(sortino, 4),
            "profit_factor": round(profit_factor, 4) if profit_factor != float("inf") else 99.0,
            "kelly": round(kelly, 4),
            "ev_per_trade": round(ev_per_trade, 4),
            "avg_roi_pct": round(avg_roi_pct, 4),
            "median_roi_pct": round(median_roi_pct, 4),
            "winsor_roi_pct": round(winsor_roi_pct, 4),
            "weighted_avg_roi_pct": round(weighted_avg_roi_pct, 4),
            "profit_rate": round(profit_rate, 4),
            "dwr": round(dwr, 4),
            "total_stake": round(total_stake, 4),
            "pnl_stdev": round(pnl_std, 4),
            "avg_win_size": round(avg_win, 4),
            "avg_loss_size": round(avg_loss, 4),
            "size_ratio": round(size_ratio, 4) if size_ratio != float("inf") else 99.0,
            "avg_stake": round(avg_stake, 4),
            "avg_entry_price": round(avg_entry, 4),
            "unique_markets": unique_markets,
            "top_market_pct": round(_top_mkt_pct, 4),
            "sd_trades": total,
            "recent_count": recent_count,  # R8: trades in last ACTIVE_WINDOW_HOURS — dashboard-informational only (not in leaderboard score)
            "recent_form": form_str,
            "gbt_strength": round(_wsm_score, 4) if _wsm_score is not None else None,
            "disqualified": disq,
            "disq_reason": disq_reason,
            "gate_trips": _gate_trips,
            "appearances": 1,
            "consecutive_misses": 0,
            "first_seen": datetime.now(timezone.utc).isoformat(),
            "stale": False,
            "window_oldest_ts": min(t.ts for t in trades) if trades else 0,
            "last_trade_ts": max(t.ts for t in trades) if trades else 0,
            "_source": "chain",
        })

        if disq:
            try:
                with open(_DQ_LOG_PATH, "ab") as _dqf:
                    _dqf.write(orjson.dumps({
                        "ts": time.time(), "addr": addr[:16],
                        "reason": disq_reason, "wilson": round(ws, 4),
                        "wr": round(wr, 4), "total": total,
                        "closed_pnl": round(closed_pnl, 2),
                        "avg_roi": round(avg_roi_pct, 2),
                        "median_roi": round(median_roi_pct, 2),
                        "winsor_roi": round(winsor_roi_pct, 2),
                        "w_avg_roi": round(weighted_avg_roi_pct, 2),
                        "profit_rate": round(profit_rate, 3),
                        "dwr": round(dwr, 4),
                        "sharpe": round(sharpe, 3),
                        "top_mkt_pct": round(_top_mkt_pct, 4),
                        "gates": _gate_trips,
                    }) + b"\n")
            except Exception:
                pass

        if is_funder:
            _f = results.pop()
            if not _funder_stats:
                _funder_stats.clear()
                _funder_stats.update(_f)
            else:
                _funder_stats["wins"]      = _funder_stats.get("wins", 0) + _f.get("wins", 0)
                _funder_stats["losses"]    = _funder_stats.get("losses", 0) + _f.get("losses", 0)
                _funder_stats["total"]     = _funder_stats.get("total", 0) + _f.get("total", 0)
                _funder_stats["closed_pnl"] = round(_funder_stats.get("closed_pnl", 0) + _f.get("closed_pnl", 0), 4)
                _funder_stats["total_pnl"]  = round(_funder_stats.get("total_pnl", 0) + _f.get("total_pnl", 0), 4)
            _funder_stats["as_of"] = time.time()
            continue

    # ── Merge incremental results ──────────────────────────────────
    if _incremental_addrs is not None and _last_scored_results:
        _new_by_addr = {w["addr"].lower(): w for w in results}
        merged = []
        _seen = set()
        for w in results:
            merged.append(w)
            _seen.add(w["addr"].lower())
        for w in _last_scored_results:
            addr_lc = w["addr"].lower()
            if addr_lc not in _seen and addr_lc not in mm_evicted_addrs:
                merged.append(w)
                _seen.add(addr_lc)
        results = merged
        log.info(f"  Incremental merge: {len(_new_by_addr)} re-scored + {len(results) - len(_new_by_addr)} cached = {len(results)} total")

    results.sort(key=lambda w: w["sd_score"], reverse=True)
    _last_scored_results = list(results)

    # P6: single append-write for every discovery trade captured this pass.
    # With hundreds of wallets the old per-wallet open() was dominated by
    # fsync latency; one write amortises that to a rounding error.
    if _all_discovery_trades:
        try:
            discovery_trades_path = _LOG_DIR / "discovery_trades.jsonl"
            payload = b"".join(orjson.dumps(t) + b"\n" for t in _all_discovery_trades)
            with open(discovery_trades_path, "ab") as f:
                f.write(payload)
        except Exception as e:
            log.warning(f"  Failed to write discovery_trades.jsonl: {e}")

    log.info(f"  Funnel: {_funnel_total:,} total -> -{_funnel_empty:,} empty -> -{_funnel_mm:,} MM -> -{_funnel_prefilter_skip:,} no-resolved-cid -> {_funnel_scored:,} scored")
    return results


def write_leader_file(scored: list[dict]):
    """Write wilson_leader.json in the format the copy agent expects."""
    copy_blocked, copy_wins, copy_resolved = _load_copy_feedback()

    gated = []
    _gate_counts = {"disq": 0, "copy_blocked": 0}
    _now = time.time()
    for w in scored:
        if w["disqualified"]:
            _gate_counts["disq"] += 1
            continue
        if w["addr"].lower() in copy_blocked:
            log.info(f"  Copy-blocked: {w['addr'][:12]} (copy feedback)")
            _gate_counts["copy_blocked"] += 1
            continue

        addr_lc = w["addr"].lower()
        _cr = copy_resolved.get(addr_lc, 0)
        if _cr > 0:
            _wr = copy_wins.get(addr_lc, 0) / _cr
            if   _wr >= 0.65: _cm = 1.10
            elif _wr >= 0.35: _cm = 1.00
            else:             _cm = 0.90
            w["copy_wr"] = round(_wr, 3)
        else:
            _cm = 1.00
            w["copy_wr"] = None
        w["copy_pnl_mult"] = _cm
        gated.append(w)

    _disq_reasons = {}
    _roi_positive = 0
    _roi_negative = 0
    for w in scored:
        roi = w.get("avg_roi_pct", 0)
        if roi > 0:
            _roi_positive += 1
        else:
            _roi_negative += 1
        if w.get("disqualified"):
            reason = (w.get("disq_reason") or "unknown").split("=")[0].split("_")[0]
            _disq_reasons[reason] = _disq_reasons.get(reason, 0) + 1

    _pre_res_exits = _stats.get("pre_resolution_exits", 0)
    _realized_exits = _stats.get("realized_exits", 0)
    _realized_exit_pos = _stats.get("realized_exit_positions", 0)
    _exit_parts: list[str] = []
    if _pre_res_exits:
        _exit_parts.append(f"pre-res exits: {_pre_res_exits}")
    if _realized_exits:
        _exit_parts.append(f"realized-exit wallets: {_realized_exits} ({_realized_exit_pos} positions)")
    _expired_mkt_exits = _stats.get("expired_market_exits", 0)
    _expired_mkt_pos = _stats.get("expired_market_positions", 0)
    if _expired_mkt_exits or _expired_mkt_pos:
        _exit_parts.append(f"expired-market: {_expired_mkt_exits} wallets ({_expired_mkt_pos} positions)")
    log.info(f"  ROI distribution: {_roi_positive} positive / {_roi_negative} negative out of {len(scored)} scored"
             + (f"  |  {' | '.join(_exit_parts)}" if _exit_parts else ""))
    log.info(f"  Token cache: {len(_token_to_cid)} token->cid mappings")
    if _disq_reasons:
        log.info(f"  Disq reasons: {', '.join(f'{k}={v}' for k, v in sorted(_disq_reasons.items(), key=lambda x: -x[1]))}")

    if not gated:
        log.info(f"  Gate breakdown: disq={_gate_counts['disq']} copy_blocked={_gate_counts['copy_blocked']}")
        for _w in scored[:5]:
            log.info(f"    sample: {_w['addr'][:14]} wilson={_w['sd_score']:.3f} W{_w['wins']}/L{_w['losses']} roi={_w.get('avg_roi_pct',0):+.1f}% disq={_w['disqualified']}({_w.get('disq_reason','')})")

    ranked_by_wilson = list(gated)
    _cb3_blocked_addrs = _load_cb_skipped_addrs()

    def _compute_leaderboard_score(w: dict) -> float:
        """R2: composite leaderboard score using every risk-adjusted signal.

        Previous formula multiplied three saturating step functions
        (sd_score × step(roi) × step(copy_wr)), ignoring Sharpe, Sortino,
        DWR, profit_rate, weighted_roi — all of which were already
        computed but wasted.

        R8 REVERT: removed `activ` multiplier. Activity belongs on the
        DISCOVERY side (inactive gate at 8 trades / 6h), not on leaderboard
        ranking. Leaderboard is now purely quality-driven — high-Wilson
        low-frequency wallets no longer get demoted for trading patiently.
        recent_count is still written to the wallet dict for dashboard
        display, but does NOT affect the score.

        New formula (continuous, monotone in each component):
            base = sd_score                              # Wilson lower-bound on WR
            size = 1 + 0.5 * tanh(sharpe)                # risk-adj return [0.5 .. 1.5]
            stab = 1 + 0.3 * tanh(sortino)               # downside-adj    [0.7 .. 1.3]
            retn = clip(1 + dwr, 0.5, 2.0)               # actual realized return
            fresh = 1 + 0.3 * tanh(w_avg_roi / 25)       # recency bonus   [0.7 .. 1.3]
            copy = copy_pnl_mult                          # copy-feedback multiplier
            score = base × size × stab × retn × fresh × copy

        All bounded, none collapse on edge cases (tanh is smooth/monotone),
        and each channel contributes signal rather than being thresholded
        into buckets.
        """
        _is_cb3 = str(w.get("addr", "")).lower() in _cb3_blocked_addrs
        w["cb3_blocked"] = _is_cb3
        if _is_cb3:
            w["leaderboard_score"] = 0.0
            w["roi_mult"] = 0.0
            w["score_components"] = {}
            return 0.0

        base    = float(w.get("sd_score", 0.0))
        sharpe  = float(w.get("sharpe", 0.0))
        sortino = float(w.get("sortino", 0.0))
        dwr     = float(w.get("dwr", 0.0))
        w_avg   = float(w.get("weighted_avg_roi_pct", 0.0))
        cm      = float(w.get("copy_pnl_mult", 1.0))
        # R8: recent_count is NO LONGER a score multiplier. It remains on
        # the wallet dict (written in _score_wallet) as a dashboard-only
        # field. Activity is enforced purely via the discovery gate
        # (ACTIVE_MIN_TRADES in ACTIVE_WINDOW_HOURS).

        size  = 1.0 + 0.5 * math.tanh(sharpe)
        stab  = 1.0 + 0.3 * math.tanh(sortino)
        retn  = min(2.0, max(0.5, 1.0 + dwr))
        fresh = 1.0 + 0.3 * math.tanh(w_avg / 25.0)  # 25% w_avg_roi saturates fresh ≈1.3

        score = round(base * size * stab * retn * fresh * cm, 6)
        w["leaderboard_score"] = score
        # Keep "roi_mult" field for dashboard backwards-compat — now a
        # combined multiplier rather than a step function.
        w["roi_mult"] = round(size * stab * retn * fresh, 4)
        w["score_components"] = {
            "base":  round(base, 4),
            "size":  round(size, 4),
            "stab":  round(stab, 4),
            "retn":  round(retn, 4),
            "fresh": round(fresh, 4),
            "copy":  round(cm, 4),
        }
        return score

    for _rw in ranked_by_wilson:
        _compute_leaderboard_score(_rw)
    ranked_by_wilson.sort(key=lambda w: w["leaderboard_score"], reverse=True)
    if _cb3_blocked_addrs:
        log.info(f"  CB-3 blocked wallets zeroed in leaderboard: {len(_cb3_blocked_addrs)}")

    _to_fetch = [
        w["addr"] for w in ranked_by_wilson[:LEADERBOARD_SIZE]
        if w["addr"].lower() not in _username_cache
    ]
    if _to_fetch:
        from concurrent.futures import ThreadPoolExecutor, as_completed as _asc
        with ThreadPoolExecutor(max_workers=5, thread_name_prefix="pm-profile") as _pool:
            _futs = {_pool.submit(_fetch_polymarket_username, a): a for a in _to_fetch}
            for _fut in _asc(_futs):
                _a = _futs[_fut]
                try:
                    _username_cache[_a.lower()] = _fut.result()
                except Exception:
                    _username_cache[_a.lower()] = ""
        _fetched = sum(1 for a in _to_fetch if _username_cache.get(a.lower()))
        log.info(f"  Usernames: fetched {_fetched}/{len(_to_fetch)} from Polymarket")
        _save_username_cache()
    for _rw in ranked_by_wilson:
        _un = _username_cache.get(_rw["addr"].lower(), "")
        if _un:
            _rw["username"] = _un

    leader = ranked_by_wilson[0] if ranked_by_wilson else {}
    ranked = ranked_by_wilson[:LEADERBOARD_SIZE]

    output = {
        "generated_at":     datetime.now(timezone.utc).isoformat(),
        "leader":           leader,
        "leader_method":    "chain_wilson",
        "ranked_by_wilson": ranked_by_wilson[:LEADERBOARD_SIZE],
        "ranked":           ranked,
        "_source":          "agent_wilson_discover",
        "_stats":           dict(_stats),
        "funder_stats":     dict(_funder_stats),
    }

    try:
        tmp = str(_LEADER_PATH) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(orjson.dumps(output, option=orjson.OPT_INDENT_2 | orjson.OPT_NON_STR_KEYS))
        os.replace(tmp, str(_LEADER_PATH))

        if leader:
            log.info(
                f"  Leader: {leader.get('name', '?')}  "
                f"Wilson={leader.get('sd_score', 0):.3f}  "
                f"W/L={leader.get('wins', 0)}/{leader.get('losses', 0)}  "
                f"avg={leader.get('avg_roi_pct', 0):+.1f}%  "
                f"({len(gated)} gated, {len(scored)} total)"
            )
        else:
            log.info(f"  No qualifying leader ({len(scored)} scored, {len(gated)} gated)")
    except Exception as e:
        log.warning(f"  Leader file write failed: {e}")


# ── R9: Copy Graduates sticky list ──────────────────────────────────────────

def _disq_is_hard_block(reason: str) -> bool:
    """True if this disq reason should hard-evict a graduate.

    Only MM-shaped pathologies, spread-betting, perfect-WR-no-Sharpe, and
    random-plunging disqualify a proven copy earner. Inactivity / edge decay
    / neg-Sharpe are exactly the signals the sticky list is meant to override.
    """
    r = (reason or "").lower()
    for prefix in _GRAD_HARD_BLOCK_REASONS:
        if r.startswith(prefix):
            return True
    return False


def _rolling_realized_roi_pct(outcomes: list, n: int) -> tuple[float, int]:
    """Compute realized ROI % from the last `n` resolved copy outcomes.

    Returns (roi_pct, sample_size). ROI % = sum(pnl) / sum(entry_usdc) * 100.
    Skips outcomes missing either field.
    """
    if not isinstance(outcomes, list) or not outcomes:
        return 0.0, 0
    tail = outcomes[-n:] if len(outcomes) > n else outcomes
    invested = 0.0
    pnl = 0.0
    cnt = 0
    for o in tail:
        if not isinstance(o, dict):
            continue
        eu = float(o.get("entry_usdc") or 0.0)
        if eu <= 0:
            continue
        invested += eu
        pnl += float(o.get("pnl") or 0.0)
        cnt += 1
    if invested <= 0:
        return 0.0, cnt
    return (pnl / invested) * 100.0, cnt


def write_graduates_file(scored: list[dict]):
    """Write copy_graduates.json — sticky list of copy-proven wallets.

    Source of truth: copy_score.json (realized copy-trade outcomes).
    A wallet promotes when it has ≥GRAD_PROMOTE_MIN_RESOLVED copy resolutions
    AND realized ROI ≥ GRAD_PROMOTE_MIN_ROI_PCT AND total copy PnL ≥
    GRAD_PROMOTE_MIN_PNL_USD. It demotes when its last GRAD_DEMOTE_WINDOW
    realized outcomes produce ROI < GRAD_DEMOTE_ROI_PCT.

    Hard-block gates evict graduates regardless of past edge: MM behavior,
    spread-betting, perfect-WR-no-Sharpe, random-plunging, or an active
    CB-3 skip window.

    Output is consumed by agent_copy_trade.WatchlistManager, which unions
    graduates into the live watchlist even when they are not on
    wilson_leader.json.
    """
    try:
        if not _COPY_SCORE_FILE.exists():
            log.info("  🎓 Graduates: copy_score.json not present — skipping")
            return
        with open(_COPY_SCORE_FILE, "rb") as f:
            cs = orjson.loads(f.read())
    except Exception as e:
        log.warning(f"  🎓 Graduates: copy_score.json unreadable ({e}) — skipping")
        return

    scores = cs.get("scores", cs) if isinstance(cs, dict) else {}
    cb_blocked = _load_cb_skipped_addrs()
    # addr → (disqualified, disq_reason) from the most recent scoring pass.
    scored_idx: dict[str, tuple[bool, str]] = {
        str(w.get("addr", "")).lower(): (bool(w.get("disqualified")),
                                         str(w.get("disq_reason") or ""))
        for w in scored
    }

    # MM-evicted set comes straight from the snapshot (chain_ingest).
    mm_evicted = {str(a).lower() for a in _mm_evicted_addrs_from_snapshot}

    graduates: list[dict] = []
    now_iso = datetime.now(timezone.utc).isoformat()
    _eligibility = {"candidates": 0, "promoted": 0, "demoted": 0,
                    "hard_blocked": 0, "below_floor": 0}

    for addr, entry in scores.items():
        if not isinstance(entry, dict):
            continue
        addr_lc = str(addr).lower()

        copy_resolved = int(entry.get("copy_resolved") or 0)
        copy_pnl      = float(entry.get("copy_pnl") or 0.0)
        invested      = float(entry.get("total_invested") or 0.0)
        recent        = entry.get("recent_copy_outcomes") or []

        # Cheap floor: before any other work, skip wallets that obviously
        # haven't earned edge yet.
        if copy_resolved < GRAD_PROMOTE_MIN_RESOLVED:
            continue
        _eligibility["candidates"] += 1

        # Promotion criteria — all three must hold.
        realized_roi_pct = (copy_pnl / invested * 100.0) if invested > 0 else 0.0
        promote = (
            copy_resolved >= GRAD_PROMOTE_MIN_RESOLVED
            and realized_roi_pct >= GRAD_PROMOTE_MIN_ROI_PCT
            and copy_pnl >= GRAD_PROMOTE_MIN_PNL_USD
        )
        if not promote:
            _eligibility["below_floor"] += 1
            continue

        # Hard-block gates. A graduate must not be MM-evicted, CB-3 blocked,
        # or carrying an MM/spread-bet/perfect-WR/plunger disq this cycle.
        hard_blocked = False
        block_reason = ""
        if addr_lc in mm_evicted:
            hard_blocked, block_reason = True, "mm_evicted"
        elif addr_lc in cb_blocked:
            hard_blocked, block_reason = True, "cb3_active"
        else:
            disq, reason = scored_idx.get(addr_lc, (False, ""))
            if disq and _disq_is_hard_block(reason):
                hard_blocked, block_reason = True, reason
        if hard_blocked:
            _eligibility["hard_blocked"] += 1
            log.info(f"  🎓 Hard-block graduate candidate: "
                     f"{addr_lc[:12]} ({block_reason})")
            continue

        # Demotion check — rolling window of last N realized copy outcomes.
        rolling_roi, rolling_n = _rolling_realized_roi_pct(recent, GRAD_DEMOTE_WINDOW)
        if rolling_n >= GRAD_DEMOTE_WINDOW and rolling_roi < GRAD_DEMOTE_ROI_PCT:
            _eligibility["demoted"] += 1
            log.info(f"  🎓 Demoted (rolling {rolling_n} ROI {rolling_roi:+.1f}%): "
                     f"{addr_lc[:12]}")
            continue

        # Graduate. Capture everything the copy agent needs to treat them
        # identically to a leaderboard wallet: address, name, copy stats,
        # rolling health, and a stand-in leaderboard_score equal to their
        # realized ROI so ranking degrades gracefully when they're not
        # present on the live leaderboard.
        copy_wilson = float(entry.get("copy_wilson") or 0.0)
        copy_wins   = int(entry.get("copy_wins") or 0)
        copy_losses = int(entry.get("copy_losses") or 0)
        avg_roi_pct = float(entry.get("avg_roi_pct") or 0.0)

        graduates.append({
            "addr":              addr_lc,
            "name":              entry.get("name") or addr_lc[:12],
            "copy_resolved":     copy_resolved,
            "copy_wins":         copy_wins,
            "copy_losses":       copy_losses,
            "copy_pnl":          round(copy_pnl, 2),
            "total_invested":    round(invested, 2),
            "realized_roi_pct":  round(realized_roi_pct, 2),
            "rolling_window":    GRAD_DEMOTE_WINDOW,
            "rolling_n":         rolling_n,
            "rolling_roi_pct":   round(rolling_roi, 2),
            "copy_wilson":       round(copy_wilson, 4),
            "avg_roi_pct":       round(avg_roi_pct, 2),
            "graduate":          True,
        })
        _eligibility["promoted"] += 1

    # Rank by realized PnL (cash actually earned), cap at GRAD_MAX.
    graduates.sort(key=lambda g: g["copy_pnl"], reverse=True)
    if len(graduates) > GRAD_MAX:
        log.info(f"  🎓 Graduates cap {GRAD_MAX} hit — "
                 f"dropping {len(graduates) - GRAD_MAX} lowest-PnL")
        graduates = graduates[:GRAD_MAX]

    output = {
        "generated_at":     now_iso,
        "graduates":        graduates,
        "cap":              GRAD_MAX,
        "promotion_rules":  {
            "min_resolved":     GRAD_PROMOTE_MIN_RESOLVED,
            "min_realized_roi_pct": GRAD_PROMOTE_MIN_ROI_PCT,
            "min_copy_pnl_usd": GRAD_PROMOTE_MIN_PNL_USD,
        },
        "demotion_rules":   {
            "rolling_window":   GRAD_DEMOTE_WINDOW,
            "roi_pct_threshold": GRAD_DEMOTE_ROI_PCT,
        },
        "hard_block_prefixes": list(_GRAD_HARD_BLOCK_REASONS),
        "stats":            _eligibility,
    }

    try:
        tmp = str(_GRADUATES_PATH) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(orjson.dumps(output, option=orjson.OPT_INDENT_2 | orjson.OPT_NON_STR_KEYS))
        os.replace(tmp, str(_GRADUATES_PATH))
        log.info(
            f"  🎓 Graduates: {_eligibility['promoted']} promoted, "
            f"{_eligibility['demoted']} demoted, "
            f"{_eligibility['hard_blocked']} hard-blocked "
            f"(of {_eligibility['candidates']} candidates)"
        )
        if graduates:
            top = graduates[0]
            log.info(
                f"  🎓 Top graduate: {top['name'][:22]} "
                f"pnl=${top['copy_pnl']:+.2f} "
                f"roi={top['realized_roi_pct']:+.1f}% "
                f"copies={top['copy_resolved']} "
                f"rolling={top['rolling_roi_pct']:+.1f}%({top['rolling_n']})"
            )
    except Exception as e:
        log.warning(f"  🎓 Graduates file write failed: {e}")


# ═══════════════════════════════════════════════════════════════════════════════
#  MAIN LOOP — lightweight scoring daemon
# ═══════════════════════════════════════════════════════════════════════════════

def main():
    log.info("=" * 70)
    log.info("  WILSON SCORER v2 — lean snapshot (JSONL + MM eviction from snapshot)")
    log.info(f"  Score interval: {SCORE_INTERVAL_SEC}s  |  Min resolved: {WILSON_MIN_RESOLVED}")
    log.info(f"  Snapshot: {_SNAPSHOT_PATH}")
    log.info(f"  Output: {_LEADER_PATH}")
    log.info("=" * 70)

    # Load trades from JSONL (scorer still reads the full trade store)
    _load_trade_store()
    # No _load_mm_cache() — MM eviction is pre-computed by chain_ingest

    if _FUNDER_ADDRS:
        _load_funder_resolved_keys()
        _signer_short = _FUNDER_SIGNER_ADDR[:12] if _FUNDER_SIGNER_ADDR else "none"
        _safe_short = _FUNDER_ADDR[:12] if _FUNDER_ADDR else "none"
        log.info(f"  Funder tracking: Safe={_safe_short}  Signer={_signer_short}")

    # Wait for lean snapshot v2 from chain_ingest (has mm_evicted_addrs)
    log.info("  Waiting for lean snapshot v2 from chain_ingest...")
    while True:
        if _SNAPSHOT_PATH.exists():
            try:
                with gzip.open(str(_SNAPSHOT_PATH), "rb") as f:
                    _probe = pickle.load(f)
                if _probe.get("snapshot_version", 1) >= 2:
                    _mm_count = len(_probe.get("mm_evicted_addrs", []))
                    log.info(f"  Lean snapshot v2 found — "
                             f"{_mm_count:,} MM evicted addrs, "
                             f"{len(_probe.get('resolved_markets', {})):,} resolved markets")
                    break
                else:
                    log.info("  Snapshot exists but is v1 — waiting for v2...")
            except Exception:
                pass
        time.sleep(10)
    log.info("  Starting scoring loop")

    _scorer_cycle = 0
    _scorer_last_leader = ""
    _scorer_last_scored = 0

    try:
        while True:
            snap = _read_snapshot()
            if snap is not None:
                _unpack_snapshot(snap)
                try:
                    scored = score_wallets()
                    write_leader_file(scored)
                    # R9: copy graduates sticky list (consumed by copy agent)
                    try:
                        write_graduates_file(scored)
                    except Exception as _ge:
                        log.warning(f"  🎓 Graduates write crashed: "
                                    f"{type(_ge).__name__}: {_ge}")
                    _check_funder_resolutions()
                    _scorer_cycle += 1
                    _scorer_last_scored = len(scored)
                    if scored:
                        _scorer_last_leader = scored[0].get("name", scored[0].get("address", "?")[:12])
                except Exception as e:
                    log.error(f"  score/write cycle crashed: {type(e).__name__}: {e}")
            else:
                log.debug("  No new snapshot — waiting")

            # ── Write agent status for dashboard ─────────────────────────
            try:
                _sc_status = {
                    "ts":    datetime.now(timezone.utc).isoformat(),
                    "pid":   os.getpid(),
                    "cycle": _scorer_cycle,
                    "phase": "SCORING",
                    "stats": {
                        "wallets_scored": _scorer_last_scored,
                        "leader":         _scorer_last_leader,
                        "trades_loaded":  sum(len(v) for v in trades_by_maker.values()),
                        "unique_wallets": len(trades_by_maker),
                    },
                }
                (_SCRIPT_DIR / "wilson_scorer_status.json").write_text(
                    json.dumps(_sc_status)
                )
            except Exception:
                pass

            time.sleep(SCORE_INTERVAL_SEC)

    except KeyboardInterrupt:
        log.info("  Shutting down...")


if __name__ == "__main__":
    import atexit
    from pathlib import Path as _PathLock

    _LOCK_FILE = _PathLock("/tmp/agent_wilson_discover.lock")
    _AGENT_NAME = "agent_wilson_discover"
    if _LOCK_FILE.exists():
        try:
            _lock_data = _LOCK_FILE.read_text().strip()
            _existing_pid = int(_lock_data.split("|")[0])
            os.kill(_existing_pid, 0)
            # PID alive — but verify it's actually our agent, not PID reuse
            try:
                import subprocess as _sp
                _ps = _sp.run(["ps", "-p", str(_existing_pid), "-o", "command="],
                              capture_output=True, text=True, timeout=5)
                if _AGENT_NAME not in _ps.stdout:
                    print(f"[WARN] PID {_existing_pid} exists but is not {_AGENT_NAME} — removing stale lock")
                else:
                    print(f"[ERROR] {_AGENT_NAME}.py already running as PID {_existing_pid} — exiting to prevent duplicate")
                    sys.exit(1)
            except Exception:
                print(f"[ERROR] {_AGENT_NAME}.py already running as PID {_existing_pid} — exiting to prevent duplicate")
                sys.exit(1)
        except (ProcessLookupError, ValueError, PermissionError, OSError):
            print(f"[INFO] Clearing stale lock (PID in lock is dead)")
    _LOCK_FILE.write_text(f"{os.getpid()}|{time.time():.0f}|{_AGENT_NAME}")
    atexit.register(lambda: _LOCK_FILE.unlink(missing_ok=True))

    try:
        main()
    except KeyboardInterrupt:
        log.info("\nStopped.")
    except Exception as e:
        log.exception(f"Fatal: {e}")
