#!/usr/bin/env python3
"""
polymarket_copytrade_ml_scorer.py
==============================
ML-driven leaderboard. Replaces Wilson + 12-gate pipeline.

Pipeline
--------
1. **Realistic-copy backtester**: replays every BUY in chain history.
   Simulates "what if WE had copied this trade?" with:
     • latency=3s (chain detection → order placed)
     • slippage=+1¢ over whale fill price
     • bet size=$1.20 (POLY_BET_FLOOR)
     • taker fee = shares × 0.05 × price × (1 − price)
   Looks up market resolution → computes P&L.

2. **Feature engineering**: 30+ behavioral features per wallet from
   trades.db over rolling 14d window.

3. **GBT regression** (xgboost): predict realistic-copy ROI per wallet.
   Labels = backtester's mean copy_pnl_pct per wallet (rolling 14d).
   Retrains every cycle if new data; otherwise reuses cached model.

4. **K-Means archetype clustering** (k=8): groups wallets by behavior.
   Per-archetype historical copy P&L → archetype weight.
   New wallets inherit archetype prior (cold-start handled).

5. **Isolation Forest anomaly detection**: flags suspicious wallets
   (Sybil clusters, behavior shifts).

6. **Final score** = predicted_copy_pnl_pct × archetype_weight × (1 - anomaly_score)

Output: data/ai_leaderboard.json — same shape main agent expects from
wilson_leader.json. Drop-in replacement when AI_LEADERBOARD_ENABLED=1.

Runs as daemon, scoring cycle every SCORE_INTERVAL_SEC (default 600s = 10min).
"""

from __future__ import annotations

import os
import sys
import json
import time
import math
import pickle
import sqlite3
import logging
import signal
import threading
from collections import defaultdict, Counter
from pathlib import Path
from typing import Iterable

import numpy as np
from dotenv import load_dotenv

load_dotenv(os.path.expanduser("~/.config/paisal/agents.env"))

# ── Paths ──────────────────────────────────────────────────────────────────────
_SCRIPT_DIR = Path(__file__).resolve().parent
_PROJ_ROOT  = _SCRIPT_DIR.parent
_DATA_DIR   = _PROJ_ROOT / "data"
_LOG_DIR    = _PROJ_ROOT / "logs"
_DATA_DIR.mkdir(exist_ok=True)
_LOG_DIR.mkdir(exist_ok=True)

_TRADES_DB         = _DATA_DIR / "trades.db"
_RESOLVED_MARKETS  = _DATA_DIR / "resolved_markets.json"
_EVENTS_DB         = _DATA_DIR / "events.db"
_JOURNAL_FILE      = _DATA_DIR / "copy_trade_journal.jsonl"   # ground-truth WIN/LOSS
_LEADERBOARD_FILE  = _DATA_DIR / "ai_leaderboard.json"
_MODEL_FILE        = _DATA_DIR / "ml_scorer_model.pkl"
_LABELS_CACHE      = _DATA_DIR / "ml_labels_cache.pkl"
_STATUS_FILE       = _DATA_DIR / "ml_scorer_status.json"
# MM blacklist — fed to chain_ingest to skip MM wallets at ingestion time
_MM_BLACKLIST_FILE = _DATA_DIR / "mm_blacklist.json"

# ── Config ─────────────────────────────────────────────────────────────────────
SCORE_INTERVAL_SEC   = int(os.getenv("ML_SCORE_INTERVAL_SEC", "600"))
LOOKBACK_HOURS       = int(os.getenv("ML_LOOKBACK_HOURS", "336"))    # 14d feature window
LABEL_LOOKBACK_HOURS = int(os.getenv("ML_LABEL_LOOKBACK_HOURS", "168"))  # 7d labels
MIN_TRADES_FEATURE   = int(os.getenv("ML_MIN_TRADES_FEATURE", "5"))
MIN_LABELS_PER_WALLET= int(os.getenv("ML_MIN_LABELS_PER_WALLET", "5"))
TOP_N                = int(os.getenv("ML_TOP_N", "30"))
ARCHETYPE_K          = int(os.getenv("ML_ARCHETYPE_K", "8"))
# Activity filter — wallets need recent trades to qualify (active vs stale-edge whales)
ACTIVE_WINDOW_HOURS  = int(os.getenv("ML_ACTIVE_WINDOW_HOURS", "12"))
ACTIVE_MIN_TRADES    = int(os.getenv("ML_ACTIVE_MIN_TRADES", "2"))

# Backtester params (must match copy agent's live params)
LATENCY_SEC          = float(os.getenv("ML_LATENCY_SEC", "3.0"))
# Slippage calibrated from real fills (was 0.01 = 1¢ — too pessimistic on thick books).
# 0.005 = 0.5¢ matches observed average fill quality on Polymarket V2.
SLIPPAGE             = float(os.getenv("ML_SLIPPAGE", "0.005"))
BET_SIZE_USDC        = float(os.getenv("ML_BET_SIZE_USDC", "1.20"))
# Taker fee = shares * rate * price * (1 - price), charged on entry only because
# bets here are held to the result. 0.05 is the highest published rate (Dec 2026).
FEE_RATE             = float(os.getenv("ML_FEE_RATE", "0.05"))
MAX_ENTRY_PRICE      = float(os.getenv("ML_MAX_ENTRY_PRICE", "0.95"))
MIN_ENTRY_PRICE      = float(os.getenv("ML_MIN_ENTRY_PRICE", "0.05"))

# Exchange / self addresses to skip
_SKIP_ADDRS = {
    "0xe111180000d2663c0091e4f400237545b87b996b",  # CTF Exchange V2 std
    "0xe2222d279d744050d28e00520010520000310f59",  # CTF Exchange V2 neg-risk
    "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",  # CTF Exchange V1
    "0xc5d563a36ae78145c45a50134d48a1215220f80a",  # CTF Exchange V1 neg-risk
    "0x715bb0c1cb384fe1fbc504ada526691c4881d937",  # our funder
}

# ── Logging ────────────────────────────────────────────────────────────────────
log = logging.getLogger("ml_scorer")
log.setLevel(logging.INFO)
_h_file = logging.handlers.RotatingFileHandler(
    str(_LOG_DIR / "ml_scorer.log"), maxBytes=2_000_000, backupCount=3
) if False else logging.FileHandler(str(_LOG_DIR / "ml_scorer.log"))
_h_file.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_h_file)
_h_stream = logging.StreamHandler()
_h_stream.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_h_stream)


# ── Data loaders ───────────────────────────────────────────────────────────────

def _load_resolved_markets() -> dict[str, dict]:
    """Returns {condition_id: {winning_token, winning_idx, resolved_at, ...}}."""
    try:
        with open(_RESOLVED_MARKETS) as f:
            return json.load(f) or {}
    except Exception as e:
        log.warning(f"resolved_markets load failed: {e}")
        return {}


_CHAIN_TRADES = _DATA_DIR / "chain_trades.jsonl"


def _load_chain_trades_window(cutoff: float) -> list[tuple]:
    """Load LIVE trades from chain_trades.jsonl (the fresh on-chain feed) within
    the window, mapped to the trades.db tuple schema. trades.db is a frozen
    historical store (chain-ingest writes only the jsonl), so without this the
    label window is always empty and the scorer can never train. Dedup by
    tx_hash. `maker` is the wallet address."""
    if not _CHAIN_TRADES.exists():
        return []
    skip = set(_SKIP_ADDRS)
    seen: set[str] = set()
    out: list[tuple] = []
    n_bad = 0
    try:
        with open(_CHAIN_TRADES) as f:
            for ln in f:
                ln = ln.strip()
                if not ln:
                    continue
                try:
                    r = json.loads(ln)
                    ts = float(r.get("ts") or 0)
                    if ts < cutoff:
                        continue
                    w = (r.get("maker") or "").lower()
                    if not w or w in skip:
                        continue
                    tx = r.get("tx_hash")
                    if tx:
                        if tx in seen:
                            continue
                        seen.add(tx)
                    out.append((
                        ts, w, r.get("condition_id") or "", r.get("token_id"),
                        r.get("price"), r.get("shares"), r.get("size_usdc"),
                        r.get("fee_usdc") or 0.0, r.get("side"), r.get("role"),
                        bool(r.get("is_neg_risk")),
                    ))
                except Exception:
                    n_bad += 1
                    continue
    except Exception as e:
        log.warning(f"chain trades load failed: {e}")
    if n_bad:
        log.info(f"  chain loader skipped {n_bad:,} bad rows")
    return out


def _load_trades_window(hours: int) -> list[tuple]:
    """Load trades within `hours` window: frozen trades.db history UNION the live
    chain_trades.jsonl feed. Without the live merge the label window is empty
    (trades.db froze >7d ago) and no wallet ever qualifies."""
    cutoff = time.time() - hours * 3600
    conn = sqlite3.connect(f"file:{_TRADES_DB}?mode=ro", uri=True, timeout=10)
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT ts, wallet, condition_id, token_id, price, shares, size_usdc,
                   fee_usdc, side, role, is_neg_risk
            FROM trades
            WHERE ts >= ? AND wallet NOT IN ({})
            ORDER BY ts
        """.format(",".join(f"'{a}'" for a in _SKIP_ADDRS)), (cutoff,))
        db_rows = cur.fetchall()
    finally:
        conn.close()
    chain_rows = _load_chain_trades_window(cutoff)
    rows = db_rows + chain_rows
    rows.sort(key=lambda t: t[0])
    log.info(f"  trades window: {len(db_rows):,} db + {len(chain_rows):,} chain "
             f"= {len(rows):,}")
    return rows


def _load_real_copy_outcomes() -> dict[str, list[float]]:
    """Load our actual copy outcomes from the canonical journal (WIN/LOSS events).
    Returns {source_wallet: [pnl_usdc, ...]}.
    The journal is the most reliable source — single-writer JSONL append by main agent."""
    out: dict[str, list[float]] = defaultdict(list)
    if not _JOURNAL_FILE.exists():
        return out
    try:
        with open(_JOURNAL_FILE) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except Exception:
                    continue
                ev = rec.get("event", "")
                if ev not in ("WIN", "LOSS"):
                    continue
                src = (rec.get("source_wallet") or rec.get("wallet_addr") or "").lower()
                if not src:
                    continue
                try:
                    pnl = float(rec.get("pnl") or 0.0)
                except (TypeError, ValueError):
                    continue
                out[src].append(pnl)
    except Exception as e:
        log.warning(f"journal load failed: {e}")
    return out


# ── Backtester ─────────────────────────────────────────────────────────────────

def backtest_copy_pnl(
    trades: list[tuple],
    resolved: dict[str, dict],
) -> dict[str, list[dict]]:
    """
    Simulate copying every BUY trade. For each whale BUY on a resolved
    market, compute what OUR P&L would have been with 3s latency + 1¢
    slippage + $1.20 bet.

    Returns: {wallet_addr: [{'ts': float, 'cid': str, 'pnl_usdc': float,
                              'pnl_pct': float, 'won': bool}, ...]}
    """
    cols = ["ts","wallet","cid","token","price","shares","size","fee","side","role","negrisk"]
    out: dict[str, list[dict]] = defaultdict(list)
    n_total = n_resolved = n_oor = n_too_late = 0
    for row in trades:
        n_total += 1
        ts, wallet, cid, token_id, price, shares, size, fee, side, role, negrisk = row
        if side != "BUY":
            continue
        if not cid or not token_id:
            continue
        # Need resolved market with winning_token to know outcome
        rm = resolved.get(cid)
        if not rm:
            continue
        winning_token = str(rm.get("winning_token") or "")
        if not winning_token:
            continue
        n_resolved += 1
        # Apply slippage
        our_price = float(price) + SLIPPAGE
        if our_price < MIN_ENTRY_PRICE or our_price > MAX_ENTRY_PRICE:
            n_oor += 1
            continue
        # Must enter before resolution
        res_at = float(rm.get("resolved_at") or 0)
        if res_at > 0 and ts + LATENCY_SEC > res_at:
            n_too_late += 1
            continue
        # Compute P&L
        won = (str(token_id) == winning_token)
        payout = 1.0 if won else 0.0
        our_shares = BET_SIZE_USDC / our_price
        gross_pnl = (payout - our_price) * our_shares
        fees = our_shares * FEE_RATE * our_price * (1.0 - our_price)
        net_pnl = gross_pnl - fees
        pnl_pct = net_pnl / BET_SIZE_USDC

        out[wallet.lower()].append({
            "ts": float(ts),
            "cid": cid,
            "pnl_usdc": net_pnl,
            "pnl_pct": pnl_pct,
            "won": won,
            "our_entry": our_price,
            "whale_entry": float(price),
        })
    log.info(
        f"  backtester: {n_total:,} total → {n_resolved:,} on resolved "
        f"-{n_oor:,} OOR -{n_too_late:,} too-late → "
        f"{sum(len(v) for v in out.values()):,} labels across {len(out):,} wallets"
    )
    return out


# ── Feature engineering ────────────────────────────────────────────────────────

_CATEGORIES = ["crypto5min", "crypto_other", "politics", "sports",
               "weather", "macro", "other"]


def _classify_category(cid: str, token: str, resolved: dict) -> str:
    """Approximate from market title in resolved_markets if available, else 'other'."""
    rm = resolved.get(cid, {})
    t = (rm.get("question") or "").lower()
    if "up or down" in t or "5-min" in t or "5min" in t:
        return "crypto5min"
    if any(k in t for k in ("bitcoin", "btc", "eth", "solana", "xrp", "crypto")):
        return "crypto_other"
    if any(k in t for k in ("election", "trump", "biden", "president", "vote", "senate")):
        return "politics"
    if any(k in t for k in ("nfl","nba","mlb","nhl","football","basketball","tennis","ufc","boxing")):
        return "sports"
    if any(k in t for k in ("temperature","weather","rain","snow")):
        return "weather"
    if any(k in t for k in ("fed ","rate","cpi","inflation","gdp","unemployment")):
        return "macro"
    return "other"


def _price_bucket(p: float) -> str:
    if p < 0.15:  return "deep_longshot"
    if p < 0.35:  return "longshot"
    if p < 0.65:  return "coin_flip"
    if p < 0.85:  return "favorite"
    return "deep_favorite"


def _detect_coordination_clusters(trades: list[tuple]) -> dict[str, str]:
    """
    DBSCAN-style coordination detection (insider-tracker style).
    Groups wallets that repeatedly trade the same (cid, side) within tight time
    windows. Returns {wallet: cluster_id} — wallets in same cluster_id likely
    Sybil/coordinated. Unclustered wallets get cluster_id="" (clean).

    Heuristic (no sklearn dep — pure python for speed):
    For each (cid, side) pair build sorted timestamp list of wallets. Wallets
    within ±60s of another wallet on same (cid, side) form a co-occurrence
    edge. Wallets with ≥3 co-occurrence edges across ≥2 cids = cluster.
    """
    from collections import defaultdict as _dd
    pair_to_events: dict[tuple, list[tuple]] = _dd(list)  # (cid, side) -> [(ts, wallet)]
    for row in trades:
        ts, wallet, cid, _tok, _p, _sh, _sz, _fe, side, _r, _nr = row
        if not cid or side != "BUY":
            continue
        pair_to_events[(cid, side)].append((float(ts), wallet.lower()))

    co_edges: dict[tuple[str, str], int] = _dd(int)  # (w1, w2) -> count
    co_cids:  dict[tuple[str, str], set] = _dd(set)
    for (cid, side), events in pair_to_events.items():
        events.sort()
        for i, (t1, w1) in enumerate(events):
            # walk forward window
            for t2, w2 in events[i+1:]:
                if t2 - t1 > 60:   # 60s coordination window
                    break
                if w1 == w2:
                    continue
                key = tuple(sorted((w1, w2)))
                co_edges[key] += 1
                co_cids[key].add(cid)

    # Build clusters via union-find
    parent: dict[str, str] = {}
    def find(w):
        while parent.get(w, w) != w:
            parent[w] = parent.get(parent.get(w, w), parent.get(w, w))
            w = parent[w]
        return w
    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[ra] = rb

    suspicious_pairs = 0
    for key, count in co_edges.items():
        cids_n = len(co_cids[key])
        if count >= 3 and cids_n >= 2:
            w1, w2 = key
            parent.setdefault(w1, w1)
            parent.setdefault(w2, w2)
            union(w1, w2)
            suspicious_pairs += 1

    # Map to cluster ids
    cluster_of: dict[str, str] = {}
    for w in parent:
        cluster_of[w] = find(w)
    log.info(f"  coord-clusters: {suspicious_pairs} edges → {len(set(cluster_of.values()))} clusters across {len(cluster_of)} wallets")
    return cluster_of


def compute_features(
    trades: list[tuple],
    resolved: dict[str, dict],
) -> tuple[dict[str, dict], list[str]]:
    """
    Compute per-wallet feature dict. Returns (features_by_wallet, feature_names).
    """
    by_wallet: dict[str, list[tuple]] = defaultdict(list)
    for row in trades:
        by_wallet[row[1].lower()].append(row)

    # Coordination clusters (Sybil/copy-cat detection — insider-tracker style)
    coord_clusters = _detect_coordination_clusters(trades)
    # Cluster sizes for flagging
    cluster_sizes: dict[str, int] = defaultdict(int)
    for w, c in coord_clusters.items():
        cluster_sizes[c] += 1

    feats: dict[str, dict] = {}
    for wallet, rows in by_wallet.items():
        if len(rows) < MIN_TRADES_FEATURE:
            continue
        buys  = [r for r in rows if r[8] == "BUY"]
        sells = [r for r in rows if r[8] == "SELL"]
        sizes = [float(r[6]) for r in rows if r[6]]
        prices = [float(r[4]) for r in buys if r[4]]
        cids = set(r[2] for r in rows if r[2])
        cats = Counter(_classify_category(r[2], r[3], resolved) for r in rows)
        buckets = Counter(_price_bucket(float(r[4])) for r in buys if r[4])
        ts_list = sorted(float(r[0]) for r in rows)
        span_h = (ts_list[-1] - ts_list[0]) / 3600.0 if len(ts_list) > 1 else 0.0
        maker_count = sum(1 for r in rows if r[9] == "maker")

        # Activity: trades within ACTIVE_WINDOW_HOURS
        _active_cutoff = time.time() - ACTIVE_WINDOW_HOURS * 3600
        recent_trades_active = sum(1 for t in ts_list if t >= _active_cutoff)
        last_trade_age_h = (time.time() - ts_list[-1]) / 3600.0 if ts_list else 9999.0

        # ── Wallet's OWN realized PnL + WR from chain history ────────────────
        # Compute by walking each BUY: if market resolved AND winning_token = bought token → win
        # Win = position pays out 1.0 per share; Loss = pays 0.
        # own_realized_pnl = sum((1 if won else 0) × shares × $1 − cost) for resolved BUYs
        own_pnl_usdc = 0.0
        own_wins = 0
        own_losses = 0
        own_invested = 0.0
        # Edge decay: split resolutions into recent 7d vs older buckets.
        _decay_cutoff = time.time() - 7 * 86400
        _recent_w = _recent_l = 0
        _older_w  = _older_l  = 0
        for r in buys:
            cid = r[2]; token = r[3]; price = r[4]; shares = r[5] or 0; size = r[6] or 0
            rm = resolved.get(cid)
            if not rm:
                continue
            wt = str(rm.get("winning_token") or "")
            if not wt:
                continue
            won = (str(token) == wt)
            own_invested += float(size)
            if won:
                payout = float(shares) * 1.0
                own_pnl_usdc += (payout - float(size))
                own_wins += 1
            else:
                own_pnl_usdc -= float(size)
                own_losses += 1
            # Decay bucket
            _rts = float(rm.get("resolved_at") or 0)
            if _rts >= _decay_cutoff:
                if won: _recent_w += 1
                else:   _recent_l += 1
            else:
                if won: _older_w += 1
                else:   _older_l += 1
        own_n = own_wins + own_losses
        own_wr = own_wins / max(own_n, 1) if own_n else 0.0
        own_roi = own_pnl_usdc / max(own_invested, 1) if own_invested else 0.0
        _recent_wr = _recent_w / max(_recent_w + _recent_l, 1) if (_recent_w + _recent_l) else own_wr
        _older_wr  = _older_w  / max(_older_w  + _older_l,  1) if (_older_w  + _older_l)  else own_wr

        # Pre-resolution exit %: SELL before resolved_at
        pre_res = 0
        for r in sells:
            rm = resolved.get(r[2])
            if rm and float(r[0]) < float(rm.get("resolved_at") or 0):
                pre_res += 1

        # Cadence variability
        if len(ts_list) > 2:
            gaps = np.diff(ts_list)
            cad_cv = float(np.std(gaps) / (np.mean(gaps) + 1e-9))
        else:
            cad_cv = 0.0

        # ── MM-signature features ──────────────────────────────────────────────
        # MMs hedge: buy YES + buy NO on same market (spread bet).
        # Group trades by (cid, side); count cids where wallet bought BOTH tokens.
        buys_by_cid: dict[str, set] = defaultdict(set)
        for r in buys:
            if r[2]:
                buys_by_cid[r[2]].add(r[3])  # token_id per cid
        # spread_bet_cids: cid where wallet bought >=2 distinct tokens (YES+NO)
        spread_bet_n = sum(1 for tks in buys_by_cid.values() if len(tks) >= 2)
        spread_bet_pct = spread_bet_n / max(len(buys_by_cid), 1)

        # MM hedge-timing: SELL within 60s of corresponding BUY → immediate hedge
        hedge_quick = 0
        buys_indexed = [(float(r[0]), r[3]) for r in buys]  # (ts, token)
        for sr in sells:
            for bts, btok in buys_indexed:
                if btok == sr[3] and 0 < (float(sr[0]) - bts) < 60:
                    hedge_quick += 1
                    break
        hedge_quick_pct = hedge_quick / max(len(sells), 1)

        # ── Copyability / Hold-time features ───────────────────────────
        # For each (token) the wallet bought, find first SELL after first BUY.
        # Wallet's median hold seconds reveals copyable vs scalper behavior.
        hold_durations = []
        buys_by_tok: dict[str, list[float]] = defaultdict(list)
        sells_by_tok: dict[str, list[float]] = defaultdict(list)
        for r in buys:
            if r[3]:
                buys_by_tok[r[3]].append(float(r[0]))
        for r in sells:
            if r[3]:
                sells_by_tok[r[3]].append(float(r[0]))
        for tok, b_list in buys_by_tok.items():
            b_list.sort()
            s_list = sorted(sells_by_tok.get(tok, []))
            si = 0
            for bts in b_list:
                while si < len(s_list) and s_list[si] <= bts:
                    si += 1
                if si < len(s_list):
                    hold_durations.append(s_list[si] - bts)
                    si += 1
        if hold_durations:
            hold_durations.sort()
            median_hold_s = hold_durations[len(hold_durations)//2]
            mean_hold_s   = sum(hold_durations) / len(hold_durations)
        else:
            # No SELL events at all — wallet only buys and holds to resolution
            # Same behaviour as us → copyable. Mark with sentinel HOLD_INF.
            median_hold_s = 999999.0
            mean_hold_s   = 999999.0
        # Scalper flag — <SCALPER_MAX_HOLD_S (default 600s = 10min)
        _scalper_thresh = float(os.getenv("SCALPER_MAX_HOLD_S", "600"))
        scalper_flag = 1.0 if (median_hold_s < _scalper_thresh and len(hold_durations) >= 3) else 0.0
        round_trip_count = len(hold_durations)

        # Buy/sell balance: pure MMs hover ~0.5; directional traders >0.7 buys
        # imbalance = |0.5 - buy_ratio|; MM has low imbalance
        buy_sell_imbalance = abs(0.5 - len(buys) / max(len(rows), 1))

        f = {
            "trade_count":         len(rows),
            "buy_count":           len(buys),
            "sell_count":          len(sells),
            "buy_ratio":           len(buys) / max(len(rows), 1),
            "maker_ratio":         maker_count / max(len(rows), 1),
            "unique_markets":      len(cids),
            "size_mean":           float(np.mean(sizes)) if sizes else 0.0,
            "size_std":            float(np.std(sizes)) if sizes else 0.0,
            "size_cv":             float(np.std(sizes) / (np.mean(sizes)+1e-9)) if sizes else 0.0,
            "avg_entry_price":     float(np.mean(prices)) if prices else 0.0,
            "std_entry_price":     float(np.std(prices)) if prices else 0.0,
            "active_hours":        span_h,
            "trades_per_hour":     len(rows) / max(span_h, 0.5),
            "pre_res_exit_pct":    pre_res / max(len(sells), 1),
            "cadence_cv":          cad_cv,
            "deep_longshot_pct":   buckets.get("deep_longshot", 0) / max(len(buys), 1),
            "longshot_pct":        buckets.get("longshot", 0) / max(len(buys), 1),
            "coin_flip_pct":       buckets.get("coin_flip", 0) / max(len(buys), 1),
            "favorite_pct":        buckets.get("favorite", 0) / max(len(buys), 1),
            "deep_favorite_pct":   buckets.get("deep_favorite", 0) / max(len(buys), 1),
            "cat_crypto5min_pct":  cats.get("crypto5min", 0) / max(len(rows), 1),
            "cat_crypto_other_pct":cats.get("crypto_other", 0) / max(len(rows), 1),
            "cat_politics_pct":    cats.get("politics", 0) / max(len(rows), 1),
            "cat_sports_pct":      cats.get("sports", 0) / max(len(rows), 1),
            "cat_weather_pct":     cats.get("weather", 0) / max(len(rows), 1),
            "cat_other_pct":       cats.get("other", 0) / max(len(rows), 1),
            "category_diversity":  len([c for c in cats.values() if c > 0]) / 7.0,
            # MM-signature features
            "spread_bet_pct":      spread_bet_pct,
            "hedge_quick_pct":     hedge_quick_pct,
            "buy_sell_imbalance":  buy_sell_imbalance,
            # MM flag (boolean as 0/1) — combination of signatures.
            # A market MAKER provides two-sided liquidity / hedges. maker_ratio
            # alone measures ORDER TYPE (posts limit vs crosses spread), NOT
            # market-making: a one-sided directional trader using limit orders is
            # maker_ratio≈1.0 but is a copyable trader, not an MM. So high
            # maker_ratio only counts as MM when it COMBINES with two-sidedness
            # (low buy/sell imbalance). Genuine MMs still caught by spread_bet /
            # hedge_quick / balanced-active below.
            "mm_flag": float(
                spread_bet_pct >= 0.20            # bought both sides on >=20% markets
                or hedge_quick_pct >= 0.30        # >=30% sells are <60s after buy
                or (buy_sell_imbalance < 0.15 and len(rows) >= 30)  # balanced + active
                or ((maker_count / max(len(rows),1)) >= 0.60        # heavy maker AND
                    and buy_sell_imbalance < 0.25)                  # two-sided → real MM
            ),
            # Fresh-wallet / insider-tracker signal: low lifetime trades + large sizes
            # (heuristic — true lifetime would need chain history). Within our window,
            # wallets with very few trades but high avg stake are insider-suspect.
            "fresh_wallet_flag": float(
                len(rows) < 20
                and (float(np.mean(sizes)) if sizes else 0) >= 50.0
            ),
            # Coordination cluster (DBSCAN-style)
            "coord_cluster_size": int(cluster_sizes.get(coord_clusters.get(wallet, ""), 0)),
            "coord_sybil_flag": float(cluster_sizes.get(coord_clusters.get(wallet, ""), 0) >= 3),
            # Activity (active/stale wallet filter)
            "recent_trades_active":  recent_trades_active,
            "last_trade_age_h":      last_trade_age_h,
            "active_flag": float(recent_trades_active >= ACTIVE_MIN_TRADES),
            # Wallet's OWN realized PnL/WR from chain (NEW — proves they're winners)
            "own_realized_pnl_usdc": float(own_pnl_usdc),
            "own_win_rate":          float(own_wr),
            "own_n_resolved":        int(own_n),
            "own_roi":               float(own_roi),
            "own_profitable_flag": float(own_pnl_usdc > 0 and own_n >= 5),
            # Edge decay — recent 7d WR vs older. Flag if dropping.
            "wr_recent_7d":   float(_recent_wr),
            "wr_older":       float(_older_wr),
            "edge_decay":     float(_older_wr - _recent_wr),  # >0 = decaying
            "edge_decay_flag": float((_older_wr - _recent_wr) > 0.20 and own_n >= 5),
            # Copyability / hold-time signals (NEW)
            "median_hold_seconds": float(median_hold_s),
            "mean_hold_seconds":   float(mean_hold_s),
            "round_trip_count":    int(round_trip_count),
            "scalper_flag":        float(scalper_flag),
            # Copyable: buyhold (no round-trips OR median > scalper threshold)
            "copyable_flag":       float(scalper_flag < 1.0),
        }
        feats[wallet] = f

    feat_names = list(next(iter(feats.values())).keys()) if feats else []
    return feats, feat_names


# ── GBT trainer ────────────────────────────────────────────────────────────────

def train_gbt(
    features: dict[str, dict],
    labels_by_wallet: dict[str, list[dict]],
    real_copy_outcomes: dict[str, list[float]],
    feat_names: list[str],
):
    """
    Train XGBoost regressor: features → mean copy_pnl_pct.
    Real copy outcomes (from events.db) get 3× sample weight as ground truth.
    """
    import xgboost as xgb

    X, y, w = [], [], []
    n_real = 0
    for wallet, fdict in features.items():
        backtest_pnls = [lab["pnl_pct"] for lab in labels_by_wallet.get(wallet, [])]
        real_pnls_usdc = real_copy_outcomes.get(wallet, [])
        # Combine: real outcomes converted to pct (assume $1.20 base)
        real_pnls = [p / BET_SIZE_USDC for p in real_pnls_usdc]
        all_pnls = backtest_pnls + real_pnls
        if len(all_pnls) < MIN_LABELS_PER_WALLET:
            continue
        target = float(np.mean(all_pnls))
        # Weight real outcomes 3x heavier than backtest
        wt = 1.0 + 2.0 * (len(real_pnls) / max(len(all_pnls), 1))
        if real_pnls:
            n_real += 1
        X.append([fdict[k] for k in feat_names])
        y.append(target)
        w.append(wt)

    if len(X) < 20:
        log.warning(f"  GBT: not enough labeled wallets ({len(X)}) — keeping previous model")
        return None

    X = np.array(X, dtype=np.float32)
    y = np.array(y, dtype=np.float32)
    w = np.array(w, dtype=np.float32)

    model = xgb.XGBRegressor(
        n_estimators=300,
        max_depth=4,
        learning_rate=0.05,
        subsample=0.8,
        colsample_bytree=0.8,
        reg_alpha=0.1,
        reg_lambda=1.0,
        objective="reg:squarederror",
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X, y, sample_weight=w)

    # Importance
    imp = sorted(zip(feat_names, model.feature_importances_),
                 key=lambda x: -x[1])[:8]
    log.info(f"  GBT trained on {len(X)} wallets ({n_real} with real-copy data)")
    log.info(f"  Top features: {', '.join(f'{n}={i:.3f}' for n,i in imp)}")
    return model


def score_wallets(
    model,
    features: dict[str, dict],
    feat_names: list[str],
) -> dict[str, float]:
    """Returns {wallet: predicted_copy_pnl_pct}."""
    if model is None:
        return {}
    wallets = list(features.keys())
    X = np.array([[features[w][k] for k in feat_names] for w in wallets],
                 dtype=np.float32)
    preds = model.predict(X)
    return {w: float(p) for w, p in zip(wallets, preds)}


# ── Clustering (archetypes) ───────────────────────────────────────────────────

def cluster_archetypes(
    features: dict[str, dict],
    feat_names: list[str],
    labels_by_wallet: dict[str, list[dict]],
) -> tuple[dict[str, int], dict[int, float], dict[int, str]]:
    """
    K-Means cluster wallets into archetypes.
    Returns:
        archetype_by_wallet: {wallet: cluster_id}
        archetype_weight: {cluster_id: weight (0.2-1.5)} based on backtest P&L
        archetype_label: {cluster_id: short_name}
    """
    from sklearn.cluster import KMeans
    from sklearn.preprocessing import StandardScaler

    wallets = list(features.keys())
    if len(wallets) < ARCHETYPE_K * 2:
        return {w: 0 for w in wallets}, {0: 1.0}, {0: "default"}

    X = np.array([[features[w][k] for k in feat_names] for w in wallets],
                 dtype=np.float32)
    Xs = StandardScaler().fit_transform(X)

    km = KMeans(n_clusters=ARCHETYPE_K, n_init=10, random_state=42)
    labels = km.fit_predict(Xs)
    arch_by_w = {w: int(c) for w, c in zip(wallets, labels)}

    # Per-cluster mean copy_pnl_pct
    cluster_pnls: dict[int, list[float]] = defaultdict(list)
    for w, c in arch_by_w.items():
        for lab in labels_by_wallet.get(w, []):
            cluster_pnls[c].append(lab["pnl_pct"])

    weights: dict[int, float] = {}
    for c in range(ARCHETYPE_K):
        pnls = cluster_pnls.get(c, [])
        if not pnls:
            weights[c] = 1.0
            continue
        mean_pnl = float(np.mean(pnls))
        # Map mean_pnl ∈ [-0.5, +0.5] → weight ∈ [0.2, 1.5]
        weights[c] = max(0.2, min(1.5, 1.0 + 1.5 * mean_pnl))

    # Auto-label clusters using dominant features
    arch_labels: dict[int, str] = {}
    centers = km.cluster_centers_
    for c in range(ARCHETYPE_K):
        # Find feature with highest center value (standardized)
        top_idx = int(np.argmax(np.abs(centers[c])))
        top_feat = feat_names[top_idx]
        sign = "+" if centers[c][top_idx] > 0 else "-"
        arch_labels[c] = f"c{c}_{sign}{top_feat[:14]}"

    log.info(f"  Clustering: {ARCHETYPE_K} archetypes, weights="
             f"{ {c: f'{w:.2f}' for c,w in weights.items()} }")
    return arch_by_w, weights, arch_labels


# ── Anomaly detection ─────────────────────────────────────────────────────────

def detect_anomalies(
    features: dict[str, dict],
    feat_names: list[str],
) -> dict[str, float]:
    """Isolation Forest. Returns {wallet: anomaly_score ∈ [0, 1]}.
    1.0 = highly anomalous."""
    from sklearn.ensemble import IsolationForest

    wallets = list(features.keys())
    if len(wallets) < 20:
        return {w: 0.0 for w in wallets}
    X = np.array([[features[w][k] for k in feat_names] for w in wallets],
                 dtype=np.float32)
    iso = IsolationForest(contamination=0.05, random_state=42, n_jobs=-1)
    iso.fit(X)
    raw_scores = -iso.score_samples(X)  # higher = more anomalous
    # Normalize to [0, 1]
    smin, smax = float(raw_scores.min()), float(raw_scores.max())
    if smax - smin < 1e-9:
        return {w: 0.0 for w in wallets}
    norm = (raw_scores - smin) / (smax - smin)
    return {w: float(s) for w, s in zip(wallets, norm)}


# ── Final assembly ────────────────────────────────────────────────────────────

def assemble_leaderboard(
    features: dict[str, dict],
    predictions: dict[str, float],
    archetypes: dict[str, int],
    arch_weights: dict[int, float],
    arch_labels: dict[int, str],
    anomalies: dict[str, float],
    labels_by_wallet: dict[str, list[dict]],
    real_copy_outcomes: dict[str, list[float]],
) -> list[dict]:
    """Build ranked leaderboard."""
    rows = []
    for w, pred in predictions.items():
        a = archetypes.get(w, 0)
        a_wt = arch_weights.get(a, 1.0)
        anom = anomalies.get(w, 0.0)
        backtest_pnls = [lab["pnl_pct"] for lab in labels_by_wallet.get(w, [])]
        backtest_wins = sum(1 for lab in labels_by_wallet.get(w, []) if lab["won"])
        n_back = len(backtest_pnls)
        real_pnls = real_copy_outcomes.get(w, [])
        # Final score = predicted_pnl_pct × archetype_weight × (1 - anomaly)
        # Fresh-wallet insider boost (×1.25) when flagged (insider-tracker style)
        fresh_boost = 1.25 if features.get(w, {}).get("fresh_wallet_flag", 0) >= 1.0 else 1.0
        final_score = pred * a_wt * (1.0 - 0.5 * anom) * fresh_boost
        rows.append({
            "addr":              w,
            "name":              w[:12],
            "ml_score":          round(final_score, 5),
            "predicted_pnl_pct": round(pred, 5),
            "archetype":         a,
            "archetype_label":   arch_labels.get(a, "?"),
            "archetype_weight":  round(a_wt, 3),
            "anomaly_score":     round(anom, 3),
            "backtest_n":        n_back,
            "backtest_pnl_pct":  round(float(np.mean(backtest_pnls)), 5) if backtest_pnls else 0.0,
            "backtest_wr":       round(backtest_wins / max(n_back, 1), 3),
            "real_copies":       len(real_pnls),
            "real_pnl_usdc":     round(sum(real_pnls), 4),
            "trade_count":       features[w]["trade_count"],
            "unique_markets":    features[w]["unique_markets"],
            "buy_ratio":         round(features[w]["buy_ratio"], 3),
            # Compat fields for main agent
            "sd_score":          max(0.0, min(1.0, 0.5 + final_score)),  # remap to [0,1]
            "wins":              backtest_wins,
            "losses":            n_back - backtest_wins,
            "win_rate":          round(backtest_wins / max(n_back, 1), 3),
            "wilson_score":      max(0.0, min(1.0, 0.5 + final_score)),
            "leaderboard_score": round(final_score, 5),
            "disqualified":      False,
        })
    rows.sort(key=lambda r: -r["ml_score"])
    return rows


# ── Main loop ─────────────────────────────────────────────────────────────────

def run_cycle():
    t0 = time.time()
    log.info("=" * 60)
    log.info(f"ML scorer cycle start  (lookback={LOOKBACK_HOURS}h)")

    resolved = _load_resolved_markets()
    log.info(f"  resolved_markets: {len(resolved):,}")

    trades = _load_trades_window(LOOKBACK_HOURS)
    log.info(f"  trades loaded: {len(trades):,}")

    if len(trades) < 1000:
        log.warning("  too few trades — skipping cycle")
        return

    # Backtester for labels (over recent LABEL_LOOKBACK_HOURS)
    label_cutoff = time.time() - LABEL_LOOKBACK_HOURS * 3600
    label_trades = [t for t in trades if t[0] >= label_cutoff]
    labels_by_wallet = backtest_copy_pnl(label_trades, resolved)

    real_outcomes = _load_real_copy_outcomes()
    n_real_wallets = len(real_outcomes)
    n_real_copies = sum(len(v) for v in real_outcomes.values())
    log.info(f"  real copy outcomes: {n_real_copies} copies across {n_real_wallets} wallets")

    # Features (over full LOOKBACK_HOURS window)
    features, feat_names = compute_features(trades, resolved)
    log.info(f"  features computed for {len(features):,} wallets ({len(feat_names)} features)")

    # Train + score
    model = train_gbt(features, labels_by_wallet, real_outcomes, feat_names)
    if model is None:
        # FALLBACK: backtester can't label enough wallets (resolution-capture
        # gap → too few traded-AND-resolved markets to train GBT). Don't abort
        # the whole cycle — proven wallets are still identifiable from their OWN
        # on-chain realized PnL (own_roi/own_realized_pnl), which the pre_filter
        # Path A uses directly. Rank by own_roi so assemble/quotas still work.
        log.warning("  no GBT model (insufficient labels) — falling back to "
                    "own-PnL ranking (Path A: proven on-chain wallets)")
        predictions = {
            addr: float(f.get("own_roi", 0.0))
            for addr, f in features.items()
            if int(f.get("own_n_resolved", 0)) >= 1
        }
        log.info(f"  own-PnL fallback: {len(predictions)} wallets with resolved history")
    else:
        try:
            with open(_MODEL_FILE, "wb") as f:
                pickle.dump({"model": model, "feat_names": feat_names,
                             "trained_at": time.time()}, f)
        except Exception as e:
            log.warning(f"  model save failed: {e}")
        predictions = score_wallets(model, features, feat_names)

    # Cluster archetypes
    archetypes, arch_weights, arch_labels = cluster_archetypes(
        features, feat_names, labels_by_wallet
    )

    # Anomaly detection
    anomalies = detect_anomalies(features, feat_names)

    # Assemble
    leaderboard = assemble_leaderboard(
        features, predictions, archetypes, arch_weights, arch_labels,
        anomalies, labels_by_wallet, real_outcomes,
    )

    # Filter: must have ≥3 backtest labels OR ≥1 real copy
    # Filter 1: enough labels OR real copy history
    # PROFITABLE-WALLET filter: only include wallets PROVEN profitable in backtest.
    # User goal: "copy profitable high-quality wallets".
    # Require: ≥10 backtest samples AND backtest_wr > 50% AND backtest_pnl_pct > +5%
    #       OR (≥3 real copies with real_pnl > 0)
    MIN_BT_N        = int(os.getenv("ML_PROFIT_MIN_BACKTEST_N", "10"))
    MIN_BT_WR       = float(os.getenv("ML_PROFIT_MIN_BACKTEST_WR", "0.50"))
    MIN_BT_PNL_PCT  = float(os.getenv("ML_PROFIT_MIN_PNL_PCT", "0.05"))
    # Annotate each row with own-wallet PnL stats (NEW — from chain data, proves wallet is a winner)
    for r in leaderboard:
        f = features.get(r["addr"], {})
        r["own_realized_pnl_usdc"] = round(f.get("own_realized_pnl_usdc", 0), 2)
        r["own_win_rate"]          = round(f.get("own_win_rate", 0), 3)
        r["own_n_resolved"]        = int(f.get("own_n_resolved", 0))
        r["own_roi"]               = round(f.get("own_roi", 0), 3)
        r["own_profitable_flag"]   = f.get("own_profitable_flag", 0)

    MIN_OWN_PNL    = float(os.getenv("ML_PROFIT_MIN_OWN_PNL", "5.0"))    # wallet must have made ≥$5 on chain
    MIN_OWN_WR     = float(os.getenv("ML_PROFIT_MIN_OWN_WR",  "0.55"))   # ≥55% own WR
    MIN_OWN_N      = int(os.getenv("ML_PROFIT_MIN_OWN_N",    "5"))      # ≥5 resolved positions

    pre_filtered = [
        r for r in leaderboard
        if (
            # Path A: proven profitable on chain (own PnL > 0, decent WR)
            (r["own_n_resolved"] >= MIN_OWN_N
             and r["own_win_rate"] > MIN_OWN_WR
             and r["own_realized_pnl_usdc"] > MIN_OWN_PNL)
            or
            # Path B: backtest-validated copyable edge
            (r["backtest_n"] >= MIN_BT_N
             and r["backtest_wr"] > MIN_BT_WR
             and r["backtest_pnl_pct"] > MIN_BT_PNL_PCT)
            or
            # Path C: real copy evidence (we won copying them)
            (r["real_copies"] >= 3 and r["real_pnl_usdc"] > 0)
        )
    ]

    # Filter 2: drop Market Maker + Sybil-coordinated + inactive wallets.
    skip_mm     = os.getenv("ML_SKIP_MM", "1") == "1"
    skip_sybil  = os.getenv("ML_SKIP_SYBIL", "1") == "1"
    skip_stale  = os.getenv("ML_SKIP_STALE", "1") == "1"
    skip_scalper = os.getenv("ML_SKIP_SCALPER", "1") == "1"
    skip_decay   = os.getenv("ML_SKIP_EDGE_DECAY", "1") == "1"
    n_mm_dropped = n_sybil_dropped = n_stale_dropped = n_banned_dropped = n_scalper_dropped = n_decay_dropped = 0
    # Load banned wallets from analyzer + manual blacklists
    _banned = set()
    for _bl in ("analyzer_blacklists.json", "manual_blacklists.json"):
        try:
            with open(_DATA_DIR / _bl) as _f:
                _data = json.load(_f)
                for w in (_data.get("wallets") or []):
                    _banned.add(w.lower())
        except Exception:
            pass
    new_filtered = []
    for r in pre_filtered:
        addr = r["addr"]
        f = features.get(addr, {})
        # Drop wallets we already banned (lost copies)
        if addr.lower() in _banned:
            n_banned_dropped += 1
            continue
        # MM filter
        if skip_mm and f.get("mm_flag", 0) >= 1.0:
            n_mm_dropped += 1
            if os.getenv("ML_MM_DIAG"):
                _sb = f.get("spread_bet_pct", 0); _hq = f.get("hedge_quick_pct", 0)
                _bi = f.get("buy_sell_imbalance", 1); _mr = f.get("maker_ratio", 0)
                _tc = f.get("trade_count", 0)
                _reasons = []
                if _sb >= 0.20: _reasons.append(f"spread_bet={_sb:.2f}")
                if _hq >= 0.30: _reasons.append(f"hedge_quick={_hq:.2f}")
                if _bi < 0.15 and _tc >= 30: _reasons.append(f"balanced(imbal={_bi:.2f},n={_tc})")
                if _mr >= 0.60: _reasons.append(f"maker_ratio={_mr:.2f}")
                log.info(f"  MM-DROP {addr[:12]} wr={r.get('own_wr')} n_res={r.get('own_n_resolved')} → {','.join(_reasons)}")
            continue
        # Sybil-coordination filter
        if skip_sybil and f.get("coord_sybil_flag", 0) >= 1.0:
            n_sybil_dropped += 1
            continue
        # Activity filter — must have recent trades
        if skip_stale and f.get("active_flag", 0) < 1.0:
            n_stale_dropped += 1
            continue
        # Scalper filter — wallets that exit fast (median hold < SCALPER_MAX_HOLD_S).
        # Their edge is in EXIT timing we cannot mirror at 30s lag.
        if skip_scalper and f.get("scalper_flag", 0) >= 1.0:
            n_scalper_dropped += 1
            continue
        # Edge-decay filter — recent 7d WR dropped >20% vs older. Alpha rotting.
        if skip_decay and f.get("edge_decay_flag", 0) >= 1.0:
            n_decay_dropped += 1
            continue
        # Enrich with intel features
        r["mm_flag"]            = f.get("mm_flag", 0)
        r["spread_bet_pct"]     = round(f.get("spread_bet_pct", 0), 3)
        r["hedge_quick_pct"]    = round(f.get("hedge_quick_pct", 0), 3)
        r["maker_ratio"]        = round(f.get("maker_ratio", 0), 3)
        r["fresh_wallet_flag"]  = f.get("fresh_wallet_flag", 0)
        r["coord_cluster_size"] = f.get("coord_cluster_size", 0)
        r["recent_trades_active"] = f.get("recent_trades_active", 0)
        r["last_trade_age_h"]   = round(f.get("last_trade_age_h", 0), 1)
        r["median_hold_seconds"] = round(f.get("median_hold_seconds", 0), 0)
        r["round_trip_count"]    = int(f.get("round_trip_count", 0))
        r["scalper_flag"]        = f.get("scalper_flag", 0)
        r["copyable_flag"]       = f.get("copyable_flag", 1)
        new_filtered.append(r)
    filtered = new_filtered

    log.info(
        f"  ranked: {len(filtered)} qualifying wallets "
        f"(pre={len(pre_filtered)}, dropped {n_mm_dropped} MM, "
        f"{n_sybil_dropped} Sybil, {n_stale_dropped} stale, "
        f"{n_banned_dropped} banned, {n_scalper_dropped} scalpers, {n_decay_dropped} decaying)"
    )

    # ── Archetype diversification quotas ────────────────────────────────────
    # Prevent leaderboard from being 100% deep_longshot (the trap we hit).
    # Target mix per TOP_N=30:
    #   - 40% diverse mix (any archetype)  ≈ 12 slots
    #   - max 50% from any single archetype ≈ 15 slots max
    quota_pct_per_arch = float(os.getenv("ML_MAX_PCT_PER_ARCHETYPE", "0.50"))
    quota_max_per_arch = max(1, int(TOP_N * quota_pct_per_arch))
    seen_per_arch: dict = {}
    diversified: list = []
    deferred: list = []
    for r in filtered:
        arch = r.get("archetype_label", "?")
        n = seen_per_arch.get(arch, 0)
        if n < quota_max_per_arch:
            diversified.append(r)
            seen_per_arch[arch] = n + 1
        else:
            deferred.append(r)
        if len(diversified) >= TOP_N:
            break
    # Fill remaining slots from deferred (over-quota) only if needed
    while len(diversified) < TOP_N and deferred:
        diversified.append(deferred.pop(0))
    top = diversified[:TOP_N]
    if top:
        arch_dist = {}
        for r in top:
            arch_dist[r.get("archetype_label","?")] = arch_dist.get(r.get("archetype_label","?"),0)+1
        log.info(f"  archetype mix: { {k: arch_dist[k] for k in sorted(arch_dist, key=arch_dist.get, reverse=True)[:5]} }")

    # Write leaderboard (drop-in compat with wilson_leader.json shape).
    # `ranked` = capped top-N for sizing/tier math (main agent consumer).
    # `copyable_pool` = FULL passing set (non-MM, non-Sybil, non-scalper, non-banned,
    # own-PnL or backtest qualified). User directive: "pipeline should have all
    # copyable wallets". Main agent gates further; this pool is the universe.
    output = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "_source": "polymarket_copytrade_ml_scorer",
        "_method": "gbt+kmeans+isoforest+backtest",
        "_stats": {
            "trades_loaded": len(trades),
            "wallets_featured": len(features),
            "wallets_with_labels": len(labels_by_wallet),
            "real_copy_wallets": n_real_wallets,
            "real_copy_count": n_real_copies,
            "qualified": len(filtered),
            "copyable_pool": len(filtered),
            "ranked_n": len(top),
            "cycle_seconds": round(time.time() - t0, 1),
        },
        "leader": top[0] if top else {},
        "leader_method": "ml_score",
        "ranked": top,
        "ranked_by_wilson": top,                # alias for compat
        "copyable_pool": filtered,              # ALL copyable wallets (full set)
    }
    tmp = str(_LEADERBOARD_FILE) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(output, f, indent=2, default=str)
    os.replace(tmp, _LEADERBOARD_FILE)

    # Status file
    try:
        with open(_STATUS_FILE, "w") as f:
            json.dump({**output["_stats"], "generated_at": output["generated_at"],
                       "leader_addr": top[0]["addr"] if top else None,
                       "leader_score": top[0]["ml_score"] if top else None}, f, indent=2)
    except Exception:
        pass

    # ── Advanced ML training: uplift + quantile + wallet embeddings ──────────
    try:
        import polymarket_copytrade_ml_advanced as adv
        # Build training data with proper market-implied baseline + time decay.
        # Baseline = expected PnL of buying at market_price with no edge:
        #   For binary outcome: E[pnl] = market_price * (1 - market_price) - market_price * market_price = 0 (in expectation, no edge)
        #   But realized: (payout - entry) per share = (1 - entry) if win else (-entry)
        #   So expected per-share = market_implied_prob - entry = entry_price - entry_price = 0
        # The PROPER baseline is "buying random uninformed at same entry" = 0 expected.
        # Actual baseline that catches WHALE-edge-decay: y_market = -slippage_cost (cost of entry+exit fees).
        FEE_CTL = 0.005  # 0.5¢ slippage cost = our friction-only baseline
        now_ts = time.time()
        decay_halflife = float(os.getenv("ML_LABEL_DECAY_HALFLIFE_HRS", "72.0")) * 3600
        X_train, y_copy, y_market, sample_w = [], [], [], []
        for wallet, labels in labels_by_wallet.items():
            f = features.get(wallet)
            if not f or len(labels) < 3:
                continue
            for lab in labels:
                X_train.append(f)
                y_copy.append(lab["pnl_pct"])
                y_market.append(-FEE_CTL)  # uninformed baseline = pay slippage, expect 0
                # Time-decay weight: recent labels matter more (exp half-life)
                age = now_ts - float(lab.get("ts", now_ts))
                w = 0.5 ** (age / decay_halflife) if decay_halflife > 0 else 1.0
                sample_w.append(max(0.1, w))
        if len(X_train) >= 50:
            try:
                # NGBoost doesn't support sample_weight cleanly — use unweighted there
                adv._uplift.fit(X_train, y_copy, y_market)
                adv._quant.fit(X_train, y_copy)
            except Exception as _fit_e:
                log.warning(f"  uplift/quant fit err: {_fit_e}")
            adv._uplift.save(adv._UPLIFT_PATH)
            adv._quant.save(adv._QUANTILE_PATH)
        if len(features) >= 50:
            adv._embed.fit(list(features.values()))
            adv._embed.save(adv._EMBED_PATH)
        log.info(f"  ✓ advanced ML: uplift+quantile on {len(X_train)} samples, embed on {len(features)} wallets")
    except Exception as e:
        log.warning(f"  advanced ML training failed: {type(e).__name__}: {e}")

    # ── Write MM blacklist for chain_ingest to skip at ingestion time ────────
    try:
        mm_addrs = sorted(
            w for w, f in features.items()
            if f.get("mm_flag", 0) >= 1.0
        )
        sybil_addrs = sorted(
            w for w, f in features.items()
            if f.get("coord_sybil_flag", 0) >= 1.0
        )
        blacklist = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
            "expires_at":   time.time() + 86400,   # 24h TTL — re-evaluate daily
            "mm_count":     len(mm_addrs),
            "sybil_count":  len(sybil_addrs),
            "mm":           mm_addrs,
            "sybil":        sybil_addrs,
        }
        tmp = str(_MM_BLACKLIST_FILE) + ".tmp"
        with open(tmp, "w") as f:
            json.dump(blacklist, f)
        os.replace(tmp, _MM_BLACKLIST_FILE)
        log.info(f"  📛 MM blacklist: {len(mm_addrs)} MM + {len(sybil_addrs)} Sybil wallets")
    except Exception as e:
        log.warning(f"  blacklist write failed: {e}")

    log.info(f"  cycle done in {time.time()-t0:.1f}s — leaderboard size {len(top)}")
    if top:
        log.info(f"  leader: {top[0]['addr'][:12]} score={top[0]['ml_score']:+.4f} "
                 f"arch={top[0]['archetype_label']} backtest_n={top[0]['backtest_n']} "
                 f"backtest_wr={top[0]['backtest_wr']:.0%}")


# ── Daemon ────────────────────────────────────────────────────────────────────

_stop = threading.Event()

def _sig_handler(*_a):
    _stop.set()
    log.info("Signal received, shutting down")


def main():
    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)
    log.info(f"ML scorer starting  interval={SCORE_INTERVAL_SEC}s  "
             f"lookback={LOOKBACK_HOURS}h  label_lookback={LABEL_LOOKBACK_HOURS}h")
    while not _stop.is_set():
        try:
            run_cycle()
        except Exception as e:
            log.exception(f"Cycle failed: {e}")
        if _stop.wait(SCORE_INTERVAL_SEC):
            break
    log.info("Stopped")


# Fix logging.handlers import (lazy)
import logging.handlers  # noqa: E402

if __name__ == "__main__":
    main()
