#!/usr/bin/env python3
"""
polymarket_copytrade_chain_ingest.py — Chain listener + trade accumulator

Part 1 of the 2-process Wilson discovery architecture:
  • This helper runs permanently — owns the Polygon WS, trade recording,
    resolution tracking, backfill, reconciliation.
  • Writes a binary snapshot (wilson_snapshot.pkl.gz) every 60s containing
    all state the scoring agent needs.
  • The scoring agent (polymarket_copytrade_scorer.py) reads the snapshot, runs
    Wilson scoring, and writes leader.json.

Benefit: scoring agent restarts in ~10-30s (just reads snapshot) instead
of ~2 min (re-parsing 6GB JSONL). This helper never needs restarting
unless chain-ingestion logic changes (rare).

Usage:
  python3 polymarket_copytrade_chain_ingest.py   # foreground
  launchctl kickstart gui/$(id -u)/com.paisal.wilson-chain-ingest  # via launchd
"""

import gc
import gzip
import polymarket_copytrade_fast_json as json  # 3-10x faster json via orjson (stdlib fallback)
import logging
import math
import os
import pickle
import re
import ssl
import sys
import tempfile
import threading
import time
import urllib.request
from collections import defaultdict, OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from pathlib import Path

# Load shared agents env before module-level os.getenv() calls.
try:
    from dotenv import load_dotenv as _load_dotenv
    _load_dotenv(dotenv_path=os.path.expanduser("~/.config/paisal/agents.env"))
except Exception:
    pass

try:
    import orjson
except ImportError:
    orjson = None  # fall back to standard json
import requests
import websocket
from cachetools import TTLCache
from web3 import Web3

# ── Event log (Phase 1: observability only) ──────────────────────────────────
# Mirrors trade and resolution events to a SQLite WAL log for replay/analysis.
# Failure here MUST NEVER affect live ingest — degrades to no-op on any error.
try:
    from polymarket_copytrade_event_log import emit as _evlog_emit  # noqa: E402
except Exception as _evlog_import_err:  # noqa: BLE001
    def _evlog_emit(*_a, **_kw):  # type: ignore[no-redef]
        """No-op fallback when event log unavailable."""
        return None

# ── Logging ──────────────────────────────────────────────────────────────────
os.environ["PYTHONUNBUFFERED"] = "1"
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(line_buffering=True)

from logging.handlers import RotatingFileHandler

# ── JSON helpers (orjson fallback) ────────────────────────────────────────────
def _json_dumps(obj, **kwargs):
    """Dump JSON, preferring orjson if available."""
    if orjson:
        return orjson.dumps(obj, **kwargs)
    return json.dumps(obj, **kwargs).encode() if isinstance(obj, dict) or isinstance(obj, list) else json.dumps(obj, **kwargs)

def _json_loads(s):
    """Load JSON, preferring orjson if available."""
    if orjson:
        return orjson.loads(s)
    if isinstance(s, bytes):
        s = s.decode()
    return json.loads(s)

from polymarket_copytrade_paths import DATA as _SCRIPT_DIR, LOGS as _LOG_DIR  # noqa: E402
_LOG_FILE   = str(_LOG_DIR / "wilson_chain.log")

_file_handler = RotatingFileHandler(_LOG_FILE, maxBytes=2 * 1024 * 1024, backupCount=3)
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
log = logging.getLogger("wilson_chain")

# ── Polygon WebSocket / HTTP endpoints ───────────────────────────────────────
WS_PRIMARY   = "wss://polygon.drpc.org"
WS_FALLBACK  = "wss://polygon-bor-rpc.publicnode.com"
HTTP_PRIMARY  = "https://polygon.drpc.org"
HTTP_FALLBACK = "https://1rpc.io/matic"
HTTP_RPCS = [
    "https://polygon-bor-rpc.publicnode.com",
    "https://polygon.gateway.tenderly.co/public",
    "https://gateway.tenderly.co/public/polygon",
    "https://polygon-pokt.nodies.app",
    "https://polygon.drpc.org",
    "https://1rpc.io/matic",
    "https://rpc.ankr.com/polygon",
]

# RPCs that reliably serve eth_getLogs on CTF contract — nodies.app first (fastest,
# hard-limit 500 blocks/call). Others are kept as fallbacks in case nodies rate-limits.
_BACKFILL_HTTP_RPCS = [
    "https://polygon-pokt.nodies.app",          # 500-block limit but fast + reliable
    "https://rpc.ankr.com/polygon",             # generous limits
    "https://polygon-bor-rpc.publicnode.com",
    "https://polygon.gateway.tenderly.co/public",
    "https://gateway.tenderly.co/public/polygon",
    "https://polygon.drpc.org",
]

# ── Polymarket exchange contracts ────────────────────────────────────────────
# V2 contracts (upgraded 2026-04-28): CTFExchange V2 + NegRiskCTFExchange V2
# Old V1: 0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E / 0xC5d563A36AE78145C45a50134d48A1215220f80a
EXCHANGE_STANDARD = Web3.to_checksum_address("0xE111180000d2663C0091e4f400237545B87B996B")
EXCHANGE_NEG_RISK = Web3.to_checksum_address("0xe2222d279d744050d28e00520010520000310F59")
EXCHANGE_ADDRESSES = [EXCHANGE_STANDARD, EXCHANGE_NEG_RISK]
# Lowercased frozenset for O(1) taker-leg filtering (see _handle_trade_log).
# Exchange-as-taker events are contract settlement legs, not wallet activity —
# recording them double-counted trades and bloated chain_trades.jsonl by ~18%
# (770 MB / day). See agents/audits/FINDINGS.md Finding 1.
EXCHANGE_ADDRESSES_LC = frozenset(a.lower() for a in EXCHANGE_ADDRESSES)

# ── Wallet-strength GBT model (feature_lab.py, 2026-04-16) ────────────────────
# Data-driven strength classifier trained on 24h chain data + 45K wallets.
# Labels: realized_pnl > 0 AND closed_roundtrips >= 3.
# 5-fold CV AUC 0.840 (see agents/audits/FEATURE_IMPORTANCE.md).
# Loaded lazily; disables gracefully if model or sklearn is missing.
_WSM_PATH = _SCRIPT_DIR / "wallet_strength_model.pkl"
_WSM_FEATURES = [
    "trade_count", "buy_count", "sell_count", "buy_sell_ratio",
    "unique_markets", "total_volume_usdc", "total_fees_usdc", "fee_ratio",
    "mean_size_usdc", "std_size_usdc", "cv_size",
    "active_hours", "trades_per_hour",
]
_WSM_CACHE: dict = {"loaded": False, "model": None, "meta": None, "error": None}
# Engine gate: DQ wallets below this GBT score. ~prec@50% threshold from
# in-sample calibration; overridable via env var WALLET_STRENGTH_MIN.
WALLET_STRENGTH_MIN = float(os.getenv("WALLET_STRENGTH_MIN", "0.357"))
# Set to "0" to disable GBT gate (keeps behaviour backward-compatible).
WALLET_STRENGTH_ENABLED = os.getenv("WALLET_STRENGTH_ENABLED", "1") != "0"


def _load_wsm() -> tuple[object | None, dict | None]:
    """Lazy-load the wallet-strength GBT model.

    Returns:
        (model, meta) if loaded successfully, else (None, None). Errors are
        logged once; subsequent calls are cached no-ops.
    """
    if _WSM_CACHE["loaded"]:
        return _WSM_CACHE["model"], _WSM_CACHE["meta"]
    _WSM_CACHE["loaded"] = True
    try:
        import pickle  # local import to avoid unused import if disabled
        with open(_WSM_PATH, "rb") as f:
            payload = pickle.load(f)
        _WSM_CACHE["model"] = payload["model"]
        _WSM_CACHE["meta"] = payload.get("meta", {})
        log.info(
            f"🧠 wallet-strength GBT loaded: {_WSM_PATH.name}  "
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
    """Compute the 13 GBT feature values from a wallet's trade list.

    Must mirror agents/feature_lab.py::featurize() exactly — feature order
    and formula changes there require a coordinated update here.

    Args:
        trades: list of trade dicts (chain_trades.jsonl schema, pre-filtered
                to exclude exchange-as-wallet rows).
    Returns:
        list of 13 floats in _WSM_FEATURES order. Empty list on invalid input.
    """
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
            sz = float(t.get("size_usdc") or 0.0)
            fe = float(t.get("fee_usdc") or 0.0)
        except (TypeError, ValueError):
            continue
        if t.get("side") == "BUY":
            buys += 1
        vol += sz
        fees += fe
        sum_sz += sz
        sum_sz_sq += sz * sz
        cid = t.get("condition_id")
        if cid:
            cids.add(cid)
        ts = t.get("ts")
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
    """Return GBT probability-of-strong for a wallet given its trade list.

    Args:
        trades: full trade list for the wallet (as used elsewhere in score_wallets).
    Returns:
        float in [0,1] if model available and features computable, else None.
    """
    if not WALLET_STRENGTH_ENABLED:
        return None
    model, _meta = _load_wsm()
    if model is None:
        return None
    feats = _wsm_features_from_trades(trades)
    if not feats:
        return None
    try:
        import numpy as _np  # local import; numpy is already a project dep via web3
        X = _np.asarray([feats], dtype=float)
        # Replace non-finite with 0.0 (matches feature_lab training convention)
        X = _np.nan_to_num(X, nan=0.0, posinf=0.0, neginf=0.0)
        return float(model.predict_proba(X)[0, 1])
    except Exception as exc:
        log.warning(f"wallet_strength_score failed: {exc} — skipping gate")
        return None


# ── OrderFilled event ABI ────────────────────────────────────────────────────
ORDER_FILLED_ABI = [{
    "anonymous": False,
    "inputs": [
        # V2 (2026-04-28+): side + tokenId replace V1's makerAssetId/takerAssetId.
        # Added: builder (bytes32), metadata (bytes32).
        {"indexed": True,  "name": "orderHash",         "type": "bytes32"},
        {"indexed": True,  "name": "maker",             "type": "address"},
        {"indexed": True,  "name": "taker",             "type": "address"},
        {"indexed": False, "name": "side",              "type": "uint8"},
        {"indexed": False, "name": "tokenId",           "type": "uint256"},
        {"indexed": False, "name": "makerAmountFilled", "type": "uint256"},
        {"indexed": False, "name": "takerAmountFilled", "type": "uint256"},
        {"indexed": False, "name": "fee",               "type": "uint256"},
        {"indexed": False, "name": "builder",           "type": "bytes32"},
        {"indexed": False, "name": "metadata",          "type": "bytes32"},
    ],
    "name": "OrderFilled",
    "type": "event",
}]

ORDER_FILLED_TOPIC = Web3.to_hex(Web3.keccak(
    # V2 signature: side(uint8) + tokenId replaces makerAssetId/takerAssetId; builder+metadata added
    text="OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)"
))

# ── ConditionalTokens contract (Gnosis CTF on Polygon) ──────────────────────
# Emits ConditionResolution when a market outcome is determined.
# event ConditionResolution(
#     bytes32 indexed conditionId,
#     address indexed oracle,
#     bytes32 indexed questionId,
#     uint256 outcomeSlotCount,
#     uint256[] payoutNumerators    -- [1,0]=outcome0 won, [0,1]=outcome1 won
# )
CTF_CONTRACT = Web3.to_checksum_address("0x4D97DCd97eC945f40cF65F87097ACe5EA0476045")

CONDITION_RESOLUTION_ABI = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True,  "name": "conditionId",       "type": "bytes32"},
        {"indexed": True,  "name": "oracle",             "type": "address"},
        {"indexed": True,  "name": "questionId",         "type": "bytes32"},
        {"indexed": False, "name": "outcomeSlotCount",   "type": "uint256"},
        {"indexed": False, "name": "payoutNumerators",   "type": "uint256[]"},
    ],
    "name": "ConditionResolution",
    "type": "event",
}]

CONDITION_RESOLUTION_TOPIC = Web3.to_hex(Web3.keccak(
    text="ConditionResolution(bytes32,address,bytes32,uint256,uint256[])"
))

# ── ConditionPreparation event (fires when a new market is created) ─────────
# event ConditionPreparation(
#     bytes32 indexed conditionId,
#     address indexed oracle,
#     bytes32 indexed questionId,
#     uint outcomeSlotCount
# )
CONDITION_PREPARATION_ABI = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True,  "name": "conditionId",       "type": "bytes32"},
        {"indexed": True,  "name": "oracle",             "type": "address"},
        {"indexed": True,  "name": "questionId",         "type": "bytes32"},
        {"indexed": False, "name": "outcomeSlotCount",   "type": "uint256"},
    ],
    "name": "ConditionPreparation",
    "type": "event",
}]

CONDITION_PREPARATION_TOPIC = Web3.to_hex(Web3.keccak(
    text="ConditionPreparation(bytes32,address,bytes32,uint256)"
))

# ── CTF position-lifecycle events ────────────────────────────────────────────
# These events cover USDC ↔ YES/NO token motion that does NOT go through the
# CTFExchange (so isn't captured by OrderFilled). Tracking them closes the
# audit gap between Polymarket API and on-chain reality.
#
# PositionSplit fires when a wallet locks collateral (USDC) and mints the full
# outcome set — common for neg-risk "split and sell one side, keep the other".
#
# PositionsMerge fires when a wallet burns a full outcome set and gets its
# collateral back — reverses a split.
#
# PayoutRedemption fires when a wallet redeems a winning position after the
# market resolves — this is the on-chain ground truth for "did they actually
# cash out as a winner?" and is the final word on win/loss classification.

POSITION_SPLIT_ABI = [{
    "anonymous": False,
    "inputs": [
        # Gnosis ConditionalTokens real indexing: stakeholder, parentCollectionId,
        # conditionId are indexed; collateralToken, partition, amount are NOT.
        # (Fixed 2026-04-15 — prior ABI had collateralToken flagged indexed, which
        # caused every decoded conditionId to be the padded USDC address, breaking
        # all split→scoring attribution.)
        {"indexed": True,  "name": "stakeholder",        "type": "address"},
        {"indexed": False, "name": "collateralToken",    "type": "address"},
        {"indexed": True,  "name": "parentCollectionId", "type": "bytes32"},
        {"indexed": True,  "name": "conditionId",        "type": "bytes32"},
        {"indexed": False, "name": "partition",          "type": "uint256[]"},
        {"indexed": False, "name": "amount",             "type": "uint256"},
    ],
    "name": "PositionSplit",
    "type": "event",
}]
POSITION_SPLIT_TOPIC = Web3.to_hex(Web3.keccak(
    text="PositionSplit(address,address,bytes32,bytes32,uint256[],uint256)"
))

POSITIONS_MERGE_ABI = [{
    "anonymous": False,
    "inputs": [
        # Same indexing layout as PositionSplit — collateralToken is NOT indexed.
        {"indexed": True,  "name": "stakeholder",        "type": "address"},
        {"indexed": False, "name": "collateralToken",    "type": "address"},
        {"indexed": True,  "name": "parentCollectionId", "type": "bytes32"},
        {"indexed": True,  "name": "conditionId",        "type": "bytes32"},
        {"indexed": False, "name": "partition",          "type": "uint256[]"},
        {"indexed": False, "name": "amount",             "type": "uint256"},
    ],
    "name": "PositionsMerge",
    "type": "event",
}]
POSITIONS_MERGE_TOPIC = Web3.to_hex(Web3.keccak(
    text="PositionsMerge(address,address,bytes32,bytes32,uint256[],uint256)"
))

PAYOUT_REDEMPTION_ABI = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True,  "name": "redeemer",           "type": "address"},
        {"indexed": True,  "name": "collateralToken",    "type": "address"},
        {"indexed": True,  "name": "parentCollectionId", "type": "bytes32"},
        {"indexed": False, "name": "conditionId",        "type": "bytes32"},
        {"indexed": False, "name": "indexSets",          "type": "uint256[]"},
        {"indexed": False, "name": "payout",             "type": "uint256"},
    ],
    "name": "PayoutRedemption",
    "type": "event",
}]
PAYOUT_REDEMPTION_TOPIC = Web3.to_hex(Web3.keccak(
    text="PayoutRedemption(address,address,bytes32,bytes32,uint256[],uint256)"
))

# ── NegRiskAdapter — issues ERC-1155 outcome tokens for neg-risk markets ─────
# In Polymarket's neg-risk architecture, the ConditionPreparation event's
# `oracle` field equals this address. Outcome token IDs are derived on-chain
# via NegRiskAdapter.getPositionId(bytes32 marketId, bool outcome) → uint256
# where marketId == questionId (the same bytes32 carried in
# ConditionPreparation.topic[3]).
#
# Selector 0x752b5ba5 was extracted from the deployed bytecode dispatcher —
# the adapter does NOT expose getMarketId(bytes32); the cid's questionId IS
# the marketId.
NEG_RISK_ADAPTER = Web3.to_checksum_address("0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296")
NEG_RISK_GET_POSITION_ID_SELECTOR = "752b5ba5"

# Collateral token — lowercase, no 0x, 40-hex chars (for abi-encoding as address)
# V1: USDC.e (bridged) = 0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174
# V2: pUSD (Polymarket USD, 1:1 USDC-backed) = 0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB (proxy)
_USDC_E_HEX = "c011a7e12a19f7b1f670d46f03b03f3342e82dfb"  # pUSD proxy (V2)

# CTF function selectors (computed at import time so we don't pay keccak on every call)
_CTF_GET_COLLECTION_ID_SEL = Web3.keccak(text="getCollectionId(bytes32,bytes32,uint256)").hex()[:8]
_CTF_GET_POSITION_ID_SEL   = Web3.keccak(text="getPositionId(address,bytes32)").hex()[:8]
_CTF_PAYOUT_DENOM_SEL      = Web3.keccak(text="payoutDenominator(bytes32)").hex()[:8]
_CTF_PAYOUT_NUMER_SEL      = Web3.keccak(text="payoutNumerators(bytes32,uint256)").hex()[:8]

# ── curl-based eth_call (mirrors the backfill pattern) ───────────────────────
# Uses subprocess+curl because NordVPN hangs SSL response bodies in a way that
# defeats requests/urllib timeouts. curl is killed at OS level via --max-time.
def _rpc_eth_call(to_addr: str, data_hex: str, rpc_pool: list[str] | None = None) -> str | None:
    """eth_call returning raw hex string (or None on total failure)."""
    import subprocess as _sp
    payload = json.dumps({
        "jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{"to": to_addr, "data": "0x" + data_hex.lstrip("0x")}, "latest"],
    })
    pool = rpc_pool or _BACKFILL_HTTP_RPCS
    for url in pool:
        try:
            proc = _sp.run(
                ["curl", "-s", "--max-time", "6", "--connect-timeout", "3",
                 "-X", "POST", "-H", "Content-Type: application/json",
                 "-d", payload, url],
                capture_output=True, timeout=8,
            )
            if not proc.stdout:
                continue
            resp = json.loads(proc.stdout)
            if "error" in resp:
                continue
            result = resp.get("result")
            if result and result != "0x":
                return result
        except Exception:
            continue
    return None

def _ctf_get_position_id_for(condition_id: str, index_set: int) -> str | None:
    """Standard CTF: derive position (outcome token) id via getCollectionId + getPositionId.
    condition_id: 0x-prefixed or bare 32-byte hex. index_set: 1 = outcome 0, 2 = outcome 1."""
    cid = condition_id[2:] if condition_id.startswith("0x") else condition_id
    cid = cid.lower().zfill(64)
    # getCollectionId(bytes32 parentCollectionId=0, bytes32 conditionId, uint256 indexSet)
    data = _CTF_GET_COLLECTION_ID_SEL + ("0" * 64) + cid + index_set.to_bytes(32, "big").hex()
    coll_id_raw = _rpc_eth_call(CTF_CONTRACT, data)
    if not coll_id_raw:
        return None
    coll_id = coll_id_raw[2:].zfill(64)
    # getPositionId(address collateralToken, bytes32 collectionId)
    data = _CTF_GET_POSITION_ID_SEL + ("0" * 24) + _USDC_E_HEX + coll_id
    pos_raw = _rpc_eth_call(CTF_CONTRACT, data)
    if not pos_raw:
        return None
    return str(int(pos_raw, 16))

def _neg_risk_get_position_id_for(market_id: str, outcome_bool: bool) -> str | None:
    """NegRiskAdapter: derive outcome token id via getPositionId(bytes32 marketId, bool).
    market_id: 0x-prefixed or bare 32-byte hex (== CTF questionId)."""
    mid = market_id[2:] if market_id.startswith("0x") else market_id
    mid = mid.lower().zfill(64)
    b_hex = ("0" * 63) + ("1" if outcome_bool else "0")
    data = NEG_RISK_GET_POSITION_ID_SELECTOR + mid + b_hex
    r = _rpc_eth_call(NEG_RISK_ADAPTER, data)
    if not r:
        return None
    return str(int(r, 16))

def _ctf_payout_denominator(condition_id: str) -> int | None:
    cid = condition_id[2:] if condition_id.startswith("0x") else condition_id
    cid = cid.lower().zfill(64)
    r = _rpc_eth_call(CTF_CONTRACT, _CTF_PAYOUT_DENOM_SEL + cid)
    if r is None:
        return None
    return int(r, 16)

def _ctf_payout_numerator(condition_id: str, outcome_idx: int) -> int | None:
    cid = condition_id[2:] if condition_id.startswith("0x") else condition_id
    cid = cid.lower().zfill(64)
    data = _CTF_PAYOUT_NUMER_SEL + cid + outcome_idx.to_bytes(32, "big").hex()
    r = _rpc_eth_call(CTF_CONTRACT, data)
    if r is None:
        return None
    return int(r, 16)

# ── cid metadata store (persistent) ──────────────────────────────────────────
# cid_metadata[cid_lower] = {"oracle": str, "question_id": str, "slots": int,
#                            "first_seen": float, "is_neg_risk": bool}
# Populated by:
#   • ConditionPreparation live-subscription handler (authoritative)
#   • ConditionResolution handler (carries the same fields — a backup source)
#   • Backfill script (eth_getLogs by cid topic when we see a cid with no metadata)
# Load at startup, save on write. Small file — one entry per cid we've seen.
_CID_META_FILE = _SCRIPT_DIR / "cid_metadata.json"
cid_metadata: dict[str, dict] = {}
_cid_meta_dirty = False
_cid_meta_lock  = threading.Lock()

def _load_cid_metadata():
    global cid_metadata
    try:
        if _CID_META_FILE.exists():
            cid_metadata = json.loads(_CID_META_FILE.read_text()) or {}
            log.info(f"  📇 loaded cid_metadata: {len(cid_metadata)} cids")
    except Exception as e:
        log.warning(f"  cid_metadata load failed: {e}")
        cid_metadata = {}

def _save_cid_metadata():
    global _cid_meta_dirty
    tmp_path = None
    try:
        with _cid_meta_lock:
            data = json.dumps(cid_metadata)
            # mkstemp: unique tmp name prevents race if two ingest processes restart
            # simultaneously. fd kept open until write completes, then os.replace
            # (atomic on same filesystem).
            fd, tmp_path = tempfile.mkstemp(
                dir=_CID_META_FILE.parent, suffix=".json.tmp", prefix="cid_meta_"
            )
            try:
                with os.fdopen(fd, "w") as f:
                    f.write(data)
                os.replace(tmp_path, _CID_META_FILE)
                tmp_path = None  # replaced — don't clean up
            except Exception:
                if tmp_path:
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass
                raise
            _cid_meta_dirty = False
    except Exception as e:
        log.warning(f"  cid_metadata save failed: {e}")

def _put_cid_metadata(cid: str, oracle: str, question_id: str, slots: int):
    """Upsert cid metadata. Idempotent — won't overwrite existing."""
    global _cid_meta_dirty
    k = cid.lower()
    oracle_lc = oracle.lower()
    if k in cid_metadata and cid_metadata[k].get("oracle", "").lower() == oracle_lc:
        return  # already have it
    cid_metadata[k] = {
        "oracle":      oracle,
        "question_id": question_id,
        "slots":       int(slots),
        "is_neg_risk": oracle_lc == NEG_RISK_ADAPTER.lower(),
        "first_seen":  cid_metadata.get(k, {}).get("first_seen") or time.time(),
    }
    _cid_meta_dirty = True

def _lookup_condition_preparation_onchain(cid: str, blocks_back: int = 10_000_000) -> dict | None:
    """Backfill: find the ConditionPreparation log for a given cid by topic filter.
    cid is topic[1]. Returns {"oracle", "question_id", "slots"} or None."""
    import subprocess as _sp
    cid_topic = "0x" + (cid[2:] if cid.startswith("0x") else cid).lower().zfill(64)
    # Get current block
    current = None
    for rpc in _BACKFILL_HTTP_RPCS:
        try:
            proc = _sp.run(
                ["curl", "-s", "--max-time", "6", "-X", "POST", "-H", "Content-Type: application/json",
                 "-d", '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}', rpc],
                capture_output=True, timeout=8)
            current = int(json.loads(proc.stdout)["result"], 16)
            break
        except Exception:
            continue
    if not current:
        return None
    from_block = max(0, current - blocks_back)
    payload = json.dumps({
        "jsonrpc": "2.0", "id": 1, "method": "eth_getLogs",
        "params": [{
            "address": CTF_CONTRACT,
            "topics":  [CONDITION_PREPARATION_TOPIC, cid_topic],
            "fromBlock": hex(from_block),
            "toBlock":   "latest",
        }],
    })
    for rpc in _BACKFILL_HTTP_RPCS:
        try:
            proc = _sp.run(
                ["curl", "-s", "--max-time", "12", "--connect-timeout", "4",
                 "-X", "POST", "-H", "Content-Type: application/json",
                 "-d", payload, rpc],
                capture_output=True, timeout=15)
            if not proc.stdout:
                continue
            resp = json.loads(proc.stdout)
            logs = resp.get("result") or []
            if not logs:
                continue
            lg = logs[0]
            topics = lg.get("topics", [])
            if len(topics) < 4:
                continue
            # topic[0]=eventSig, [1]=cid, [2]=oracle (padded), [3]=questionId
            oracle_hex = topics[2]
            oracle_addr = Web3.to_checksum_address("0x" + oracle_hex[-40:])
            qid = topics[3] if topics[3].startswith("0x") else "0x" + topics[3]
            data = lg.get("data", "0x0")
            slots = int(data, 16) if data and data != "0x" else 2
            return {"oracle": oracle_addr, "question_id": qid, "slots": slots}
        except Exception:
            continue
    return None

# ── On-chain reverse index: token_id → condition_id ─────────────────────────
# Built from ConditionPreparation events + _compute_outcome_tokens.
# Eliminates Gamma dependency for the critical token→condition mapping.
_token_to_cid: dict[str, str] = {}   # token_id (str) → condition_id (0x-prefixed hex)

# ── Gamma API (soft fallback only — NOT required for trading logic) ─────────
GAMMA_API = "https://gamma-api.polymarket.com"
_SESSION  = requests.Session()
_SESSION.headers.update({"User-Agent": "Mozilla/5.0"})

def _fetch_polymarket_username(addr: str) -> str:
    """Return Polymarket display name for addr, or '' on failure.
    Prefers 'name' (user-chosen, e.g. 'JohnnyFootball') over 'pseudonym'
    (system-generated random phrase, e.g. 'Quintessential-String').
    """
    try:
        r = _SESSION.get(
            f"{GAMMA_API}/public-profile",
            params={"address": addr},
            timeout=5,
        )
        if r.ok:
            data = r.json()
            return (data.get("name") or data.get("pseudonym") or "").strip()
    except Exception:
        pass
    return ""

# ── Configuration ────────────────────────────────────────────────────────────
SCORING_WINDOW_HOURS  = int(os.getenv("INGEST_WINDOW_HOURS", "12"))  # in-memory rolling window; scorer uses 72h from DB
SCORE_INTERVAL_SEC    = 300   # re-score wallets and write leader file every 5 minutes
RESOLUTION_CHECK_SEC  = 15    # check for newly resolved markets every N seconds

# Wallet quality gates
WILSON_MIN_RESOLVED   = int(os.getenv("WILSON_MIN_RESOLVED", "10"))  # min resolved trades for Wilson (lowered from 20 — Wilson CI already penalizes small samples)

# Activity gate — a wallet is "discovered" only if it's currently trading.
# Trades older than the window still count toward Wilson (scoring window is 24h);
# the gate just requires recent velocity. Keeps cold wallets out of the leaderboard.
ACTIVE_WINDOW_HOURS   = int(os.getenv("ACTIVE_WINDOW_HOURS", "6"))    # look-back for "recent" trades (was 1h — too short, wallets flicker)
ACTIVE_MIN_TRADES     = int(os.getenv("ACTIVE_MIN_TRADES", "8"))     # min trades in ACTIVE_WINDOW_HOURS to qualify (was 4 — too low)

# Leaderboard
LEADERBOARD_SIZE      = 50

# Market-maker detection — MMs buy BOTH YES + NO on the same condition_id
MM_BOTH_SIDE_RATIO    = 0.30  # < 30% both-side = directional (was 0.001 — too strict)
MM_BOTH_SIDE_MIN      = 15    # only check wallets with ≥ this many raw trades
MM_BUY_RATIO_MIN_SAMPLE = int(os.getenv("MM_BUY_RATIO_MIN_SAMPLE", "20"))  # buy/sell balance filter min sample (was 40 — MMs leaked)


# Chain constants
STARTUP_LOOKBACK      = 5     # blocks to scan on startup (fallback only — persistent cursor preferred)
STARTUP_MAX_CATCHUP   = 1800  # blocks (~60 min); fast startup, deep backfill runs separately
BLOCK_TIME_SEC        = 2.0   # Polygon ~2s blocks

# Log reconciliation — WS subscriptions silently drop logs under load on Polygon
# public RPCs. Every RECONCILE_INTERVAL_SEC, we HTTP-getLogs the last
# RECONCILE_LOOKBACK_BLOCKS and replay them through _handle_trade_log /
# _handle_*_log; (tx_hash, logIndex) dedup makes replay safe.
#
# Lookback picked to be 5× the scan interval so consecutive scans overlap
# generously (any log dropped in scan N will be picked up in scan N+1 .. N+4).
# 300 blocks ≈ 10 min at 2s block time — covers the full MAX_CATCH_UP gap-fill
# plus two reconcile intervals, eliminating the permanent-loss window.
RECONCILE_INTERVAL_SEC    = 60
RECONCILE_LOOKBACK_BLOCKS = 300
RECONCILE_BATCH_SIZE      = 50   # blocks per getLogs call (same as gap-fill)

# Output
_LEADER_PATH          = _SCRIPT_DIR / "wilson_leader.json"
_TRADE_STORE_PATH     = _SCRIPT_DIR / "chain_trades.jsonl"   # crash recovery
_COPY_SCORE_FILE      = _SCRIPT_DIR / "copy_score.json"
_DQ_LOG_PATH          = _SCRIPT_DIR / "disqualifications.jsonl"  # audit trail for DQ'd wallets
_RESOLVED_STORE_PATH      = _SCRIPT_DIR / "resolved_markets.json"  # persisted across restarts
_BACKFILL_CURSOR_PATH     = _SCRIPT_DIR / "backfill_cursor.json"   # resume backfill across restarts/timeouts
_LAST_BLOCK_PATH          = _SCRIPT_DIR / "chain_last_block.json"  # resume WS watcher cursor across restarts
_DISCOVER_FEEDBACK_PATH   = _SCRIPT_DIR / "discover_feedback.jsonl"  # written by copy agent
_FEEDBACK_STATE_PATH      = _SCRIPT_DIR / "discover_feedback_state.json"  # persisted offset
_feedback_processed_lines = 0   # how many lines of discover_feedback.jsonl we've consumed
_FEEDBACK_MAX_AGE_SEC     = SCORING_WINDOW_HOURS * 3600  # skip entries older than scoring window

# CB-3 skip state — written by polymarket_copytrade_main when a wallet hits 3 consecutive
# copy losses. Option A (2026-04-15): if a wallet is currently in the 1h CB-3
# window we zero its leaderboard_score so it falls to the bottom of the rank.
_CB_SKIPPED_PATH          = _SCRIPT_DIR / "cb_skipped.json"
_CB_SKIP_WINDOW_SEC       = 3600.0

# ── Concurrency: single RLock protecting cross-thread mutable state ────────
# Guards trades_by_maker, resolved_markets, _dirty_wallets, _dirty_cids,
# _mm_eviction_cache, _mm_eviction_checked, _expired_market_data, and the
# splits_by_wallet/redemptions_by_wallet accumulators. Reentrant so paths
# like score_wallets → _prune_old_trades nest safely.
# Fix (2026-04-17, audit item P1): previously lock-free dict iteration
# across WS + backfill + snapshot threads relied on GIL atomicity, which
# DOES NOT extend to compound ops (dict_iter + __setitem__). This lock
# makes iterate-and-mutate sites explicit and race-free.
_STATE_LOCK: threading.RLock = threading.RLock()

# ── Perf #7: MM eviction cache — avoid recomputing every cycle ──────────────
# MM behaviour is structural (buy-both-side pattern); recompute every 30 min
# instead of every 5-min scoring cycle. Between full recomputes, only check
# wallets NOT yet in the cache (new arrivals).
# Persisted to disk so restarts skip the expensive cold-start scan.
_MM_CACHE_PATH         = _SCRIPT_DIR / "mm_eviction_cache.json"
_mm_eviction_cache: set[str] = set()          # lowercase addrs confirmed MM
_mm_eviction_checked: set[str] = set()        # lowercase addrs already checked (MM or not)
_mm_eviction_ts: float = 0.0                  # last full recompute timestamp
_MM_EVICTION_TTL: float = 1800.0              # 30 minutes


def _load_mm_cache():
    """Load persisted MM eviction cache from disk. Skips cold-start recompute."""
    global _mm_eviction_cache, _mm_eviction_checked, _mm_eviction_ts
    try:
        if _MM_CACHE_PATH.exists():
            data = json.loads(_MM_CACHE_PATH.read_text())
            _mm_eviction_cache = set(data.get("evicted", []))
            _mm_eviction_checked = set(data.get("checked", []))
            _mm_eviction_ts = data.get("ts", 0.0)
            log.info(f"  🤖 MM cache restored: {len(_mm_eviction_cache):,} evicted, "
                     f"{len(_mm_eviction_checked):,} checked from disk")
    except Exception as e:
        log.warning(f"  MM cache load failed: {e}")


def _save_mm_cache():
    """Persist MM eviction cache to disk after full recompute."""
    tmp_path = None
    try:
        data = json.dumps({
            "evicted": list(_mm_eviction_cache),
            "checked": list(_mm_eviction_checked),
            "ts": _mm_eviction_ts,
        })
        fd, tmp_path = tempfile.mkstemp(
            dir=_MM_CACHE_PATH.parent, suffix=".json.tmp", prefix="mm_cache_"
        )
        try:
            with os.fdopen(fd, "w") as f:
                f.write(data)
            os.replace(tmp_path, _MM_CACHE_PATH)
            tmp_path = None
        except Exception:
            if tmp_path:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
            raise
    except Exception as e:
        log.warning(f"  MM cache save failed: {e}")

# ── Snapshot writer — IPC bridge to polymarket_copytrade_scorer.py ─────────────────
SNAPSHOT_INTERVAL_SEC  = 60  # write binary snapshot every 60s
_SNAPSHOT_PATH         = _SCRIPT_DIR / "wilson_snapshot.pkl.gz"

# R13 — per-cid stats for copy_trade duration filter (pure onchain).
# Compact JSON: {cid: {"first_ts": float, "last_ts": float,
#                      "count_total": int, "count_5m": int, "resolved": bool}}
# Used by copy_trade.validate_buy_signal to enforce ≤1h market policy WITHOUT
# any external API call. Refreshed every CID_STATS_INTERVAL_SEC.
_CID_STATS_PATH       = _SCRIPT_DIR / "cid_stats.json"
CID_STATS_INTERVAL_SEC = int(os.getenv("CID_STATS_INTERVAL_SEC", "30"))

# ── Trade delta buffer for snapshot IPC ────────────────────────────────────────
# New trades/CTF events since last snapshot are buffered here and shipped
# to the scorer in each snapshot cycle. This lets the scorer see live chain
# activity without re-reading the 6 GB JSONL every cycle.
_new_trades_buffer: list[dict] = []
_new_ctf_buffer: list[dict] = []


def _compute_mm_eviction() -> set[str]:
    """Run incremental MM eviction, return evicted address set.

    Uses cached _mm_eviction_cache — only checks new wallets since last
    run. Full recompute every _MM_EVICTION_TTL seconds. Typically <1s
    on warm cache, ~8s on cold start.
    """
    global _mm_eviction_cache, _mm_eviction_checked, _mm_eviction_ts

    _t0 = time.monotonic()
    _now = time.time()
    funder_addrs_lc = {a.lower() for a in _FUNDER_ADDRS} if _FUNDER_ADDRS else set()

    # P1: guard iterate+mutate across WS + backfill + scoring threads.
    with _STATE_LOCK:
        _mm_full = (_now - _mm_eviction_ts) >= _MM_EVICTION_TTL
        if _mm_full:
            _mm_eviction_cache.clear()
            _mm_eviction_checked.clear()
            _mm_eviction_ts = _now

        mm_evicted: set[str] = set(_mm_eviction_cache)
        _new = 0
        for addr in list(trades_by_maker.keys()):
            addr_lc = addr.lower()
            if addr_lc in _mm_eviction_checked and not _mm_full:
                continue
            trades = trades_by_maker.get(addr, [])
            if not trades or addr_lc in funder_addrs_lc:
                _mm_eviction_checked.add(addr_lc)
                continue
            if len(trades) < MM_BOTH_SIDE_MIN:
                _mm_eviction_checked.add(addr_lc)
                continue
            per_cid_tokens: dict[str, set] = {}
            for t in trades:
                if t.get("side") == "BUY":
                    cid = t.get("condition_id", "")
                    tid = t.get("token_id", "")
                    if cid and tid:
                        per_cid_tokens.setdefault(cid, set()).add(tid)
            _mm_eviction_checked.add(addr_lc)
            if not per_cid_tokens:
                continue
            both = sum(1 for tids in per_cid_tokens.values() if len(tids) >= 2)
            ratio = both / len(per_cid_tokens)
            if ratio >= MM_BOTH_SIDE_RATIO:
                mm_evicted.add(addr_lc)
                _mm_eviction_cache.add(addr_lc)
                _new += 1

    if _mm_full or _new > 0:
        _save_mm_cache()
    _mode = "full" if _mm_full else "incr"
    _elapsed = time.monotonic() - _t0
    log.info(f"  🤖 MM eviction ({_mode}, {_elapsed:.1f}s): "
             f"{len(mm_evicted):,} evicted ({_new} new)")
    return mm_evicted


def _write_cid_stats():
    """R13 — emit per-cid stats for copy_trade's chain-only duration filter.

    Iterates trades_by_maker once, derives per-cid first_ts / last_ts / counts,
    flags resolved cids. Atomic write to cid_stats.json. Pure onchain — uses
    only data chain_ingest has already captured from Polygon.

    Cost: O(N) over total in-memory trades. With ~7M trades and the R12 purge
    keeping the dict trimmed, this runs in 1-2 s. Lock held briefly to snapshot
    the iteration source; aggregation runs outside the lock.
    """
    t0 = time.time()
    now = t0
    cutoff_5m = now - 300

    # Snapshot under lock — copy the per-wallet trade lists, then process outside.
    with _STATE_LOCK:
        try:
            wallet_trades = [list(v) for v in trades_by_maker.values()]
        except RuntimeError:
            wallet_trades = []
            for k in list(trades_by_maker.keys()):
                try:
                    wallet_trades.append(list(trades_by_maker.get(k, [])))
                except Exception:
                    pass
        resolved_snap = set(resolved_markets.keys()) if isinstance(resolved_markets, dict) else set()

    cid_stats: dict[str, dict] = {}
    for trades in wallet_trades:
        for t in trades:
            cid = t.get("condition_id")
            if not cid:
                continue
            ts = t.get("ts") or 0
            if not ts:
                continue
            e = cid_stats.get(cid)
            if e is None:
                cid_stats[cid] = {
                    "first_ts":    ts,
                    "last_ts":     ts,
                    "count_total": 1,
                    "count_5m":    1 if ts >= cutoff_5m else 0,
                }
            else:
                if ts < e["first_ts"]:
                    e["first_ts"] = ts
                if ts > e["last_ts"]:
                    e["last_ts"] = ts
                e["count_total"] += 1
                if ts >= cutoff_5m:
                    e["count_5m"] += 1

    # Mark resolved (small dict — O(1) per lookup)
    for cid in cid_stats:
        if cid in resolved_snap:
            cid_stats[cid]["resolved"] = True

    payload = {
        "_meta": {
            "ts":       now,
            "cid_count": len(cid_stats),
            "version":   1,
        },
        "cids": cid_stats,
    }
    try:
        tmp = _CID_STATS_PATH.with_suffix(".tmp")
        if orjson is not None:
            tmp.write_bytes(orjson.dumps(payload))
        else:
            tmp.write_text(json.dumps(payload, separators=(",", ":")))
        tmp.replace(_CID_STATS_PATH)
        elapsed = time.time() - t0
        if elapsed > 2.0:
            log.info(f"  📇 cid_stats.json: {len(cid_stats):,} cids in {elapsed:.1f}s")
    except Exception as e:
        log.warning(f"  cid_stats write failed: {type(e).__name__}: {e}")


def _write_snapshot():
    """Write lean snapshot v2 for polymarket_copytrade_scorer.py (scorer).

    Snapshot v2 ships the pre-computed MM evicted set so the scorer can
    skip its own 31-min MM eviction scan on cold start. The scorer still
    loads trades from chain_trades.jsonl (~15s) but uses the snapshot's
    mm_evicted_addrs directly instead of recomputing.

    Contents:
      - State: resolved/pending markets, token maps, username cache
      - Deltas: new trades/CTF events since last snapshot
      - Filter: mm_evicted_addrs (pre-computed, saves scorer 31 min)
      - Dirty: wallet/cid tracking for incremental scoring
    Typically 5-8 MB gzipped.
    """
    global _new_trades_buffer, _new_ctf_buffer
    t0 = time.time()
    try:
        # P1: serialise delta-buffer swap + dict copies with mutator threads.
        # _compute_mm_eviction acquires the same RLock (reentrant, safe).
        with _STATE_LOCK:
            # Grab and clear trade delta buffers (atomic swap)
            trades_delta = _new_trades_buffer
            _new_trades_buffer = []
            ctf_delta = _new_ctf_buffer
            _new_ctf_buffer = []

            # Compute MM eviction (incremental, <1s on warm cache)
            mm_evicted = _compute_mm_eviction()

            # Snapshot dirty wallets for scorer's incremental scoring
            dirty_snap = set(_dirty_wallets)
            dirty_cids_snap = set(_dirty_cids)

            snapshot = {
                # ── State ───────────────────────────────────────────────────
                "resolved_markets": dict(resolved_markets),
                "pending_markets": dict(pending_markets),
                "token_to_cid": dict(_token_to_cid),
                "cid_to_tokens": dict(_cid_to_tokens),
                "username_cache": dict(_username_cache),
                # ── Deltas ──────────────────────────────────────────────────
                "new_trades": trades_delta,
                "new_ctf_events": ctf_delta,
                # ── Pre-computed filter (saves scorer 31 min) ───────────────
                "mm_evicted_addrs": list(mm_evicted),
                # ── Dirty wallet tracking ───────────────────────────────────
                "dirty_wallets": list(dirty_snap),
                "dirty_cids": list(dirty_cids_snap),
                # ── Metadata ────────────────────────────────────────────────
                "snapshot_ts": time.time(),
                "snapshot_version": 2,
            }

        tmp = _SNAPSHOT_PATH.with_suffix(".tmp")
        with gzip.open(str(tmp), "wb", compresslevel=1) as f:
            pickle.dump(snapshot, f, protocol=pickle.HIGHEST_PROTOCOL)
        snap_size = tmp.stat().st_size
        tmp.rename(_SNAPSHOT_PATH)
        elapsed = time.time() - t0
        n_delta = len(trades_delta) + len(ctf_delta)
        log.info(
            f"  📸 Snapshot v2: "
            f"{len(snapshot['resolved_markets']):,} resolved, "
            f"{len(snapshot['pending_markets']):,} pending, "
            f"{n_delta:,} deltas, "
            f"{len(mm_evicted):,} MM evicted, "
            f"{snap_size / 1024 / 1024:.1f} MB in {elapsed:.1f}s"
        )
    except Exception as e:
        log.error(f"  📸 Snapshot write failed: {type(e).__name__}: {e}")


# ── Perf #8: Dirty-wallet tracking for incremental scoring ──────────────────
# ChainWatcher marks wallets dirty when new trades/events arrive. score_wallets
# only re-scores dirty wallets + wallets affected by new resolutions.
# Full re-score runs every _FULL_RESCORE_INTERVAL cycles as a safety net.
_dirty_wallets: set[str] = set()              # lowercase addrs with new activity
_dirty_cids: set[str] = set()                 # cids with new resolutions since last score
_scoring_cycle_count: int = 0
_FULL_RESCORE_INTERVAL: int = 6               # full re-score every 6th cycle (~30 min)
_last_scored_results: list[dict] = []         # cached results from last full score

# ── Path D: Expired-market cache — CLOB market data for expired-unresolved ──
# Stores {cid: {"end_date_ts": float, "closed": bool, "token_prices": {tid: float},
#               "fetched_at": float}} for markets that have expired but no on-chain
# ConditionResolution event yet. Persists across cycles (markets don't un-expire).
_expired_market_data: dict[str, dict] = {}     # cid -> CLOB market snapshot
_EXPIRED_FETCH_BATCH: int = 30                   # max new CIDs to fetch per scoring cycle
_EXPIRED_CACHE_TTL: float = 3600.0              # re-check CLOB after 1h (price might update)


# P3: module-level Session — reuses the TLS connection pool across every
# CLOB fetch. urllib.request.urlopen rebuilt the connection per call.
_CLOB_SESSION: requests.Session = requests.Session()
_CLOB_SESSION.headers.update({"User-Agent": "Mozilla/5.0"})
_CLOB_MAX_WORKERS: int = int(os.getenv("CLOB_FETCH_WORKERS", "8"))


def _fetch_clob_market(condition_id: str) -> dict | None:
    """Fetch one CLOB market. Returns parsed dict or None on failure.

    Uses the shared _CLOB_SESSION to reuse TCP + TLS (roughly 10x less latency
    vs. urllib.request on a cold socket).
    """
    try:
        url = f"https://clob.polymarket.com/markets/{condition_id}"
        r = _CLOB_SESSION.get(url, timeout=8)
        if r.status_code != 200:
            return None
        return r.json()
    except Exception:
        return None


def _fetch_clob_markets_parallel(condition_ids: list[str]) -> dict[str, dict | None]:
    """Fetch many CLOB markets concurrently via a thread pool.

    Polymarket CLOB handles parallel reads comfortably, so a pool of
    _CLOB_MAX_WORKERS workers turns an 8s-per-cid serial walk into a
    roughly (n/workers * 8)s burst. Returns {cid: data_or_None}.
    """
    if not condition_ids:
        return {}
    out: dict[str, dict | None] = {}
    # cap workers at the number of jobs — no point spawning idle threads
    workers = max(1, min(_CLOB_MAX_WORKERS, len(condition_ids)))
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="clob") as pool:
        futures = {pool.submit(_fetch_clob_market, cid): cid for cid in condition_ids}
        for fut in as_completed(futures):
            cid = futures[fut]
            try:
                out[cid] = fut.result()
            except Exception:
                out[cid] = None
    return out


def _parse_end_date(iso_str: str) -> float:
    """Parse ISO 8601 date string to unix timestamp. Returns 0 on failure."""
    if not iso_str:
        return 0.0
    try:
        # Handle both "2026-04-16T00:00:00Z" and "2026-04-16T00:00:00+00:00"
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        return dt.timestamp()
    except Exception:
        return 0.0


def _build_expired_unresolved_set(
    candidate_cids: set[str],
    all_resolved_cids: set[str],
) -> dict[str, dict]:
    """
    For CIDs not yet resolved on-chain, check CLOB to see if market has expired.

    Returns dict of {cid: {"winning_tid": str, "token_prices": {tid: float}}}
    for markets that are expired AND closed on CLOB.

    Args:
        candidate_cids: CIDs with open positions that didn't qualify under paths a/b/c
        all_resolved_cids: CIDs already resolved on-chain (skip these)
    """
    global _expired_market_data
    _now = time.time()
    expired_set: dict[str, dict] = {}
    _to_fetch: list[str] = []

    for cid in candidate_cids:
        if cid in all_resolved_cids:
            continue
        # Check cache
        cached = _expired_market_data.get(cid)
        if cached:
            if cached.get("expired"):
                expired_set[cid] = cached
            # Skip re-fetch unless stale
            if (_now - cached.get("fetched_at", 0)) < _EXPIRED_CACHE_TTL:
                continue
        _to_fetch.append(cid)

    # Rate-limit: only fetch N new CIDs per cycle
    _to_fetch = _to_fetch[:_EXPIRED_FETCH_BATCH]

    # P3: fetch all outstanding CIDs in parallel — used to be serial × 8s each.
    _fetched = 0
    _expired_new = 0
    _results = _fetch_clob_markets_parallel(_to_fetch)
    for cid in _to_fetch:
        data = _results.get(cid)
        if not data:
            _expired_market_data[cid] = {"expired": False, "fetched_at": _now}
            _fetched += 1
            continue
        end_ts = _parse_end_date(data.get("end_date_iso", ""))
        is_closed = data.get("closed", False)
        # Market is expired if: end_date has passed AND CLOB says closed
        is_expired = bool(end_ts and end_ts < _now and is_closed)
        token_prices: dict[str, float] = {}
        winning_tid = ""
        if is_expired:
            for tok in (data.get("tokens") or []):
                tid = str(tok.get("token_id", ""))
                price = float(tok.get("price", 0))
                if tid:
                    token_prices[tid] = price
                    if price >= 0.95:  # winner
                        winning_tid = tid
        entry = {
            "expired":       is_expired,
            "end_date_ts":   end_ts,
            "closed":        is_closed,
            "token_prices":  token_prices,
            "winning_tid":   winning_tid,
            "question":      data.get("question", ""),
            "fetched_at":    _now,
        }
        _expired_market_data[cid] = entry
        if is_expired:
            expired_set[cid] = entry
            _expired_new += 1
        _fetched += 1

    if _fetched or expired_set:
        log.info(f"  ⏰ Expired-market check: {_fetched} fetched, {_expired_new} new expired, "
                 f"{len(expired_set)} total expired-unresolved")
    return expired_set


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

# ── Funder address (our wallet — for on-chain WIN/LOSS tracking) ─────────────
_FUNDER_RESOLUTIONS_PATH = _SCRIPT_DIR / "funder_resolutions.jsonl"
_FUNDER_ADDR = ""
_FUNDER_SIGNER_ADDR = ""   # EOA derived from POLYMARKET_PRIVATE_KEY (actual on-chain maker)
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
_funder_resolved_keys: set = set()  # dedup: "cid:tid" already written
_funder_stats: dict = {}           # our wallet performance metrics (excluded from ranked list)

# ── Short Duration market detection ──────────────────────────────────────────────────────
# Short Duration gate: a condition qualifies for scoring if it resolved within
# this many seconds of first_seen. 3600s = 1 hour — captures all ≤30 min
# markets even with observation lag. We target fast directional scalpers.
SD_MAX_RESOLVE_SECS = 3600   # 1 hour

# Fallback: regex on question text (only if Gamma metadata is available)
_TIME_RANGE_RE = re.compile(
    r"(\d{1,2}:\d{2})\s*(AM|PM)?\s*(?:–|-|to)\s*(\d{1,2}:\d{2})\s*(AM|PM)?",
    re.IGNORECASE,
)

def _is_sd_market(question: str) -> bool:
    """Return True for any short-duration market (≤30 min window).
    Covers all crypto assets (BTC, ETH, SOL, DOGE, etc.) and any other
    time-bounded market with a duration ≤ 1800 seconds."""
    m = _TIME_RANGE_RE.search(question)
    if not m:
        return False
    try:
        from dateutil import parser as _dp
        t1 = _dp.parse(m.group(1) + (" " + m.group(2) if m.group(2) else ""))
        t2 = _dp.parse(m.group(3) + (" " + m.group(4) if m.group(4) else ""))
        diff = abs((t2 - t1).total_seconds())
        if diff == 0:
            diff = 86400  # same clock time = 24h wrap — not SD
        return diff <= 1800  # 30 min or less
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


# ═══════════════════════════════════════════════════════════════════════════════
#  TOKEN METADATA CACHE — maps token_id → market info
# ═══════════════════════════════════════════════════════════════════════════════

# TTLCache: bounded + auto-expiry. maxsize=20_000 covers ~10h of unique tokens.
_TOKEN_CACHE_TTL = 600               # 10 min
_token_cache: TTLCache = TTLCache(maxsize=20_000, ttl=_TOKEN_CACHE_TTL)

def _get_token_meta(token_id: str) -> dict | None:
    """
    Get market metadata for a token_id.
    Priority: 1) local cache  2) on-chain reverse index  3) Gamma API (soft fallback)
    Returns a dict with at minimum {condition_id, ts} — question/is_sd may be empty.
    """
    # 1. Local cache (TTLCache handles expiry automatically)
    cached = _token_cache.get(token_id)
    if cached:
        return cached

    # 2. On-chain reverse index (built from ConditionPreparation events)
    cid = _token_to_cid.get(token_id)
    if cid:
        outcome_tokens = _compute_outcome_tokens(cid)
        tokens_map = {}
        for i, tid in enumerate(outcome_tokens):
            tokens_map[tid] = {"outcome": f"outcome_{i}", "winner": False}
        result = {
            "question":       "",          # no question text on-chain
            "condition_id":   cid,
            "is_sd":          True,        # assume SD — scoring will verify via resolution timing
            "closed":         False,
            "end_date":       "",
            "tokens":         tokens_map,
            "outcome_tokens": outcome_tokens,
            "ts":             time.time(),
            "_source":        "chain_index",
        }
        _token_cache[token_id] = result
        for tid in outcome_tokens:
            if tid != token_id and tid not in _token_cache:
                _token_cache[tid] = dict(result)
        return result

    # 3. Gamma API — soft fallback (display text, is_sd regex check)
    try:
        r = _SESSION.get(
            f"{GAMMA_API}/markets",
            params={"clob_token_ids": token_id},
            timeout=5,
        )
        if not r.ok:
            return None
        data = r.json()
        if not isinstance(data, list) or not data:
            return None
        mkt = data[0]
        question     = mkt.get("question", "")
        condition_id = mkt.get("conditionId", "")
        is_sd        = _is_sd_market(question)

        tokens_raw = mkt.get("tokens", [])
        tokens_map = {}
        outcome_tokens = []
        for tok in tokens_raw:
            tid = tok.get("token_id", "")
            if tid:
                tokens_map[tid] = {
                    "outcome": tok.get("outcome", ""),
                    "winner":  tok.get("winner", False),
                }
                outcome_tokens.append(tid)
                # Populate reverse index from Gamma response
                if condition_id:
                    _token_to_cid[tid] = condition_id

        result = {
            "question":       question,
            "condition_id":   condition_id,
            "is_sd":          is_sd,
            "closed":         mkt.get("closed", False),
            "end_date":       mkt.get("endDate", ""),
            "tokens":         tokens_map,
            "outcome_tokens": outcome_tokens,
            "ts":             time.time(),
            "_source":        "gamma",
        }
        _token_cache[token_id] = result

        for tid, tinfo in tokens_map.items():
            if tid != token_id and tid not in _token_cache:
                _token_cache[tid] = dict(result)

        return result
    except Exception as e:
        log.debug(f"  token meta fetch failed for {token_id[:16]}: {e}")
        return None


# ═══════════════════════════════════════════════════════════════════════════════
#  TRADE ACCUMULATOR — stores all Short Duration trades in rolling window
# ═══════════════════════════════════════════════════════════════════════════════

# trades_by_maker[addr] = [
#   {"token_id": str, "condition_id": str, "price": float, "size_usdc": float,
#    "shares": float, "ts": float, "question": str, "tx_hash": str},
# ]
trades_by_maker: dict[str, list[dict]] = defaultdict(list)

# Polymarket username cache — addr.lower() → pseudonym/name string
# Only populated once per address; survives across scoring cycles.
# Persisted to disk so restarts don't trigger a re-fetch burst.
_username_cache: dict[str, str] = {}
_USERNAME_CACHE_FILE = _SCRIPT_DIR / "username_cache.json"

def _load_username_cache():
    global _username_cache
    try:
        if _USERNAME_CACHE_FILE.exists():
            raw = json.loads(_USERNAME_CACHE_FILE.read_text()) or {}
            _username_cache = {k.lower(): v for k, v in raw.items() if isinstance(v, str)}
            log.info(f"  👤 loaded username_cache: {len(_username_cache)} entries")
    except Exception as e:
        log.warning(f"  username_cache load failed: {e}")

def _save_username_cache():
    tmp_path = None
    try:
        data = json.dumps(_username_cache)
        fd, tmp_path = tempfile.mkstemp(
            dir=_USERNAME_CACHE_FILE.parent, suffix=".json.tmp", prefix="uname_cache_"
        )
        try:
            with os.fdopen(fd, "w") as f:
                f.write(data)
            os.replace(tmp_path, _USERNAME_CACHE_FILE)
            tmp_path = None
        except Exception:
            if tmp_path:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
            raise
    except Exception as e:
        log.warning(f"  username_cache save failed: {e}")

# Track which condition_ids have been resolved and the winning token
# resolved_markets[condition_id] = {"winning_token": str, "resolved_at": float}
resolved_markets: dict[str, dict] = {}

# Pending condition_ids that need resolution checking
# pending_markets[condition_id] = {"expected_close": float, "question": str, "tokens": dict}
pending_markets: dict[str, dict] = {}

# On-chain redemption ground truth.
# redemptions_by_wallet[wallet][condition_id] = actual_payout_usdc received by
# that wallet when they called redeem() on the CTF contract.  Used in scoring to
# replace the estimated net_shares * (1|0) with the real number, and to score
# positions where winning_token mapping failed but a redemption proves a win.
redemptions_by_wallet: dict[str, dict[str, float]] = defaultdict(dict)

# On-chain PositionSplit ground truth.
# splits_by_wallet[wallet][condition_id] = total USDC split → YES+NO for that market.
# When sell_shares > buy_shares for a token, the extra shares came from a split.
# Scoring adds split cost ($0.50/share for each outcome token) to buy_cost so
# split-and-sell doesn't inflate ROI.
splits_by_wallet: dict[str, dict[str, float]] = defaultdict(dict)

# Dedup — LRU eviction instead of nuking the whole set.
# Raised 50k → 200k: reconcile lookback is ~1800 blocks × ~20 logs/block peak
# = ~36k logs in a single reconcile window. With 50k cap + active WS stream,
# eviction races could drop keys whose logs reappear in next reconcile → dup.
# 200k gives ~4× reconcile-window headroom.
_SEEN_TX_MAX = 200_000
_seen_tx: OrderedDict = OrderedDict()  # tx_hash → None (used as ordered set)

# ── MM blacklist (fed by ml_scorer; skip ingestion for these wallets) ─────────
import os as _os_bl
_MM_BLACKLIST_PATH = os.path.join(os.path.dirname(__file__), "..", "data", "mm_blacklist.json")
_MM_BLACKLIST: set = set()
_MM_BLACKLIST_MTIME: float = 0.0
_MM_BLACKLIST_EXPIRES: float = 0.0
_SKIP_MM_INGEST = os.getenv("SKIP_MM_INGEST", "1") == "1"
_n_mm_skipped_ingest = 0


def _reload_mm_blacklist():
    """Hot-reload blacklist on file mtime change. Respect 24h TTL."""
    global _MM_BLACKLIST, _MM_BLACKLIST_MTIME, _MM_BLACKLIST_EXPIRES
    if not _SKIP_MM_INGEST:
        return
    try:
        mt = _os_bl.path.getmtime(_MM_BLACKLIST_PATH)
    except OSError:
        return
    if mt == _MM_BLACKLIST_MTIME:
        return
    try:
        with open(_MM_BLACKLIST_PATH) as f:
            d = _json_loads(f.read())
        _MM_BLACKLIST = set((d.get("mm") or []) + (d.get("sybil") or []))
        _MM_BLACKLIST_EXPIRES = float(d.get("expires_at") or 0)
        _MM_BLACKLIST_MTIME = mt
        log.info(f"  📛 MM blacklist loaded: {len(_MM_BLACKLIST)} wallets "
                 f"(expires in {(_MM_BLACKLIST_EXPIRES - time.time())/3600:.1f}h)")
    except Exception as e:
        log.warning(f"  blacklist load failed: {e}")


def _is_blacklisted(wallet: str) -> bool:
    """Check if wallet is on MM/Sybil blacklist (respecting TTL)."""
    if not _SKIP_MM_INGEST or not _MM_BLACKLIST:
        return False
    if _MM_BLACKLIST_EXPIRES > 0 and time.time() > _MM_BLACKLIST_EXPIRES:
        return False   # expired — let through until next ml_scorer cycle
    return wallet.lower() in _MM_BLACKLIST

# Stats
_stats = {
    "blocks_processed": 0,
    "events_total":     0,
    "events_sd":        0,
    "events_non_sd":    0,
    "unique_wallets":   0,
    "cache_hits":       0,
    "cache_misses":     0,
    "resolutions":      0,
    "preparations":     0,
}


def _record_trade(maker: str, token_id: str, condition_id: str,
                  price: float, size_usdc: float, shares: float,
                  question: str, tx_hash: str, block_ts: float,
                  side: str = "BUY", fee_usdc: float = 0.0,
                  role: str = "maker", is_neg_risk: bool = False,
                  block: int | None = None):
    """Record a BUY or SELL trade for a maker on an Short Duration market.

    size_usdc is the gross amount (pre-fee). fee_usdc is the separately-logged
    fee charged by the CTFExchange on the maker. Downstream scoring subtracts
    fees to produce accurate PnL — raw data here is preserved unchanged.
    role is "maker" or "taker" from the OrderFilled event — used downstream
    to gate on copyable-signal wallets (only takers emit directional signals).
    is_neg_risk: True if the trade settled on the NegRisk exchange
    (0xC5d5…f80a), False if on the Standard exchange (0x4bFb…982E). Stored at
    write time so audits (e.g. fee-rate stratification) don't need to re-derive
    it from a 292K-cid metadata lookup table. Added per FINDINGS action #5.
    """
    trade = {
        "token_id":     token_id,
        "condition_id": condition_id,
        "price":        round(price, 4),
        "size_usdc":    round(size_usdc, 4),
        "shares":       round(shares, 4),
        "fee_usdc":     round(fee_usdc, 6),  # maker-side CTFExchange fee (0 on taker records)
        "ts":           block_ts,
        "question":     question[:120],
        "tx_hash":      tx_hash,  # full hash (was tx_hash[:16] — truncation blocked API cross-reference)
        "side":         side,
        "role":         role,      # "maker" or "taker" from OrderFilled event
        "is_neg_risk":  is_neg_risk,  # True = NegRisk exchange, False = Standard
    }
    # P1: mutations flow in from WS thread; serialise with iteration sites.
    with _STATE_LOCK:
        trades_by_maker[maker].append(trade)
        _new_trades_buffer.append({"maker": maker, **trade})
        _dirty_wallets.add(maker)  # Perf #8: mark for incremental re-score

        # Register as pending for resolution check
        if condition_id and condition_id not in resolved_markets:
            if condition_id not in pending_markets:
                pending_markets[condition_id] = {
                    "question": question,
                    "first_seen": block_ts,
                }

    # ── ML-fed MM/Sybil blacklist skip ──────────────────────────────────────
    # ml_scorer writes mm_blacklist.json every cycle with MM-classified wallets.
    # Skip ingest for these — DB stays lean, only directional traders stored.
    if _is_blacklisted(maker):
        global _n_mm_skipped_ingest
        _n_mm_skipped_ingest += 1
        if _n_mm_skipped_ingest % 500 == 0:
            log.info(f"  📛 MM-skip count: {_n_mm_skipped_ingest:,} trades dropped at ingest")
        return

    # Persist to DB (primary) + jsonl (transitional backup for 1 week).
    # DB is 3x smaller, indexed, supports SQL retention. Will drop jsonl
    # dual-write after verification + CTF events migration.
    try:
        from polymarket_copytrade_trades_db import insert_trade as _db_insert
        _db_insert(
            ts=block_ts,
            tx_hash=tx_hash,
            log_index=int(trade.get("log_index", 0) or 0),
            wallet=maker,
            condition_id=condition_id,
            token_id=token_id,
            price=trade["price"],
            shares=trade["shares"],
            size_usdc=trade["size_usdc"],
            fee_usdc=trade["fee_usdc"],
            side=side,
            role=role,
            is_neg_risk=is_neg_risk,
            block=block,
        )
    except Exception as _dbe:
        log.debug(f"trades.db insert failed: {_dbe}")

    # Crash-recovery jsonl (orjson: ~10x faster than json.dumps) — dual-write
    # for 1 week then drop. Trades.db is primary source of truth.
    try:
        with open(_TRADE_STORE_PATH, "ab") as f:
            f.write(orjson.dumps({
                "maker": maker, **trade,
                "event": "CHAIN_TRADE",
            }) + b"\n")
    except Exception:
        pass

    # Phase 1 event-log mirror — DISABLED: 14.7M rows over 3.7 days = 99.9% of
    # events.db write load (46/sec). Dashboard uses agent_status.json stats for
    # observed-trades counter, so this emit is redundant. Killing it reduces
    # DB writes by ~1,000x, DB size by ~100x. Re-enable only for deep debug.
    # (trade_observed emit removed — was here.)
    pass


def _record_ctf_event(event: str, stakeholder: str, condition_id: str,
                      amount_usdc: float, tx_hash: str, block_ts: float,
                      extra: dict | None = None):
    """
    Persist a CTF position-lifecycle event (PositionSplit / PositionsMerge /
    PayoutRedemption) to the trade jsonl store so downstream scoring has a
    complete picture of USDC motion for every tracked wallet.

    Gate removed 2026-04-15: we used to drop events for wallets not yet in
    trades_by_maker, but the common scalper pattern is PositionSplit (tx A)
    THEN OrderFilled SELL (tx B), and for wallets that only sell split-derived
    shares the split would be dropped before the maker trade arrived. That
    caused scoring to miss the actual cost basis. Now all CTF events persist;
    downstream scoring filters by tracked wallets at read time.
    """
    st = (stakeholder or "").lower()
    if not st:
        return
    # P1: set-mutation from WS thread, guarded.
    with _STATE_LOCK:
        _dirty_wallets.add(st)  # Perf #8: mark for incremental re-score

    rec = {
        "event":       f"CHAIN_{event}",   # CHAIN_POSITION_SPLIT / CHAIN_POSITIONS_MERGE / CHAIN_PAYOUT_REDEMPTION
        "stakeholder": st,
        "condition_id": condition_id,
        "amount_usdc": round(amount_usdc, 6),
        "ts":          block_ts,
        "tx_hash":     tx_hash,
    }
    if extra:
        rec.update(extra)
    _new_ctf_buffer.append(rec.copy())

    try:
        with open(_TRADE_STORE_PATH, "ab") as f:
            f.write(orjson.dumps(rec) + b"\n")
    except Exception:
        pass


# R12 — purge stats (chain_ingest)
_purge_stats_ingest = {"cumulative_wallets": 0, "cumulative_trades": 0}


def _purge_unscorable_wallets_ingest(min_trades: int = None):
    """Evict wallets that cannot possibly pass the Wilson min-resolved gate.

    A wallet with fewer than WILSON_MIN_RESOLVED TOTAL trades cannot have
    WILSON_MIN_RESOLVED *resolved* trades, so it will always be skipped by
    score_wallets (line 3010). Purging these frees memory without affecting
    any scoring outcome.

    Funder addresses (`_FUNDER_ADDRS`) are exempt — they're our own wallets
    and scored unconditionally (the `is_funder` bypass at line 3010).

    MUST be called while holding `_STATE_LOCK` (RLock, safe to nest). Caller
    is `_prune_old_trades`, which already owns the lock.
    """
    if min_trades is None:
        min_trades = WILSON_MIN_RESOLVED
    funder_set = {a.lower() for a in _FUNDER_ADDRS} if _FUNDER_ADDRS else set()
    purged_wallets = 0
    purged_trades = 0
    for addr in list(trades_by_maker.keys()):
        if addr.lower() in funder_set:
            continue
        n = len(trades_by_maker[addr])
        if n < min_trades:
            purged_trades += n
            purged_wallets += 1
            del trades_by_maker[addr]
    if purged_wallets:
        _purge_stats_ingest["cumulative_wallets"] += purged_wallets
        _purge_stats_ingest["cumulative_trades"] += purged_trades
        retained_wallets = len(trades_by_maker)
        retained_trades = sum(len(v) for v in trades_by_maker.values())
        log.info(
            f"  🗑 [ingest] Purged {purged_wallets:,} unscorable wallets "
            f"({purged_trades:,} trades, <{min_trades} each) — "
            f"{retained_wallets:,} wallets / {retained_trades:,} trades retained "
            f"[cumulative: {_purge_stats_ingest['cumulative_wallets']:,} wallets, "
            f"{_purge_stats_ingest['cumulative_trades']:,} trades]"
        )


def _prune_old_trades():
    """Remove trades outside the scoring window, then purge unscorable wallets."""
    cutoff = time.time() - (SCORING_WINDOW_HOURS * 3600)
    # P1: iterate+mutate trades_by_maker must be serialised against WS appends.
    with _STATE_LOCK:
        for addr in list(trades_by_maker.keys()):
            trades_by_maker[addr] = [
                t for t in trades_by_maker[addr] if t["ts"] >= cutoff
            ]
            if not trades_by_maker[addr]:
                del trades_by_maker[addr]
        # R12: evict wallets that can't possibly pass the Wilson gate.
        _purge_unscorable_wallets_ingest()
    # Release freed memory back to the OS (outside the lock — gc is safe here).
    gc.collect()


# ── chain_trades.jsonl rotation (~770 MB/day, 5 GB cap) ─────────────────────
CHAIN_TRADES_MAX_BYTES = int(os.getenv("CHAIN_TRADES_MAX_GB", "5")) * 1024 * 1024 * 1024
# R17 Surgery 3: cap the number of gzipped archives retained — without this,
# they accumulate forever (each ~1.5 GB compressed) and silently fill the disk.
# Default 3 → ~3 weeks of compressed history at current volume. Override via env.
CHAIN_TRADES_ARCHIVES_KEEP = int(os.getenv("CHAIN_TRADES_ARCHIVES_KEEP", "3"))
_last_rotation_check = 0.0


def _prune_chain_trades_archives():
    """Keep only the newest CHAIN_TRADES_ARCHIVES_KEEP gzipped archives.
    Also removes any stale chain_trades.jsonl.tmp siblings left by an aborted
    rotation (the os.replace should be atomic, but crashing mid-compress can
    still leave a .tmp)."""
    try:
        parent = _TRADE_STORE_PATH.parent
        # 1. stale .tmp cleanup
        for _tmp in parent.glob("chain_trades.jsonl.tmp*"):
            try:
                _age = time.time() - _tmp.stat().st_mtime
                if _age > 3600:  # older than 1h → definitely orphaned
                    _tmp.unlink()
                    log.info(f"  📦 removed stale {_tmp.name}")
            except Exception:
                pass
        # 2. archive retention — newest-first, slice off tail
        archives = sorted(
            parent.glob("chain_trades_*.jsonl.gz"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        for old in archives[CHAIN_TRADES_ARCHIVES_KEEP:]:
            try:
                old_size = old.stat().st_size
                old.unlink()
                log.info(f"  📦 pruned old archive {old.name} ({old_size / 1e6:.0f} MB)")
            except Exception as e:
                log.warning(f"  📦 failed to prune {old.name}: {e}")
    except Exception as e:
        log.warning(f"  📦 archive prune pass failed: {e}")

def _rotate_chain_trades_if_needed():
    """Rotate chain_trades.jsonl when it exceeds CHAIN_TRADES_MAX_BYTES.

    Strategy: keep only the last SCORING_WINDOW_HOURS of data (the window
    score_wallets actually uses). Archive the full file with gzip, then
    rewrite with just the recent lines. Safe to call while WS is appending
    because we hold no file lock — worst case one line is duplicated after
    the reload, and dedup handles it.
    """
    global _last_rotation_check
    now = time.time()
    if now - _last_rotation_check < 3600:  # check at most once per hour
        return
    _last_rotation_check = now

    if not _TRADE_STORE_PATH.exists():
        return
    size = _TRADE_STORE_PATH.stat().st_size
    if size < CHAIN_TRADES_MAX_BYTES * 0.90:  # rotate at 90%
        return

    log.info(f"  📦 chain_trades.jsonl rotation: {size / 1e9:.1f} GB > {CHAIN_TRADES_MAX_BYTES * 0.9 / 1e9:.1f} GB threshold")
    try:
        import gzip as _gz
        archive = _TRADE_STORE_PATH.with_name(
            f"chain_trades_{int(now)}.jsonl.gz"
        )
        # Compress full file to archive
        with open(_TRADE_STORE_PATH, "rb") as f_in, _gz.open(archive, "wb") as f_out:
            while True:
                chunk = f_in.read(16 * 1024 * 1024)  # 16 MB chunks
                if not chunk:
                    break
                f_out.write(chunk)

        # Rewrite with only lines within scoring window
        cutoff = now - (SCORING_WINDOW_HOURS * 3600)
        tmp = _TRADE_STORE_PATH.with_suffix(".jsonl.tmp")
        kept = 0
        with open(_TRADE_STORE_PATH, "rb") as f_in, open(tmp, "wb") as f_out:
            for line in f_in:
                try:
                    rec = orjson.loads(line)
                    if rec.get("ts", 0) >= cutoff:
                        f_out.write(line)
                        kept += 1
                except Exception:
                    pass
        os.replace(str(tmp), str(_TRADE_STORE_PATH))
        new_size = _TRADE_STORE_PATH.stat().st_size
        log.info(f"  📦 Rotated: archived {size / 1e9:.1f} GB → {archive.name}, "
                 f"kept {kept} lines ({new_size / 1e6:.0f} MB)")
        # R17: cap archive count right after every successful rotation so
        # stale archives don't accumulate between rotations.
        _prune_chain_trades_archives()
    except Exception as e:
        log.warning(f"  📦 Rotation failed: {e}")


def _load_trade_store():
    """Reload trades from disk on startup (crash recovery)."""
    if not _TRADE_STORE_PATH.exists():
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

                    # ── CTF lifecycle events (stakeholder-keyed, no `maker`) ──
                    # Must be handled BEFORE the maker guard below.
                    if ev in ("CHAIN_PAYOUT_REDEMPTION", "CHAIN_POSITION_SPLIT"):
                        st  = rec.get("stakeholder", "").lower()
                        cid = rec.get("condition_id", "")
                        amt = float(rec.get("amount_usdc", 0.0))
                        if st and cid:
                            if ev == "CHAIN_PAYOUT_REDEMPTION":
                                prev = redemptions_by_wallet[st].get(cid, 0.0)
                                redemptions_by_wallet[st][cid] = prev + amt
                            else:  # CHAIN_POSITION_SPLIT
                                prev = splits_by_wallet[st].get(cid, 0.0)
                                splits_by_wallet[st][cid] = prev + amt
                        continue  # not a trade record — no maker to append

                    # ── Exchange trades (maker-keyed) ─────────────────────────
                    maker = rec.get("maker", "").lower()
                    if not maker:
                        continue
                    cid = rec.get("condition_id", "")
                    trades_by_maker[maker].append({
                        "token_id":     rec.get("token_id", ""),
                        "condition_id": cid,
                        "price":        float(rec.get("price", 0)),
                        "size_usdc":    float(rec.get("size_usdc", 0)),
                        "shares":       float(rec.get("shares", 0)),
                        "fee_usdc":     float(rec.get("fee_usdc", 0.0)),
                        "ts":           float(ts),
                        "question":     rec.get("question", ""),
                        "tx_hash":      rec.get("tx_hash", ""),
                        "side":         rec.get("side", "BUY"),
                    })
                    loaded += 1
                    # Register for resolution checking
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
            f"  📦 Restored {loaded} trades from disk "
            f"({len(trades_by_maker)} wallets, {redeemer_count} with redemption records)"
        )


def _rotate_trade_store():
    """Compact trade store — keep only trades within window."""
    cutoff = time.time() - (SCORING_WINDOW_HOURS * 3600)
    try:
        lines_kept = 0
        tmp = str(_TRADE_STORE_PATH) + ".tmp"
        with open(tmp, "wb") as out:
            if _TRADE_STORE_PATH.exists():
                with open(_TRADE_STORE_PATH, "rb") as f:
                    for line in f:
                        try:
                            rec = orjson.loads(line.strip())
                            if rec.get("ts", 0) >= cutoff:
                                out.write(line if line.endswith(b"\n") else line + b"\n")
                                lines_kept += 1
                        except Exception:
                            continue
        os.replace(tmp, str(_TRADE_STORE_PATH))
        log.debug(f"  Trade store compacted: {lines_kept} lines kept")
    except Exception as e:
        log.debug(f"  Trade store rotation failed: {e}")


# ── Resolution backfill — catch ConditionResolution events we missed ──────────
# Used at startup (24h lookback) and periodically (1h sweep every 30 min).
# Both use eth_getLogs over a block range — same RPC call the chain watcher uses
# per-block, just batched over a larger range.
#
# CHECKPOINTING: progress is persisted to _BACKFILL_CURSOR_PATH after every
# successful chunk. If the deadline trips or the process restarts, the next run
# resumes from the saved cursor instead of re-scanning the whole window.

_BACKFILL_CHUNK = 500    # blocks per getLogs call — nodies.app hard-limits to 500
_BACKFILL_WORKERS = 6   # parallel getLogs workers — one per RPC endpoint
_BACKFILL_DEADLINE_SEC = {
    "startup": 30 * 60,   # 30 min — runs in background, can take its time
    "sweep":    5 * 60,   # 5 min — sweeps run every 5 min so keep it tight
}


def _load_backfill_cursor() -> dict:
    """Load per-label backfill cursor (last fully-processed block) from disk."""
    if not _BACKFILL_CURSOR_PATH.exists():
        return {}
    try:
        return orjson.loads(_BACKFILL_CURSOR_PATH.read_bytes()) or {}
    except Exception as e:
        log.debug(f"  backfill cursor load failed: {e}")
        return {}


def _save_backfill_cursor(cursor: dict):
    """Atomic write of cursor file."""
    try:
        tmp = str(_BACKFILL_CURSOR_PATH) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(orjson.dumps(cursor))
        os.replace(tmp, str(_BACKFILL_CURSOR_PATH))
    except Exception as e:
        log.debug(f"  backfill cursor save failed: {e}")


def _load_chain_last_block() -> int | None:
    """Load the WS watcher's last-processed block from disk (None if missing/stale).

    Staleness horizon is 6h: the cursor is authoritative for restart gaps up to
    that window, after which stale data would be worse than a full cold-start
    (scoring window is much larger, so the reconciliation loop will catch up).
    The startup-catchup is capped by STARTUP_MAX_CATCHUP to protect the daemon
    from chewing on a multi-thousand-block backlog at boot.
    """
    if not _LAST_BLOCK_PATH.exists():
        return None
    try:
        data = orjson.loads(_LAST_BLOCK_PATH.read_bytes())
        b = int(data.get("block", 0))
        ts = float(data.get("ts", 0))
        if time.time() - ts > 6 * 3600:
            return None
        return b if b > 0 else None
    except Exception as e:
        log.debug(f"  chain last_block load failed: {e}")
        return None


def _save_chain_last_block(block: int):
    """Atomic write of chain last_block file."""
    try:
        tmp = str(_LAST_BLOCK_PATH) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(orjson.dumps({"block": int(block), "ts": time.time()}))
        os.replace(tmp, str(_LAST_BLOCK_PATH))
    except Exception as e:
        log.debug(f"  chain last_block save failed: {e}")


def _backfill_resolutions(hours: float = 24.0, label: str = "startup"):
    """
    Scan Polygon blocks for ConditionResolution events and reconcile against
    pending_markets / resolved_markets.

    Resumes from the persisted cursor (per label). On wall-clock timeout, the
    cursor is left at the last successfully processed block so the next run
    picks up exactly where this one stopped — no blocks lost.

    Returns the count of newly resolved markets.
    """
    # Use the backfill-specific RPC list for blockNumber too — these endpoints
    # respond quickly even through VPN, unlike publicnode/drpc which can hang SSL.
    http_url = _BACKFILL_HTTP_RPCS[0]

    # Get current block — use a wall-clock-capped thread to survive SSL hangs
    import subprocess as _bfsp
    current_block = 0
    _bn_payload = '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}'
    for _rpc in _BACKFILL_HTTP_RPCS:
        try:
            _p = _bfsp.run(
                ["curl", "-s", "--max-time", "6", "--connect-timeout", "4",
                 "-X", "POST", "-H", "Content-Type: application/json",
                 "-d", _bn_payload, _rpc],
                capture_output=True, timeout=8,
            )
            current_block = int(json.loads(_p.stdout)["result"], 16)
            break
        except Exception:
            continue

    if not current_block:
        log.warning(f"  🔄 Resolution backfill ({label}): can't get block number — all RPCs failed")
        return 0

    blocks_back = int(hours * 3600 / BLOCK_TIME_SEC)
    requested_from = current_block - blocks_back
    to_block = current_block

    # Resume from saved cursor if it's within the requested window — otherwise
    # start from `requested_from` (cold-start or cursor older than window).
    cursor = _load_backfill_cursor()
    saved = cursor.get(label, 0)
    if saved and saved >= requested_from and saved <= to_block:
        from_block = saved + 1
        log.info(
            f"  🔄 Resolution backfill ({label}): resuming from cursor block {saved} "
            f"({to_block - from_block} blocks remaining of ~{hours:.0f}h window)"
        )
    else:
        from_block = requested_from
        log.info(
            f"  🔄 Resolution backfill ({label}): scanning {blocks_back} blocks "
            f"({from_block}→{to_block}, ~{hours:.0f}h)"
        )

    if from_block > to_block:
        log.info(f"  🔄 Backfill ({label}): already up to date (cursor at {saved})")
        return 0

    total_new = 0
    _backfill_deadline = time.time() + _BACKFILL_DEADLINE_SEC.get(label, 600)

    # CTF contract for ABI decoding only — no provider needed, decoding is local
    w3 = Web3()
    ctf = w3.eth.contract(address=CTF_CONTRACT, abi=CONDITION_RESOLUTION_ABI)

    def _fetch_one_chunk(preferred_url: str, f_block: int, t_block: int) -> list:
        """Fetch ConditionResolution logs via curl subprocess.
        Using curl instead of requests because NordVPN hangs SSL response bodies
        in a way that defeats requests timeouts and even concurrent.futures
        wall-clock timeouts (the hang is in the Maintenance thread itself).
        curl is killed at the OS level after --max-time, which always works.
        """
        import subprocess as _sp

        payload = json.dumps({
            "jsonrpc": "2.0", "id": 10, "method": "eth_getLogs",
            "params": [{"fromBlock": hex(f_block), "toBlock": hex(t_block),
                        "address": [CTF_CONTRACT], "topics": [CONDITION_RESOLUTION_TOPIC]}],
        })

        rpcs_to_try = [preferred_url] + [r for r in _BACKFILL_HTTP_RPCS if r != preferred_url]
        last_err: Exception = RuntimeError("No RPCs tried")

        for url in rpcs_to_try:
            try:
                proc = _sp.run(
                    ["curl", "-s", "--max-time", "8", "--connect-timeout", "5",
                     "-X", "POST", "-H", "Content-Type: application/json",
                     "-d", payload, url],
                    capture_output=True, timeout=10,
                )
                resp = json.loads(proc.stdout)
                if "error" in resp:
                    msg = resp["error"].get("message", str(resp["error"])) if isinstance(resp["error"], dict) else str(resp["error"])
                    raise RuntimeError(msg)
                return resp.get("result", [])
            except Exception as exc:
                last_err = exc
                continue
        raise last_err

    from concurrent.futures import ThreadPoolExecutor, as_completed as _asc

    chunk_start = from_block
    _skipped_chunks = 0
    last_progress_log = time.time()

    while chunk_start <= to_block:
        if time.time() > _backfill_deadline:
            log.warning(
                f"  🔄 Backfill ({label}): wall-clock timeout — cursor saved at "
                f"{cursor.get(label, 0)} (next run resumes here)"
            )
            break

        # Build a batch of up to _BACKFILL_WORKERS consecutive chunks.
        # Each chunk gets a preferred RPC (round-robin), but _fetch_one_chunk
        # will fall through to all other RPCs on failure — so a single working
        # endpoint (e.g. nodies.app) rescues every chunk.
        batch = []  # [(from_b, to_b, preferred_rpc_url), ...]
        for i in range(_BACKFILL_WORKERS):
            if chunk_start > to_block:
                break
            chunk_end = min(chunk_start + _BACKFILL_CHUNK - 1, to_block)
            preferred = _BACKFILL_HTTP_RPCS[i % len(_BACKFILL_HTTP_RPCS)]
            batch.append((chunk_start, chunk_end, preferred))
            chunk_start = chunk_end + 1

        # Fire all chunks in parallel
        raw_results: dict[tuple, list | None] = {}
        with ThreadPoolExecutor(max_workers=len(batch), thread_name_prefix="backfill") as pool:
            futs = {
                pool.submit(_fetch_one_chunk, url, f, t): (f, t)
                for f, t, url in batch
            }
            for fut in _asc(futs, timeout=60):  # 8s/RPC × up to 6 RPCs = 48s max
                f, t = futs[fut]
                try:
                    raw_results[(f, t)] = fut.result()
                except Exception as exc:
                    log.debug(f"  🔄 Chunk {f}-{t} failed: {exc}")
                    raw_results[(f, t)] = None

        # Process results in block order; stop cursor advance at first failure.
        # Always initialise relative to from_block so the progress % is never negative
        # (stale cursor values from a previous wider window are ignored for display).
        last_good_end = from_block - 1
        batch_new = 0
        for f, t, _url in batch:
            logs = raw_results.get((f, t))
            if logs is None:
                _skipped_chunks += 1
                if _skipped_chunks <= 3:
                    log.warning(f"  🔄 Skipping chunk {f}-{t} — all RPCs failed")
                elif _skipped_chunks == 4:
                    log.warning("  🔄 Suppressing further chunk-skip warnings...")
                # Don't advance past a failed chunk — cursor stays before it
                break
            # Decode logs
            for raw_log in logs:
                try:
                    evt = ctf.events.ConditionResolution().process_log(raw_log)
                    args = evt["args"]
                    condition_id = "0x" + args["conditionId"].hex()
                    payout_nums = args["payoutNumerators"]
                    if condition_id in resolved_markets:
                        continue
                    winning_idx = next((i for i, p in enumerate(payout_nums) if p > 0), None)
                    if winning_idx is None:
                        continue
                    outcome_tokens = _find_outcome_tokens_for_cid(condition_id)
                    winning_token = outcome_tokens[winning_idx] if winning_idx < len(outcome_tokens) else ""
                    block_hex = raw_log.get("blockNumber", "0x0")
                    block_num = int(block_hex, 16) if isinstance(block_hex, str) else block_hex
                    block_ts = time.time() - (current_block - block_num) * BLOCK_TIME_SEC
                    first_seen = pending_markets.get(condition_id, {}).get("first_seen", 0)
                    # P1: backfill thread mutating shared state.
                    with _STATE_LOCK:
                        resolved_markets[condition_id] = {
                            "winning_token": winning_token,
                            "winning_idx":   winning_idx,
                            "resolved_at":   block_ts,
                            "first_seen":    first_seen,
                            "payout":        [int(p) for p in payout_nums],
                            "question":      "",
                            "_source":       f"backfill_{label}",
                        }
                        pending_markets.pop(condition_id, None)
                        _dirty_cids.add(condition_id)  # Perf #8
                    _stats["resolutions"] += 1
                    total_new += 1
                    batch_new += 1
                except Exception:
                    pass
            last_good_end = t  # this chunk completed cleanly

        # Persist cursor at the end of the last contiguous successful chunk
        if last_good_end > cursor.get(label, 0):
            cursor[label] = last_good_end
            _save_backfill_cursor(cursor)

        # Throttled progress log every ~30s
        if time.time() - last_progress_log > 30:
            blocks_done = last_good_end - from_block + 1
            pct = 100 * blocks_done / max(1, to_block - from_block + 1)
            log.info(
                f"  🔄 Backfill ({label}) progress: block {last_good_end} "
                f"({pct:.1f}%, {total_new} new resolutions so far, "
                f"{len(batch)}-chunk parallel batch)"
            )
            last_progress_log = time.time()

    if total_new > 0:
        _save_resolved_markets()
        log.info(f"  🔄 Backfill ({label}): {total_new} new resolutions found, {len(resolved_markets)} total")
    else:
        log.info(f"  🔄 Backfill ({label}): no new resolutions (cursor at {cursor.get(label, 0)})")

    return total_new


def _save_resolved_markets():
    """Persist resolved_markets to disk so restarts don't lose resolution state."""
    try:
        tmp = str(_RESOLVED_STORE_PATH) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(orjson.dumps(resolved_markets))
        os.replace(tmp, str(_RESOLVED_STORE_PATH))
    except Exception as e:
        log.debug(f"  resolved_markets save failed: {e}")


def _load_resolved_markets():
    """Restore resolved_markets from disk on startup."""
    if not _RESOLVED_STORE_PATH.exists():
        return
    try:
        data = orjson.loads(_RESOLVED_STORE_PATH.read_bytes())
        if isinstance(data, dict):
            # Prune entries older than 24h to keep file bounded
            cutoff = time.time() - 86400
            resolved_markets.update({
                cid: v for cid, v in data.items()
                if v.get("resolved_at", 0) >= cutoff
            })
            log.info(f"  📋 Restored {len(resolved_markets)} resolved markets from disk")
    except Exception as e:
        log.warning(f"  resolved_markets load failed: {e}")


# ═══════════════════════════════════════════════════════════════════════════════
#  COPY-AGENT FEEDBACK — backfill wallet scores from copy_agent resolution outcomes
# ═══════════════════════════════════════════════════════════════════════════════

def _load_feedback_state():
    """Restore persisted feedback offset so daemon restart doesn't replay entire file."""
    global _feedback_processed_lines
    try:
        if _FEEDBACK_STATE_PATH.exists():
            data = orjson.loads(_FEEDBACK_STATE_PATH.read_bytes())
            _feedback_processed_lines = int(data.get("processed_lines", 0))
            log.info(f"  📡 Restored feedback offset: {_feedback_processed_lines} lines")
    except Exception as _e:
        log.debug(f"  Feedback state load failed: {_e}")
        _feedback_processed_lines = 0


def _save_feedback_state():
    """Persist feedback offset to disk."""
    try:
        tmp = str(_FEEDBACK_STATE_PATH) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(orjson.dumps({"processed_lines": _feedback_processed_lines,
                                   "saved_at": time.time()}))
        os.replace(tmp, str(_FEEDBACK_STATE_PATH))
    except Exception as _e:
        log.debug(f"  Feedback state save failed: {_e}")


def _consume_discover_feedback() -> int:
    """
    Read new entries from discover_feedback.jsonl (written by polymarket_copytrade_main.py)
    and inject them into trades_by_maker + resolved_markets so wallet scores reflect
    outcomes the daemon's own WebSocket may have missed.

    Persists the line offset to disk so daemon restarts don't replay the entire file.
    Entries older than SCORING_WINDOW_HOURS are skipped to avoid corrupting the
    rolling scoring window.

    Returns number of new entries consumed.
    """
    global _feedback_processed_lines
    if not _DISCOVER_FEEDBACK_PATH.exists():
        return 0
    try:
        with open(_DISCOVER_FEEDBACK_PATH) as _fb:
            lines = _fb.readlines()
    except Exception as _e:
        log.debug(f"  Feedback read error: {_e}")
        return 0

    total_lines = len(lines)

    # Safety: if file was truncated/rotated and is now shorter than our offset,
    # reset offset to 0 and re-process from the beginning.
    if _feedback_processed_lines > total_lines:
        log.warning(
            f"  📡 Feedback file shrank ({total_lines} < offset {_feedback_processed_lines}) "
            f"— resetting offset to 0"
        )
        _feedback_processed_lines = 0

    new_lines = lines[_feedback_processed_lines:]
    if not new_lines:
        return 0

    now = time.time()
    injected = 0
    skipped_stale = 0
    for line in new_lines:
        line = line.strip()
        if not line:
            continue
        try:
            entry = orjson.loads(line)
            # Skip entries older than the scoring window — they would pollute
            # the rolling window if re-injected after a daemon restart.
            entry_ts = float(entry.get("ts") or 0)
            if entry_ts and (now - entry_ts) > _FEEDBACK_MAX_AGE_SEC:
                skipped_stale += 1
                continue
            if _inject_feedback_entry(entry):
                injected += 1
        except Exception as _e:
            log.debug(f"  Feedback parse error: {_e}")

    _feedback_processed_lines += len(new_lines)
    if injected or skipped_stale:
        log.info(
            f"  📡 Feedback: injected {injected} outcome(s), "
            f"skipped {skipped_stale} stale (>{SCORING_WINDOW_HOURS}h old)"
        )
        _save_resolved_markets()
    _save_feedback_state()  # persist offset after every consumption
    return injected


def _inject_feedback_entry(entry: dict) -> bool:
    """
    Inject one discover_feedback entry into trades_by_maker and resolved_markets.
    Returns True if anything was actually injected (novel data).
    """
    source_wallet = entry.get("source_wallet", "")
    condition_id  = entry.get("condition_id", "")
    token_id      = entry.get("token_id", "")   # the token the source wallet bought
    result        = entry.get("result", "")
    ts            = float(entry.get("ts") or time.time())
    price         = float(entry.get("price") or 0.5)
    shares        = float(entry.get("shares") or 2.0)
    size_usdc     = float(entry.get("size_usdc") or 1.0)

    if not source_wallet or not condition_id or not token_id:
        return False
    if result not in ("WIN", "LOSS"):
        return False

    novel = False

    # ── 1. Update resolved_markets if we don't already have this condition ──
    if condition_id not in resolved_markets:
        # Determine the winning token
        outcome_tokens = _find_outcome_tokens_for_cid(condition_id)
        # Fallback: if token_cache is cold (e.g. daemon just restarted),
        # compute outcome tokens from on-chain CTF contract.
        if not outcome_tokens:
            try:
                outcome_tokens = _compute_outcome_tokens(condition_id)
            except Exception as _ot_e:
                log.debug(f"  📡 On-chain outcome token fallback failed for {condition_id[:16]}…: {_ot_e}")
                outcome_tokens = []
        if result == "WIN":
            winning_token = token_id  # the bought token won
        else:
            # Find the OTHER token (the one that won)
            winning_token = next((t for t in outcome_tokens if t != token_id), "")

        if winning_token:
            # P1: feedback thread mutating resolved_markets.
            with _STATE_LOCK:
                resolved_markets[condition_id] = {
                    "winning_token":   winning_token,
                    "resolved_at":     ts,
                    "_from_feedback":  True,
                }
                _dirty_cids.add(condition_id)  # Perf #8
            log.debug(f"  📡 Feedback resolved: {condition_id[:16]}… winner={winning_token[:12]}…")
            novel = True

    # ── 2. Inject a synthetic BUY trade for the source wallet ──
    # Only inject if the wallet is already tracked (don't invent brand-new wallets)
    # AND we don't already have this condition in their trade history.
    # P1: guard existence check + append against concurrent trade arrivals.
    with _STATE_LOCK:
        if source_wallet in trades_by_maker:
            existing_cids = {t.get("condition_id") for t in trades_by_maker[source_wallet]}
            if condition_id not in existing_cids:
                # Retrieve question string if cached
                question = ""
                meta = _token_cache.get(token_id, {})
                if meta:
                    question = meta.get("question", "")
                if not question and condition_id in resolved_markets:
                    question = resolved_markets[condition_id].get("question", "")

                trades_by_maker[source_wallet].append({
                    "token_id":     token_id,
                    "condition_id": condition_id,
                    "price":        round(price, 4),
                    "size_usdc":    round(size_usdc, 4),
                    "shares":       round(shares, 4),
                    "ts":           ts,
                    "question":     question[:120],
                    "tx_hash":      "fb",   # sentinel: feedback-injected
                    "side":         "BUY",
                })
                log.debug(f"  📡 Feedback trade: {source_wallet[:12]}… {result} {condition_id[:16]}…")
                novel = True

    return novel


# ═══════════════════════════════════════════════════════════════════════════════
#  RESOLUTION CHECKER — on-chain payoutDenominator + cached token mapping
# ═══════════════════════════════════════════════════════════════════════════════

# Polymarket uses USDC.e as collateral for CTF positions
USDC_E_COLLATERAL = Web3.to_checksum_address("0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174")

# Minimal ABI for on-chain resolution + position ID queries
_CTF_RESOLUTION_ABI = [
    {"inputs": [{"name": "conditionId", "type": "bytes32"}],
     "name": "payoutDenominator", "outputs": [{"name": "", "type": "uint256"}],
     "stateMutability": "view", "type": "function"},
    {"inputs": [{"name": "conditionId", "type": "bytes32"}, {"name": "index", "type": "uint256"}],
     "name": "payoutNumerators", "outputs": [{"name": "", "type": "uint256"}],
     "stateMutability": "view", "type": "function"},
    {"inputs": [{"name": "parentCollectionId", "type": "bytes32"},
                {"name": "conditionId", "type": "bytes32"},
                {"name": "indexSet", "type": "uint256"}],
     "name": "getCollectionId", "outputs": [{"name": "", "type": "bytes32"}],
     "stateMutability": "view", "type": "function"},
    {"inputs": [{"name": "collateralToken", "type": "address"},
                {"name": "collectionId", "type": "bytes32"}],
     "name": "getPositionId", "outputs": [{"name": "", "type": "uint256"}],
     "stateMutability": "view", "type": "function"},
]

_ctf_resolution_contract = None  # lazy init
# Cache: conditionId → {token_for_outcome_0: str, token_for_outcome_1: str}
# Persisted to disk so restarts don't have to redo thousands of eth_calls.
# Populated by _compute_outcome_tokens (on-chain) and _clob_outcome_tokens (fallback).
_cid_to_tokens: dict[str, dict[int, str]] = {}
_CID_TOKENS_FILE = _SCRIPT_DIR / "cid_to_tokens.json"
_cid_tokens_dirty = False
_cid_tokens_lock  = threading.Lock()

def _load_cid_to_tokens():
    """Load persisted cid→outcome-token cache at startup. Values written as
    {"0": "...", "1": "..."} for JSON compatibility; re-key back to int."""
    global _cid_to_tokens
    try:
        if _CID_TOKENS_FILE.exists():
            raw = json.loads(_CID_TOKENS_FILE.read_text()) or {}
            out = {}
            for cid, pair in raw.items():
                if not isinstance(pair, dict):
                    continue
                t0 = pair.get("0") or pair.get(0) or ""
                t1 = pair.get("1") or pair.get(1) or ""
                if t0 and t1:
                    out[cid] = {0: t0, 1: t1}
            _cid_to_tokens = out
            log.info(f"  🔑 loaded cid_to_tokens: {len(_cid_to_tokens)} entries")
    except Exception as e:
        log.warning(f"  cid_to_tokens load failed: {e}")
        _cid_to_tokens = {}

def _save_cid_to_tokens():
    """Atomically persist the outcome-token cache."""
    global _cid_tokens_dirty
    try:
        with _cid_tokens_lock:
            # Stringify int keys for JSON.
            dump = {
                cid: {"0": pair.get(0, ""), "1": pair.get(1, "")}
                for cid, pair in _cid_to_tokens.items()
                if pair.get(0) and pair.get(1)
            }
            fd, tmp_path = tempfile.mkstemp(
                dir=_CID_TOKENS_FILE.parent, suffix=".json.tmp", prefix="cid_tokens_"
            )
            try:
                with os.fdopen(fd, "w") as f:
                    f.write(json.dumps(dump))
                os.replace(tmp_path, _CID_TOKENS_FILE)
                tmp_path = None
            except Exception:
                if tmp_path:
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass
                raise
            _cid_tokens_dirty = False
    except Exception as e:
        log.warning(f"  cid_to_tokens save failed: {e}")

def _put_cid_to_tokens(condition_id: str, tok0: str, tok1: str):
    """Thread-safe cache write that also marks the persistence flag."""
    global _cid_tokens_dirty
    if not (tok0 and tok1):
        return
    with _cid_tokens_lock:
        existing = _cid_to_tokens.get(condition_id)
        if existing and existing.get(0) == tok0 and existing.get(1) == tok1:
            return  # already stored
        _cid_to_tokens[condition_id] = {0: tok0, 1: tok1}
        _cid_tokens_dirty = True

def _get_ctf_contract():
    global _ctf_resolution_contract
    if _ctf_resolution_contract is None:
        # No HTTPProvider — we only use this contract for local ABI-based operations,
        # never for .call() (those are done via curl subprocess to avoid VPN SSL hangs)
        _w3_local = Web3()
        _ctf_resolution_contract = _w3_local.eth.contract(address=CTF_CONTRACT, abi=_CTF_RESOLUTION_ABI)
    return _ctf_resolution_contract


def _compute_outcome_tokens(condition_id: str) -> list[str]:
    """
    Derive outcome tokens for a conditionId using on-chain view functions.

    Routing (100% on-chain, no CLOB/Gamma dependency):
      • Look up cid_metadata[cid] → (oracle, question_id)
      • If oracle == NegRiskAdapter → NegRiskAdapter.getPositionId(question_id, bool)
          returns the two ERC-1155 token IDs for (YES, NO)
      • Else (standard CTF / UMA adapter)         → CTF.getCollectionId(0x0, cid, indexSet)
          then CTF.getPositionId(USDC_E, collectionId) for indexSet ∈ {1, 2}

    If metadata is missing (we haven't captured ConditionPreparation for this
    cid yet), synchronously backfill it by scanning ConditionPreparation logs
    filtered by cid-topic. Failing that, fall back to CTF.getCollectionId
    path (which is correct for ~all non-neg-risk markets) — and log a WARN.

    Returns ["tok_outcome_0", "tok_outcome_1"]. Both empty on total failure.

    Validated 2026-04-15 against CLOB /markets responses for 8 standard
    (ctf ≡ clob ≡ on-chain trades) and 1 neg-risk (Weinstein) market.
    """
    if condition_id in _cid_to_tokens:
        cached = _cid_to_tokens[condition_id]
        out = [cached.get(0, ""), cached.get(1, "")]
        if all(out):
            return out

    cid_lc = condition_id.lower()
    meta = cid_metadata.get(cid_lc)

    # If we have no metadata, DO NOT block the hot path with a synchronous
    # ConditionPreparation log lookup. That call does `eth_getLogs` over 10M
    # blocks which most RPC providers reject (>10k limit) — each miss costs
    # ~30s of curl-subprocess retries across the pool, and score_wallets()
    # invokes this helper thousands of times per cycle. The result was the
    # main thread hanging indefinitely between restarts.
    #
    # Metadata is authoritatively populated by two out-of-band paths:
    #   • Event handlers (_handle_preparation_log, _handle_resolution_log)
    #     persist metadata as events arrive on the WS subscription.
    #   • _backfill_cid_metadata.py scans ConditionPreparation logs in
    #     500-block chunks and writes cid_metadata.json incrementally.
    # If both of those are running, any missing cid is transient — returning
    # [] here lets the upstream caller fall back to CLOB (when the env flag
    # allows it) or skip this cid's scoring contribution for one cycle.
    if not meta:
        return []

    tokens: list[str] = []
    try:
        if meta and meta.get("is_neg_risk"):
            # Neg-risk: marketId == questionId; adapter returns uint256 token ids.
            mid = meta.get("question_id") or condition_id
            t_yes = _neg_risk_get_position_id_for(mid, True)   # outcome 0 (YES)
            t_no  = _neg_risk_get_position_id_for(mid, False)  # outcome 1 (NO)
            if t_yes and t_no:
                tokens = [t_yes, t_no]
        else:
            # Standard CTF path. indexSet 1 = outcome 0, indexSet 2 = outcome 1.
            t0 = _ctf_get_position_id_for(condition_id, 1)
            t1 = _ctf_get_position_id_for(condition_id, 2)
            if t0 and t1:
                tokens = [t0, t1]

        if tokens and all(tokens):
            _put_cid_to_tokens(condition_id, tokens[0], tokens[1])
            return tokens

        if not meta:
            log.warning(
                f"  ⚠️  _compute_outcome_tokens({condition_id[:18]}…): "
                f"no cid_metadata, on-chain CTF derivation failed — returning []"
            )
        return []
    except Exception as e:
        log.debug(f"  _compute_outcome_tokens failed for {condition_id[:20]}: {e}")
        return []


def _clob_outcome_tokens(condition_id: str) -> list[str]:
    """
    Authoritative outcome-token lookup via Polymarket CLOB.
    Returns [tok_outcome_0, tok_outcome_1] in outcomes order. These are the
    REAL on-chain position IDs (NegRiskAdapter-aware), unlike the Keccak-only
    _compute_outcome_tokens helper which is wrong for neg-risk markets
    (i.e. nearly all 5-min scalper markets).
    Caches into _cid_to_tokens so repeat calls are free.
    """
    if condition_id in _cid_to_tokens:
        c = _cid_to_tokens[condition_id]
        return [c.get(0, ""), c.get(1, "")]
    try:
        # P3: reuse _CLOB_SESSION for pooled TLS instead of per-call urllib.
        url = f"https://clob.polymarket.com/markets/{condition_id}"
        r = _CLOB_SESSION.get(url, timeout=10)
        if r.status_code != 200:
            return []
        data = r.json()
        toks = data.get("tokens") or []
        if len(toks) < 2:
            return []
        # tokens come ordered by outcome index; preserve that order
        out = [str(t.get("token_id", "")) for t in toks[:2]]
        if all(out):
            _put_cid_to_tokens(condition_id, out[0], out[1])
        return out
    except Exception as e:
        log.debug(f"  _clob_outcome_tokens failed for {condition_id[:20]}: {e}")
        return []


def _find_outcome_tokens_for_cid(condition_id: str) -> list[str]:
    """Find outcome_tokens for a conditionId.

    Architectural note: outcome-token identifiers are a *mapping lookup*, not
    a *consensus truth*. The true on-chain state (payouts, resolutions, winner
    tokens) is fetched via _resolve_via_chain / _ctf_payout_*; those are the
    trading-critical reads. Token IDs themselves are just the positionId you'd
    get from CTF.getPositionId() — CLOB caches those via CDN and returns them
    in milliseconds, whereas the on-chain path requires 2-4 synchronous
    eth_calls per cid (getCollectionId + getPositionId × 2). With ~5000 unique
    cids per scoring cycle and a public RPC pool ceiling of ~20 calls/s, the
    on-chain-primary ordering turned a 5s scoring pass into a 30+ min hang.

    Order:
      1. in-process cache (_cid_to_tokens)
      2. Gamma-derived _token_cache (populated at trade time; cheap to re-use)
      3. CLOB _clob_outcome_tokens — primary (fast CDN-cached mapping)
      4. _compute_outcome_tokens — on-chain fallback when CLOB is unreachable
    """
    # In-process cache (set by any successful lookup below)
    if condition_id in _cid_to_tokens:
        c = _cid_to_tokens[condition_id]
        ot = [c.get(0, ""), c.get(1, "")]
        if all(ot):
            return ot
    # Gamma-derived per-token cache (warm from earlier trade discovery)
    for tid, meta in _token_cache.items():
        if meta.get("condition_id") == condition_id:
            ot = meta.get("outcome_tokens", [])
            if len(ot) >= 2 and all(ot):
                return ot
    # Primary: CLOB (fast, CDN-cached view of the same on-chain mapping).
    ot = _clob_outcome_tokens(condition_id)
    if len(ot) >= 2 and all(ot):
        return ot
    # Fallback: 100% on-chain derivation (NegRiskAdapter-aware via cid_metadata).
    # Reached only when CLOB is unreachable or returns malformed data.
    ot = _compute_outcome_tokens(condition_id)
    if len(ot) >= 2 and all(ot):
        log.info(
            f"  ℹ️  on-chain outcome-token fallback used for cid={condition_id[:20]}… "
            f"(CLOB unreachable)"
        )
        return ot
    return []


def _resolve_via_chain(condition_id: str) -> dict | None:
    """
    Check on-chain if a condition is resolved.
    Returns {"winning_token": str, "payout": [int,...]} or None if not resolved.

    Uses curl-subprocess RPC helpers (not web3.py .call()) — the previous
    implementation relied on an unprovisioned Web3() instance and always failed.
    """
    try:
        denom = _ctf_payout_denominator(condition_id)
        if denom is None or denom == 0:
            return None  # not resolved (or RPC unavailable)

        # Binary market: outcomes 0 and 1
        p0 = _ctf_payout_numerator(condition_id, 0)
        p1 = _ctf_payout_numerator(condition_id, 1)
        if p0 is None or p1 is None:
            return None
        payout = [p0, p1]

        # Determine winning outcome index (binary assumption consistent with rest of engine)
        winning_idx = 0 if p0 > 0 else 1

        # Map outcome index → token_id. _find_outcome_tokens_for_cid is now
        # on-chain-first (NegRiskAdapter-aware), so this is authoritative.
        outcome_tokens = _find_outcome_tokens_for_cid(condition_id)
        winning_token = ""
        if winning_idx < len(outcome_tokens):
            winning_token = outcome_tokens[winning_idx]

        return {
            "winning_token": winning_token,
            "winning_idx":   winning_idx,
            "payout":        payout,
        }
    except Exception as e:
        log.debug(f"  On-chain resolution check failed for {condition_id[:20]}: {e}")
        return None


def check_resolutions():
    """Check pending markets for resolution via on-chain payoutDenominator. Returns count."""
    newly_resolved = 0
    now = time.time()

    to_check = []
    for cid, info in list(pending_markets.items()):
        if cid in resolved_markets:
            pending_markets.pop(cid, None)  # use .pop to avoid KeyError race with backfill thread
            continue
        # Check markets >5 min old (gives resolution time to settle)
        age = now - info.get("first_seen", now)
        if age > 300:
            to_check.append(cid)

    if not to_check:
        return 0

    # Check up to 10 markets per cycle (each is an RPC call)
    for cid in to_check[:10]:
        result = _resolve_via_chain(cid)
        if not result:
            continue

        winning_token = result["winning_token"]
        if not winning_token:
            # No cached token mapping — compute on-chain (no Gamma dependency)
            ot = _compute_outcome_tokens(cid)
            if result["winning_idx"] < len(ot):
                winning_token = ot[result["winning_idx"]]

        question = pending_markets.get(cid, {}).get("question", "")

        first_seen = pending_markets.get(cid, {}).get("first_seen", 0)
        # P1: on-chain poll writer.
        with _STATE_LOCK:
            resolved_markets[cid] = {
                "winning_token": winning_token,
                "resolved_at":   now,
                "first_seen":    first_seen,
                "payout":        result["payout"],
                "question":      question,
                "_source":       "chain_poll",
            }
            pending_markets.pop(cid, None)
            _dirty_cids.add(cid)  # Perf #8
        newly_resolved += 1
        _stats["resolutions"] += 1
        log.info(
            f"  ✅ Resolved (on-chain): {question[:55] or cid[:20]}  "
            f"payout={result['payout']}  winner={'token:' + winning_token[:12] if winning_token else 'UNKNOWN'}"
        )

    if newly_resolved > 0:
        _save_resolved_markets()

    return newly_resolved


# ═══════════════════════════════════════════════════════════════════════════════
#  WALLET SCORER — Wilson Score on resolved trades
# ═══════════════════════════════════════════════════════════════════════════════

def score_wallets() -> list[dict]:
    """Score all wallets with enough resolved Short Duration trades. Returns ranked list."""
    global _mm_eviction_cache, _mm_eviction_checked, _mm_eviction_ts
    global _scoring_cycle_count, _last_scored_results

    _prune_old_trades()
    # NOTE: _rotate_chain_trades_if_needed() moved to _maintenance_loop (Perf #1)
    # to avoid blocking scoring for ~10 min during gzip+rewrite of 6GB+ file.

    # Truncate discovery_trades.jsonl to reflect current 24h window
    discovery_trades_path = _LOG_DIR / "discovery_trades.jsonl"
    try:
        discovery_trades_path.unlink(missing_ok=True)
    except Exception as e:
        log.warning(f"  ⚠️ Failed to truncate discovery_trades.jsonl: {e}")

    cutoff = time.time() - (SCORING_WINDOW_HOURS * 3600)
    results = []

    # ── Perf #8: Determine if this is a full or incremental cycle ───────────
    _scoring_cycle_count += 1
    _is_full_rescore = (
        _scoring_cycle_count % _FULL_RESCORE_INTERVAL == 1  # 1st, 7th, 13th, ...
        or not _last_scored_results                         # no cache yet
    )
    # P1: single critical section capturing dirty sets + frozen snapshots.
    # RLock allows nested acquires (e.g. _prune_old_trades inside score_wallets).
    # Under the lock every dict is immutable wrt. WS thread, so the RuntimeError
    # retry paths below are now defence-in-depth only.
    with _STATE_LOCK:
        # Snapshot dirty state and clear for next cycle
        _cycle_dirty_wallets = set(_dirty_wallets)
        _cycle_dirty_cids = set(_dirty_cids)
        _dirty_wallets.clear()
        _dirty_cids.clear()

        # Deep snapshot: dict() copies outer keys but inner lists are still shared
        # references — ChainWatcher can append to them mid-iteration. list() each
        # value to freeze a copy of the trade list at this instant.
        try:
            snapshot = {addr: list(trades) for addr, trades in list(trades_by_maker.items())}
        except RuntimeError:
            # dict changed size during iteration — retry with key-based approach
            snapshot = {}
            for addr in list(trades_by_maker.keys()):
                try:
                    snapshot[addr] = list(trades_by_maker.get(addr, []))
                except Exception:
                    pass

        # Snapshot splits_by_wallet and redemptions_by_wallet — inner dicts are
        # mutated by ChainWatcher thread; iterating a live reference raises
        # RuntimeError: dictionary changed size during iteration.
        try:
            splits_snap = {addr: dict(v) for addr, v in list(splits_by_wallet.items())}
        except RuntimeError:
            splits_snap = {}
            for addr in list(splits_by_wallet.keys()):
                try: splits_snap[addr] = dict(splits_by_wallet.get(addr, {}))
                except Exception: pass

        try:
            redeems_snap = {addr: dict(v) for addr, v in list(redemptions_by_wallet.items())}
        except RuntimeError:
            redeems_snap = {}
            for addr in list(redemptions_by_wallet.keys()):
                try: redeems_snap[addr] = dict(redemptions_by_wallet.get(addr, {}))
                except Exception: pass

    # ── Perf #7: MM eviction with caching ────────────────────────────────────
    # Full recompute every 30 min; incremental check for new wallets only.
    _t0_mm = time.monotonic()
    _now = time.time()
    funder_addrs_lc = {a.lower() for a in _FUNDER_ADDRS} if _FUNDER_ADDRS else set()
    _mm_full_recompute = (_now - _mm_eviction_ts) >= _MM_EVICTION_TTL

    # P1: iterate local `snapshot` but mutate _mm_eviction_cache/_checked and
    # pop from live trades_by_maker — guard the whole block.
    with _STATE_LOCK:
        if _mm_full_recompute:
            # Full recompute — check every wallet
            _mm_eviction_cache.clear()
            _mm_eviction_checked.clear()
            _mm_eviction_ts = _now

        mm_evicted_addrs: set[str] = set(_mm_eviction_cache)  # start with cached MMs
        _mm_new_evictions = 0
        for addr, trades in snapshot.items():
            addr_lc = addr.lower()
            if addr_lc in _mm_eviction_checked and not _mm_full_recompute:
                continue  # already checked this wallet in a previous cycle
            if not trades or addr_lc in funder_addrs_lc:
                _mm_eviction_checked.add(addr_lc)
                continue
            if len(trades) < MM_BOTH_SIDE_MIN:
                _mm_eviction_checked.add(addr_lc)
                continue
            per_cid_tokens: dict[str, set] = {}
            for t in trades:
                if t.get("side") == "BUY":
                    cid = t.get("condition_id", "")
                    tid = t.get("token_id", "")
                    if cid and tid:
                        per_cid_tokens.setdefault(cid, set()).add(tid)
            _mm_eviction_checked.add(addr_lc)
            if not per_cid_tokens:
                continue
            both_side_count = sum(1 for tids in per_cid_tokens.values() if len(tids) >= 2)
            both_side_ratio = both_side_count / len(per_cid_tokens)
            if both_side_ratio >= MM_BOTH_SIDE_RATIO:
                mm_evicted_addrs.add(addr_lc)
                _mm_eviction_cache.add(addr_lc)
                _mm_new_evictions += 1
                if _mm_full_recompute:
                    log.info(f"  🤖 MM evicted {addr[:12]} both_side={both_side_ratio:.4f} ({both_side_count}/{len(per_cid_tokens)} mkts, {len(trades)} trades)")
                trades_by_maker.pop(addr, None)  # evict from memory too
    _mm_elapsed = time.monotonic() - _t0_mm
    _mm_mode = "full" if _mm_full_recompute else "incremental"
    log.info(f"  🤖 MM filter ({_mm_mode}, {_mm_elapsed:.1f}s): {len(mm_evicted_addrs):,} evicted ({_mm_new_evictions} new), {len(snapshot) - len(mm_evicted_addrs):,} remaining")
    if _mm_full_recompute or _mm_new_evictions > 0:
        _save_mm_cache()

    # ── Perf #8: Build incremental scoring set ──────────────────────────────
    # On incremental cycles, only score wallets that: (a) received new trades,
    # (b) have trades on newly-resolved CIDs, or (c) are funder wallets.
    # On full cycles, score everything (safety net).
    if not _is_full_rescore and _last_scored_results:
        # Find wallets affected by newly-resolved CIDs
        _cid_affected_wallets: set[str] = set()
        if _cycle_dirty_cids:
            for _addr, _tlist in snapshot.items():
                if _addr.lower() in mm_evicted_addrs:
                    continue
                for _t in _tlist:
                    if _t.get("condition_id", "") in _cycle_dirty_cids:
                        _cid_affected_wallets.add(_addr)
                        break
        _incremental_addrs = _cycle_dirty_wallets | _cid_affected_wallets | funder_addrs_lc
        log.info(f"  ⚡ Incremental scoring: {len(_cycle_dirty_wallets):,} dirty wallets + {len(_cid_affected_wallets):,} cid-affected + {len(funder_addrs_lc)} funder = {len(_incremental_addrs):,} to re-score (cycle #{_scoring_cycle_count})")
    else:
        _incremental_addrs = None  # None = full score
        log.info(f"  🔄 Full re-score cycle #{_scoring_cycle_count}")

    # ── Filter 2: resolved conditions — ALL durations for scoring ──────────
    # Score wallets on ALL resolved markets (any duration) to maximise signal.
    # The copy agent downstream still only copies ≤1h (SD) trades.
    # sd_resolved_cids kept for informational logging only.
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
    log.info(f"  🔍 Scoring: {len(all_resolved_cids):,} resolved conditions ({len(sd_resolved_cids):,} SD ≤{SD_MAX_RESOLVE_SECS//3600}h)")

    _funnel_total = 0
    _funnel_empty = 0
    _funnel_mm = 0
    _funnel_prefilter_skip = 0
    _funnel_scored = 0

    # ── Perf #3: Inverted index — single pass to classify all wallets ────
    # Instead of scanning every trade per wallet in the hot loop, build
    # lookup sets once: O(total_trades) instead of O(wallets × trades).
    _t0_idx = time.monotonic()
    _wallets_with_resolved: set[str] = set()
    _wallets_with_sell: set[str] = set()
    for _addr, _tlist in snapshot.items():
        if _addr.lower() in mm_evicted_addrs or not _tlist:
            continue
        for _t in _tlist:
            _cid = _t.get("condition_id", "")
            if _cid and _cid in all_resolved_cids:
                _wallets_with_resolved.add(_addr)
                break  # one resolved trade is enough
        else:
            # no resolved trade found — check for sells
            for _t in _tlist:
                if _t.get("side") == "SELL":
                    _wallets_with_sell.add(_addr)
                    break
    # Path D: Collect unresolved CIDs from the token→cid reverse index (O(index_size),
    # not O(total_trades)). Every CID we've seen a trade for is already indexed here.
    _unresolved_cids_with_buys: set[str] = set()
    for _cid in set(_token_to_cid.values()):
        if _cid not in all_resolved_cids:
            _unresolved_cids_with_buys.add(_cid)
    _eligible_addrs = _wallets_with_resolved | _wallets_with_sell
    log.info(f"  ⚡ Pre-filter index: {len(_wallets_with_resolved):,} resolved + {len(_wallets_with_sell):,} sellers = {len(_eligible_addrs):,} eligible ({time.monotonic()-_t0_idx:.1f}s)")

    # ── Path D: Identify expired-but-unresolved markets via CLOB ──────────
    _expired_cids = _build_expired_unresolved_set(_unresolved_cids_with_buys, all_resolved_cids)
    if _expired_cids:
        # Wallets with trades on expired markets are also eligible for scoring
        _wallets_with_expired: set[str] = set()
        for _addr, _tlist in snapshot.items():
            if _addr in _eligible_addrs or _addr.lower() in mm_evicted_addrs:
                continue
            for _t in _tlist:
                _cid = _t.get("condition_id", "")
                if _cid and _cid in _expired_cids:
                    _wallets_with_expired.add(_addr)
                    break
        if _wallets_with_expired:
            _eligible_addrs = _eligible_addrs | _wallets_with_expired
            log.info(f"  ⏰ Expired-market eligibility: +{len(_wallets_with_expired):,} wallets added to eligible pool")

    # ── Perf #6: Flat metadata lookups — avoid nested dict access in hot loop ─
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
    # ─────────────────────────────────────────────────────────────────────

    for addr, trades in snapshot.items():
        _funnel_total += 1
        if not trades:
            _funnel_empty += 1
            continue
        # Skip MM-evicted wallets
        if addr.lower() in mm_evicted_addrs:
            _funnel_mm += 1
            continue

        is_funder = bool(_FUNDER_ADDRS) and addr.lower() in _FUNDER_ADDRS

        # ── Fast pre-filter via inverted index (O(1) per wallet) ─────────
        if not is_funder and addr not in _eligible_addrs:
            _funnel_prefilter_skip += 1
            continue
        # ────────────────────────────────────────────────────────────────

        # ── Perf #8: Skip non-dirty wallets on incremental cycles ────────
        if _incremental_addrs is not None and addr.lower() not in _incremental_addrs:
            _funnel_prefilter_skip += 1
            continue
        # ────────────────────────────────────────────────────────────────

        wins = 0
        losses = 0
        closed_pnl = 0.0
        total_stake = 0.0
        market_ids = set()
        entry_prices = []
        win_sizes = []
        loss_sizes = []
        recent_form = []  # last 15 outcomes (W/L string)
        pct_returns = []  # per-position % return: pnl / buy_cost

        trade_pnls = []  # accumulated in scoring loop; used for Sharpe/Sortino
        discovery_trades = []  # per-trade records for JSONL output
        # Track which (cid, tid) pairs the wallet actually BOUGHT (exchange-side).
        # Used by spread-bet detection below.
        buy_tids_by_cid: dict[str, set] = defaultdict(set)

        # ── Aggregate per (cid, tid) scoring — matches Polymarket ──────────
        # Polymarket /closed-positions is one row per (user, conditionId,
        # outcomeIndex) aggregating ALL activity across the window — BUYs,
        # SELLs, splits, merges, redemptions — into a single realizedPnl and
        # totalBought. Our scoring matches that model exactly: one closed
        # position == one trade.
        #
        # Replaced per-lot FIFO on 2026-04-15 because FIFO inflated trade
        # counts ~10-50x (one SELL broken across 10 fills counted as 10
        # trades) and the "split_sell" fallback at $0.50/share was acting as
        # a catch-all because legacy PositionSplit ABI was misdecoding
        # conditionId. See commit log.
        _addr_lc = addr.lower()
        _addr_splits   = splits_snap.get(_addr_lc, {})
        _addr_redeems  = redeems_snap.get(_addr_lc, {})

        # (cid) -> running aggregate. Switched from (cid,tid) → cid on
        # 2026-04-15 to correctly handle neg-risk "swap sides" atomic trades:
        # a wallet can SELL the winning tid and BUY the losing tid in one txn,
        # and the two flows economically offset. Per-(cid,tid) dropped the
        # SELL side entirely (in_usd≈0 filter) and booked the BUY as a
        # full-stake loss, drifting $15-45/position from chain ground truth.
        # One trade per closed cid (matches on-chain BUY+SELL+REDEEM ledger).
        positions_agg: dict[str, dict] = {}

        def _pos(_cid: str) -> dict:
            if _cid not in positions_agg:
                positions_agg[_cid] = {
                    "in_usd":            0.0,   # all costs: BUY+fee, SPLIT
                    "out_usd":           0.0,   # all proceeds: SELL-fee, REDEEM, implied close
                    "shares_by_tid":     {},    # tid -> net held shares (BUY - SELL + SPLIT - REDEEM)
                    "buy_cost_by_tid":   {},    # tid -> gross buy cost (dominant-tid detection)
                    "buy_shares_total":  0.0,   # for avg_entry
                    "first_ts":          None,
                    "last_ts":           0,
                    "question":          "",
                }
            return positions_agg[_cid]

        # 1. Exchange fills (BUY/SELL)
        for _t in trades:
            cid    = _t.get("condition_id", "")
            tid    = _t.get("token_id", "")
            if not cid or not tid:
                continue
            side   = _t.get("side", "BUY")
            size   = float(_t.get("size_usdc", 0))
            shares = float(_t.get("shares", 0))
            fee    = float(_t.get("fee_usdc", 0.0))
            ts     = _t.get("ts", 0)
            if shares <= 0:
                continue
            p = _pos(cid)
            if p["first_ts"] is None or ts < p["first_ts"]:
                p["first_ts"] = ts
            if ts > p["last_ts"]:
                p["last_ts"] = ts
            if not p["question"]:
                p["question"] = _t.get("question", "")
            if side == "BUY":
                p["in_usd"] += size + fee
                p["shares_by_tid"][tid]   = p["shares_by_tid"].get(tid, 0.0) + shares
                p["buy_cost_by_tid"][tid] = p["buy_cost_by_tid"].get(tid, 0.0) + (size + fee)
                p["buy_shares_total"]    += shares
                buy_tids_by_cid[cid].add(tid)
            else:  # SELL
                p["out_usd"] += max(size - fee, 0.0)
                p["shares_by_tid"][tid] = p["shares_by_tid"].get(tid, 0.0) - shares

        # 2. PositionSplit: X USDC → X YES shares + X NO shares (total cost $X)
        # Skip legacy broken records whose fake cid == padded USDC address.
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
            p["in_usd"] += _split_usdc        # full cost at cid level
            for _otid in _outcome_tokens:
                p["shares_by_tid"][_otid] = p["shares_by_tid"].get(_otid, 0.0) + _split_usdc

        # 3. PayoutRedemption: winning side shares → USDC 1:1 at resolution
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

        # 4. Residual closure at market resolution:
        #    residual shares on winning tid → +$1/share, losing tid → +$0.
        for cid, p in positions_agg.items():
            _wt = _winning_token_by_cid.get(cid, "")
            if not _wt:
                # Fallback: check winning_idx for edge cases
                _res = resolved_markets.get(cid)
                if not _res:
                    continue
                if "winning_idx" in _res:
                    _ot = _find_outcome_tokens_for_cid(cid)
                    _widx = _res.get("winning_idx", -1)
                    if 0 <= _widx < len(_ot):
                        _wt = _ot[_widx]
                if not _wt:
                    continue  # winner unknown — leave open
            for _tid, _shares in list(p["shares_by_tid"].items()):
                if _shares <= 1e-6:
                    continue
                if _tid == _wt:
                    p["out_usd"] += _shares   # implied $1/share
                # losing side shares expire at $0
                p["shares_by_tid"][_tid] = 0.0
            _resolved_at = _resolved_at_by_cid.get(cid, 0)
            if _resolved_at > p["last_ts"]:
                p["last_ts"] = _resolved_at

        # 4b. Expired-market closure (path D, 2026-04-17):
        #      For markets where the time window has expired but no on-chain
        #      ConditionResolution event yet, use CLOB token prices (0 or 1
        #      post-expiry) to synthetically close positions. This is the same
        #      logic as step 4 but uses CLOB prices instead of on-chain resolution.
        for cid, p in positions_agg.items():
            if cid in all_resolved_cids:
                continue  # already handled by step 4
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
                    p["out_usd"] += _shares   # winner ≈ $1/share
                elif _exp_prices.get(_tid, 0) >= 0.95:
                    p["out_usd"] += _shares   # fallback: price-based
                # losing/expired side → $0
                p["shares_by_tid"][_tid] = 0.0
            _exp_end_ts = _exp_data.get("end_date_ts", 0)
            if _exp_end_ts > p["last_ts"]:
                p["last_ts"] = _exp_end_ts

        # 5. Score each cid as ONE trade when closed or substantially exited.
        #    Close qualifies under one of four paths:
        #    (a) Resolution path — cid in all_resolved_cids (any duration).
        #        Step 4 already zeroed residuals via implied $1/share; this
        #        check is a safety net for partial-redeem edge cases.
        #    (b) Pre-resolution exit (Fix 1, 2026-04-16) — wallet sold to zero
        #        before market resolved. Requires: residual ≈ 0 AND out_usd ≥ 5%
        #        of in_usd (filters dust/rounding). direction_correct will be False
        #        (winning_token unknown at the time the wallet closed).
        #    (c) Realized-exit (2026-04-17) — wallet realized significant proceeds
        #        (out_usd ≥ 50% of in_usd) on an unresolved market. Scores the
        #        realized PnL (out_usd - in_usd) treating residual shares as $0.
        #        This is conservative: the wallet must have earned back ≥50% of
        #        cost through sells alone. Expands scoring universe from ~1,300
        #        to 5K-10K+ wallets by not requiring market resolution.
        _REALIZED_EXIT_THRESHOLD = 0.50  # out_usd / in_usd minimum for path (c)
        closed_positions: list[tuple] = []  # (cid, dom_tid, p, pnl, avg_entry)
        for cid, p in positions_agg.items():
            if p["in_usd"] <= 1e-6 or p["buy_shares_total"] <= 1e-6:
                continue
            _resolved = cid in all_resolved_cids
            _expired = cid in _expired_cids
            # Fast-path skip: unresolved/unexpired AND no meaningful sell proceeds.
            # Checked BEFORE computing _residual (expensive sum) to keep the
            # hot-path cost comparable to the pre-Fix-1 resolved-only gate.
            # Path (d) expired markets pass through — step 4b already closed them.
            if not _resolved and not _expired and p["out_usd"] < p["in_usd"] * 0.05:
                continue
            _residual = sum(s for s in p["shares_by_tid"].values() if s > 1e-6)
            _fully_closed = _residual <= max(1e-3, 1e-3 * p["buy_shares_total"])
            _exit_ratio = p["out_usd"] / p["in_usd"] if p["in_usd"] > 0 else 0
            if _resolved:
                # Path (a) Resolution: residual must be ~zero after step 4
                if not _fully_closed:
                    continue
            elif _expired and _fully_closed:
                # Path (d) Expired-market: time window passed, CLOB shows closed,
                # step 4b already zeroed residuals using CLOB token prices.
                _stats["expired_market_positions"] = _stats.get("expired_market_positions", 0) + 1
            elif _fully_closed:
                # Path (b) Pre-resolution full exit: sold to zero
                if cid in resolved_markets:
                    continue
            elif _exit_ratio >= _REALIZED_EXIT_THRESHOLD:
                # Path (c) Realized-exit: significant proceeds on unresolved market
                # Skip if market IS resolved (stale redemption proceeds, not real exits)
                if cid in resolved_markets:
                    continue
                _stats["realized_exit_positions"] = _stats.get("realized_exit_positions", 0) + 1
            else:
                continue  # doesn't qualify under any path
            # ── Phantom-share filter (2026-04-15) ─────────────────────────
            # If any tid ended net-negative, the wallet sold more shares
            # than our chain view accounts for (buys + splits). The "extra"
            # shares arrived via raw ERC-1155 TransferSingle — a multi-wallet
            # MM pattern we cannot ground-truth without also subscribing to
            # Transfer events. The sell proceeds on those phantom shares are
            # pure fiction in our ledger.
            #
            # Conservative response: skip the cid entirely. Wallets that
            # consistently exhibit this pattern will drop out of the
            # leaderboard, which is the intended effect — they're
            # farmed-inventory operations, not directionally-edged traders
            # we can copy. See memory: paisal_phantom_share_filter.md
            _phantom_tids = sum(1 for _s in p["shares_by_tid"].values() if _s < -1e-3)
            if _phantom_tids > 0:
                _stats["phantom_share_skips"] = _stats.get("phantom_share_skips", 0) + 1
                continue
            # ──────────────────────────────────────────────────────────────
            _pnl = p["out_usd"] - p["in_usd"]
            _avg_entry = p["in_usd"] / p["buy_shares_total"]
            # Dominant tid: largest gross buy cost = wallet's "intended" side
            _dom_tid = (max(p["buy_cost_by_tid"].items(), key=lambda x: x[1])[0]
                         if p["buy_cost_by_tid"] else "")
            closed_positions.append((cid, _dom_tid, p, _pnl, _avg_entry))

        # Sort chronologically by last_ts so recent_form reflects actual order
        closed_positions.sort(key=lambda x: x[2]["last_ts"])

        for cid, tid, p, pnl, avg_entry in closed_positions:
            winning_token = _winning_token_by_cid.get(cid, "")
            # For expired markets, use the CLOB winning_tid for direction_correct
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
                "wallet":           addr,
                "condition_id":     cid,
                "token_id":         tid,
                "is_win":           is_win,
                "direction_correct": direction_correct,
                "entry_price":      round(avg_entry, 6),
                "buy_cost":         round(p["in_usd"], 4),
                "sell_proceeds":    round(p["out_usd"], 4),
                "net_shares":       round(_residual_shares, 4),
                "exit_value":       round(p["out_usd"], 4),
                "pnl":              round(pnl, 4),
                "roi_pct":          round((pnl / p["in_usd"]) * 100, 2),
                "resolve_delta":    (resolved_at - first_seen) if first_seen and resolved_at else 0,
                "resolved_at":      resolved_at,
                "question":         p["question"] or resolved_markets.get(cid, {}).get("question", "") or _expired_cids.get(cid, {}).get("question", ""),
                "exit_type":        _exit_type,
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

        total = wins + losses
        if total < WILSON_MIN_RESOLVED and not is_funder:
            continue

        unique_markets = len(market_ids)

        # Write per-trade records to JSONL for qualifying wallets
        if discovery_trades:
            try:
                discovery_trades_path = _LOG_DIR / "discovery_trades.jsonl"
                with open(discovery_trades_path, "ab") as f:
                    for trade in discovery_trades:
                        f.write(orjson.dumps(trade) + b"\n")
            except Exception as e:
                log.warning(f"  ⚠️ Failed to write discovery_trades.jsonl: {e}")

        wr = wins / total if total else 0
        ws = wilson_score(wins, total)

        avg_entry   = sum(entry_prices) / len(entry_prices) if entry_prices else 0
        avg_win     = sum(win_sizes) / len(win_sizes) if win_sizes else 0
        avg_loss    = sum(loss_sizes) / len(loss_sizes) if loss_sizes else 0
        size_ratio  = avg_win / avg_loss if avg_loss > 0 else float("inf")
        avg_stake   = total_stake / total if total else 0

        ev_per_trade = closed_pnl / total if total else 0
        # Stored as ACTUAL PERCENT (0.40 fraction → 40.0). Prior code stored fraction
        # under the _pct name — caused bugs in downstream readers that did *100 or didn't.
        avg_roi_pct  = (sum(pct_returns) / len(pct_returns) * 100.0) if pct_returns else 0

        # Sharpe / Sortino — trade_pnls collected in scoring loop above

        pnl_mean = sum(trade_pnls) / len(trade_pnls) if trade_pnls else 0
        pnl_var  = sum((x - pnl_mean) ** 2 for x in trade_pnls) / len(trade_pnls) if trade_pnls else 0
        pnl_std  = math.sqrt(pnl_var) if pnl_var > 0 else 0
        down_var = sum((x - pnl_mean) ** 2 for x in trade_pnls if x < pnl_mean) / len(trade_pnls) if trade_pnls else 0
        down_std = math.sqrt(down_var) if down_var > 0 else 0

        sharpe  = pnl_mean / pnl_std if pnl_std > 0 else 0
        sortino = pnl_mean / down_std if down_std > 0 else 0
        profit_factor = sum(win_sizes) / sum(loss_sizes) if loss_sizes and sum(loss_sizes) > 0 else float("inf")

        # Kelly criterion (simplified)
        kelly = (wr - (1 - wr) / (avg_win / avg_loss)) if avg_loss > 0 and avg_win > 0 else 0

        # Recent form string (last 15)
        form_str = "".join(recent_form[-15:])

        # Disqualification checks
        disq = False
        disq_reason = ""

        # Out-of-range entry filter — evict wallets where >40% of trades land
        # outside the 0.30–0.90 copyable zone (copy agent price filter blocks
        # anything outside this range anyway).
        if not disq and entry_prices:
            out_of_range = sum(1 for ep in entry_prices if ep > 0.90 or ep < 0.30)
            oor_pct = out_of_range / len(entry_prices)
            if oor_pct > 0.40:
                disq = True
                disq_reason = f"oor_entry={oor_pct:.0%}(>{0.90}or<{0.30})"

        # Spread-bet detection: trading both sides of same market
        # Only check CIDs in market_ids (resolved + has buys) so numerator
        # and denominator use the same base. Before this fix, sell-only
        # positions inflated two_sided without increasing unique_markets.
        cid_sides = {cid: tids for cid, tids in buy_tids_by_cid.items() if cid in market_ids}
        two_sided = sum(1 for sides in cid_sides.values() if len(sides) > 1)
        if unique_markets > 0 and two_sided / unique_markets > 0.20:
            disq = True
            disq_reason = f"spread_bet={two_sided}/{unique_markets}"

        # Perfect WR guard (likely arb bot, not a signal)
        if wr == 1.0 and total >= 25:
            disq = True
            disq_reason = f"perfect_wr_{total}_trades"

        # Market concentration — compute top-market share for reporting and gating.
        _mkt_counts: dict[str, int] = defaultdict(int)
        for _t in trades:
            _mc = _t.get("condition_id", "")
            if _mc:
                _mkt_counts[_mc] += 1
        _top_mkt_pct = (max(_mkt_counts.values()) / len(trades)) if _mkt_counts and trades else 0.0

        # Market concentration guard — if >40% of resolved volume is in a
        # single market, the wallet is likely a single-thesis gambler, not
        # a diversified edge. Disqualify to prevent correlated exposure.
        if not disq and unique_markets > 0 and _top_mkt_pct > 0.40 and len(trades) >= 10:
            disq = True
            disq_reason = f"concentrated_market={_top_mkt_pct:.0%}({max(_mkt_counts.values())}/{len(trades)})"

        # Rule 2 — minimum ROI gate: avg per-trade ROI must be >= 10%.
        # Copying a wallet that averages <10% doesn't clear our cost of capital.
        if avg_roi_pct < 10.0:
            disq = True
            disq_reason = f"low_avg_roi={avg_roi_pct:.1f}%(<10%)"

        # Rule 2b — realized-ROI (PnL-per-dollar-risked) gate (FINDINGS #3,
        # 2026-04-16). avg_roi_pct is the *arithmetic mean* of per-trade
        # ROI fractions — it over-weights tiny trades and can read positive
        # while total realized PnL is deeply negative. The asymmetric-loss
        # pattern (e.g. 0xbb20: 83% WR, -$3,336; 0x6dd2: 86% WR, -$63) slips
        # past Wilson + avg_roi because many small wins offset a few huge
        # losses in the *arithmetic* mean, but the *dollar-weighted* realized
        # ROI (closed_pnl / total_stake) stays negative. Copying a wallet
        # with net-negative realized PnL is mechanically unprofitable no
        # matter how high the WR looks.
        if not disq and total_stake > 0:
            realized_roi_pct = (closed_pnl / total_stake) * 100.0
            if realized_roi_pct < 0.0:
                disq = True
                disq_reason = (
                    f"neg_realized_roi={realized_roi_pct:.1f}%"
                    f"(pnl={closed_pnl:.0f}/stake={total_stake:.0f})"
                )

        # Activity gate — require ACTIVE_MIN_TRADES within ACTIVE_WINDOW_HOURS.
        # Cold wallets (qualified by 24h Wilson but idle right now) are excluded at
        # discover-time so the leaderboard only ranks currently-tradeable signals.
        _now_ts        = time.time()
        _active_cutoff = _now_ts - (ACTIVE_WINDOW_HOURS * 3600)
        recent_count   = sum(1 for t in trades if t["ts"] >= _active_cutoff)
        if not disq and recent_count < ACTIVE_MIN_TRADES:
            disq = True
            disq_reason = f"inactive_{recent_count}/{ACTIVE_MIN_TRADES}_in_{ACTIVE_WINDOW_HOURS}h"

        # Coverage filter — if we only score a tiny fraction of a wallet's
        # total 24h trades, the sample is unreliable (biased toward wins on
        # SD markets while most activity is on non-SD markets = likely MM/arber).
        if not disq:
            total_raw = len(trades)
            if total_raw >= 50 and total > 0:
                coverage = total / total_raw
                if coverage < 0.10:
                    disq = True
                    disq_reason = f"low_coverage={total}/{total_raw}({coverage:.0%})"

        # Buy/Sell balance filter — balanced buy/sell with moderate+ volume = MM.
        # Directional traders overwhelmingly buy; MMs hedge with sells.
        if not disq:
            total_raw = len(trades)
            if total_raw >= MM_BUY_RATIO_MIN_SAMPLE:
                n_buys  = sum(1 for t in trades if t.get("side") == "BUY")
                n_sells = total_raw - n_buys
                buy_ratio = n_buys / total_raw if total_raw > 0 else 0.5
                if 0.35 <= buy_ratio <= 0.65:
                    disq = True
                    disq_reason = f"mm_balance={n_buys}b/{n_sells}s({buy_ratio:.0%}buy)"

        # Wallet-strength GBT gate (feature_lab.py, 2026-04-16).
        # Interaction-based classifier (5-fold CV AUC 0.84) catches patterns
        # the single-feature gates above miss. Dry-run on the 10-wallet verify
        # cohort showed 8/8 active wallets correctly DQ'd. See
        # agents/audits/FEATURE_IMPORTANCE.md and audits/DRY_RUN_DQ.md.
        # Fails open: if model missing or sklearn unavailable, gate no-ops.
        _wsm_score = None
        if not disq and WALLET_STRENGTH_ENABLED:
            _wsm_score = wallet_strength_score(trades)
            if _wsm_score is not None and _wsm_score < WALLET_STRENGTH_MIN:
                disq = True
                disq_reason = (
                    f"gbt_score={_wsm_score:.3f}<{WALLET_STRENGTH_MIN:.3f}"
                )

        _funnel_scored += 1
        results.append({
            "addr":             addr,
            "name":             addr[:12],  # no name from chain — use short addr
            "sd_score":         round(ws, 4),
            "wins":             wins,
            "losses":           losses,
            "total":            total,
            "win_rate":         round(wr, 4),
            "closed_pnl":      round(closed_pnl, 4),
            "total_pnl":       round(closed_pnl, 4),  # chain-only = closed = total
            "pos_pnl":         0.0,
            "sharpe":          round(sharpe, 4),
            "sortino":         round(sortino, 4),
            "profit_factor":   round(profit_factor, 4) if profit_factor != float("inf") else 99.0,
            "kelly":           round(kelly, 4),
            "ev_per_trade":    round(ev_per_trade, 4),
            "avg_roi_pct":     round(avg_roi_pct, 4),
            "pnl_stdev":       round(pnl_std, 4),
            "avg_win_size":    round(avg_win, 4),
            "avg_loss_size":   round(avg_loss, 4),
            "size_ratio":      round(size_ratio, 4) if size_ratio != float("inf") else 99.0,
            "avg_stake":       round(avg_stake, 4),
            "avg_entry_price": round(avg_entry, 4),
            "unique_markets":  unique_markets,
            "top_market_pct":  round(_top_mkt_pct, 4),
            "sd_trades":       total,
            "recent_form":     form_str,
            "gbt_strength":    round(_wsm_score, 4) if _wsm_score is not None else None,
            "disqualified":    disq,
            "disq_reason":     disq_reason,
            "appearances":     1,
            "consecutive_misses": 0,
            "first_seen":      datetime.now(timezone.utc).isoformat(),
            "stale":           False,
            "window_oldest_ts": min(t["ts"] for t in trades) if trades else 0,
            "last_trade_ts":   max(t["ts"] for t in trades) if trades else 0,
            "_source":         "chain",
        })

        # Persist disqualification records for auditing & tuning
        if disq:
            try:
                with open(_DQ_LOG_PATH, "ab") as _dqf:
                    _dqf.write(orjson.dumps({
                        "ts": time.time(), "addr": addr[:16],
                        "reason": disq_reason, "wilson": round(ws, 4),
                        "wr": round(wr, 4), "total": total,
                        "closed_pnl": round(closed_pnl, 2),
                        "top_mkt_pct": round(_top_mkt_pct, 4),
                    }) + b"\n")
            except Exception:
                pass

        if is_funder:
            _f = results.pop()
            if not _funder_stats:
                _funder_stats.clear()
                _funder_stats.update(_f)
            else:
                # Aggregate across multiple funder addresses (Safe + Signer)
                _funder_stats["wins"]      = _funder_stats.get("wins", 0) + _f.get("wins", 0)
                _funder_stats["losses"]    = _funder_stats.get("losses", 0) + _f.get("losses", 0)
                _funder_stats["total"]     = _funder_stats.get("total", 0) + _f.get("total", 0)
                _funder_stats["closed_pnl"] = round(_funder_stats.get("closed_pnl", 0) + _f.get("closed_pnl", 0), 4)
                _funder_stats["total_pnl"]  = round(_funder_stats.get("total_pnl", 0) + _f.get("total_pnl", 0), 4)
            _funder_stats["as_of"] = time.time()
            continue

    # ── Perf #8: Merge incremental results with cached full results ────────
    if _incremental_addrs is not None and _last_scored_results:
        # Build lookup of newly scored wallets
        _new_by_addr = {w["addr"].lower(): w for w in results}
        # Merge: replace cached entries with new ones, keep the rest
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
        log.info(f"  ⚡ Incremental merge: {len(_new_by_addr)} re-scored + {len(results) - len(_new_by_addr)} cached = {len(results)} total")

    # Sort by Wilson score DESC
    results.sort(key=lambda w: w["sd_score"], reverse=True)
    # Cache results for next incremental cycle
    _last_scored_results = list(results)
    log.info(f"  📊 Funnel: {_funnel_total:,} total → -{_funnel_empty:,} empty → -{_funnel_mm:,} MM → -{_funnel_prefilter_skip:,} no-resolved-cid → {_funnel_scored:,} scored")
    return results


# ═══════════════════════════════════════════════════════════════════════════════
#  LEADER FILE WRITER — compatible with polymarket_copytrade_main.py
# ═══════════════════════════════════════════════════════════════════════════════

def _load_copy_feedback() -> tuple[set, dict, dict]:
    """Load copy_score.json and return (blocked_addrs, copy_wins, copy_resolved).

    Blocking mechanisms:
    1. 2-consecutive-loss cooldown: wallet set cooldown_until > now → blocked for up to 2h.
       Cooldown lifts only when time expires. A WIN resets consec_loss_streak but does NOT
       clear cooldown_until — the ban is purely time-based.

    Copy WR tiers (raw win-rate, per-trade competitive, no minimum):
    - ≥65% → 1.10×  |  35–65% → 1.00×  |  <35% → 0.90×  |  0 resolved → 1.00×
    - Symmetric with recency tiers (both ±10%, 3 tiers).
    """
    blocked = set()
    copy_wins: dict[str, int] = {}      # addr → number of winning copies
    copy_resolved: dict[str, int] = {}  # addr → number of resolved copies
    try:
        if not _COPY_SCORE_FILE.exists():
            return blocked, copy_wins, copy_resolved
        with open(_COPY_SCORE_FILE, "rb") as f:
            cs = orjson.loads(f.read())
        now = time.time()
        scores = cs.get("scores", cs)   # handle both wrapped {"scores": {...}} and flat formats
        for addr, entry in scores.items():
            if not isinstance(entry, dict):
                continue
            addr_lc = addr.lower()

            # ── 2-consecutive-loss cooldown ──────────────────────────────
            cooldown_until = entry.get("cooldown_until", 0.0)
            if cooldown_until and cooldown_until > now:
                mins_left = int((cooldown_until - now) / 60)
                until_str = datetime.fromtimestamp(cooldown_until, tz=timezone.utc).strftime("%H:%M UTC")
                log.info(f"  ⏱ Cooldown: {addr[:12]} — {mins_left}m left (until {until_str})")
                blocked.add(addr_lc)
                continue

            # ── Per-trade copy WR data ───────────────────────────────────
            _cw = entry.get("copy_wins", 0)
            _cr = entry.get("copy_resolved", 0)
            if _cr > 0:
                copy_wins[addr_lc] = _cw
                copy_resolved[addr_lc] = _cr
    except Exception:
        pass
    return blocked, copy_wins, copy_resolved


# ═════════════════════════════════════════════════════════════════════════════════
#  FUNDER RESOLUTION TRACKER — on-chain WIN/LOSS for our own positions
# ════════════════════════════════════════════════════════════════════════════════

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

if _FUNDER_ADDRS:
    _load_funder_resolved_keys()
    _signer_short = _FUNDER_SIGNER_ADDR[:12] if _FUNDER_SIGNER_ADDR else "none"
    _safe_short = _FUNDER_ADDR[:12] if _FUNDER_ADDR else "none"
    log.info(f"  Funder tracking: Safe={_safe_short}  Signer={_signer_short}")


def _check_funder_resolutions() -> int:
    """Check if any newly resolved markets involve our funder's positions.
    Write outcomes to funder_resolutions.jsonl for the copy agent to consume.
    Returns count of new outcomes written."""
    if not _FUNDER_ADDRS:
        return 0

    # Merge trades from both funder (Safe) and signing EOA addresses
    funder_trades = list(trades_by_maker.get(_FUNDER_ADDR, []))
    if _FUNDER_SIGNER_ADDR and _FUNDER_SIGNER_ADDR != _FUNDER_ADDR:
        funder_trades = funder_trades + list(trades_by_maker.get(_FUNDER_SIGNER_ADDR, []))
    if not funder_trades:
        return 0

    written = 0
    entries = []

    # Build positions from funder trades (same logic as score_wallets)
    positions: dict[str, dict[str, dict]] = defaultdict(lambda: defaultdict(
        lambda: {"buy_shares": 0.0, "buy_cost": 0.0, "sell_shares": 0.0, "sell_proceeds": 0.0}
    ))
    for t in list(funder_trades):  # list() to snapshot — ChainWatcher may append
        cid  = t.get("condition_id", "")
        tid  = t.get("token_id", "")
        side = t.get("side", "BUY")
        if not cid or cid not in resolved_markets:
            continue
        dedup_key = f"{cid}:{tid}"
        if dedup_key in _funder_resolved_keys:
            continue
        if side == "BUY":
            positions[cid][tid]["buy_shares"] += t.get("shares", 0)
            positions[cid][tid]["buy_cost"]   += t.get("size_usdc", 0)
        else:
            positions[cid][tid]["sell_shares"]   += t.get("shares", 0)
            positions[cid][tid]["sell_proceeds"] += t.get("size_usdc", 0)

    for cid, token_positions in positions.items():
        resolution = resolved_markets.get(cid)
        if not resolution:
            continue
        winning_token = resolution.get("winning_token", "")
        if not winning_token:
            # Try to compute from on-chain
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

            icon = "\u2705" if is_win else "\u274c"
            label = "WIN" if is_win else "LOSS"
            log.info(
                f"  {icon} Funder {label}: "
                f"{question[:50] or cid[:20]} pnl=${pnl:.2f}"
            )

    if entries:
        try:
            # Atomic append: build full payload in memory, write in one call,
            # fsync before returning. A crash mid-write (previously silent)
            # left a partial line that _load_funder_resolved_keys silently
            # skipped → dedup miss → duplicate entry on next cycle.
            _payload = "".join(orjson.dumps(e).decode() + "\n" for e in entries)
            with open(_FUNDER_RESOLUTIONS_PATH, "a") as f:
                f.write(_payload)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError:
                    pass   # fsync not always supported on all FS; best-effort
        except Exception as err:
            log.error(f"  Failed to write funder resolutions: {err}")

    return written


def write_leader_file(scored: list[dict]):
    """Write wilson_leader.json in the format the copy agent expects."""
    copy_blocked, copy_wins, copy_resolved = _load_copy_feedback()

    # Apply gates — tally rejection reasons for diagnostics
    gated = []
    _gate_counts = {"disq": 0, "copy_blocked": 0}
    _now = time.time()
    for w in scored:
        if w["disqualified"]:
            _gate_counts["disq"] += 1
            continue
        if w["addr"].lower() in copy_blocked:
            log.info(f"  🚫 Copy-blocked: {w['addr'][:12]} (copy feedback)")
            _gate_counts["copy_blocked"] += 1
            continue

        # ── Copy WR multiplier — per-trade competitive, applied to leaderboard_score ──
        # Raw WR tiers: ≥65% → 1.10, 35–65% → 1.00, <35% → 0.90, 0 resolved → 1.00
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
    # Detailed disq breakdown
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
    log.info(f"  📊 ROI distribution: {_roi_positive} positive / {_roi_negative} negative out of {len(scored)} scored"
             + (f"  |  {' | '.join(_exit_parts)}" if _exit_parts else ""))
    log.info(f"  📊 Token cache: {_stats.get('cache_hits',0)} hits / {_stats.get('cache_misses',0)} misses "
             f"({len(_token_to_cid)} token→cid mappings)")
    if _disq_reasons:
        log.info(f"  📊 Disq reasons: {', '.join(f'{k}={v}' for k, v in sorted(_disq_reasons.items(), key=lambda x: -x[1]))}")

    if not gated:
        log.info(f"  Gate breakdown: disq={_gate_counts['disq']} copy_blocked={_gate_counts['copy_blocked']}")
        # Log top 5 scored wallets for visibility
        for _w in scored[:5]:
            log.info(f"    sample: {_w['addr'][:14]} wilson={_w['sd_score']:.3f} W{_w['wins']}/L{_w['losses']} roi={_w.get('avg_roi_pct',0):+.1f}% disq={_w['disqualified']}({_w.get('disq_reason','')})")

    # ── LEADERBOARD LAYER ────────────────────────────────────────────────────
    # Discover already gated on activity + quality. Leaderboard only ranks those
    # survivors by expected profitability — no recency term (every wallet here is
    # active by definition after the ACTIVE_MIN_TRADES/ACTIVE_WINDOW_HOURS gate).
    #
    # leaderboard_score = sd_score × roi_mult × copy_pnl_mult
    #   sd_score      : pure Wilson — carried from discover, never modified
    #   roi_mult      : tiered on avg_roi_pct (actual % gain on capital per trade)
    #                   >100% → 1.20 | 50-100% → 1.10 | 10-50% → 1.00 | 0-10% → 0.90
    #                   <0% → already disqualified upstream (negative_avg_roi)
    #   copy_pnl_mult : 1.10 (WR≥65%) / 1.00 (35-65%) / 0.90 (<35%) — set above in copy-feedback gate
    # This score is used ONLY for leaderboard ordering — never fed back into discover.
    ranked_by_wilson = list(gated)

    # Snapshot CB-3 blocked addresses once per cycle (cheap file read).
    _cb3_blocked_addrs = _load_cb_skipped_addrs()

    def _compute_leaderboard_score(w: dict) -> float:
        """Pure function: compute leaderboard_score for one wallet.
        Mutates w to store roi_mult alongside the score. Returns the score.

        Option A: if the wallet is currently in the copy agent's CB-3 skip
        window, force leaderboard_score to 0 so it sinks to the bottom of the
        50. Flag is stored on the wallet dict for dashboard visibility.
        """
        def _roi_mult(avg_roi_pct: float) -> float:
            if avg_roi_pct > 100: return 1.20
            if avg_roi_pct > 50:  return 1.10
            if avg_roi_pct > 10:  return 1.00
            return 0.90
        _rom = _roi_mult(w.get("avg_roi_pct", 0))
        _cm  = w.get("copy_pnl_mult", 1.0)
        w["roi_mult"]     = _rom
        _is_cb3 = str(w.get("addr", "")).lower() in _cb3_blocked_addrs
        w["cb3_blocked"] = _is_cb3
        if _is_cb3:
            score = 0.0
        else:
            score = round(w["sd_score"] * _rom * _cm, 4)
        w["leaderboard_score"] = score
        return score

    for _rw in ranked_by_wilson:
        _compute_leaderboard_score(_rw)
    ranked_by_wilson.sort(key=lambda w: w["leaderboard_score"], reverse=True)
    if _cb3_blocked_addrs:
        log.info(f"  CB-3 blocked wallets zeroed in leaderboard: {len(_cb3_blocked_addrs)}")

    # ── Enrich wallets with Polymarket usernames (cached — free after first run) ──
    # Fetches /public-profile for any address not yet in _username_cache.
    # Runs in parallel (up to 5 threads) so max ~20 calls on first cycle.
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
        log.info(f"  👤 Usernames: fetched {_fetched}/{len(_to_fetch)} from Polymarket")
        _save_username_cache()
    # Inject username into wallet dicts (only set if non-empty)
    for _rw in ranked_by_wilson:
        _un = _username_cache.get(_rw["addr"].lower(), "")
        if _un:
            _rw["username"] = _un

    # Leader = best Wilson score
    leader = ranked_by_wilson[0] if ranked_by_wilson else {}

    # Full ranked list — leaderboard_score sorted (copy agent reads this)
    ranked = ranked_by_wilson[:LEADERBOARD_SIZE]

    output = {
        "generated_at":     datetime.now(timezone.utc).isoformat(),
        "leader":           leader,
        "leader_method":    "chain_wilson",
        "ranked_by_wilson": ranked_by_wilson[:LEADERBOARD_SIZE],
        "ranked":           ranked,
        "_source":          "polymarket_copytrade_chain_discover",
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
                f"  📊 Leader: {leader.get('name', '?')}  "
                f"Wilson={leader.get('sd_score', 0):.3f}  "
                f"W/L={leader.get('wins', 0)}/{leader.get('losses', 0)}  "
                f"avg={leader.get('avg_roi_pct', 0):+.1f}%  "
                f"({len(gated)} gated, {len(scored)} total)"
            )
        else:
            log.info(f"  📊 No qualifying leader ({len(scored)} scored, {len(gated)} gated)")
    except Exception as e:
        log.warning(f"  Leader file write failed: {e}")


# ═══════════════════════════════════════════════════════════════════════════════
#  CHAIN WATCHER — subscribes to Polygon blocks, processes ALL OrderFilled
# ═══════════════════════════════════════════════════════════════════════════════

class SDChainWatcher(threading.Thread):
    """
    Background daemon — subscribes to Polygon newHeads via WebSocket,
    fetches ALL OrderFilled logs per block, filters to Short Duration markets,
    accumulates trades per maker for scoring.
    """

    def __init__(self):
        super().__init__(daemon=True, name="SDChainWatcher")
        self._stop_evt  = threading.Event()
        # Set when the startup gap-fill (cursor→head) finishes — reconcile loop
        # waits on this so it doesn't double-process the same blocks.
        self._startup_done = threading.Event()
        # Tracks the last block covered by reconcile — ensures no gap between
        # consecutive scans even when scans take longer than one block interval.
        self._last_reconcile_to: int = 0
        self._w3_http   = Web3(Web3.HTTPProvider(HTTP_PRIMARY, request_kwargs={"timeout": 10}))
        self._http_url  = HTTP_RPCS[0]
        self._http_idx  = 0   # index into HTTP_RPCS for round-robin rotation
        # Persistent HTTP session — reuses TCP connections across RPC calls
        self._http_session = requests.Session()
        self._http_session.headers.update({"Content-Type": "application/json"})
        self._contract_std = self._w3_http.eth.contract(address=EXCHANGE_STANDARD, abi=ORDER_FILLED_ABI)
        self._contract_neg = self._w3_http.eth.contract(address=EXCHANGE_NEG_RISK,  abi=ORDER_FILLED_ABI)
        self._contract_ctf = self._w3_http.eth.contract(address=CTF_CONTRACT, abi=CONDITION_RESOLUTION_ABI)
        self._contract_ctf_prep = self._w3_http.eth.contract(address=CTF_CONTRACT, abi=CONDITION_PREPARATION_ABI)
        # CTF position-lifecycle decoders (split / merge / redeem)
        self._contract_ctf_split  = self._w3_http.eth.contract(address=CTF_CONTRACT, abi=POSITION_SPLIT_ABI)
        self._contract_ctf_merge  = self._w3_http.eth.contract(address=CTF_CONTRACT, abi=POSITIONS_MERGE_ABI)
        self._contract_ctf_redeem = self._w3_http.eth.contract(address=CTF_CONTRACT, abi=PAYOUT_REDEMPTION_ABI)
        # Resume cursor across restarts — only restored if it's <1h stale
        # (else the gap would exceed _fill_gap's MAX_CATCH_UP cap anyway, and
        # the backfill thread will catch up on the gap via getLogs).
        self._last_block: int | None = _load_chain_last_block()
        if self._last_block:
            log.info(f"  ⛓️  Restored chain cursor: block {self._last_block} (from disk)")
        self._last_block_save_ts = 0.0   # throttle disk writes — every 5s max

        # Persistent block-timestamp LRU cache — shared across reconciles.
        # Bounded at 10K blocks (~5 hrs of polygon blocks). Prevents repeated
        # RPC calls for same block across reconcile cycles.
        from collections import OrderedDict as _OD
        self._block_ts_cache: _OD = _OD()
        self._block_ts_cache_max = 10_000
        self._consecutive_log_failures = 0
        self._ws_url    = WS_PRIMARY

    def _persist_last_block(self):
        """Save self._last_block to disk, throttled to once per 5 seconds."""
        if self._last_block is None:
            return
        now = time.time()
        if now - self._last_block_save_ts < 5.0:
            return
        self._last_block_save_ts = now
        _save_chain_last_block(self._last_block)

    def stop(self):
        self._stop_evt.set()

    def run(self):
        _backoff = 2
        # Wider rotation — public Polygon WS endpoints all drop connections
        # under sustained subscriptions; rotating across several keeps a live
        # one in play. Gap-fill (getLogs) recovers any blocks missed mid-drop.
        _ws_urls = [
            WS_PRIMARY,                                   # drpc
            WS_FALLBACK,                                  # publicnode bor-rpc
            "wss://polygon-bor.publicnode.com",
            "wss://polygon-mainnet.public.blastapi.io",
            "wss://polygon.gateway.tenderly.co",
        ]
        _url_idx = 0
        while not self._stop_evt.is_set():
            self._ws_url = _ws_urls[_url_idx % len(_ws_urls)]
            try:
                self._ws_loop()
                _backoff = 2  # reset on clean exit
                _url_idx = 0  # reset to primary on clean exit
            except Exception as e:
                log.warning(f"  ⛓️  WS loop crashed: {e} — reconnecting in {_backoff}s")
                _url_idx += 1  # rotate to next endpoint on failure
                _backoff = min(_backoff * 2, 10)
            if not self._stop_evt.is_set():
                self._stop_evt.wait(_backoff)

    def _ws_loop(self):
        log.info(f"  ⛓️  Connecting WS: {self._ws_url}")
        ws = websocket.create_connection(
            self._ws_url,
            timeout=10,
            sslopt={"cert_reqs": ssl.CERT_NONE},
        )
        try:
            # Initialize _last_block if needed.
            #
            # Priority order:
            #   1. Persistent cursor on disk (loaded in __init__ — already set
            #      if available and <6h old). We then trigger a gap-fill for
            #      [cursor+1, head] so the restart window is not dropped.
            #   2. Fresh start: head - STARTUP_LOOKBACK (only when no cursor).
            if self._last_block is None:
                try:
                    head = self._get_current_block()
                    self._last_block = head - STARTUP_LOOKBACK
                    log.info(f"  ⛓️  Cold start: block {self._last_block} (no cursor on disk)")
                except Exception as e:
                    log.warning(f"  ⛓️  _get_current_block failed ({e}) — will start from first log events")
                # No cursor → nothing to fill; mark startup done immediately.
                self._startup_done.set()
            else:
                # Cursor restored from disk — fill the gap [cursor+1, head]
                # in a background thread so the WS subscription starts
                # immediately (no blocking before the first subscribe call).
                cursor_at_start = self._last_block

                def _do_startup_gap_fill():
                    try:
                        head = self._get_current_block()
                        gap_from = cursor_at_start + 1
                        if head > gap_from:
                            if (head - gap_from) > STARTUP_MAX_CATCHUP:
                                log.warning(
                                    f"  ⛓️  Startup cursor {cursor_at_start} is "
                                    f"{head - gap_from} blocks stale — capping to "
                                    f"last {STARTUP_MAX_CATCHUP} blocks"
                                )
                                gap_from = head - STARTUP_MAX_CATCHUP
                            log.info(
                                f"  ⛓️  Startup gap-fill (bg): cursor {cursor_at_start} → head {head} "
                                f"({head - gap_from + 1} blocks)"
                            )
                            try:
                                self._fill_gap(gap_from, head)
                            except Exception as e:
                                log.error(f"  ⛓️  Startup gap-fill failed: {type(e).__name__}: {e}")
                        else:
                            log.info(f"  ⛓️  Startup: cursor at head, no gap to fill")
                    except Exception as e:
                        log.warning(f"  ⛓️  Startup head-check failed ({e})")
                    finally:
                        self._startup_done.set()
                        log.info("  ⛓️  Startup gap-fill done — LogReconcile may now start")

                threading.Thread(
                    target=_do_startup_gap_fill, daemon=True,
                    name="StartupGapFill"
                ).start()
                log.info(f"  ⛓️  Restored cursor {cursor_at_start} — startup gap-fill running in background")
            
            # P8: pipeline all six eth_subscribe requests — fire sends in a
            # burst, then drain responses by request-id correlation. Used to
            # be 7 serial round trips (~800–2000ms total on a public relay);
            # pipelining brings it to roughly one RTT.
            #
            # Gotcha: the first subscribe becomes active as soon as the relay
            # sends its response, so event frames can arrive interleaved with
            # the remaining subscribe confirmations. We buffer those events
            # and replay them into the main receive loop below.
            sub_map: dict[str, str] = {}  # sub_id → handler_type
            _sub_requests: list[tuple[int, str, list]] = [
                (1,  "trade",             ["logs", {"address": EXCHANGE_ADDRESSES, "topics": [ORDER_FILLED_TOPIC]}]),
                (2,  "resolution",        ["logs", {"address": [CTF_CONTRACT],     "topics": [CONDITION_RESOLUTION_TOPIC]}]),
                (3,  "preparation",       ["logs", {"address": [CTF_CONTRACT],     "topics": [CONDITION_PREPARATION_TOPIC]}]),
                (31, "position_split",    ["logs", {"address": [CTF_CONTRACT],     "topics": [POSITION_SPLIT_TOPIC]}]),
                (32, "positions_merge",   ["logs", {"address": [CTF_CONTRACT],     "topics": [POSITIONS_MERGE_TOPIC]}]),
                (33, "payout_redemption", ["logs", {"address": [CTF_CONTRACT],     "topics": [PAYOUT_REDEMPTION_TOPIC]}]),
                (4,  "newheads",          ["newHeads"]),
            ]
            _type_by_id = {rid: t for rid, t, _ in _sub_requests}
            _pending_ids = {rid for rid, _, _ in _sub_requests}

            # Fire every subscribe back-to-back without waiting for any reply.
            for _rid, _type, _params in _sub_requests:
                ws.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id":      _rid,
                    "method":  "eth_subscribe",
                    "params":  _params,
                }))

            # Drain responses, buffering any event frames that arrive early.
            _early_events: list[dict] = []
            _sub_deadline = time.monotonic() + 15.0  # hard ceiling on the handshake
            while _pending_ids:
                if time.monotonic() > _sub_deadline:
                    raise RuntimeError(
                        f"eth_subscribe handshake timed out, pending ids={_pending_ids}"
                    )
                try:
                    _frame = _json_loads(ws.recv())
                except websocket.WebSocketTimeoutException:
                    continue
                # Response frames carry "id"; event frames carry "method":"eth_subscription".
                _rid = _frame.get("id")
                if _rid in _pending_ids:
                    if "error" in _frame:
                        raise RuntimeError(
                            f"eth_subscribe({_type_by_id[_rid]}) error: {_frame['error']}"
                        )
                    _sub_id = _frame.get("result")
                    if _sub_id:
                        sub_map[_sub_id] = _type_by_id[_rid]
                        log.info(f"  ⛓️  Subscribed to {_type_by_id[_rid]} (sub={_sub_id})")
                    _pending_ids.discard(_rid)
                elif _frame.get("method") == "eth_subscription":
                    _early_events.append(_frame)
            
            # P4: raise recv timeout 15s → 60s and ping periodically to keep
            # the TCP path warm. A 15s timeout was triggering spurious
            # reconnects during quiet periods (no events, no frame = timeout);
            # 60s gives normal market ebbs room while still catching a dead
            # socket within a single scoring cycle. We also pro-actively ping
            # the relay every 20s so NATs/load-balancers won't idle-close us.
            _WS_RECV_TIMEOUT = 60.0
            _WS_PING_EVERY   = 20.0
            ws.settimeout(_WS_RECV_TIMEOUT)
            _last_stats_block = 0  # monotonic — counts each new block exactly once
            _last_ping_at: float = time.monotonic()

            # P8 tail: dispatch is now a nested closure so the buffered
            # _early_events (events that arrived interleaved with subscribe
            # responses) AND the main recv loop share one code path. Without
            # this replay, any log frame that landed between sends #1..#N
            # of the handshake would be silently dropped.
            def _dispatch_ws_msg(msg: dict) -> None:
                """Route a parsed eth_subscription frame to its handler."""
                nonlocal _last_stats_block
                if msg.get("method") != "eth_subscription":
                    return
                sub_id = msg["params"].get("subscription")
                handler_type = sub_map.get(sub_id)
                if not handler_type:
                    return

                if handler_type == "newheads":
                    # Heartbeat + gap detection — trigger _fill_gap if blocks were skipped
                    # Use .get() — some WS providers omit "result" key or use "data"
                    _nh_obj = (
                        msg["params"].get("result")
                        or msg["params"].get("data")
                        or {}
                    )
                    block_hex = _nh_obj.get("number", "0x0")
                    block_num = int(block_hex, 16)
                    if self._last_block is not None and block_num > self._last_block + 1:
                        gap_size = block_num - self._last_block - 1
                        log.warning(f"  ⛓️  Block gap detected: {self._last_block} → {block_num} ({gap_size} blocks missed)")
                        # Run gap-fill in a background thread so it does NOT block
                        # the WS recv loop.  Blocking here causes cascading gap
                        # detections: while _fill_gap runs no WS messages are read,
                        # so _last_block stays stale and the next newHead immediately
                        # re-triggers another (duplicate) gap-fill for overlapping blocks.
                        _gf_from = self._last_block + 1
                        _gf_to   = block_num - 1
                        threading.Thread(
                            target=self._fill_gap,
                            args=(_gf_from, _gf_to),
                            daemon=True,
                            name="IngestGapFill",
                        ).start()
                    if self._last_block is None or block_num > self._last_block:
                        self._last_block = block_num
                    self._persist_last_block()
                    return

                # Log event (trade, resolution, preparation, split, merge, redeem)
                raw_log = msg["params"].get("result") or msg["params"].get("data")
                if not raw_log:
                    return  # malformed frame — skip
                block_hex = raw_log.get("blockNumber", "0x0")
                block_num = int(block_hex, 16)

                # Update _last_block tracking
                if self._last_block is None or block_num > self._last_block:
                    self._last_block = block_num
                    self._persist_last_block()

                # Track blocks for stats (monotonic — each new block counted once)
                if block_num > _last_stats_block:
                    _last_stats_block = block_num
                    _stats["blocks_processed"] += 1

                # Use current time as timestamp (eth_subscribe logs don't include block timestamp)
                block_ts = time.time()

                if handler_type == "preparation":
                    self._handle_preparation_log(raw_log)
                elif handler_type == "trade":
                    if self._handle_trade_log(raw_log, block_ts):
                        _stats["events_sd"] += 1
                    else:
                        _stats["events_non_sd"] += 1
                    _stats["events_total"] += 1
                elif handler_type == "resolution":
                    self._handle_resolution_log(raw_log, block_ts)
                elif handler_type == "position_split":
                    self._handle_position_split_log(raw_log, block_ts)
                elif handler_type == "positions_merge":
                    self._handle_positions_merge_log(raw_log, block_ts)
                elif handler_type == "payout_redemption":
                    self._handle_payout_redemption_log(raw_log, block_ts)

            # Replay any event frames that arrived while we were still
            # draining subscribe responses. Must happen BEFORE we enter
            # the main recv loop so ordering vs. live events is preserved.
            if _early_events:
                log.info(
                    f"  ⛓️  Replaying {len(_early_events)} event(s) "
                    f"buffered during subscribe handshake"
                )
                for _buffered_msg in _early_events:
                    try:
                        _dispatch_ws_msg(_buffered_msg)
                    except Exception as _ee:
                        log.warning(
                            f"  ⛓️  Error dispatching buffered event: "
                            f"{type(_ee).__name__}: {_ee}"
                        )
                _early_events.clear()

            while not self._stop_evt.is_set():
                # Send a ping to keep the socket alive if nothing has arrived
                # for a while. Relays echo these quickly, so the next recv
                # call will pick up the pong without extra logic on our side.
                if time.monotonic() - _last_ping_at >= _WS_PING_EVERY:
                    try:
                        ws.ping()
                    except Exception as _pe:
                        log.debug(f"  ⛓️  WS ping failed: {_pe}")
                    _last_ping_at = time.monotonic()

                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    log.warning(f"  ⛓️  WS timeout — no event in {_WS_RECV_TIMEOUT:.0f}s, reconnecting")
                    break

                # P7: hot-path JSON parse — orjson is ~3-10x faster than stdlib
                # and this loop receives every on-chain event. _json_loads handles
                # both str and bytes payloads and falls back to json if orjson
                # import failed.
                _dispatch_ws_msg(_json_loads(raw))
        
        finally:
            try:
                ws.close()
            except Exception:
                pass

    def _fill_gap(self, from_block: int, to_block: int):
        """
        Fill a gap detected on WS reconnect using HTTP getLogs.

        Strategy (post-audit hardening v2):
          - MAX_CATCH_UP raised to 10800 blocks (~6h) so restarts recover the
            full window that the API reconcile covers — no more permanent gaps.
          - Batched into GAP_FILL_BATCH chunks (50 blocks each) to stay within
            public-RPC response-size limits (~8k events/batch worst case).
          - Each batch is processed immediately so partial failure still recovers
            earlier blocks.
          - Iterates ALL _BACKFILL_HTTP_RPCS per batch on failure, with
            escalating timeouts.
        """
        MAX_CATCH_UP = 10_800          # ~6 hours at 2s/block
        GAP_FILL_BATCH = 50            # blocks per getLogs call

        if (to_block - from_block) > MAX_CATCH_UP:
            log.warning(f"  ⛓️  Block gap {to_block - from_block} blocks — capping catch-up to {MAX_CATCH_UP}")
            from_block = to_block - MAX_CATCH_UP

        gap_span = to_block - from_block + 1
        log.info(f"  ⛓️  Gap-filling blocks {from_block}-{to_block} ({gap_span} blocks) via HTTP getLogs (batch={GAP_FILL_BATCH})")

        # Escalating timeouts (s) across RPC attempts per batch.
        timeouts = [8, 12, 20]

        total_trade_logs = 0
        total_ctf_logs = 0
        batch_ok_count = 0
        batch_fail_count = 0

        # Process in batches — each batch is self-contained (fetch + process + advance cursor).
        batch_start = from_block
        while batch_start <= to_block:
            batch_end = min(batch_start + GAP_FILL_BATCH - 1, to_block)

            # ── Fetch trade logs for this batch ─────────────────────────────
            trade_logs: list = []
            trade_ok = False
            last_err: str = ""
            for attempt_idx, rpc_url in enumerate(_BACKFILL_HTTP_RPCS):
                tmo = timeouts[min(attempt_idx, len(timeouts) - 1)]
                try:
                    trade_logs = self._get_trade_logs(batch_start, batch_end, rpc_url=rpc_url, timeout=tmo)
                    trade_ok = True
                    self._consecutive_log_failures = 0
                    break
                except Exception as e:
                    last_err = f"{type(e).__name__}: {e}"
                    continue

            if not trade_ok:
                self._consecutive_log_failures += 1
                log.warning(f"  ⛓️  Gap-fill batch {batch_start}-{batch_end} trade logs FAILED: {last_err}")

            # ── Fetch CTF logs for this batch ───────────────────────────────
            ctf_logs: dict = {"resolution": [], "preparation": [],
                              "split": [], "merge": [], "redeem": []}
            ctf_ok = False
            for attempt_idx, rpc_url in enumerate(_BACKFILL_HTTP_RPCS):
                tmo = timeouts[min(attempt_idx, len(timeouts) - 1)]
                try:
                    ctf_logs = self._get_ctf_logs(batch_start, batch_end, rpc_url=rpc_url, timeout=tmo)
                    ctf_ok = True
                    break
                except Exception as e:
                    continue
            if not ctf_ok:
                log.debug(f"  ⛓️  Gap-fill batch {batch_start}-{batch_end} CTF logs FAILED")

            # ── Process this batch immediately ──────────────────────────────
            # Preparation FIRST (populates _token_to_cid before trades need it).
            for raw_log in ctf_logs.get("preparation", []):
                self._handle_preparation_log(raw_log)

            block_ts = time.time()
            if trade_logs:
                sd_count = 0
                for raw_log in trade_logs:
                    if self._handle_trade_log(raw_log, block_ts):
                        sd_count += 1
                _stats["events_total"]  += len(trade_logs)
                _stats["events_sd"]     += sd_count
                _stats["events_non_sd"] += len(trade_logs) - sd_count
                total_trade_logs += len(trade_logs)

            for raw_log in ctf_logs.get("resolution", []):
                self._handle_resolution_log(raw_log, block_ts)
            for raw_log in ctf_logs.get("split", []):
                self._handle_position_split_log(raw_log, block_ts)
            for raw_log in ctf_logs.get("merge", []):
                self._handle_positions_merge_log(raw_log, block_ts)
            for raw_log in ctf_logs.get("redeem", []):
                self._handle_payout_redemption_log(raw_log, block_ts)
            total_ctf_logs += sum(len(v) for v in ctf_logs.values())

            # ── Advance cursor on success ───────────────────────────────────
            if trade_ok or ctf_ok:
                self._last_block = batch_end
                batch_ok_count += 1
            elif self._consecutive_log_failures >= 3:
                log.warning(f"  ⛓️  {self._consecutive_log_failures} consecutive all-RPC failures — "
                            f"skipping batch {batch_start}-{batch_end}")
                # Dead-letter: persist skipped block range so it can be replayed
                # later. Previously these blocks were LOST — no trade, no CTF
                # event, no recovery. Operators can re-run a reconcile over the
                # file's contents to recover.
                try:
                    _dlq = _AGENTS_DATA / "ingest_dlq.jsonl"
                    with open(_dlq, "a") as _dlqf:
                        _dlqf.write(orjson.dumps({
                            "ts":          time.time(),
                            "block_start": batch_start,
                            "block_end":   batch_end,
                            "consecutive_failures": self._consecutive_log_failures,
                        }).decode() + "\n")
                except Exception as _dle:
                    log.warning(f"  DLQ append failed: {_dle}")
                self._last_block = batch_end
                self._consecutive_log_failures = 0
                batch_fail_count += 1
            else:
                batch_fail_count += 1
                # Don't advance cursor — retry from same point next gap-fill
                break

            batch_start = batch_end + 1

        log.info(f"  ✅ Gap-fill done: {gap_span} blocks, {batch_ok_count} batches OK / "
                 f"{batch_fail_count} failed, {total_trade_logs} trade + {total_ctf_logs} CTF logs")

    def _get_current_block(self) -> int:
        r = self._http_session.post(
            self._http_url,
            json={"jsonrpc": "2.0", "method": "eth_blockNumber", "params": [], "id": 1},
            timeout=8,
        )
        return int(r.json()["result"], 16)

    def _reconcile_recent_logs(self):
        """
        Recover OrderFilled / CTF logs that were silently dropped by the WS
        provider.

        Polygon RPC providers (drpc, publicnode, etc.) are known to drop
        individual `eth_subscription` log deliveries under load even when
        `newHeads` for the same block arrived cleanly. The block-gap detector
        cannot see this because the block itself is not "skipped" — only a
        subset of its logs is missing.

        Mitigation: periodically HTTP-getLogs the last RECONCILE_LOOKBACK_BLOCKS
        and feed every log through the normal handlers. The (tx_hash, logIndex)
        dedup in _handle_trade_log drops the 99% that were already captured, so
        this is safe and idempotent.
        """
        try:
            head = self._get_current_block()
        except Exception as e:
            log.warning(f"  ⛓️  Reconcile: head-check failed ({e}), skipping this cycle")
            return

        to_block   = head
        # Use cursor to guarantee no gap: if a previous scan ended at block N,
        # this scan starts at N+1 (not head-90 which can skip 3-4 blocks when
        # the prior scan took >2s and head advanced faster than expected).
        sliding_from = max(0, head - RECONCILE_LOOKBACK_BLOCKS)
        if self._last_reconcile_to > 0:
            from_block = min(self._last_reconcile_to + 1, sliding_from)
        else:
            from_block = sliding_from

        log.info(f"  🛟 Reconcile scan: blocks {from_block}-{to_block}")
        pre_total = len(_seen_tx)

        # Escalating timeouts across RPCs — same pattern as _fill_gap.
        timeouts = [8, 12, 20]

        # ── Batched fetch: split [from_block, to_block] into RECONCILE_BATCH_SIZE chunks ──
        trade_logs: list = []
        ctf_logs: dict = {"resolution": [], "preparation": [],
                          "split": [], "merge": [], "redeem": []}
        trade_ok = False
        ctf_ok = False
        batch_start = from_block
        while batch_start <= to_block:
            batch_end = min(batch_start + RECONCILE_BATCH_SIZE - 1, to_block)

            # OrderFilled for this batch
            for attempt_idx, rpc_url in enumerate(_BACKFILL_HTTP_RPCS):
                tmo = timeouts[min(attempt_idx, len(timeouts) - 1)]
                try:
                    batch_trades = self._get_trade_logs(batch_start, batch_end,
                                                        rpc_url=rpc_url, timeout=tmo)
                    trade_logs.extend(batch_trades)
                    trade_ok = True
                    break
                except Exception as e:
                    log.debug(f"  ⛓️  reconcile getLogs(trades) {batch_start}-{batch_end} "
                              f"via {rpc_url} failed: {type(e).__name__}: {e}")
                    continue

            # CTF events for this batch
            for attempt_idx, rpc_url in enumerate(_BACKFILL_HTTP_RPCS):
                tmo = timeouts[min(attempt_idx, len(timeouts) - 1)]
                try:
                    batch_ctf = self._get_ctf_logs(batch_start, batch_end,
                                                    rpc_url=rpc_url, timeout=tmo)
                    for key in ctf_logs:
                        ctf_logs[key].extend(batch_ctf.get(key, []))
                    ctf_ok = True
                    break
                except Exception as e:
                    log.debug(f"  ⛓️  reconcile getLogs(ctf) {batch_start}-{batch_end} "
                              f"via {rpc_url} failed: {type(e).__name__}: {e}")
                    continue

            batch_start = batch_end + 1

        if not (trade_ok or ctf_ok):
            log.warning(f"  ⛓️  Reconcile: all RPCs failed for "
                        f"blocks {from_block}-{to_block}")
            return

        log.info(
            f"  🛟 Reconcile fetched: {len(trade_logs)} trade logs, "
            f"{len(ctf_logs.get('split',[]))} split / "
            f"{len(ctf_logs.get('merge',[]))} merge / "
            f"{len(ctf_logs.get('redeem',[]))} redeem / "
            f"{len(ctf_logs.get('resolution',[]))} resolution / "
            f"{len(ctf_logs.get('preparation',[]))} preparation"
        )

        # Replay — dedup in _handle_trade_log swallows duplicates cheaply.
        # Persistent class-level LRU cache + parallel prefetch. Previous
        # implementation allocated fresh per-reconcile cache and serially
        # called eth.get_block() per unique block — 300-block reconcile with
        # 40k logs could trigger 300 RPC calls = rate-limit hell. Now:
        #   1. Check class-level self._block_ts_cache (LRU) first
        #   2. Collect unique blocks needing fetch from both trade + ctf logs
        #   3. Prefetch in parallel via thread pool (up to 8 concurrent)
        #   4. Fall back to estimate on RPC failure
        _reconcile_now = time.time()
        _all_logs_for_ts = list(trade_logs) + list(ctf_logs.get("resolution", [])) \
                         + list(ctf_logs.get("split", [])) + list(ctf_logs.get("merge", [])) \
                         + list(ctf_logs.get("redeem", []))

        def _bn_of(raw_log):
            bn_raw = raw_log.get("blockNumber", head)
            return int(bn_raw, 16) if isinstance(bn_raw, str) else bn_raw

        _needed_bns = set()
        for _rl in _all_logs_for_ts:
            _bn = _bn_of(_rl)
            if _bn not in self._block_ts_cache:
                _needed_bns.add(_bn)

        # Parallel prefetch (skip if too few to be worth thread overhead)
        if len(_needed_bns) >= 3:
            from concurrent.futures import ThreadPoolExecutor
            def _fetch(bn):
                try:
                    blk = self._w3_http.eth.get_block(bn)
                    ts = float(blk.get("timestamp") or 0)
                    return bn, ts if ts > 0 else None
                except Exception:
                    return bn, None
            with ThreadPoolExecutor(max_workers=8) as pool:
                for bn, ts in pool.map(_fetch, _needed_bns):
                    if ts is not None:
                        self._block_ts_cache[bn] = ts
                        self._block_ts_cache.move_to_end(bn)
            # LRU evict
            while len(self._block_ts_cache) > self._block_ts_cache_max:
                self._block_ts_cache.popitem(last=False)

        def _block_ts_for(raw_log: dict) -> float:
            bn = _bn_of(raw_log)
            if bn in self._block_ts_cache:
                self._block_ts_cache.move_to_end(bn)
                return self._block_ts_cache[bn]
            # Serial fallback for blocks missed by prefetch
            try:
                _blk = self._w3_http.eth.get_block(bn)
                _ts  = float(_blk.get("timestamp") or 0)
                if _ts > 0:
                    self._block_ts_cache[bn] = _ts
                    while len(self._block_ts_cache) > self._block_ts_cache_max:
                        self._block_ts_cache.popitem(last=False)
                    return _ts
            except Exception:
                pass
            # Fallback: estimate from head offset.
            _est = _reconcile_now - (head - bn) * BLOCK_TIME_SEC
            self._block_ts_cache[bn] = _est
            return _est

        # Preparation FIRST (populates token→condition cache).
        for raw_log in ctf_logs.get("preparation", []):
            try:
                self._handle_preparation_log(raw_log)
            except Exception:
                pass


        recovered_trades = 0
        skipped_seen = 0
        for raw_log in trade_logs:
            # Fast-path dedupe: skip web3.py decode entirely for already-seen
            # keys. This keeps the reconcile loop O(new_logs) instead of
            # O(all_logs), which matters because a 300-block scan contains
            # ~40k logs and web3.py process_log is ~1ms each.
            tx_hash = raw_log.get("transactionHash", "")
            if isinstance(tx_hash, bytes):
                tx_hash = tx_hash.hex()
            log_index = raw_log.get("logIndex", 0)
            if isinstance(log_index, str):
                log_index = int(log_index, 16) if log_index.startswith("0x") else int(log_index)
            key = f"{tx_hash}:{log_index}"
            if key in _seen_tx:
                skipped_seen += 1
                continue
            try:
                if self._handle_trade_log(raw_log, _block_ts_for(raw_log)):
                    recovered_trades += 1
                    _stats["events_sd"]    += 1
                    _stats["events_total"] += 1
                else:
                    _stats["events_non_sd"] += 1
                    _stats["events_total"]  += 1
            except Exception:
                pass
            # Mark as seen so subsequent reconcile cycles skip it in O(1).
            # Mirrors the CTF-event dedup below — without this every cycle
            # re-processes every WS-dropped log, inflating JSONL 20x.
            _seen_tx[key] = None

        recovered_ctf = 0
        # Resolution before position-lifecycle: resolution may unlock payout
        # rebuilds for wallets whose redeems follow in the same window.
        for raw_log in ctf_logs.get("resolution", []):
            try:
                # _handle_resolution_log doesn't have tx-level dedup, but
                # resolved_markets dict dedups naturally by condition_id.
                self._handle_resolution_log(raw_log, _block_ts_for(raw_log))
            except Exception:
                pass

        # For split/merge/redeem: _record_ctf_event() doesn't dedup, so we
        # cannot blindly replay — duplicate records would inflate the jsonl.
        # Track a per-(tx_hash, logIndex) seen set shared with trade logs.
        for kind, logs_ in (("split",  ctf_logs.get("split",  [])),
                            ("merge",  ctf_logs.get("merge",  [])),
                            ("redeem", ctf_logs.get("redeem", []))):
            for raw_log in logs_:
                tx_hash = raw_log.get("transactionHash", "")
                if isinstance(tx_hash, bytes):
                    tx_hash = tx_hash.hex()
                log_index = raw_log.get("logIndex", 0)
                if isinstance(log_index, str):
                    log_index = int(log_index, 16) if log_index.startswith("0x") else int(log_index)
                key = f"ctf:{kind}:{tx_hash}:{log_index}"
                if key in _seen_tx:
                    continue
                _seen_tx[key] = None
                try:
                    bts = _block_ts_for(raw_log)
                    if kind == "split":
                        self._handle_position_split_log(raw_log, bts)
                    elif kind == "merge":
                        self._handle_positions_merge_log(raw_log, bts)
                    else:
                        self._handle_payout_redemption_log(raw_log, bts)
                    recovered_ctf += 1
                except Exception:
                    pass

        # Advance cursor so the next scan starts right after this one ends.
        self._last_reconcile_to = to_block

        log.info(
            f"  🛟 Reconcile done: recovered {recovered_trades} OrderFilled + "
            f"{recovered_ctf} CTF events from blocks {from_block}-{to_block} "
            f"(scanned {len(trade_logs)} trade logs, {skipped_seen} already-seen)"
        )

    def _reconcile_loop(self):
        """Background thread: periodically re-scan recent blocks to catch
        WS silent-drops.

        Waits for the startup gap-fill to finish first (both cover overlapping
        block ranges — no point double-processing). After that, runs every
        RECONCILE_INTERVAL_SEC. The fast-path dedup in _reconcile_recent_logs
        skips already-seen logs in O(1), so steady-state cost is tiny.
        """
        # Block until startup gap-fill completes (or daemon is stopped).
        log.info("  🛟 LogReconcile: waiting for startup gap-fill to finish…")
        while not self._stop_evt.is_set():
            if self._startup_done.wait(timeout=5):
                break
        if self._stop_evt.is_set():
            return
        log.info(f"  🛟 LogReconcile: startup done — first scan in {RECONCILE_INTERVAL_SEC}s")
        self._stop_evt.wait(RECONCILE_INTERVAL_SEC)
        while not self._stop_evt.is_set():
            try:
                self._reconcile_recent_logs()
            except Exception as e:
                log.error(f"  ⛓️  Reconcile loop crashed: {type(e).__name__}: {e}")
            self._stop_evt.wait(RECONCILE_INTERVAL_SEC)

    def _get_trade_logs(self, from_block: int, to_block: int,
                        rpc_url: str | None = None, timeout: int = 8) -> list:
        """
        Fetch OrderFilled logs for [from_block, to_block].

        If `rpc_url` is provided, hit that specific endpoint (used by
        rotate-every-RPC gap-fill); otherwise fall back to the instance's
        current `self._http_url`. `timeout` is overridable so gap-fill can
        escalate from 8s → 12s → 20s across retries.
        """
        url = rpc_url or self._http_url
        r = self._http_session.post(
            url,
            json={
                "jsonrpc": "2.0", "id": 2, "method": "eth_getLogs",
                "params": [{
                    "fromBlock": hex(from_block),
                    "toBlock":   hex(to_block),
                    "address":   EXCHANGE_ADDRESSES,
                    "topics":    [ORDER_FILLED_TOPIC],
                }],
            },
            timeout=timeout,
        )
        resp = r.json()
        if "error" in resp:
            raise RuntimeError(resp["error"])
        return resp.get("result", [])

    def _get_ctf_logs(self, from_block: int, to_block: int,
                      rpc_url: str | None = None, timeout: int = 8) -> dict:
        """
        Fetch ConditionResolution + ConditionPreparation + PositionSplit +
        PositionsMerge + PayoutRedemption events from the CTF contract in a
        single batched JSON-RPC call.

        Returns a dict: {"resolution": [...], "preparation": [...],
                         "split": [...], "merge": [...], "redeem": [...]}

        Accepts `rpc_url` + `timeout` overrides so gap-fill can rotate RPCs.
        """
        url = rpc_url or self._http_url
        batch = [
            {"jsonrpc": "2.0", "id": 3, "method": "eth_getLogs", "params": [{
                "fromBlock": hex(from_block), "toBlock": hex(to_block),
                "address": [CTF_CONTRACT], "topics": [CONDITION_RESOLUTION_TOPIC]}]},
            {"jsonrpc": "2.0", "id": 4, "method": "eth_getLogs", "params": [{
                "fromBlock": hex(from_block), "toBlock": hex(to_block),
                "address": [CTF_CONTRACT], "topics": [CONDITION_PREPARATION_TOPIC]}]},
            {"jsonrpc": "2.0", "id": 5, "method": "eth_getLogs", "params": [{
                "fromBlock": hex(from_block), "toBlock": hex(to_block),
                "address": [CTF_CONTRACT], "topics": [POSITION_SPLIT_TOPIC]}]},
            {"jsonrpc": "2.0", "id": 6, "method": "eth_getLogs", "params": [{
                "fromBlock": hex(from_block), "toBlock": hex(to_block),
                "address": [CTF_CONTRACT], "topics": [POSITIONS_MERGE_TOPIC]}]},
            {"jsonrpc": "2.0", "id": 7, "method": "eth_getLogs", "params": [{
                "fromBlock": hex(from_block), "toBlock": hex(to_block),
                "address": [CTF_CONTRACT], "topics": [PAYOUT_REDEMPTION_TOPIC]}]},
        ]
        r = self._http_session.post(url, json=batch, timeout=timeout)
        responses = r.json()

        out = {"resolution": [], "preparation": [], "split": [], "merge": [], "redeem": []}
        id_to_key = {3: "resolution", 4: "preparation", 5: "split", 6: "merge", 7: "redeem"}
        for resp in responses:
            rid = resp.get("id")
            if "error" in resp:
                log.debug(f"  ⛓️  batch getLogs id={rid} error: {resp['error']}")
                continue
            key = id_to_key.get(rid)
            if key:
                out[key] = resp.get("result", [])

        return out

    def _handle_preparation_log(self, raw_log: dict):
        """Decode ConditionPreparation event.

        Persists (oracle, questionId, slots) to cid_metadata — this is the
        authoritative source for distinguishing neg-risk vs standard CTF
        markets and for deriving outcome tokens entirely on-chain.
        Also populates the _token_to_cid reverse index.
        """
        if raw_log.get("removed"):
            return   # reorg safety
        try:
            evt  = self._contract_ctf_prep.events.ConditionPreparation().process_log(raw_log)
            args = evt["args"]
            condition_id = "0x" + args["conditionId"].hex()
            oracle       = args["oracle"]
            question_id  = "0x" + args["questionId"].hex()
            slots        = int(args["outcomeSlotCount"])

            # Persist routing metadata FIRST so derivation picks the right path.
            _put_cid_metadata(condition_id, oracle, question_id, slots)

            # Derive token_ids for both outcomes on-chain (now metadata-aware).
            outcome_tokens = _compute_outcome_tokens(condition_id)
            if outcome_tokens:
                for tid in outcome_tokens:
                    _token_to_cid[tid] = condition_id

            _stats["preparations"] += 1

            # ── Deferred cid patch: fix trades that arrived before this event ──
            # Trades recorded while _token_to_cid was missing their token get
            # condition_id="". Now that we know the mapping, retroactively fix
            # them in-memory so score_wallets() can score them.
            if outcome_tokens:
                _deferred_patched = 0
                for _daddr, _dtrades in trades_by_maker.items():
                    for _dt in _dtrades:
                        if not _dt.get("condition_id") and _dt.get("token_id") in outcome_tokens:
                            _dt["condition_id"] = condition_id
                            _deferred_patched += 1
                if _deferred_patched > 0:
                    log.debug(f"  🔧 Deferred cid patch: {_deferred_patched} trades patched for {condition_id[:16]}")

            log.debug(
                f"  ⛓️🆕 ConditionPreparation: {condition_id[:20]}  "
                f"oracle={str(oracle)[:10]}…  "
                f"tokens={[t[:12] for t in outcome_tokens] if outcome_tokens else '[]'}"
            )

        except Exception as e:
            log.debug(f"  ⛓️  preparation decode error: {e}")

    def _try_rotate_http(self):
        self._http_idx = (self._http_idx + 1) % len(HTTP_RPCS)
        self._http_url = HTTP_RPCS[self._http_idx]
        log.warning(f"  ⛓️  HTTP rotating to {self._http_url} (#{self._http_idx}/{len(HTTP_RPCS)})")

    def _handle_position_split_log(self, raw_log: dict, block_ts: float):
        """Decode + persist a PositionSplit event (USDC → YES+NO mint).

        Also updates splits_by_wallet so scoring can adjust cost basis when
        sell_shares > buy_shares (shares from split, not exchange purchase).
        """
        if raw_log.get("removed"):
            return   # reorg safety
        try:
            evt  = self._contract_ctf_split.events.PositionSplit().process_log(raw_log)
            args = evt["args"]
            stakeholder = args["stakeholder"].lower()
            condition_id = "0x" + args["conditionId"].hex()
            amount_usdc  = args["amount"] / 1e6   # USDC 6 decimals
            tx_hash      = raw_log.get("transactionHash", "").lower() if isinstance(raw_log.get("transactionHash"), str) else \
                           ("0x" + raw_log["transactionHash"].hex()) if raw_log.get("transactionHash") else ""

            # P1: read-modify-write on nested defaultdict; guard atomically.
            with _STATE_LOCK:
                # Accumulate split amount for this wallet+condition (multiple splits possible)
                prev = splits_by_wallet[stakeholder].get(condition_id, 0.0)
                splits_by_wallet[stakeholder][condition_id] = prev + amount_usdc

            _record_ctf_event(
                "POSITION_SPLIT", stakeholder, condition_id,
                amount_usdc, tx_hash, block_ts,
            )
        except Exception as e:
            log.debug(f"  ⛓️  PositionSplit decode error: {e}")

    def _handle_positions_merge_log(self, raw_log: dict, block_ts: float):
        """Decode + persist a PositionsMerge event (YES+NO burn → USDC)."""
        if raw_log.get("removed"):
            return   # reorg safety
        try:
            evt  = self._contract_ctf_merge.events.PositionsMerge().process_log(raw_log)
            args = evt["args"]
            stakeholder = args["stakeholder"].lower()
            condition_id = "0x" + args["conditionId"].hex()
            amount_usdc  = args["amount"] / 1e6
            tx_hash      = raw_log.get("transactionHash", "").lower() if isinstance(raw_log.get("transactionHash"), str) else \
                           ("0x" + raw_log["transactionHash"].hex()) if raw_log.get("transactionHash") else ""
            _record_ctf_event(
                "POSITIONS_MERGE", stakeholder, condition_id,
                amount_usdc, tx_hash, block_ts,
            )
        except Exception as e:
            log.debug(f"  ⛓️  PositionsMerge decode error: {e}")

    def _handle_payout_redemption_log(self, raw_log: dict, block_ts: float):
        """
        Decode + persist a PayoutRedemption event — the on-chain ground truth
        that a wallet actually *won* a market and cashed out. Emitted once per
        redeem(conditionId) call.

        Also updates the in-memory `redemptions_by_wallet` dict so scoring can
        replace the estimated exit value with the actual USDC received, and can
        score positions where winning_token mapping failed (redemption > 0 ⇒ win,
        redemption == 0 ⇒ loss).
        """
        if raw_log.get("removed"):
            return   # reorg safety
        try:
            evt  = self._contract_ctf_redeem.events.PayoutRedemption().process_log(raw_log)
            args = evt["args"]
            redeemer     = args["redeemer"].lower()
            condition_id = "0x" + args["conditionId"].hex()
            payout_usdc  = args["payout"] / 1e6
            tx_hash      = raw_log.get("transactionHash", "").lower() if isinstance(raw_log.get("transactionHash"), str) else \
                           ("0x" + raw_log["transactionHash"].hex()) if raw_log.get("transactionHash") else ""

            # P1: read-modify-write on nested defaultdict; guard atomically.
            with _STATE_LOCK:
                # Accumulate (multiple indexSets can be redeemed across separate calls)
                prev = redemptions_by_wallet[redeemer].get(condition_id, 0.0)
                redemptions_by_wallet[redeemer][condition_id] = prev + payout_usdc

            _record_ctf_event(
                "PAYOUT_REDEMPTION", redeemer, condition_id,
                payout_usdc, tx_hash, block_ts,
                extra={"index_sets": list(args.get("indexSets", []))},
            )
        except Exception as e:
            log.debug(f"  ⛓️  PayoutRedemption decode error: {e}")

    def _handle_resolution_log(self, raw_log: dict, block_ts: float):
        """Decode ConditionResolution event — marks market as resolved on-chain.

        Also backup-populates cid_metadata in case the ConditionPreparation
        event was missed (e.g. daemon offline during market creation) — the
        Resolution event carries the same oracle/questionId/outcomeSlotCount
        tuple.
        """
        if raw_log.get("removed"):
            return   # reorg safety
        try:
            evt  = self._contract_ctf.events.ConditionResolution().process_log(raw_log)
            args = evt["args"]
            condition_id = "0x" + args["conditionId"].hex()
            payout_nums  = args["payoutNumerators"]  # e.g. [1, 0] or [0, 1]

            # Backup-populate metadata — idempotent; won't overwrite if we
            # already captured it from ConditionPreparation.
            try:
                _put_cid_metadata(
                    condition_id,
                    args["oracle"],
                    "0x" + args["questionId"].hex(),
                    int(args["outcomeSlotCount"]),
                )
            except Exception as _meta_e:
                log.debug(f"  _put_cid_metadata(resolution) failed: {_meta_e}")

            if condition_id in resolved_markets:
                return  # already resolved

            # Determine winning outcome index
            winning_idx = None
            for i, p in enumerate(payout_nums):
                if p > 0:
                    winning_idx = i
                    break

            if winning_idx is None:
                return

            # Use cached outcome_tokens ordering (set at trade-time via Gamma)
            outcome_tokens = _find_outcome_tokens_for_cid(condition_id)
            winning_token = ""
            if winning_idx < len(outcome_tokens):
                winning_token = outcome_tokens[winning_idx]

            # Get question for logging
            question = ""
            for tid, meta in _token_cache.items():
                if meta.get("condition_id") == condition_id:
                    question = meta.get("question", "")
                    break

            first_seen = pending_markets.get(condition_id, {}).get("first_seen", 0)
            # P1: guard resolved_markets + pending_markets + _dirty_cids mutation.
            with _STATE_LOCK:
                resolved_markets[condition_id] = {
                    "winning_token": winning_token,
                    "winning_idx":   winning_idx,
                    "resolved_at":   block_ts,
                    "first_seen":    first_seen,
                    "payout":        [int(p) for p in payout_nums],
                    "question":      question,
                    "_source":       "chain_event",
                }
                pending_markets.pop(condition_id, None)
                _dirty_cids.add(condition_id)  # Perf #8
                _stats["resolutions"] += 1
            _save_resolved_markets()

            log.info(
                f"  ⛓️✅ ON-CHAIN RESOLUTION: {question[:55] or condition_id[:20]}  "
                f"payout={list(payout_nums)}  "
                f"winner={'token:' + winning_token[:12] if winning_token else f'idx:{winning_idx}'}"
            )

            # Phase 1 event-log mirror — observability only.
            try:
                _evlog_emit(
                    "market_resolved",
                    condition_id=condition_id,
                    ts=block_ts,
                    winning_idx=winning_idx,
                    winning_token=winning_token,
                    first_seen=first_seen,
                    payout=[int(p) for p in payout_nums],
                    question=question[:120] if question else "",
                )
            except Exception:  # noqa: BLE001
                pass

        except Exception as e:
            log.debug(f"  ⛓️  resolution decode error: {e}")

    def _handle_trade_log(self, raw_log: dict, block_ts: float) -> bool:
        """Decode OrderFilled event. Returns True if it was a Short Duration trade."""
        # Extract block number for trades.db (needed for gap detection + replay)
        try:
            _bh = raw_log.get("blockNumber", "0x0")
            block_num = int(_bh, 16) if isinstance(_bh, str) else int(_bh or 0)
        except (TypeError, ValueError):
            block_num = None
        try:
            # Reorg safety: Polygon RPCs set `removed=True` on logs whose block
            # was reorg'd out. Skip them — we can't undo a persisted trade from
            # here, but at least don't add a phantom record from a stale log.
            if raw_log.get("removed"):
                return False
            addr = raw_log["address"].lower()
            is_neg_risk = (addr != EXCHANGE_STANDARD.lower())  # persisted on every trade record (FINDINGS #5)
            contract = (
                self._contract_std if addr == EXCHANGE_STANDARD.lower()
                else self._contract_neg
            )
            evt  = contract.events.OrderFilled().process_log(raw_log)
            args = evt["args"]

            maker       = args["maker"].lower()
            taker       = args["taker"].lower()
            # V2: explicit side(0=BUY,1=SELL) + direct tokenId instead of
            # makerAssetId/takerAssetId. BUY: maker pays collateral (pUSD),
            # receives tokenId. SELL: maker pays tokenId, receives collateral.
            side_v2     = int(args["side"])   # 0=BUY, 1=SELL
            token_id_v2 = args["tokenId"]
            maker_fill  = args["makerAmountFilled"]
            taker_fill  = args["takerAmountFilled"]
            fee_raw     = args.get("fee", 0)
            tx_hash     = raw_log.get("transactionHash", "")
            if isinstance(tx_hash, bytes):
                tx_hash = tx_hash.hex()
            log_index   = raw_log.get("logIndex", 0)
            if isinstance(log_index, str):
                log_index = int(log_index, 16) if log_index.startswith("0x") else int(log_index)

            # Dedup by (tx_hash, logIndex) — a single tx can contain multiple
            # OrderFilled events (batch fills). Old tx_hash-only key silently
            # dropped all but the first fill per transaction.
            dedup_key = f"{tx_hash}:{log_index}"
            if dedup_key in _seen_tx:
                return False
            _seen_tx[dedup_key] = None
            # Evict to 80% watermark when full — avoids constant evict loops
            # during reconcile bursts. Prior: evict 10% each time cap hit →
            # evict triggered every 10% fill = many small evictions. Now:
            # evict big chunks less often.
            if len(_seen_tx) > _SEEN_TX_MAX:
                _target = int(_SEEN_TX_MAX * 0.8)
                while len(_seen_tx) > _target:
                    _seen_tx.popitem(last=False)

            # Determine side from MAKER's perspective (V2 explicit side field):
            # BUY (side=0): maker pays pUSD (makerAmountFilled), receives tokenId (takerAmountFilled)
            # SELL (side=1): maker pays tokenId (makerAmountFilled), receives pUSD (takerAmountFilled)
            token_id = str(token_id_v2)
            if side_v2 == 0:  # BUY
                maker_side = "BUY"
                taker_side = "SELL"
                price      = maker_fill / taker_fill if taker_fill else 0.0
                size_usdc  = maker_fill / 1e6   # pUSD paid by maker
                shares     = taker_fill / 1e6   # tokenId received by maker
                # V2 fee: deducted from tokens received — convert to pUSD at fill price
                fee_usdc   = (fee_raw / 1e6) * price
            elif side_v2 == 1:  # SELL
                maker_side = "SELL"
                taker_side = "BUY"
                price      = taker_fill / maker_fill if maker_fill else 0.0
                size_usdc  = taker_fill / 1e6   # pUSD received by maker
                shares     = maker_fill / 1e6   # tokenId sold by maker
                # V2 fee: deducted from pUSD received — already in pUSD units
                fee_usdc   = fee_raw / 1e6
            else:
                return False  # unknown side

            if not (0.01 < price < 0.99):
                return False

            # Look up market metadata (on-chain index → Gamma fallback)
            meta = _get_token_meta(token_id)
            if meta is None:
                # No metadata yet — record trade anyway with empty condition_id.
                # Scoring will skip it (no condition_id = unresolvable) but if the
                # reverse index catches up later, _get_token_meta will return data
                # for future trades on the same token.  We still accumulate the
                # trade so the wallet's volume is tracked.
                _stats["cache_misses"] += 1
                question     = ""
                condition_id = ""
                # Record trade anyway — scoring (Option A, 2026-04-16) now
                # admits any condition resolved within SCORING_WINDOW_HOURS
                # regardless of market duration, so recording any trade is
                # safe; unresolvable ones are simply skipped at score time.
            else:
                _stats["cache_hits"] += 1
                question     = meta.get("question", "")
                condition_id = meta.get("condition_id", "")

            # Record MAKER side (bears the fee per CTFExchange contract).
            _record_trade(
                maker=maker,
                token_id=token_id,
                condition_id=condition_id,
                price=price,
                size_usdc=size_usdc,
                shares=shares,
                question=question,
                tx_hash=tx_hash,
                block_ts=block_ts,
                side=maker_side,
                fee_usdc=fee_usdc,
                is_neg_risk=is_neg_risk,
                block=block_num,
            )

            # Record TAKER side (opposite direction, same token/price/size, no fee).
            # This captures market-order wallets that never appear as makers.
            #
            # Exchange-as-taker guard (FINDINGS #1, 2026-04-16): on NegRisk
            # matched orders the CTFExchange itself appears as `taker`. Those
            # are settlement legs, not wallet activity — recording them bloats
            # chain_trades.jsonl by ~18% (770 MB / day on prod) and corrupts
            # every downstream audit. taker is already lowercased above.
            if taker and taker != maker and taker not in EXCHANGE_ADDRESSES_LC:
                _record_trade(
                    maker=taker,
                    token_id=token_id,
                    condition_id=condition_id,
                    price=price,
                    size_usdc=size_usdc,
                    shares=shares,
                    question=question,
                    tx_hash=tx_hash,
                    block_ts=block_ts,
                    side=taker_side,
                    fee_usdc=0.0,
                    role="taker",
                    is_neg_risk=is_neg_risk,
                    block=block_num,
                )

            return True

        except Exception as e:
            log.debug(f"  ⛓️  log decode error: {e}")
            return False


# ═══════════════════════════════════════════════════════════════════════════════
#  MAIN LOOP — persistent daemon
# ═══════════════════════════════════════════════════════════════════════════════

def main():
    log.info("=" * 70)
    log.info("  WILSON CHAIN INGEST — Real-time Polygon block subscription")
    log.info(f"  Scoring window: {SCORING_WINDOW_HOURS}h  |  Snapshot interval: {SNAPSHOT_INTERVAL_SEC}s")
    log.info(f"  Snapshot: {_SNAPSHOT_PATH}")
    log.info("=" * 70)

    # Crash recovery — reload trades, resolution state, and feedback offset from disk
    _load_trade_store()
    _load_resolved_markets()
    _load_feedback_state()
    # ML-fed MM/Sybil blacklist (skip ingestion for filtered wallets)
    _reload_mm_blacklist()
    # Load persistent cid_metadata (oracle, questionId, slots per cid) —
    # authoritative for on-chain outcome token derivation & neg-risk routing.
    _load_cid_metadata()
    # Load persistent cid→outcome-token cache so restarts skip thousands of
    # redundant eth_call subprocesses. Populated by _compute_outcome_tokens
    # and _clob_outcome_tokens; flushed to disk every 30s by the loop below.
    _load_cid_to_tokens()
    _load_mm_cache()

    # ── Fix: pre-populate _token_to_cid reverse index from persisted cache ──
    # Without this, every restart starts with an empty _token_to_cid map.
    # Trades arriving before ConditionPreparation events are backfilled
    # get recorded with condition_id="" and become unresolvable — creating
    # massive survivorship bias (only ~8% of trades score, skewed to wins).
    _prefilled = 0
    for cid, pair in _cid_to_tokens.items():
        for idx in (0, 1):
            tid = pair.get(idx, "")
            if tid and tid not in _token_to_cid:
                _token_to_cid[tid] = cid
                _prefilled += 1
    log.info(f"  🔑 Pre-populated _token_to_cid from cid_to_tokens cache: {_prefilled} token→cid mappings")

    # ── Retroactive fix: patch empty condition_ids in loaded trades ──────
    # Trades loaded from chain_trades.jsonl may have condition_id="" because
    # _token_to_cid was empty when they were originally recorded (pre-fix).
    # Now that _token_to_cid is populated, resolve them retroactively so
    # score_wallets() can actually score them instead of skipping (line 2018).
    _patched = 0
    _unresolvable = 0
    for _addr, _tlist in trades_by_maker.items():
        for _t in _tlist:
            if not _t.get("condition_id") and _t.get("token_id"):
                resolved_cid = _token_to_cid.get(_t["token_id"], "")
                if resolved_cid:
                    _t["condition_id"] = resolved_cid
                    _patched += 1
                else:
                    _unresolvable += 1
    log.info(f"  🔧 Retroactive cid patch: {_patched} trades fixed, {_unresolvable} still unresolvable")

    _load_username_cache()

    # ── cid_metadata flush thread ──────────────────────────────────────────
    # ConditionPreparation / ConditionResolution handlers set a dirty flag
    # via _put_cid_metadata; this thread persists every 30s if dirty.
    def _cid_meta_flush_loop():
        while True:
            try:
                time.sleep(30)
                if _cid_meta_dirty:
                    _save_cid_metadata()
            except Exception as e:
                log.debug(f"  cid_metadata flush loop error: {e}")
    threading.Thread(target=_cid_meta_flush_loop, daemon=True, name="cid-meta-flush").start()

    # ── cid_to_tokens flush thread ────────────────────────────────────────
    # Same pattern as cid_metadata — writes disappear if the daemon crashes,
    # but this cache is reconstructible, so 30s granularity is fine.
    def _cid_tokens_flush_loop():
        while True:
            try:
                time.sleep(30)
                if _cid_tokens_dirty:
                    _save_cid_to_tokens()
            except Exception as e:
                log.debug(f"  cid_to_tokens flush loop error: {e}")
    threading.Thread(target=_cid_tokens_flush_loop, daemon=True, name="cid-tokens-flush").start()

    # ── cid_to_tokens pre-warm thread ─────────────────────────────────────
    # At startup the cache is empty and score_wallets() invokes
    # _find_outcome_tokens_for_cid thousands of times, each triggering 2–4
    # curl-subprocess eth_calls. Pre-warm in parallel (bounded thread pool)
    # so the first scoring cycle after a restart isn't paying the full cost
    # serially on the main thread.
    #
    # We only pre-warm cids that (a) we have metadata for and (b) are not
    # already in the persisted cache. Each miss = up to 4 RPCs, so cap the
    # batch size and run off the main thread.
    def _cid_tokens_prewarm():
        try:
            # Brief delay so other startup threads grab their RPC budget first.
            time.sleep(3)
            # Candidate = has metadata but not yet in cache.
            with _cid_meta_lock:
                all_meta = list(cid_metadata.keys())
            with _cid_tokens_lock:
                already = set(_cid_to_tokens.keys())
            # Prefer cids we're actively tracking (present in trades_by_maker).
            # That's the set score_wallets() will iterate.
            try:
                active_cids = {
                    t.get("condition_id", "").lower()
                    for trades in list(trades_by_maker.values())
                    for t in list(trades)
                    if t.get("condition_id")
                }
            except Exception:
                active_cids = set()
            queue = [c for c in all_meta
                     if c not in already and (not active_cids or c in active_cids)]
            if not queue:
                log.info("  🔥 cid_to_tokens pre-warm: nothing to do")
                return
            log.info(f"  🔥 cid_to_tokens pre-warm: {len(queue)} cids queued")
            t0 = time.time()
            done = 0
            failed = 0
            PREWARM_WORKERS = 16
            from concurrent.futures import ThreadPoolExecutor
            def _warm_one(cid):
                try:
                    out = _compute_outcome_tokens(cid)
                    return bool(out and len(out) >= 2 and all(out))
                except Exception:
                    return False
            with ThreadPoolExecutor(max_workers=PREWARM_WORKERS,
                                    thread_name_prefix="prewarm") as pool:
                for ok in pool.map(_warm_one, queue, chunksize=8):
                    if ok: done += 1
                    else:  failed += 1
                    if (done + failed) % 500 == 0:
                        rate = (done + failed) / max(1.0, time.time() - t0)
                        log.info(f"  🔥 pre-warm: {done + failed}/{len(queue)} "
                                 f"({done} ok, {failed} miss, {rate:.0f}/s)")
            log.info(f"  🔥 cid_to_tokens pre-warm done: {done} ok / {failed} miss "
                     f"in {time.time() - t0:.0f}s")
            # Flush immediately so the gains survive a crash.
            _save_cid_to_tokens()
        except Exception as e:
            log.warning(f"  cid_to_tokens pre-warm failed: {type(e).__name__}: {e}")
    threading.Thread(target=_cid_tokens_prewarm, daemon=True, name="cid-tokens-prewarm").start()

    # ── Maintenance thread ─────────────────────────────────────────────────
    # Lite startup: NO blocking backfill. Score immediately with whatever's
    # in the JSONL + WS feed. Background thread handles deep backfill every
    # hour so resolution data converges without stalling startup.
    BACKFILL_INTERVAL_SEC = int(os.getenv("BACKFILL_INTERVAL_SEC", "3600"))  # 1 hour

    def _maintenance_loop():
        # Brief initial delay — let WS connect and score_wallets run first.
        time.sleep(60)
        log.info(f"  🔄 Background backfill thread started (interval={BACKFILL_INTERVAL_SEC}s)")

        while True:
            try:
                # Deep backfill: full scoring window, checkpointed.
                # Runs incrementally — cursor resumes where last run stopped.
                _backfill_resolutions(hours=float(SCORING_WINDOW_HOURS), label="startup")
                log.info(f"  ✅ Background backfill cycle complete — sleeping {BACKFILL_INTERVAL_SEC}s")
            except Exception as e:
                log.error(f"  Background backfill failed: {type(e).__name__}: {e}")
            # Reload MM blacklist (cheap, mtime-gated)
            try:
                _reload_mm_blacklist()
            except Exception:
                pass
            try:
                _rotate_trade_store()
            except Exception as e:
                log.error(f"  _rotate_trade_store crashed: {type(e).__name__}: {e}")
            # Perf #1: chain_trades.jsonl rotation runs here (background thread)
            # instead of inside score_wallets() where it blocked scoring for ~10 min.
            try:
                _rotate_chain_trades_if_needed()
            except Exception as e:
                log.error(f"  _rotate_chain_trades crashed: {type(e).__name__}: {e}")
            time.sleep(BACKFILL_INTERVAL_SEC)
    threading.Thread(target=_maintenance_loop, daemon=True, name="Maintenance").start()

    # Start chain watcher thread
    watcher = SDChainWatcher()
    watcher.start()
    log.info("  ⛓️  SDChainWatcher started — monitoring ALL Polymarket OrderFilled events")

    # Start log-reconciliation thread — plugs WS silent-drop gap by HTTP-backfilling
    # the last RECONCILE_LOOKBACK_BLOCKS every RECONCILE_INTERVAL_SEC.
    threading.Thread(
        target=watcher._reconcile_loop, daemon=True, name="LogReconcile"
    ).start()
    log.info(
        f"  🛟 LogReconcile thread started — re-scans last "
        f"{RECONCILE_LOOKBACK_BLOCKS} blocks every {RECONCILE_INTERVAL_SEC}s"
    )

    last_snapshot = 0.0
    last_resolve  = 0.0
    last_feedback = 0.0
    last_prune    = 0.0  # R12: periodic trades_by_maker maintenance
    last_cid_stats = 0.0  # R13: cid_stats.json refresh
    cycle = 0
    # R12: prune interval — time-window + unscorable purge + gc.collect.
    # Configurable via env; defaults to 5 min (matches SCORE_INTERVAL_SEC cadence).
    PRUNE_INTERVAL_SEC = int(os.getenv("PRUNE_INTERVAL_SEC", "300"))

    # Write initial snapshot immediately after startup so the scorer can start
    try:
        _write_snapshot()
    except Exception as e:
        log.error(f"  Initial snapshot failed: {e}")

    try:
        while True:
            time.sleep(1)
            now = time.time()

            # Check resolutions periodically
            if (now - last_resolve) >= RESOLUTION_CHECK_SEC:
                try:
                    newly = check_resolutions()
                    if newly:
                        log.info(f"  🔍 {newly} market(s) resolved this cycle")
                except Exception as e:
                    log.error(f"  check_resolutions crashed: {type(e).__name__}: {e}")
                last_resolve = now

            # Consume feedback from copy-agent (modifies trades + resolved_markets)
            if (now - last_feedback) >= SCORE_INTERVAL_SEC:
                try:
                    _consume_discover_feedback()
                except Exception as e:
                    log.error(f"  feedback consumption crashed: {type(e).__name__}: {e}")
                last_feedback = now

            # R12: periodic prune — drop out-of-window trades + evict unscorable wallets.
            # Runs on its own timer (default 5 min) because score_wallets() is not invoked
            # inside chain_ingest's main loop — the scoring process is a separate agent.
            if (now - last_prune) >= PRUNE_INTERVAL_SEC:
                try:
                    _prune_old_trades()
                except Exception as e:
                    log.error(f"  _prune_old_trades crashed: {type(e).__name__}: {e}")
                last_prune = now

            # R13: refresh cid_stats.json for copy_trade's duration filter.
            if (now - last_cid_stats) >= CID_STATS_INTERVAL_SEC:
                try:
                    _write_cid_stats()
                except Exception as e:
                    log.error(f"  _write_cid_stats crashed: {type(e).__name__}: {e}")
                last_cid_stats = now

            # Write snapshot for polymarket_copytrade_scorer.py
            if (now - last_snapshot) >= SNAPSHOT_INTERVAL_SEC:
                try:
                    cycle += 1
                    _stats["unique_wallets"] = len(trades_by_maker)
                    _write_snapshot()
                except Exception as e:
                    log.error(f"  snapshot cycle crashed: {type(e).__name__}: {e}")
                last_snapshot = now

                if cycle % 10 == 0:
                    log.info(
                        f"  📈 Stats: blocks={_stats['blocks_processed']}  "
                        f"events_sd={_stats['events_sd']}  "
                        f"non_sd={_stats['events_non_sd']}  "
                        f"wallets={_stats.get('unique_wallets', _stats.get('unique_makers', 0))}  "
                        f"resolved={_stats['resolutions']}  "
                        f"pending={len(pending_markets)}"
                    )

                # ── Write agent status for dashboard ─────────────────────────
                try:
                    _ci_status = {
                        "ts":    datetime.now(timezone.utc).isoformat(),
                        "pid":   os.getpid(),
                        "cycle": cycle,
                        "phase": "LISTENING",
                        "stats": {
                            "blocks":    _stats["blocks_processed"],
                            "events_sd": _stats["events_sd"],
                            "wallets":   _stats.get("unique_wallets", len(trades_by_maker)),
                            "resolved":  _stats["resolutions"],
                            "pending":   len(pending_markets),
                            "snapshots": cycle,
                        },
                    }
                    (_SCRIPT_DIR / "wilson_chain_ingest_status.json").write_text(
                        json.dumps(_ci_status)
                    )
                except Exception:
                    pass


    except KeyboardInterrupt:
        log.info("  Shutting down...")
        watcher.stop()


if __name__ == "__main__":
    import atexit
    from pathlib import Path as _PathLock

    # ── Single-instance lock — prevent duplicate runs ────────────────────────
    _LOCK_FILE = _PathLock("/tmp/polymarket_copytrade_chain_ingest.lock")
    _AGENT_NAME = "polymarket_copytrade_chain_ingest"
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
        sys.exit(1)
