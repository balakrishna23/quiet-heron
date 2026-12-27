#!/usr/bin/env python3
"""
polymarket_copytrade_streaming_scorer.py
=====================================
Real-time wallet scoring layer. Bridges the latency gap between a whale's
trade and our updated copy-decision.

Architecture
------------
ml_scorer (batch, every 5min) — deep retrain on full history.
streaming_scorer (this, every 10s) — incremental updates per new trade.

It polls `trades.db` for new rows since last cursor. For each new BUY:
  1. Update per-wallet incremental features (trade_count, recent_size_mean, etc.)
  2. Score using cached GBT model from ml_scorer
  3. Write merged scores to `streaming_scores.json`

Main agent reads `streaming_scores.json` (preferred) or falls back to
`ai_leaderboard.json` if streaming is stale.

Latency: ≤10s from whale trade → updated wallet rank (was 5-10min).
"""
from __future__ import annotations
import os, sys, json, time, sqlite3, pickle, logging, logging.handlers, signal, threading
from collections import defaultdict, deque
from pathlib import Path
import numpy as np
from dotenv import load_dotenv
load_dotenv(os.path.expanduser("~/.config/paisal/agents.env"))

_SCRIPT = Path(__file__).resolve().parent
_DATA   = _SCRIPT.parent / "data"
_LOG    = _SCRIPT.parent / "logs"
_DATA.mkdir(exist_ok=True)
_LOG.mkdir(exist_ok=True)

_TRADES_DB        = _DATA / "trades.db"
_MODEL_FILE       = _DATA / "ml_scorer_model.pkl"
_LEADERBOARD_FILE = _DATA / "ai_leaderboard.json"
_OUTPUT_FILE      = _DATA / "streaming_scores.json"
_CURSOR_FILE      = _DATA / "streaming_cursor.txt"

POLL_SEC       = int(os.getenv("STREAMING_POLL_SEC", "10"))
WINDOW_HOURS   = int(os.getenv("STREAMING_WINDOW_HOURS", "12"))
MIN_TRADES     = int(os.getenv("STREAMING_MIN_TRADES", "3"))
MAX_WALLETS    = int(os.getenv("STREAMING_MAX_WALLETS", "200"))

# Skip ingesting our own + exchange addresses
_SKIP = {
    "0xe111180000d2663c0091e4f400237545b87b996b",
    "0xe2222d279d744050d28e00520010520000310f59",
    "0x715bb0c1cb384fe1fbc504ada526691c4881d937",
}

log = logging.getLogger("streaming_scorer")
log.setLevel(logging.INFO)
_h = logging.FileHandler(str(_LOG / "streaming_scorer.log"))
_h.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_h)
_s = logging.StreamHandler()
_s.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_s)


# ── Rolling per-wallet aggregate ───────────────────────────────────────────────

class WalletAgg:
    """In-memory rolling stats for one wallet."""
    __slots__ = ("buys", "sells", "sizes", "prices", "cids", "tokens",
                 "ts_list", "last_seen", "maker_count")

    def __init__(self):
        self.buys = 0
        self.sells = 0
        self.sizes: deque[float] = deque(maxlen=200)
        self.prices: deque[float] = deque(maxlen=200)
        self.cids: set = set()
        self.tokens: set = set()
        self.ts_list: deque[float] = deque(maxlen=500)
        self.last_seen: float = 0.0
        self.maker_count = 0

    def update(self, row: tuple) -> None:
        ts, _w, cid, tok, price, _sh, size, _fe, side, role, _nr = row
        self.ts_list.append(float(ts))
        self.last_seen = float(ts)
        if cid:
            self.cids.add(cid)
        if tok:
            self.tokens.add(tok)
        if size:
            self.sizes.append(float(size))
        if role == "maker":
            self.maker_count += 1
        if side == "BUY":
            self.buys += 1
            if price:
                self.prices.append(float(price))
        elif side == "SELL":
            self.sells += 1

    def features(self) -> dict:
        n = self.buys + self.sells
        if n < MIN_TRADES:
            return {}
        sizes = list(self.sizes)
        prices = list(self.prices)
        ts = list(self.ts_list)
        span_h = (ts[-1] - ts[0]) / 3600.0 if len(ts) > 1 else 0.0
        cad_cv = 0.0
        if len(ts) > 2:
            g = np.diff(ts)
            cad_cv = float(np.std(g) / (np.mean(g) + 1e-9))
        return {
            "trade_count":       n,
            "buy_count":         self.buys,
            "sell_count":        self.sells,
            "buy_ratio":         self.buys / max(n, 1),
            "maker_ratio":       self.maker_count / max(n, 1),
            "unique_markets":    len(self.cids),
            "size_mean":         float(np.mean(sizes)) if sizes else 0.0,
            "size_std":          float(np.std(sizes))  if sizes else 0.0,
            "avg_entry_price":   float(np.mean(prices)) if prices else 0.0,
            "active_hours":      span_h,
            "trades_per_hour":   n / max(span_h, 0.5),
            "cadence_cv":        cad_cv,
            "last_trade_age_h":  max(0.0, (time.time() - self.last_seen) / 3600.0),
        }


# ── State ──────────────────────────────────────────────────────────────────────

_state: dict[str, WalletAgg] = {}
_cursor_ts: float = 0.0
_model = None
_feat_names: list[str] = []


def _load_cursor() -> float:
    try:
        return float(_CURSOR_FILE.read_text().strip())
    except Exception:
        # Default: WINDOW_HOURS ago
        return time.time() - WINDOW_HOURS * 3600


def _save_cursor(ts: float) -> None:
    try:
        _CURSOR_FILE.write_text(str(ts))
    except Exception:
        pass


def _load_model() -> None:
    """Load GBT model produced by ml_scorer batch."""
    global _model, _feat_names
    if not _MODEL_FILE.exists():
        return
    try:
        with open(_MODEL_FILE, "rb") as f:
            d = pickle.load(f)
        _model = d.get("model")
        _feat_names = d.get("feat_names", [])
        log.info(f"  model loaded — features={len(_feat_names)}")
    except Exception as e:
        log.warning(f"model load failed: {e}")


def _poll_new_trades() -> int:
    """Pull new trades from trades.db since cursor. Returns row count."""
    global _cursor_ts
    if not _TRADES_DB.exists():
        return 0
    try:
        conn = sqlite3.connect(f"file:{_TRADES_DB}?mode=ro", uri=True, timeout=10)
        cur = conn.cursor()
        cur.execute("""
            SELECT ts, wallet, condition_id, token_id, price, shares, size_usdc,
                   fee_usdc, side, role, is_neg_risk
            FROM trades
            WHERE ts > ? AND wallet NOT IN ({})
            ORDER BY ts ASC
            LIMIT 5000
        """.format(",".join(f"'{a}'" for a in _SKIP)), (_cursor_ts,))
        rows = cur.fetchall()
        conn.close()
    except Exception as e:
        log.warning(f"trades.db read failed: {e}")
        return 0
    if not rows:
        return 0
    # Update state
    max_ts = _cursor_ts
    for row in rows:
        ts = float(row[0])
        w = row[1].lower()
        agg = _state.get(w)
        if agg is None:
            if len(_state) >= MAX_WALLETS:
                # Evict oldest-seen
                stalest = min(_state.items(), key=lambda kv: kv[1].last_seen)
                del _state[stalest[0]]
            agg = _state[w] = WalletAgg()
        agg.update(row)
        if ts > max_ts:
            max_ts = ts
    _cursor_ts = max_ts
    _save_cursor(max_ts)
    return len(rows)


def _prune_stale() -> int:
    """Drop wallets whose last trade is older than WINDOW_HOURS."""
    cutoff = time.time() - WINDOW_HOURS * 3600
    dead = [w for w, a in _state.items() if a.last_seen < cutoff]
    for w in dead:
        del _state[w]
    return len(dead)


def _score_all() -> dict[str, float]:
    """Score every tracked wallet using cached GBT. Returns {addr: pred_pnl_pct}."""
    if _model is None or not _feat_names:
        return {}
    feats_list = []
    wallets = []
    for w, agg in _state.items():
        f = agg.features()
        if not f:
            continue
        # Fill missing features with defaults
        feats_list.append([f.get(k, 0.0) for k in _feat_names])
        wallets.append(w)
    if not feats_list:
        return {}
    try:
        X = np.array(feats_list, dtype=np.float32)
        preds = _model.predict(X)
        return {w: float(p) for w, p in zip(wallets, preds)}
    except Exception as e:
        log.warning(f"scoring failed: {e}")
        return {}


def _write_output(scores: dict[str, float], n_new: int) -> None:
    """Merge with batch leaderboard, write streaming_scores.json."""
    try:
        batch = json.load(open(_LEADERBOARD_FILE))
    except Exception:
        batch = {"ranked": []}
    batch_by_addr = {r["addr"].lower(): r for r in batch.get("ranked", [])}

    # Build output: streaming-scored wallets + batch leaderboard merge
    ranked = []
    for w, pred in sorted(scores.items(), key=lambda kv: -kv[1])[:30]:
        agg = _state.get(w)
        if not agg:
            continue
        b = batch_by_addr.get(w, {})
        ranked.append({
            "addr":              w,
            "name":              w[:12],
            "predicted_pnl_pct": round(pred, 5),
            "ml_score":          round(pred * float(b.get("archetype_weight", 1.0)), 5),
            "streaming_trades":  agg.buys + agg.sells,
            "last_trade_age_h":  round((time.time() - agg.last_seen)/3600.0, 2),
            "unique_markets":    len(agg.cids),
            # Carry batch-side intel where available
            "backtest_n":        b.get("backtest_n", 0),
            "backtest_wr":       b.get("backtest_wr", 0),
            "archetype":         b.get("archetype", -1),
            "archetype_label":   b.get("archetype_label", ""),
            "archetype_weight":  b.get("archetype_weight", 1.0),
            "mm_flag":           b.get("mm_flag", 0),
            "real_copies":       b.get("real_copies", 0),
            "real_pnl_usdc":     b.get("real_pnl_usdc", 0),
            # Compat for main agent
            "sd_score":          max(0.0, min(1.0, 0.5 + pred)),
            "wilson_score":      max(0.0, min(1.0, 0.5 + pred)),
            "leaderboard_score": round(pred, 5),
            "disqualified":      False,
        })
    out = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "_source":      "polymarket_copytrade_streaming_scorer",
        "_stats": {
            "tracked_wallets":  len(_state),
            "scored_wallets":   len(scores),
            "new_trades":       n_new,
            "cursor_ts":        _cursor_ts,
            "cursor_age_sec":   int(time.time() - _cursor_ts),
        },
        "leader": ranked[0] if ranked else {},
        "ranked": ranked,
        "ranked_by_wilson": ranked,
    }
    tmp = str(_OUTPUT_FILE) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(out, f, indent=2, default=str)
    os.replace(tmp, _OUTPUT_FILE)


# ── Daemon loop ────────────────────────────────────────────────────────────────

_stop = threading.Event()

def _sig(*_a):
    _stop.set()


def main():
    global _cursor_ts
    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT,  _sig)
    log.info(f"streaming scorer starting  poll={POLL_SEC}s  window={WINDOW_HOURS}h  max_wallets={MAX_WALLETS}")

    _cursor_ts = _load_cursor()
    log.info(f"  cursor: {time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(_cursor_ts))}")

    last_model_check = 0.0
    last_model_mtime = 0.0
    cycle = 0
    while not _stop.is_set():
        cycle += 1
        # Reload model on file change (every cycle is cheap if mtime same)
        if time.time() - last_model_check > 60:
            try:
                m = _MODEL_FILE.stat().st_mtime
                if m != last_model_mtime:
                    _load_model()
                    last_model_mtime = m
            except Exception:
                pass
            last_model_check = time.time()
        elif _model is None:
            _load_model()

        n_new = _poll_new_trades()
        pruned = _prune_stale()
        scores = _score_all()
        if scores:
            _write_output(scores, n_new)

        if cycle % 6 == 0 or n_new > 0:  # log every minute or on new trades
            log.info(
                f"  cycle {cycle}  new={n_new}  pruned={pruned}  "
                f"tracked={len(_state)}  scored={len(scores)}  "
                f"cursor_age={int(time.time() - _cursor_ts)}s"
            )
        if _stop.wait(POLL_SEC):
            break
    log.info("stopped")


if __name__ == "__main__":
    main()
