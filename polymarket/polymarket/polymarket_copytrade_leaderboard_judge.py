"""
Copy-Trade Leaderboard Judge — LLM sanity check on Wilson's top picks.

Wilson scorer ranks by stats. Blind to:
  - Sybil/copy-cat clusters (3 wallets nearly identical trade history)
  - Concentration flukes (90% of trades on 2-3 markets — not generalizable)
  - Fresh wallets riding a topical hot streak
  - Style cliff (whale's behaviour just changed)

This agent reads the top N ranked + wallet_profiles + trade-overlap signal,
sends to local Ollama. LLM emits `wallet_trust.json` with per-wallet trust_mult.

Copy-trade reads at signal time → final size = ... × trust_mult.

Schedule: every 30 min via launchd (after scorer cycles).
"""
from __future__ import annotations
import json, time, logging, os, sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
LEADER = ROOT / "data" / "wilson_leader.json"
PROFILES = ROOT / "data" / "wallet_profiles.json"
TRADES_DB = ROOT / "data" / "trades.db"
OUT = ROOT / "data" / "wallet_trust.json"

TOP_N = int(os.environ.get("JUDGE_TOP_N", "30"))
OVERLAP_WINDOW_SECS = int(os.environ.get("JUDGE_OVERLAP_WINDOW", "300"))  # 5 min
TIMEOUT = int(os.environ.get("JUDGE_TIMEOUT", "180"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s %(message)s")
log = logging.getLogger("judge")


def _load_leader_top(n: int) -> list[dict]:
    if not LEADER.exists():
        return []
    d = json.load(LEADER.open())
    rows = d.get("ranked") or d.get("ranked_by_wilson") or []
    return rows[:n]


def _load_profiles() -> dict:
    if not PROFILES.exists():
        return {}
    try:
        return json.load(PROFILES.open())
    except Exception:
        return {}


def _trade_overlap(addrs: list[str], lookback_hours: int = 72) -> dict:
    """Compute pairwise trade-overlap signal: pct of cid-buys that another
    listed wallet also did within OVERLAP_WINDOW_SECS. High = sybil/copy-bot."""
    if not addrs or not TRADES_DB.exists():
        return {a: {} for a in addrs}
    conn = sqlite3.connect(f"file:{TRADES_DB}?mode=ro", uri=True)
    cutoff = time.time() - lookback_hours * 3600

    # Pull recent BUY trades for all listed addrs
    addrs_lower = [a.lower() for a in addrs]
    qm = ",".join("?" * len(addrs_lower))
    rows = conn.execute(
        f"SELECT wallet, condition_id, ts FROM trades "
        f"WHERE side='BUY' AND ts>=? AND wallet IN ({qm}) "
        f"ORDER BY ts",
        [cutoff] + addrs_lower,
    ).fetchall()
    conn.close()

    # Per (cid) → list[(addr, ts)]
    by_cid: dict = defaultdict(list)
    for w, cid, ts in rows:
        by_cid[cid].append((w, ts))

    # For each addr-pair, count overlap: A bought cid, B bought same cid within window
    overlap: dict = {a: defaultdict(int) for a in addrs_lower}
    self_count = defaultdict(int)
    for cid, lst in by_cid.items():
        # group same wallet's first hit per cid
        seen_w: dict = {}
        for w, ts in lst:
            if w not in seen_w:
                seen_w[w] = ts
        ws = list(seen_w.items())
        for a, ats in ws:
            self_count[a] += 1
            for b, bts in ws:
                if a == b:
                    continue
                if abs(ats - bts) <= OVERLAP_WINDOW_SECS:
                    overlap[a][b] += 1

    # Convert to pct
    out: dict = {}
    for a in addrs_lower:
        n = max(self_count[a], 1)
        peers = sorted(overlap[a].items(), key=lambda x: -x[1])[:3]
        out[a] = {b[:14]: round(c / n, 2) for b, c in peers if c >= 3}
    return out


def _row_summary(r: dict, prof: dict, overlap: dict) -> dict:
    """Compact summary for prompt."""
    addr = r.get("addr", "")
    addr_l = addr.lower()
    p = (prof.get(addr_l) or {}).get("tag") or {}
    return {
        "addr": addr_l[:14],
        "wilson": round(r.get("sd_score", 0), 3),
        "wins": r.get("wins", 0),
        "losses": r.get("losses", 0),
        "wr": round(r.get("win_rate", 0), 3),
        "pnl": round(r.get("closed_pnl", 0), 1),
        "avg_roi_pct": round(r.get("avg_roi_pct", 0), 1),
        "n_markets": r.get("unique_markets", 0),
        "top_mkt_pct": round(r.get("top_market_pct", 0), 2),
        "avg_entry": round(r.get("avg_entry_price", 0), 2),
        "first_seen": r.get("first_seen", "")[:10],
        "recent_form": r.get("recent_form", "")[:10],
        "primary": p.get("primary", ""),
        "style": p.get("style", ""),
        "trajectory": p.get("trajectory", ""),
        "overlap_peers": overlap.get(addr_l) or {},
    }


PROMPT = """You are auditing a Polymarket copy-trade leaderboard.
Wilson scorer ranked these {n} wallets by stats. Your job: flag wallets where
Wilson is misleading and assign a TRUST_MULT (0.0=don't copy, 1.0=trust as-ranked, up to 1.4=boost).

Look for:
- SYBIL/COPY-CAT: high overlap_peers (≥0.6 = same trades within 5 min as another listed wallet) → 1 wallet, not N. Trust mult 0.3 for all but one.
- CONCENTRATION FLUKE: top_mkt_pct ≥ 0.5 AND n_markets < 8 → not generalizable. Trust 0.4.
- FRESH WALLET: first_seen within last 14 days AND wins+losses < 20 → unproven. Trust 0.6.
- STYLE CLIFF: trajectory=declining → trust 0.5.
- HEALTHY: diversified (n_markets ≥ 12), no overlap, trajectory=stable|improving, WR ≥ 0.6 → trust 1.0-1.3.

Wallets:
{wallets}

Output STRICT JSON (no prose):
{{
  "trust": [
    {{"addr": "<addr_l[:14]>", "trust_mult": 0.0-1.4, "tag": "sybil|fluke|fresh|cliff|healthy", "rationale": "<<=80 chars>"}}
  ]
}}

Rules:
- Include EVERY wallet from the input list.
- Keep rationale concrete (cite specific stat).
- Default to 1.0 if no clear flag."""


def call_ollama(prompt: str) -> dict | None:
    return call_llm(role="batch", prompt=prompt, timeout=TIMEOUT)


def main():
    rows = _load_leader_top(TOP_N)
    if not rows:
        log.warning("No ranked wallets — exit")
        return
    profiles = _load_profiles()
    addrs = [r.get("addr", "") for r in rows if r.get("addr")]
    log.info(f"Top {len(addrs)} wallets — computing trade overlap…")
    overlap = _trade_overlap(addrs)
    summaries = [_row_summary(r, profiles, overlap) for r in rows]

    prompt = PROMPT.format(n=len(summaries), wallets=json.dumps(summaries, indent=2))
    log.info(f"Calling {"Qwen3-235B-TEE / qwen3:8b"} (prompt={len(prompt)} chars)…")
    t0 = time.time()
    out = call_ollama(prompt)
    log.info(f"LLM returned in {time.time()-t0:.1f}s")
    if not out or not out.get("trust"):
        log.warning("Empty response — keeping previous trust file")
        return

    trust_map = {}
    for entry in out.get("trust", []):
        a = (entry.get("addr") or "").lower()
        if not a:
            continue
        # Find full addr from input by 14-char prefix
        full = next((x for x in addrs if x.lower().startswith(a[:14])), a)
        try:
            mult = max(0.0, min(1.5, float(entry.get("trust_mult", 1.0))))
        except Exception:
            mult = 1.0
        trust_map[full.lower()] = {
            "trust_mult": mult,
            "tag": entry.get("tag", ""),
            "rationale": entry.get("rationale", ""),
            "ts": time.time(),
        }

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "model": "Qwen3-235B-TEE / qwen3:8b",
        "n_wallets": len(trust_map),
        "trust": trust_map,
    }
    OUT.write_text(json.dumps(payload, indent=2))
    log.info(f"Wrote {len(trust_map)} trust entries → {OUT}")
    flagged = [(k, v) for k, v in trust_map.items() if v["trust_mult"] != 1.0]
    flagged.sort(key=lambda x: x[1]["trust_mult"])
    for addr, v in flagged[:10]:
        log.info(f"  {addr[:14]} trust={v['trust_mult']:.2f} [{v['tag']}] {v['rationale']}")


if __name__ == "__main__":
    main()
