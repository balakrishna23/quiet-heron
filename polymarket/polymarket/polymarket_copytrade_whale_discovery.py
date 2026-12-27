"""
Whale Discovery — find candidate wallets the Wilson scorer missed.

Wilson scorer rejects on hard floors (avg_roi, win_rate, few_resolved). Many
wallets fall through that have similar trade patterns to our current top
performers. This agent semantically compares un-ranked wallets vs. ranked
reference whales using LLM.

Output: data/whale_candidates.json — wallets to add to the scoring pool.

Schedule: weekly via launchd.
"""
from __future__ import annotations
import json, time, os, logging, sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import polymarket_copytrade_profiler as p  # reuse build_summary
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
LEADER = ROOT / "data" / "wilson_leader.json"
PROFILES = ROOT / "data" / "wallet_profiles.json"
TRADES_DB = ROOT / "data" / "trades.db"
OUT = ROOT / "data" / "whale_candidates.json"

SCAN_LIMIT = int(os.environ.get("DISCOVERY_SCAN_LIMIT", "200"))   # candidates examined
MIN_TRADES = int(os.environ.get("DISCOVERY_MIN_TRADES", "20"))
TIMEOUT = int(os.environ.get("DISCOVERY_TIMEOUT", "300"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s %(message)s")
log = logging.getLogger("discovery")


def _load_reference_whales() -> list[dict]:
    """Top performers — reference patterns to match against. Falls back to
    copy_scores.json when leader is empty."""
    profs = json.load(PROFILES.open()) if PROFILES.exists() else {}
    out = []
    if LEADER.exists():
        try:
            d = json.load(LEADER.open())
            rows = (d.get("ranked") or d.get("ranked_by_wilson") or [])[:10]
            for r in rows:
                addr = (r.get("addr") or "").lower()
                prof = (profs.get(addr) or {}).get("tag") or {}
                out.append({
                    "addr": addr[:14],
                    "wilson": round(r.get("sd_score", 0), 3),
                    "wr": round(r.get("win_rate", 0), 3),
                    "primary": prof.get("primary", ""),
                    "style": prof.get("style", ""),
                })
        except Exception:
            pass
    if out:
        return out
    # Fallback: pick best historical copy targets
    cs_path = ROOT / "data" / "copy_scores.json"
    if cs_path.exists():
        try:
            cs = json.load(cs_path.open())
            ranked = sorted(
                cs.items(),
                key=lambda kv: -float((kv[1] or {}).get("copy_pnl") or 0),
            )[:10]
            for addr, v in ranked:
                addr_l = addr.lower()
                prof = (profs.get(addr_l) or {}).get("tag") or {}
                out.append({
                    "addr": addr_l[:14],
                    "wilson": 0.0,
                    "wr": 0.0,
                    "primary": prof.get("primary", ""),
                    "style": prof.get("style", ""),
                })
        except Exception:
            pass
    return out


def _candidate_wallets(exclude: set[str]) -> list[tuple[str, int, float]]:
    """Top candidates by trade volume in last 7d, NOT in `exclude`."""
    if not TRADES_DB.exists():
        return []
    conn = sqlite3.connect(f"file:{TRADES_DB}?mode=ro", uri=True)
    cutoff = time.time() - 7 * 86400
    rows = conn.execute(
        "SELECT wallet, COUNT(*) AS n, SUM(size_usdc) AS vol "
        "FROM trades WHERE side='BUY' AND ts>=? "
        "GROUP BY wallet HAVING n >= ? "
        "ORDER BY vol DESC LIMIT ?",
        (cutoff, MIN_TRADES, SCAN_LIMIT * 3),
    ).fetchall()
    conn.close()
    return [(w, n, v) for w, n, v in rows if w not in exclude][:SCAN_LIMIT]


def _summarize_candidate(addr: str, tr, ev) -> dict | None:
    s = p.build_summary(addr, tr, ev)
    if not s or s.get("n_trades", 0) < MIN_TRADES:
        return None
    return {
        "addr": addr[:14],
        "n_trades": s["n_trades"],
        "pnl_proxy": s["pnl_proxy"],
        "avg_price": s["avg_price"],
        "avg_size": s["avg_size"],
        "categories": {k: v["n"] for k, v in s["categories"].items()},
        "trajectory": s.get("trajectory", {}),
    }


PROMPT = """You are scouting Polymarket wallets that Wilson scorer missed.

REFERENCE TOP PERFORMERS (already ranked):
{refs}

CANDIDATES (high-volume but unranked — Wilson rejected for various reasons):
{cands}

TASK: identify the top 10 candidates whose trade pattern resembles the reference
performers (same primary categories, similar entry behavior, healthy trajectory).

Output STRICT JSON, no prose:
{{
  "candidates": [
    {{"addr": "<addr_l[:14]>", "match_score": 0.0-1.0, "reason": "<<=80 chars>"}}
  ]
}}

Rules:
- Up to 10 candidates. Skip clear losers (negative pnl_proxy AND no recovery).
- match_score 1.0 = strong pattern match. 0.5 = adjacent. <0.4 = skip.
- Reason must cite specific field (e.g. \"crypto-other 30/40 trades, +$45 pnl, mid-band\")."""


def _call_ollama(prompt: str) -> dict | None:
    return call_llm(role="batch", prompt=prompt, timeout=TIMEOUT)



def main():
    refs = _load_reference_whales()
    if not refs:
        log.warning("No reference whales — exit")
        return
    exclude = {r["addr"][:14] for r in refs}
    candidates_meta = _candidate_wallets(exclude)
    log.info(f"Refs: {len(refs)} | Candidates to examine: {len(candidates_meta)}")

    tr = sqlite3.connect(f"file:{TRADES_DB}?mode=ro", uri=True)
    ev = sqlite3.connect(f"file:{ROOT / 'data' / 'events.db'}?mode=ro", uri=True)

    summaries = []
    for w, n, v in candidates_meta:
        s = _summarize_candidate(w, tr, ev)
        if s:
            summaries.append(s)
        if len(summaries) >= 20:  # cap LLM prompt size
            break

    if not summaries:
        log.warning("No candidates pass MIN_TRADES — exit")
        return

    prompt = PROMPT.format(
        refs=json.dumps(refs, indent=2),
        cands=json.dumps(summaries, indent=2),
    )
    log.info(f"Calling {"Qwen3-235B-TEE / qwen3:8b"} (prompt={len(prompt)} chars, {len(summaries)} cands)…")
    t0 = time.time()
    out = _call_ollama(prompt)
    log.info(f"LLM returned in {time.time()-t0:.1f}s")
    if not out or not out.get("candidates"):
        log.warning("Empty response — keeping previous file")
        return

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "model": "Qwen3-235B-TEE / qwen3:8b",
        "n_examined": len(summaries),
        "candidates": out["candidates"],
    }
    OUT.write_text(json.dumps(payload, indent=2))
    log.info(f"Wrote {len(out['candidates'])} candidates → {OUT}")
    for c in out["candidates"][:10]:
        log.info(f"  {c.get('addr')} score={c.get('match_score')} — {c.get('reason')}")


if __name__ == "__main__":
    main()
