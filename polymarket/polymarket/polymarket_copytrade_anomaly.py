"""
Daily Anomaly Detector — flag weird whale behaviour for temporary mute.

Reads last 24h of chain trades for watchlist whales. LLM looks for:
  - Burst trading: 5+ unrelated trades in <60s (bot malfunction / news cascade)
  - Style cliff: trade type suddenly different from profile
  - Negative-PnL streak (4+ losses in a row)
  - Outsize stakes: 10x normal stake on one market

Output: data/anomalies.json. Main agent reads → temporary mute (24h).

Schedule: daily 4am via launchd.
"""
from __future__ import annotations
import json, time, os, logging, sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from polymarket_copytrade_llm_client import call_llm

ROOT = Path(__file__).resolve().parent.parent
LEADER = ROOT / "data" / "wilson_leader.json"
TRADES_DB = ROOT / "data" / "trades.db"
PROFILES = ROOT / "data" / "wallet_profiles.json"
OUT = ROOT / "data" / "anomalies.json"

LOOKBACK_HOURS = int(os.environ.get("ANOMALY_LOOKBACK_H", "24"))
TIMEOUT = int(os.environ.get("ANOMALY_TIMEOUT", "300"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s %(message)s")
log = logging.getLogger("anomaly")


def _watchlist_addrs() -> list[str]:
    addrs = []
    if LEADER.exists():
        try:
            d = json.load(LEADER.open())
            rows = (d.get("ranked") or d.get("ranked_by_wilson") or [])[:30]
            addrs = [(r.get("addr") or "").lower() for r in rows if r.get("addr")]
        except Exception:
            pass
    if not addrs:
        # Fallback to historical copy targets
        cs_path = ROOT / "data" / "copy_scores.json"
        if cs_path.exists():
            try:
                cs = json.load(cs_path.open())
                addrs = list(cs.keys())[:30]
            except Exception:
                pass
    return addrs


def _wallet_summary(addr: str, conn: sqlite3.Connection, cutoff: float) -> dict:
    rows = conn.execute(
        "SELECT condition_id, side, price, size_usdc, ts FROM trades "
        "WHERE wallet=? AND ts>=? ORDER BY ts",
        (addr.lower(), cutoff),
    ).fetchall()
    if not rows: return {}

    # Burst detection
    bursts = 0
    for i in range(len(rows) - 4):
        window = rows[i:i+5]
        if (window[-1][4] - window[0][4]) <= 60:
            unique_cids = len({r[0] for r in window})
            if unique_cids >= 4:
                bursts += 1

    sizes = [r[3] or 0 for r in rows]
    avg = sum(sizes) / max(len(sizes), 1)
    max_size = max(sizes) if sizes else 0
    outsize = max_size > avg * 10 and avg > 0

    return {
        "addr": addr[:14],
        "n_trades": len(rows),
        "n_buys": sum(1 for r in rows if r[1] == "BUY"),
        "n_sells": sum(1 for r in rows if r[1] == "SELL"),
        "avg_size": round(avg, 2),
        "max_size": round(max_size, 2),
        "burst_count": bursts,
        "outsize_flag": outsize,
        "unique_markets": len({r[0] for r in rows}),
    }


PROMPT = """You are auditing a Polymarket copy-trade watchlist for daily anomalies.

WATCHLIST WALLET ACTIVITY (last {hours}h):
{wallet_stats}

WALLET PROFILES (LLM-tagged):
{profiles}

TASK: identify wallets behaving abnormally — bot malfunction, panic trading, style cliff.

Anomaly types:
- "burst"     : burst_count >= 3 (rapid-fire unrelated trades)
- "outsize"   : outsize_flag true (one trade >10x normal stake)
- "style_cliff": activity contradicts profile (e.g. profile=politics-only, today all crypto)
- "panic"     : n_sells > n_buys * 2 AND n_trades >= 6 (dumping)
- "dormant_resume": n_trades >= 30 in 24h after long inactivity

For each flagged wallet output mute_hours (4-48):
  4h  = soft warning, monitor
  24h = clear anomaly
  48h = severe anomaly (panic or style_cliff)

Output STRICT JSON, no prose. Empty list if nothing flagged.
{{
  "anomalies": [
    {{"addr": "<addr_l[:14]>", "type": "...", "mute_hours": 4-48, "rationale": "<<=80 chars>"}}
  ]
}}"""


def _call_ollama(prompt: str) -> dict | None:
    return call_llm(role="tiny", prompt=prompt, timeout=TIMEOUT)



def main():
    addrs = _watchlist_addrs()
    if not addrs:
        log.warning("No watchlist — exit"); return
    cutoff = time.time() - LOOKBACK_HOURS * 3600
    conn = sqlite3.connect(f"file:{TRADES_DB}?mode=ro", uri=True)
    stats = []
    for a in addrs:
        s = _wallet_summary(a, conn, cutoff)
        if s and s["n_trades"] >= 3:
            stats.append(s)
    conn.close()
    log.info(f"Wallets with activity: {len(stats)}")

    profiles = {}
    if PROFILES.exists():
        try:
            allp = json.load(PROFILES.open())
            for a in addrs:
                t = (allp.get(a) or {}).get("tag") or {}
                if t:
                    profiles[a[:14]] = {
                        "primary": t.get("primary", ""),
                        "style": t.get("style", ""),
                        "trajectory": t.get("trajectory", ""),
                    }
        except Exception:
            pass

    if not stats:
        log.info("No anomaly-eligible activity — exit")
        return

    prompt = PROMPT.format(
        hours=LOOKBACK_HOURS,
        wallet_stats=json.dumps(stats, indent=2),
        profiles=json.dumps(profiles, indent=2),
    )
    log.info(f"Calling {"Qwen3.6-27B-TEE / qwen3:1.7b"}…")
    t0 = time.time()
    out = _call_ollama(prompt)
    log.info(f"LLM returned in {time.time()-t0:.1f}s")
    if not out:
        log.warning("Empty response"); return

    anomalies = out.get("anomalies", []) or []
    now = time.time()
    mute_until = {}
    for a in anomalies:
        addr14 = (a.get("addr") or "").lower()
        if not addr14:
            continue
        try:
            mh = max(0, min(72, int(a.get("mute_hours") or 0)))
        except Exception:
            mh = 0
        if mh <= 0:
            continue
        # Find full addr
        full = next((x for x in addrs if x.lower().startswith(addr14[:14])), addr14)
        mute_until[full.lower()] = {
            "type": a.get("type", "?"),
            "mute_until_ts": now + mh * 3600,
            "rationale": (a.get("rationale", "") or "")[:120],
        }

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "model": "Qwen3.6-27B-TEE / qwen3:1.7b",
        "lookback_hours": LOOKBACK_HOURS,
        "n_examined": len(stats),
        "muted": mute_until,
    }
    OUT.write_text(json.dumps(payload, indent=2))
    log.info(f"Wrote {len(mute_until)} muted wallets → {OUT}")
    for addr, v in mute_until.items():
        log.info(f"  MUTE {addr[:14]} type={v['type']} until={v['mute_until_ts']:.0f} — {v['rationale']}")


if __name__ == "__main__":
    main()
