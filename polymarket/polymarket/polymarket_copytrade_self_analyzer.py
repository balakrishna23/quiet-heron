#!/usr/bin/env python3
"""
polymarket_copytrade_self_analyzer.py — Hourly recursive self-improvement.

Every hour:
  1. Read sim_trades.jsonl outcomes (SIM_RESOLVE + SIM_SELL events).
  2. Feed each resolved trade back into:
     • LinUCB bandit (action + context + reward)
     • CQL exit Q-table (state + action + reward)
     • River online learner (features + actual_pnl)
     • Active-learning budget tracker
  3. Run mini Bayesian opt over recent window — write recommended gates.
  4. Write self_analyzer_report.json with:
     • cycle_pnl, cycle_wr, cycle_n_trades
     • bandit stats (per-arm pulls + avg reward)
     • CQL state coverage
     • top wallet performers + losers
     • drift detection (rolling vs lifetime WR)
     • recommended threshold adjustments
  5. Update wallet bandit posteriors → write back to copy_scores.json.
  6. Sleep 3600s. Repeat.

Recursive: each cycle's learnings are persisted (bandit/CQL pkls) and used
by next cycle's execution decisions.
"""
from __future__ import annotations
import os
import sys
import json
import time
import signal
import threading
import logging
from pathlib import Path
from collections import defaultdict, Counter

import numpy as np

from dotenv import load_dotenv
load_dotenv(os.path.expanduser("~/.config/paisal/agents.env"))

_SCRIPT = Path(__file__).resolve().parent
_DATA   = _SCRIPT.parent / "data"
_LOG    = _SCRIPT.parent / "logs"
_DATA.mkdir(exist_ok=True)
_LOG.mkdir(exist_ok=True)

_SIM_JOURNAL  = _DATA / "sim_trades.jsonl"
_REPORT_FILE  = _DATA / "self_analyzer_report.json"
_HISTORY_FILE = _DATA / "self_analyzer_history.jsonl"
_CURSOR_FILE  = _DATA / "self_analyzer_cursor.txt"

INTERVAL_SEC = int(os.getenv("SELF_ANALYZER_INTERVAL_SEC", "3600"))

log = logging.getLogger("self_analyzer")
log.setLevel(logging.INFO)
_h = logging.FileHandler(str(_LOG / "self_analyzer.log"))
_h.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_h)
_s = logging.StreamHandler()
_s.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s"))
log.addHandler(_s)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _read_sim_events() -> list[dict]:
    if not _SIM_JOURNAL.exists():
        return []
    out = []
    with open(_SIM_JOURNAL) as f:
        for ln in f:
            try:
                out.append(json.loads(ln.strip()))
            except Exception:
                pass
    return out


def _load_cursor() -> int:
    try:
        return int(_CURSOR_FILE.read_text().strip())
    except Exception:
        return 0


def _save_cursor(idx: int) -> None:
    try:
        _CURSOR_FILE.write_text(str(idx))
    except Exception:
        pass


def _build_position_index(events: list[dict]) -> dict[str, dict]:
    """Build per-token position summary: BUYs + matching SELL/RESOLVE."""
    pos: dict[str, dict] = {}
    for r in events:
        tid = r.get("token_id", "")
        ev = r.get("event", "")
        if not tid:
            continue
        if ev == "SIM_BUY":
            pos.setdefault(tid, {
                "buys": [], "exits": [], "cid": r.get("condition_id", ""),
                "source_wallet": r.get("source_wallet", "").lower(),
                "entry_price": r.get("sim_entry") or r.get("whale_price") or r.get("price") or 0,
                "category": r.get("question", "")[:60],
            })
            pos[tid]["buys"].append(r)
        elif ev in ("SIM_SELL", "SIM_RESOLVE"):
            if tid in pos:
                pos[tid]["exits"].append(r)
    return pos


# ── Cycle ─────────────────────────────────────────────────────────────────────

def run_cycle() -> dict:
    log.info("=" * 60)
    log.info("Self-analyzer cycle start")
    t0 = time.time()

    events = _read_sim_events()
    log.info(f"  events loaded: {len(events)}")
    if not events:
        return {"status": "no_events"}

    # Per-position summary
    positions = _build_position_index(events)
    resolved = {tid: p for tid, p in positions.items() if p["exits"]}
    open_   = {tid: p for tid, p in positions.items() if not p["exits"]}

    log.info(f"  positions: {len(positions)} total, {len(resolved)} resolved, {len(open_)} open")

    # Load advanced ML
    try:
        import polymarket_copytrade_ml_advanced as adv
        adv.load_all()
    except Exception as e:
        log.warning(f"  ml_advanced load failed: {e}")
        adv = None

    # ── Feed resolved trades into bandit + CQL + online learner ─────────────
    cursor = _load_cursor()
    new_resolved = list(resolved.items())[cursor:]
    n_fed = 0
    cycle_pnl = 0.0
    wins = losses = 0
    per_wallet_pnl: dict[str, float] = defaultdict(float)
    per_wallet_n: dict[str, int] = defaultdict(int)

    for tid, p in new_resolved:
        exit_rec = p["exits"][0]
        ev = exit_rec.get("event")
        won = bool(exit_rec.get("won", False))
        if ev == "SIM_SELL":
            pnl = float(exit_rec.get("pnl_usdc") or 0)
        else:  # SIM_RESOLVE
            pnl = float(exit_rec.get("pnl_usdc") or 0)
        cycle_pnl += pnl
        if pnl > 0:
            wins += 1
        else:
            losses += 1
        wallet = p["source_wallet"]
        if wallet:
            per_wallet_pnl[wallet] += pnl
            per_wallet_n[wallet] += 1

        # Feed bandit: context = padded numeric snapshot
        if adv:
            try:
                ctx = np.array([
                    float(p["entry_price"]),
                    sum(b.get("size_usdc", 0) or b.get("usdc_value", 0) for b in p["buys"]) / 10.0,
                    1.0 if won else 0.0,
                    len(p["buys"]),
                ], dtype=np.float32)
                adv.bandit_update("copy_full", ctx, pnl)
                # Online learner
                ol_feats = {
                    "entry":   float(p["entry_price"]),
                    "cost":    sum(b.get("size_usdc", 0) or b.get("usdc_value", 0) for b in p["buys"]),
                    "buys_n":  len(p["buys"]),
                }
                adv.online_learn(ol_feats, pnl)
                # CQL update (only on resolved with full info)
                adv._cql.update(
                    entry_price=float(p["entry_price"]),
                    held_frac=1.0,
                    drift_pct=(pnl / max(sum(b.get("size_usdc",0) or b.get("usdc_value",0) for b in p["buys"]),1)),
                    action="hold",
                    realized_pnl=pnl,
                )
            except Exception as e:
                log.debug(f"  ml update err: {e}")
        n_fed += 1

    # Save ML state
    if adv and n_fed > 0:
        try:
            adv.save_all()
            log.info(f"  fed {n_fed} resolved trades into bandit + CQL + online learner")
        except Exception as e:
            log.warning(f"  ml save failed: {e}")

    _save_cursor(cursor + len(new_resolved))

    # ── Top performers / losers ────────────────────────────────────────────
    top_winners = sorted(per_wallet_pnl.items(), key=lambda kv: -kv[1])[:5]
    top_losers  = sorted(per_wallet_pnl.items(), key=lambda kv: kv[1])[:5]

    # ── Lifetime stats from full journal ────────────────────────────────────
    lifetime_pnl = 0.0
    lifetime_wins = lifetime_losses = 0
    for tid, p in resolved.items():
        exit_rec = p["exits"][0]
        pnl = float(exit_rec.get("pnl_usdc") or 0)
        lifetime_pnl += pnl
        if pnl > 0:
            lifetime_wins += 1
        else:
            lifetime_losses += 1
    lifetime_wr = lifetime_wins / max(lifetime_wins + lifetime_losses, 1)
    cycle_wr = wins / max(wins + losses, 1) if (wins + losses) else 0

    # ── Drift detection ─────────────────────────────────────────────────────
    drift_signal = "stable"
    if (wins + losses) >= 5 and lifetime_wins + lifetime_losses >= 20:
        wr_diff = cycle_wr - lifetime_wr
        if wr_diff < -0.10:
            drift_signal = "regression"
        elif wr_diff > 0.10:
            drift_signal = "improving"

    # ── Recommend gate adjustments based on cycle data ─────────────────────
    # Sample-size threshold (lowered to act on small samples faster)
    MIN_N = int(os.getenv("ANALYZER_MIN_SAMPLE", "3"))
    recommendations = []

    # ── Multi-dimensional analysis: archetype, category, entry-band, wallet ─
    # Read full positions index to attribute losses
    per_wallet_record: dict = {}     # wallet → {wins, losses, pnl}
    per_arch_record: dict = {}        # archetype label → {wins, losses, pnl}
    per_cat_record: dict = {}         # market category → {wins, losses, pnl}
    per_band_record: dict = {}        # entry band → {wins, losses, pnl}
    per_hour_record: dict = {}        # hour → {wins, losses, pnl}

    # Walk all resolved positions
    ai_leader = {}
    try:
        ai_leader_data = json.load(open(_DATA / "ai_leaderboard.json"))
        ai_leader = {r["addr"].lower(): r for r in ai_leader_data.get("ranked", [])}
    except Exception:
        pass

    def _classify(title: str) -> str:
        t = (title or "").lower()
        if "up or down" in t: return "crypto-5min"
        if any(k in t for k in ("election","trump","biden","president","vote")): return "politics"
        if any(k in t for k in ("nfl","nba","tennis","ufc","cs:","dota","lol","esports")): return "sports"
        if any(k in t for k in ("weather","temperature","rain","snow")): return "weather"
        return "other"

    def _band(p: float) -> str:
        if p < 0.15: return "deep_longshot"
        if p < 0.35: return "longshot"
        if p < 0.65: return "coin_flip"
        if p < 0.85: return "favorite"
        return "deep_favorite"

    for tid, p in resolved.items():
        exit_rec = p["exits"][0]
        pnl = float(exit_rec.get("pnl_usdc") or 0)
        won = pnl > 0
        wallet = p.get("source_wallet","") or (exit_rec.get("source_wallet","") if isinstance(exit_rec, dict) else "")
        if wallet:
            d = per_wallet_record.setdefault(wallet, {"wins":0,"losses":0,"pnl":0.0})
            d["wins" if won else "losses"] += 1; d["pnl"] += pnl
        arch = ai_leader.get(wallet.lower(),{}).get("archetype_label","?") if wallet else "?"
        d = per_arch_record.setdefault(arch, {"wins":0,"losses":0,"pnl":0.0})
        d["wins" if won else "losses"] += 1; d["pnl"] += pnl
        title = p.get("category","")
        cat = _classify(title)
        d = per_cat_record.setdefault(cat, {"wins":0,"losses":0,"pnl":0.0})
        d["wins" if won else "losses"] += 1; d["pnl"] += pnl
        entry_price = float(p.get("entry_price",0))
        band = _band(entry_price)
        d = per_band_record.setdefault(band, {"wins":0,"losses":0,"pnl":0.0})
        d["wins" if won else "losses"] += 1; d["pnl"] += pnl
        # Hour-of-day
        try:
            ev_ts = float(exit_rec.get("ts") if isinstance(exit_rec.get("ts"),(int,float)) else 0)
            hr = time.gmtime(ev_ts).tm_hour
            d = per_hour_record.setdefault(hr, {"wins":0,"losses":0,"pnl":0.0})
            d["wins" if won else "losses"] += 1; d["pnl"] += pnl
        except Exception:
            pass

    # ── New: Wallet-level auto-blacklist (3+ losses, 0 wins) ──────────────
    bad_wallets = []
    for w, d in per_wallet_record.items():
        # User directive: ban any losing wallet (only copy profitable wallets)
        _min_l = int(os.getenv("BLACKLIST_MIN_COPIES", "1"))
        _max_p = float(os.getenv("BLACKLIST_PNL_MAX", "-1.0"))
        if d["losses"] >= _min_l and d["wins"] == 0 and d["pnl"] <= _max_p:
            bad_wallets.append({"wallet": w, "losses": d["losses"], "pnl": d["pnl"]})
            recommendations.append({
                "param": "WALLET_BLACKLIST", "direction": w,
                "reason": f"{d['losses']}L/0W pnl=${d['pnl']:.2f}",
            })

    # Catch-all buckets must NEVER be banned — they bury most legit markets.
    # Banning "other"/"?"/"unknown" rejects everything uncategorized = standstill.
    _NEVER_BAN = {"other", "?", "unknown", "", "coin_flip"}
    # coin_flip excluded: overlaps our mid-band entry zone (0.45-0.65) by design.

    # ── Category bans (WR < 20% on 8+ trades) ────────────────────────────
    # Raised 3→8: bucket-level bans affect MANY wallets; need real sample.
    bad_cats = []
    for cat, d in per_cat_record.items():
        if cat in _NEVER_BAN:
            continue
        n = d["wins"] + d["losses"]
        if n >= 8 and d["wins"]/max(n,1) < 0.20:
            bad_cats.append({"cat": cat, "wr": d["wins"]/n, "pnl": d["pnl"]})
            recommendations.append({
                "param": "CATEGORY_BAN", "direction": cat,
                "reason": f"WR {d['wins']}/{n} = {d['wins']/n*100:.0f}% pnl=${d['pnl']:.2f}",
            })

    # ── Archetype bans (WR < 25% on 10+ trades) ───────────────────────────
    bad_archs = []
    for arch, d in per_arch_record.items():
        if arch in _NEVER_BAN:
            continue
        n = d["wins"] + d["losses"]
        if n >= 10 and d["wins"]/max(n,1) < 0.25:
            bad_archs.append({"arch": arch, "wr": d["wins"]/n})
            recommendations.append({
                "param": "ARCHETYPE_BAN", "direction": arch,
                "reason": f"arch WR {d['wins']}/{n} = {d['wins']/n*100:.0f}%",
            })

    # ── Entry-band heatmap: which bands lose? (8+ trades) ─────────────────
    bad_bands = []
    for band, d in per_band_record.items():
        if band in _NEVER_BAN:
            continue
        n = d["wins"] + d["losses"]
        if n >= 8 and d["pnl"] < -3:
            bad_bands.append({"band": band, "wr": d["wins"]/max(n,1), "pnl": d["pnl"]})

    # Emergency: 0% WR on 3+ trades → tighten aggressively, regardless of other rules
    if (wins + losses) >= MIN_N and cycle_wr <= 0.01:
        recommendations.append({
            "param": "MIN_POLY_PRICE", "direction": "raise",
            "reason": f"EMERGENCY: 0% WR on {wins+losses} trades — sharp tighten",
        })
        recommendations.append({
            "param": "POLY_SIZE_PCT", "direction": "lower",
            "reason": f"EMERGENCY: 0% WR — cut size",
        })
    if cycle_wr < 0.30 and (wins + losses) >= MIN_N:
        recommendations.append({
            "param": "MIN_POLY_PRICE", "direction": "raise",
            "reason": f"low cycle WR {cycle_wr*100:.0f}%; tighter entry may help",
        })
    if drift_signal == "regression":
        recommendations.append({
            "param": "POLY_SIZE_PCT", "direction": "lower",
            "reason": "WR regressing; reduce position size",
        })
    if cycle_pnl > 5.0 and cycle_wr > 0.55:
        recommendations.append({
            "param": "POLY_SIZE_PCT", "direction": "raise (carefully)",
            "reason": "positive momentum; consider modest size increase",
        })

    # Expanded rule set — more knobs available for analyzer
    if cycle_wr < 0.25 and (wins+losses) >= MIN_N:
        recommendations.append({
            "param": "MAX_COPY_ENTRY_PRICE", "direction": "lower",
            "reason": f"low WR {cycle_wr*100:.0f}% — restrict entry-price ceiling",
        })
    if drift_signal == "regression" and (wins+losses) >= MIN_N:
        recommendations.append({
            "param": "LIQ_TRAP_GAP", "direction": "lower",
            "reason": "regression — tighter liq-trap detection",
        })
    # ⚠️ Hard-stop: drawdown -30% or 5 cycles of WR<25%
    persistent_loss_path = _DATA / "self_analyzer_persistence.json"
    try:
        pstate = json.load(open(persistent_loss_path)) if persistent_loss_path.exists() else {"low_wr_streak": 0}
    except Exception:
        pstate = {"low_wr_streak": 0}
    if (wins+losses) >= 5 and cycle_wr < 0.25:
        pstate["low_wr_streak"] = pstate.get("low_wr_streak", 0) + 1
    else:
        pstate["low_wr_streak"] = 0
    if pstate["low_wr_streak"] >= 5 or (lifetime_pnl < -30 and (lifetime_wins+lifetime_losses) >= 20):
        recommendations.append({
            "param": "HARD_STOP", "direction": "halt",
            "reason": f"persistent loss: streak={pstate['low_wr_streak']}, lifetime=${lifetime_pnl:+.0f}",
        })
        # Write KILL_FLAG to halt main agent
        try:
            (_DATA / "KILL_FLAG").write_text(json.dumps({
                "killed_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
                "reason": f"self_analyzer_hard_stop: WR_streak={pstate['low_wr_streak']}, lifetime=${lifetime_pnl:+.0f}",
            }))
            log.critical(f"  🛑 HARD-STOP triggered. KILL_FLAG written.")
        except Exception as _ke:
            log.warning(f"  KILL_FLAG write failed: {_ke}")
    try:
        persistent_loss_path.write_text(json.dumps(pstate))
    except Exception:
        pass

    # ── Write rich cycle context for Claude Code (this session) ────────────
    try:
        ctx_path = _DATA / "cycle_for_claude.json"
        ctx = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
            "cycle": {
                "wins": wins, "losses": losses, "wr": cycle_wr,
                "pnl": cycle_pnl, "drift": drift_signal,
            },
            "lifetime": {
                "wins": lifetime_wins, "losses": lifetime_losses,
                "pnl": lifetime_pnl, "n_resolved": lifetime_wins + lifetime_losses,
            },
            "per_archetype": {k: v for k, v in per_arch_record.items()},
            "per_category":  {k: v for k, v in per_cat_record.items()},
            "per_band":      {k: v for k, v in per_band_record.items()},
            "per_wallet":    {k: v for k, v in list(per_wallet_record.items())[:20]},
            "current_blacklists": {
                "wallets":    [b["wallet"] for b in bad_wallets],
                "categories": [b["cat"] for b in bad_cats],
                "archetypes": [b["arch"] for b in bad_archs],
                "bands":      [b["band"] for b in bad_bands],
            },
            "tunable_env_vars": {
                "MIN_POLY_PRICE":         "0.005-0.50",
                "MAX_COPY_ENTRY_PRICE":   "0.50-0.99",
                "POLY_SIZE_PCT":          "0.02-0.10",
                "LIQ_TRAP_GAP":           "0.02-0.20",
                "MAX_RESOLVE_SECS":       "3600-172800",
                "MIN_WILSON_SCORE":       "0.20-0.80",
                "ML_MAX_PCT_PER_ARCHETYPE": "0.10-0.80",
            },
            "rule_based_recommendations": recommendations.copy(),
        }
        ctx_path.write_text(json.dumps(ctx, indent=2, default=str))
    except Exception as _ce:
        log.debug(f"  cycle context write err: {_ce}")

    # ── LLM (Claude → Chutes → Ollama) recommendation ──────────────────────
    # Gives qualitative reasoning that complements rule-based recs.
    if os.getenv("ANALYZER_LLM_ENABLED", "1") == "1" and (wins+losses) >= MIN_N:
        try:
            from polymarket_copytrade_llm_client import call_llm
            prompt = (
                "You are a quantitative copy-trade analyst. Diagnose this paper-trade cycle and propose ONE config change.\n\n"
                f"CYCLE STATS:\n"
                f"  wins/losses: {wins}/{losses}  WR: {cycle_wr*100:.0f}%\n"
                f"  cycle PnL: ${cycle_pnl:+.2f}\n"
                f"  lifetime PnL: ${lifetime_pnl:+.2f}  ({(lifetime_wins+lifetime_losses)} resolved)\n"
                f"  drift: {drift_signal}\n\n"
                f"PER-ARCHETYPE: {json.dumps({k:{'w':v['wins'],'l':v['losses'],'pnl':round(v['pnl'],2)} for k,v in per_arch_record.items()})}\n"
                f"PER-CATEGORY: {json.dumps({k:{'w':v['wins'],'l':v['losses'],'pnl':round(v['pnl'],2)} for k,v in per_cat_record.items()})}\n"
                f"PER-BAND: {json.dumps({k:{'w':v['wins'],'l':v['losses'],'pnl':round(v['pnl'],2)} for k,v in per_band_record.items()})}\n\n"
                "Tunable params: MIN_POLY_PRICE (0.005-0.50), MAX_COPY_ENTRY_PRICE (0.50-0.99), POLY_SIZE_PCT (0.02-0.10), "
                "LIQ_TRAP_GAP (0.02-0.20), MAX_RESOLVE_SECS (3600-172800), MIN_WILSON_SCORE (0.20-0.80).\n\n"
                'Return ONE recommendation as JSON: {"param": "<name>", "direction": "raise|lower|hold", "magnitude": "<small|medium|large>", "reason": "<≤30 words>"}'
            )
            llm_res = call_llm(role="reasoning", prompt=prompt, json_mode=True, timeout=20)
            if isinstance(llm_res, dict) and llm_res.get("param"):
                llm_res["source"] = "LLM"
                recommendations.append({
                    "param": llm_res["param"],
                    "direction": llm_res.get("direction", "hold"),
                    "reason": f"[LLM] {llm_res.get('reason','no reason')} (mag={llm_res.get('magnitude','medium')})",
                })
                log.info(f"  🧠 LLM rec: {llm_res['param']} {llm_res.get('direction')} — {llm_res.get('reason','')[:60]}")
        except Exception as _le:
            log.debug(f"  LLM rec err: {_le}")

    # ── Always emit at least one recommendation OR explicit "wait" reason ─
    if not recommendations:
        if (wins+losses) < MIN_N:
            recommendations.append({
                "param": "WAIT", "direction": "more_data",
                "reason": f"sample {wins+losses}<{MIN_N}, no action yet",
            })
        elif cycle_wr > 0.55 and cycle_pnl > 0:
            recommendations.append({
                "param": "HOLD", "direction": "steady",
                "reason": f"healthy WR {cycle_wr*100:.0f}%, pnl ${cycle_pnl:+.2f} — no change",
            })
        else:
            recommendations.append({
                "param": "REVIEW", "direction": "manual",
                "reason": f"WR {cycle_wr*100:.0f}%, n={wins+losses} — neither bad enough to act nor good enough to grow",
            })

    # ── Persist blacklists for main agent to read ─────────────────────────
    try:
        bl_path = _DATA / "analyzer_blacklists.json"
        # Merge with manual_blacklists.json (user-curated, never overwritten)
        manual_path = _DATA / "manual_blacklists.json"
        manual_w, manual_c, manual_a, manual_b = [], [], [], []
        if manual_path.exists():
            try:
                manual = json.loads(manual_path.read_text())
                manual_w = manual.get("wallets", []) or []
                manual_c = manual.get("categories", []) or []
                manual_a = manual.get("archetypes", []) or []
                manual_b = manual.get("bands", []) or []
            except Exception:
                pass
        bl_data = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
            "wallets": sorted(set([b["wallet"] for b in bad_wallets] + manual_w)),
            "categories": sorted(set([b["cat"] for b in bad_cats] + manual_c)),
            "archetypes": sorted(set([b["arch"] for b in bad_archs] + manual_a)),
            "bands": sorted(set([b["band"] for b in bad_bands] + manual_b)),
        }
        bl_path.write_text(json.dumps(bl_data, indent=2))
        if bad_wallets or bad_cats or bad_archs or bad_bands:
            log.warning(f"  📛 blacklists: {len(bad_wallets)}W + {len(bad_cats)}C + {len(bad_archs)}A + {len(bad_bands)}B")
    except Exception as e:
        log.warning(f"  blacklist write failed: {e}")

    # ── Auto-apply recommendation after 3 consecutive matches ──────────────
    # Persistent counter for recommendation frequency. When same recommendation
    # fires 3 cycles in a row, auto-apply by rewriting agents.env.
    _STREAK_FILE = _DATA / "self_analyzer_rec_streak.json"
    AUTO_APPLY_THRESHOLD = int(os.getenv("AUTO_APPLY_THRESHOLD", "3"))
    try:
        prev_streak = json.load(open(_STREAK_FILE)) if _STREAK_FILE.exists() else {}
    except Exception:
        prev_streak = {}
    new_streak: dict = {}
    auto_applied: list = []
    for r in recommendations:
        key = f"{r['param']}:{r['direction']}"
        new_streak[key] = prev_streak.get(key, 0) + 1
        if new_streak[key] >= AUTO_APPLY_THRESHOLD:
            # Auto-apply by editing agents.env
            try:
                env_path = os.path.expanduser("~/.config/paisal/agents.env")
                with open(env_path) as f:
                    lines = f.readlines()
                key_to_change = r["param"]
                # Adaptive step: bigger when drawdown deep, smaller when improving
                dd = abs(lifetime_pnl) / 100.0  # fraction of starting balance
                accel = 1.0 + min(2.0, dd * 4.0)  # 1.0 at flat → up to 3.0 at -50%
                step = {
                    "raise":            +0.05 * accel,
                    "lower":            -0.005 * accel,
                    "raise (carefully)": +0.01,
                }.get(r["direction"], 0.0)
                changed = False
                for i, ln in enumerate(lines):
                    if ln.startswith(f"{key_to_change}="):
                        try:
                            curr = float(ln.split("=")[1].strip())
                            new_val = round(max(0.0, curr + step), 4)
                            lines[i] = f"{key_to_change}={new_val}\n"
                            changed = True
                            auto_applied.append(f"{key_to_change}: {curr} → {new_val}")
                            log.info(f"  🤖 AUTO-APPLIED: {key_to_change} {curr} → {new_val} ({r['direction']})")
                        except Exception:
                            pass
                        break
                if changed:
                    with open(env_path, "w") as f:
                        f.writelines(lines)
                    new_streak[key] = 0  # reset after apply
            except Exception as _ae:
                log.warning(f"  auto-apply failed: {_ae}")
    try:
        with open(_STREAK_FILE, "w") as f:
            json.dump(new_streak, f)
    except Exception:
        pass
    if auto_applied:
        recommendations.insert(0, {"param": "AUTO_APPLIED", "direction": "✓",
                                    "reason": "; ".join(auto_applied)})

    # ── Bandit + CQL stats ─────────────────────────────────────────────────
    bandit_stats = {}
    cql_states = 0
    if adv:
        try:
            bandit_stats = adv._bandit.stats()
            cql_states = len(adv._cql.q)
        except Exception:
            pass

    report = {
        "generated_at":    time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "cycle_duration_s": round(time.time() - t0, 2),
        "interval_sec":    INTERVAL_SEC,
        "cycle": {
            "n_resolved":   n_fed,
            "n_wins":       wins,
            "n_losses":     losses,
            "cycle_pnl":    round(cycle_pnl, 4),
            "cycle_wr":     round(cycle_wr, 3),
        },
        "lifetime": {
            "n_resolved":   lifetime_wins + lifetime_losses,
            "n_wins":       lifetime_wins,
            "n_losses":     lifetime_losses,
            "lifetime_pnl": round(lifetime_pnl, 4),
            "lifetime_wr":  round(lifetime_wr, 3),
        },
        "positions": {
            "total":         len(positions),
            "resolved":      len(resolved),
            "open":          len(open_),
        },
        "top_winners": [{"addr": a, "pnl": round(p, 4)} for a, p in top_winners],
        "top_losers":  [{"addr": a, "pnl": round(p, 4)} for a, p in top_losers],
        "bandit_stats": bandit_stats,
        "cql_states_explored": cql_states,
        "drift": drift_signal,
        "recommendations": recommendations,
    }

    # Write report (overwrite latest)
    tmp = str(_REPORT_FILE) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(report, f, indent=2, default=str)
    os.replace(tmp, _REPORT_FILE)

    # ── Bayesian opt every cycle — re-tune gates from latest sim outcomes ───
    if (wins + losses) >= MIN_N:
        try:
            import subprocess as _sp
            _bo_script = str(_SCRIPT / "polymarket_copytrade_bayes_opt.py")
            _bo_res = _sp.run(
                ["/opt/homebrew/bin/python3", _bo_script, "--trials", "30", "--objective", "sharpe"],
                capture_output=True, text=True, timeout=60,
            )
            if _bo_res.returncode == 0:
                log.info("  🎯 Bayesian opt ran (30 trials, sharpe objective)")
            else:
                log.debug(f"  bayes opt fail: {_bo_res.stderr[:120]}")
        except Exception as _be:
            log.debug(f"  bayes opt err: {_be}")

    # Append to history (one line per cycle for trend tracking)
    try:
        with open(_HISTORY_FILE, "a") as f:
            f.write(json.dumps({
                "ts": time.time(),
                "ts_iso": report["generated_at"],
                "cycle_pnl": report["cycle"]["cycle_pnl"],
                "cycle_wr":  report["cycle"]["cycle_wr"],
                "lifetime_pnl": report["lifetime"]["lifetime_pnl"],
                "lifetime_wr":  report["lifetime"]["lifetime_wr"],
                "n_resolved":   report["cycle"]["n_resolved"],
                "drift":        report["drift"],
            }) + "\n")
    except Exception:
        pass

    log.info(
        f"  cycle: {wins}W/{losses}L  pnl=${cycle_pnl:+.2f}  wr={cycle_wr*100:.0f}%  "
        f"lifetime ${lifetime_pnl:+.2f} ({lifetime_wr*100:.0f}% WR)  drift={drift_signal}"
    )
    if recommendations:
        for r in recommendations:
            log.info(f"  💡 {r['param']} → {r['direction']}: {r['reason']}")

    return report


# ── Daemon ────────────────────────────────────────────────────────────────────

_stop = threading.Event()
def _sig(*_a):
    _stop.set()


def main():
    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT,  _sig)
    log.info(f"self-analyzer starting  interval={INTERVAL_SEC}s")
    while not _stop.is_set():
        try:
            run_cycle()
        except Exception as e:
            log.exception(f"cycle failed: {e}")
        if _stop.wait(INTERVAL_SEC):
            break
    log.info("stopped")


if __name__ == "__main__":
    main()
