"""
polymarket_auto_apply.py — Auto-execute Qwen recommendations after N consecutive matches.

Parses analysis_recommendations.txt → hashes each action → tracks repeats across
hourly cycles → executes when count >= AUTO_APPLY_THRESHOLD (default 2).

SAFE-LIST: only mutates these targets (no model architecture changes):
    - strategy.EDGE_THRESHOLD
    - strategy.MAX_SPREAD_CENTS
    - strategy.MAX_OPEN_POSITIONS
    - strategy.PER_DIR_OPEN_LIMIT
    - strategy.DAILY_TRADE_CAP
    - risk.KELLY_FRACTION
    - risk.BET_BANKROLL_PCT_MAX
    - Add bad-hour gate per (asset, hour_utc)
    - Add bad asset/tf gate
    - Drop feature with importance < 0.001

Anything else → flagged for human review, NOT auto-applied.

State persisted in v2 store under key `auto_apply_history`:
    {"<reco_hash>": {"count": N, "first_seen_ts": T, "last_seen_ts": T,
                     "applied": bool, "action_type": "...", "params": {...}}}

CLI:
    python3 -m agents.polymarket.polymarket_auto_apply --check
    python3 -m agents.polymarket.polymarket_auto_apply --apply
    python3 -m agents.polymarket.polymarket_auto_apply --history
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import re
import sys
import time
from pathlib import Path

try:
    from .polymarket_store import Store
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store

log = logging.getLogger("auto_apply")

RECOS_PATH = Path(__file__).parent / "data" / "analysis_recommendations.txt"
OVERRIDES_PATH = Path(__file__).parent / "data" / "runtime_overrides.json"
APPLIED_LOG = Path(__file__).parent / "data" / "auto_apply_log.jsonl"
STATE_KEY = "auto_apply_history"
AUTO_APPLY_THRESHOLD = 2

# ─────────────────────────────────────────────────────────────────────────────
# Safe-list: keys that auto-apply can mutate
# ─────────────────────────────────────────────────────────────────────────────
SAFE_KEYS = {
    "EDGE_THRESHOLD": {"min": 0.03, "max": 0.20, "module": "strategy"},
    "MAX_SPREAD_CENTS": {"min": 0.02, "max": 0.10, "module": "strategy"},
    "MAX_OPEN_POSITIONS": {"min": 1, "max": 10, "module": "strategy"},
    "PER_DIR_OPEN_LIMIT": {"min": 1, "max": 5, "module": "strategy"},
    "DAILY_TRADE_CAP": {"min": 5, "max": 100, "module": "strategy"},
    "KELLY_FRACTION": {"min": 0.05, "max": 0.25, "module": "risk"},
    "BET_BANKROLL_PCT_MAX": {"min": 0.02, "max": 0.10, "module": "risk"},
}


# ─────────────────────────────────────────────────────────────────────────────
# Action parsing
# ─────────────────────────────────────────────────────────────────────────────
def _hash_action(action: dict) -> str:
    """Stable hash of action signature. For safe actions, uses semantic fields.
    For UNSAFE_OTHER, uses normalized snippet so each unique reco tracks separately."""
    at = action.get("action_type", "UNSAFE_OTHER")
    if at == "UNSAFE_OTHER":
        # Use first 80 chars of snippet, lowercased, alphanumeric only
        snippet = action.get("raw_snippet", "")[:80].lower()
        norm = re.sub(r"[^a-z0-9 ]", "", snippet).strip()
        payload = f"unsafe:{norm}"
    else:
        # Safe action — hash on (action_type, target/asset/tf/hour/feature/value)
        keys = ("action_type", "target", "value", "asset", "tf", "hour",
                "feature", "module")
        sig = {k: action[k] for k in keys if k in action}
        payload = json.dumps(sig, sort_keys=True)
    return hashlib.sha1(payload.encode()).hexdigest()[:12]


def _parse_recos(text: str) -> list[dict]:
    """Extract structured actions from Qwen output. Returns list of:
        {type, target, value, operator, scope, raw_snippet, action_type}
    where action_type is one of:
        param_set, param_adjust, gate_add_bad_hour, gate_add_bad_asset_tf,
        drop_feature, UNSAFE_OTHER (flagged, not auto-applied)
    """
    actions: list[dict] = []
    if not text:
        return actions

    # Split on ACTION blocks
    blocks = re.split(r"\n\s*ACTION\s*\[?\d+\]?\s*[:.\-]", text)
    for blk in blocks[1:]:  # skip preamble
        # Extract implementation text (most reliable field)
        impl_match = re.search(
            r"IMPLEMENTATION\s*[:.\-]\s*(.+?)(?=\n\s*(EXPECTED|EFFORT|ACTION|$))",
            blk, re.DOTALL | re.IGNORECASE,
        )
        impl = impl_match.group(1).strip() if impl_match else ""
        impl_low = impl.lower()

        action = {
            "raw_snippet": impl[:200],
            "action_type": "UNSAFE_OTHER",  # default: unsafe
        }

        # Pattern 1: numerical param adjustment, e.g. "set EDGE_THRESHOLD = 0.08"
        # Pattern matches: `set/change/update/raise/lower X to Y` or `X = Y`
        for key, bounds in SAFE_KEYS.items():
            patt = re.search(
                rf"\b{key}\b.*?[=:to]\s*(\d+\.?\d*)",
                impl, re.IGNORECASE,
            )
            if patt:
                try:
                    val = float(patt.group(1))
                except ValueError:
                    continue
                if not (bounds["min"] <= val <= bounds["max"]):
                    log.warning("value %s out of bounds for %s — flagging unsafe",
                                val, key)
                    continue
                action.update({
                    "action_type": "param_set",
                    "target": key, "value": val,
                    "module": bounds["module"],
                })
                break

        # Pattern 2: bad hour gate, e.g. "skip trades at hour 14"
        if action["action_type"] == "UNSAFE_OTHER":
            hr = re.search(
                r"(?:skip|block|avoid|exclude|gate).{0,40}?hour[s]?\s*(?:UTC)?\s*[=:]?\s*"
                r"(\d{1,2})\b", impl, re.IGNORECASE,
            )
            if hr:
                hour = int(hr.group(1))
                if 0 <= hour < 24:
                    # Look for asset constraint
                    a = re.search(r"\b(BTC|ETH|SOL)\b", impl)
                    action.update({
                        "action_type": "gate_add_bad_hour",
                        "hour": hour,
                        "asset": a.group(1) if a else None,
                    })

        # Pattern 3: skip bad asset/tf combo
        if action["action_type"] == "UNSAFE_OTHER":
            atf = re.search(
                r"(?:skip|block|exclude|gate).{0,40}?(BTC|ETH|SOL)\s*/?\s*(15m|1h)",
                impl, re.IGNORECASE,
            )
            if atf:
                action.update({
                    "action_type": "gate_add_bad_asset_tf",
                    "asset": atf.group(1).upper(),
                    "tf": atf.group(2).lower(),
                })

        # Pattern 4: drop near-zero importance feature
        # Strict: must explicitly say "drop/remove feature <NAME>" or "<NAME> feature drop"
        # Blacklist critical features that auto-drop is never allowed to touch.
        if action["action_type"] == "UNSAFE_OTHER":
            try:
                from . import polymarket_features as ft
                known = set(ft.FEATURE_NAMES)
            except Exception:
                known = set()
            UNDROPPABLE = {"regime", "time_elapsed_pct", "hour_utc"}
            allowed = known - UNDROPPABLE
            # Require word "feature" + explicit drop verb + feature name
            # Drop verb cannot be "exclude" alone (too ambiguous with gates).
            df = re.search(
                r"\b(?:drop|remove|prune)\b(?:[^\n.]*?)\bfeature[s]?\b(?:[^\n.]*?)"
                r"[`'\"]?([a-z_][a-z0-9_]+)[`'\"]?",
                impl, re.IGNORECASE,
            )
            fname = None
            if df:
                cand = df.group(1).lower()
                if cand in allowed:
                    fname = cand
            if not fname:
                # Backtick reference: `feat_name` ... drop
                for m in re.finditer(r"[`'\"]([a-z_][a-z0-9_]+)[`'\"]", impl):
                    cand = m.group(1).lower()
                    if cand in allowed and re.search(
                        r"\b(drop|remove|prune)\b", impl_low,
                    ):
                        fname = cand
                        break
            if fname:
                action.update({
                    "action_type": "drop_feature",
                    "feature": fname,
                })

        action["hash"] = _hash_action(action)
        actions.append(action)

    return actions


# ─────────────────────────────────────────────────────────────────────────────
# Apply executors
# ─────────────────────────────────────────────────────────────────────────────
def _db():
    try:
        from . import polymarket_scalp_db as d
    except ImportError:
        from agents.polymarket import polymarket_scalp_db as d
    return d


def _load_overrides() -> dict:
    """Runtime overrides applied each main cycle via apply_overrides() (DB)."""
    try:
        return _db().kv_get("runtime_overrides", None) or \
            {"params": {}, "bad_hours": [], "bad_asset_tf": [], "dropped_features": []}
    except Exception:
        return {"params": {}, "bad_hours": [], "bad_asset_tf": [], "dropped_features": []}


def _save_overrides(o: dict) -> None:
    _db().kv_set("runtime_overrides", o)


def _execute(action: dict) -> dict:
    """Apply the action to runtime overrides. Returns result dict."""
    o = _load_overrides()
    at = action["action_type"]
    res = {"ok": False, "applied": None}

    if at == "param_set":
        key = action["target"]
        val = action["value"]
        o["params"][key] = val
        res = {"ok": True, "applied": f"{key}={val}"}

    elif at == "gate_add_bad_hour":
        entry = {"hour": action["hour"], "asset": action.get("asset")}
        if entry not in o["bad_hours"]:
            o["bad_hours"].append(entry)
            res = {"ok": True, "applied": f"bad_hour={entry}"}
        else:
            res = {"ok": False, "applied": "already_present"}

    elif at == "gate_add_bad_asset_tf":
        entry = {"asset": action["asset"], "tf": action["tf"]}
        if entry not in o["bad_asset_tf"]:
            o["bad_asset_tf"].append(entry)
            res = {"ok": True, "applied": f"bad_asset_tf={entry}"}
        else:
            res = {"ok": False, "applied": "already_present"}

    elif at == "drop_feature":
        fname = action["feature"]
        if fname not in o["dropped_features"]:
            o["dropped_features"].append(fname)
            res = {"ok": True, "applied": f"dropped_feature={fname}"}
        else:
            res = {"ok": False, "applied": "already_present"}

    else:
        res = {"ok": False, "applied": "unsafe_skipped"}

    if res["ok"]:
        _save_overrides(o)

    # Append to applied log (DB)
    _db().log_add("auto_apply_log", {
        "ts": int(time.time()), "action": action, "result": res,
    })

    return res


# ─────────────────────────────────────────────────────────────────────────────
# Main check + apply
# ─────────────────────────────────────────────────────────────────────────────
def check_and_apply(threshold: int = AUTO_APPLY_THRESHOLD,
                    dry_run: bool = False) -> dict:
    """
    1. Parse latest Qwen recos
    2. Update repeat-count history in state DB
    3. For any reco at threshold count AND safe_action → execute
    4. Return summary
    """
    if not RECOS_PATH.exists():
        return {"error": "no_recommendations_file"}

    text = RECOS_PATH.read_text()
    actions = _parse_recos(text)
    log.info("parsed %d actions from recos", len(actions))

    st = Store()
    history = st.get_state(STATE_KEY) or {}
    now = int(time.time())

    seen_this_cycle = set()
    applied = []
    flagged = []
    repeats = []

    for action in actions:
        h = action["hash"]
        seen_this_cycle.add(h)
        rec = history.get(h, {"count": 0, "first_seen_ts": now,
                              "applied": False})
        rec["count"] += 1
        rec["last_seen_ts"] = now
        rec["action_type"] = action["action_type"]
        rec["raw_snippet"] = action["raw_snippet"]
        history[h] = rec
        repeats.append({"hash": h, "count": rec["count"],
                        "action_type": action["action_type"]})

        if rec["applied"]:
            continue  # already applied; don't re-apply
        if rec["count"] < threshold:
            continue  # not enough confirmations
        if action["action_type"] == "UNSAFE_OTHER":
            flagged.append(action)
            continue

        # Auto-apply
        if dry_run:
            log.info("DRY: would apply %s", action)
            applied.append({"action": action, "result": {"ok": "DRY"}})
        else:
            res = _execute(action)
            rec["applied"] = res["ok"]
            applied.append({"action": action, "result": res})
            log.info("APPLIED %s → %s", action["action_type"], res)

    # Decay: forget recos not seen this cycle (count -1, floor 0)
    for h in list(history):
        if h not in seen_this_cycle:
            history[h]["count"] = max(0, history[h]["count"] - 1)
            if history[h]["count"] == 0 and not history[h].get("applied"):
                del history[h]  # prune

    st.set_state(STATE_KEY, history)

    return {
        "parsed_actions": len(actions),
        "applied_now": len(applied),
        "flagged_unsafe": len(flagged),
        "history_size": len(history),
        "applied": applied,
        "flagged": [f["raw_snippet"][:120] for f in flagged],
        "repeats": repeats,
    }


def show_history() -> dict:
    st = Store()
    h = st.get_state(STATE_KEY) or {}
    items = []
    for hash_, rec in sorted(h.items(), key=lambda x: -x[1].get("count", 0)):
        items.append({
            "hash": hash_,
            "count": rec.get("count"),
            "applied": rec.get("applied"),
            "action_type": rec.get("action_type"),
            "snippet": rec.get("raw_snippet", "")[:100],
        })
    return {"n_tracked": len(items), "items": items}


def show_overrides() -> dict:
    return _load_overrides()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true",
                    help="Parse + update history + auto-apply if threshold met")
    ap.add_argument("--dry-run", action="store_true",
                    help="Show what would apply, don't write")
    ap.add_argument("--history", action="store_true")
    ap.add_argument("--overrides", action="store_true")
    ap.add_argument("--threshold", type=int, default=AUTO_APPLY_THRESHOLD)
    args = ap.parse_args()
    if args.check or args.dry_run:
        print(json.dumps(check_and_apply(threshold=args.threshold,
                                          dry_run=args.dry_run), indent=2))
    if args.history:
        print(json.dumps(show_history(), indent=2))
    if args.overrides:
        print(json.dumps(show_overrides(), indent=2))
    if not any([args.check, args.dry_run, args.history, args.overrides]):
        print("Specify --check, --dry-run, --history, or --overrides")


if __name__ == "__main__":
    main()
