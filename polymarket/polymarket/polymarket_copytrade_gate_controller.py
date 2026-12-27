"""
polymarket_copytrade_gate_controller.py — Autonomous gate tuner.
Runs every 15 min (one-shot via launchd). Reads scorer + copy outcome state,
classifies pipeline mode, adjusts thresholds in ~/.config/paisal/agents.env,
kicks scorer if changed.
"""

import json
import logging
import os
import re
import subprocess
from datetime import datetime, timezone, timedelta
from pathlib import Path

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

DATA_DIR = Path("/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/copytrade/data")
ENV_FILE = Path.home() / ".config/paisal/agents.env"
STATE_FILE = DATA_DIR / "gate_controller_state.json"

DROUGHT_GRACE_MIN = 60      # minutes before DROUGHT mode activates
DROUGHT_COOLOFF_MIN = 30
EMERGENCY_COOLOFF_MIN = 60
HEALTHY_COOLOFF_MIN = 120
MAX_RELAX_STEPS = 3

GATES = {
    "GRINDER_AVG_LO":      {"min": 0.5,  "max": 5.0,  "step": 0.5,  "default": 2.0,  "disq_key": "mm",       "relax": "decrease", "label": "MM-skip floor"},
    "WALLET_STRENGTH_MIN": {"min": 0.20, "max": 0.40, "step": 0.02, "default": 0.35, "disq_key": "gbt",      "relax": "decrease", "label": "GBT model floor"},
    "GRINDER_MEDIAN_MIN":  {"min": 0.5,  "max": 3.0,  "step": 0.5,  "default": 1.0,  "disq_key": "weak",     "relax": "decrease", "label": "grinder median floor"},
    "EDGE_DECAY_MIN":      {"min": 0.0,  "max": 2.0,  "step": 0.5,  "default": 0.0,  "disq_key": "edge",     "relax": "decrease", "label": "edge decay floor"},
    "ACTIVE_WINDOW_HOURS": {"min": 6,    "max": 48,   "step": 6,    "default": 12,   "disq_key": "inactive", "relax": "increase", "label": "active window"},
}

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(level=logging.INFO, format="[gate-ctrl] %(levelname)s %(message)s")
log = logging.getLogger("gate-ctrl")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def now_utc() -> datetime:
    return datetime.now(timezone.utc)

def now_iso() -> str:
    return now_utc().isoformat()

def parse_iso(s: str) -> datetime:
    return datetime.fromisoformat(s)

def minutes_since(ts_iso: str) -> float:
    return (now_utc() - parse_iso(ts_iso)).total_seconds() / 60.0

# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------

def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            with STATE_FILE.open() as f:
                state = json.load(f)
        except Exception:
            state = {}
    else:
        state = {}

    state.setdefault("ts", now_iso())
    state.setdefault("mode", "NORMAL")
    state.setdefault("drought_start", None)
    state.setdefault("last_adjustment_ts", None)
    state.setdefault("last_adjustment", None)
    state.setdefault("relax_steps", {k: 0 for k in GATES})
    for k in GATES:
        state["relax_steps"].setdefault(k, 0)
    return state

def save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    with tmp.open("w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, STATE_FILE)

# ---------------------------------------------------------------------------
# Metrics loading
# ---------------------------------------------------------------------------

def load_metrics() -> dict:
    # leaderboard size
    lb_path = DATA_DIR / "wilson_leader.json"
    try:
        with lb_path.open() as f:
            lb_data = json.load(f)
        leaderboard_size = len(lb_data.get("ranked_by_wilson", []))
    except Exception as e:
        log.warning("Failed to read wilson_leader.json: %s", e)
        leaderboard_size = 0

    # disq counts
    scorer_path = DATA_DIR / "wilson_scorer_status.json"
    try:
        with scorer_path.open() as f:
            scorer = json.load(f)
        disq = scorer.get("disq", {})
        gated = scorer.get("gated", 0)
        funnel = scorer.get("funnel", {})
    except Exception as e:
        log.warning("Failed to read wilson_scorer_status.json: %s", e)
        disq = {}
        gated = 0
        funnel = {}

    # 7d win rate from copy_scores
    copy_path = DATA_DIR / "copy_scores.json"
    win_rate_7d = None
    resolved_7d = 0
    try:
        with copy_path.open() as f:
            copy_scores = json.load(f)
        cutoff = now_utc() - timedelta(days=7)
        total_wins = 0
        total_outcomes = 0
        for addr, data in copy_scores.items():
            for outcome in data.get("recent_copy_outcomes", []):
                try:
                    ts = parse_iso(outcome["ts"])
                    if ts > cutoff:
                        total_outcomes += 1
                        total_wins += int(outcome.get("win", 0))
                except Exception:
                    continue
        resolved_7d = total_outcomes
        win_rate_7d = (total_wins / total_outcomes) if total_outcomes >= 3 else None
    except Exception as e:
        log.warning("Failed to read copy_scores.json: %s", e)

    return {
        "leaderboard_size": leaderboard_size,
        "disq": disq,
        "gated": gated,
        "funnel": funnel,
        "win_rate_7d": win_rate_7d,
        "resolved_7d": resolved_7d,
    }

# ---------------------------------------------------------------------------
# Mode classification
# ---------------------------------------------------------------------------

def classify_mode(metrics: dict, state: dict) -> str:
    lb_size = metrics["leaderboard_size"]
    win_rate = metrics["win_rate_7d"]
    resolved = metrics["resolved_7d"]

    # DROUGHT: no leaders for longer than grace period
    if lb_size == 0:
        if state["drought_start"] is not None:
            if minutes_since(state["drought_start"]) > DROUGHT_GRACE_MIN:
                return "DROUGHT"
        return "NORMAL"

    # EMERGENCY: very poor win rate with enough data
    if win_rate is not None and win_rate < 0.35 and resolved >= 10:
        return "EMERGENCY"

    # HEALTHY: good leaderboard + good win rate
    if lb_size >= 5 and win_rate is not None and win_rate >= 0.50 and resolved >= 5:
        return "HEALTHY"

    return "NORMAL"

def update_drought_start(mode: str, state: dict) -> None:
    if state["leaderboard_size_snapshot"] == 0 if "leaderboard_size_snapshot" in state else False:
        pass
    # We track drought_start based on when lb first went to 0
    # This is handled by checking mode transitions in save


def track_drought_start(metrics: dict, state: dict) -> None:
    if metrics["leaderboard_size"] == 0:
        if state["drought_start"] is None:
            state["drought_start"] = now_iso()
            log.info("Drought started at %s", state["drought_start"])
    else:
        if state["drought_start"] is not None:
            log.info("Drought ended (lb_size=%d), clearing drought_start", metrics["leaderboard_size"])
        state["drought_start"] = None

# ---------------------------------------------------------------------------
# Decision logic
# ---------------------------------------------------------------------------

def cooloff_ok(state: dict, minutes: float) -> bool:
    if state["last_adjustment_ts"] is None:
        return True
    return minutes_since(state["last_adjustment_ts"]) >= minutes

def decide_action(mode: str, metrics: dict, state: dict) -> dict | None:
    disq = metrics["disq"]
    win_rate = metrics["win_rate_7d"]
    lb_size = metrics["leaderboard_size"]

    if mode == "DROUGHT":
        if not cooloff_ok(state, DROUGHT_COOLOFF_MIN):
            log.info("DROUGHT cooloff not met, skipping")
            return None
        # Find gate with highest disq count (skip "neg")
        best_gate = None
        best_count = -1
        for gate, cfg in GATES.items():
            dkey = cfg["disq_key"]
            if dkey == "neg":
                continue
            count = disq.get(dkey, 0)
            if count > best_count:
                best_count = count
                best_gate = gate
        if best_gate is None:
            return None
        # Check relax step limit
        if state["relax_steps"].get(best_gate, 0) >= MAX_RELAX_STEPS:
            log.info("DROUGHT: gate %s already at max relax steps (%d), pausing", best_gate, MAX_RELAX_STEPS)
            return None
        direction = "relax"
        reason = f"DROUGHT: {GATES[best_gate]['disq_key']}={best_count}"
        return {"gate": best_gate, "direction": direction, "reason": reason}

    elif mode == "EMERGENCY":
        if not cooloff_ok(state, EMERGENCY_COOLOFF_MIN):
            log.info("EMERGENCY cooloff not met, skipping")
            return None
        # Tighten all gates one step toward defaults — pick first one that has room
        for gate, cfg in GATES.items():
            current = read_gate_from_env(gate, cfg["default"])
            default = cfg["default"]
            relax_dir = cfg["relax"]
            # "tighten" means moving toward default
            if relax_dir == "decrease":
                # relaxed = lower value; tighten = increase toward default
                if current < default:
                    return {"gate": gate, "direction": "tighten", "reason": f"EMERGENCY: win_rate={win_rate:.2f}"}
            else:
                # relaxed = higher value; tighten = decrease toward default
                if current > default:
                    return {"gate": gate, "direction": "tighten", "reason": f"EMERGENCY: win_rate={win_rate:.2f}"}
        log.info("EMERGENCY: all gates already at or past defaults")
        return None

    elif mode == "HEALTHY":
        if win_rate is not None and win_rate > 0.60 and lb_size > 8:
            if not cooloff_ok(state, HEALTHY_COOLOFF_MIN):
                log.info("HEALTHY cooloff not met, skipping")
                return None
            # Tighten the most-relaxed gate one step toward default
            most_relaxed_gate = None
            most_relaxed_steps = 0
            for gate in GATES:
                steps = state["relax_steps"].get(gate, 0)
                if steps > most_relaxed_steps:
                    most_relaxed_steps = steps
                    most_relaxed_gate = gate
            if most_relaxed_gate is None or most_relaxed_steps == 0:
                return None
            return {"gate": most_relaxed_gate, "direction": "tighten", "reason": f"HEALTHY: win_rate={win_rate:.2f} lb={lb_size}"}
        return None

    return None  # NORMAL

# ---------------------------------------------------------------------------
# Env file read/write
# ---------------------------------------------------------------------------

def read_gate_from_env(gate: str, default=None):
    cfg = GATES[gate]
    try:
        with ENV_FILE.open() as f:
            for line in f:
                m = re.match(rf"^{re.escape(gate)}=(.+)", line.strip())
                if m:
                    val = m.group(1).strip()
                    # Preserve int vs float based on step type
                    if isinstance(cfg["step"], int):
                        return int(float(val))
                    return float(val)
    except Exception as e:
        log.warning("Could not read %s from env: %s", gate, e)
    return default if default is not None else cfg["default"]

def write_gate_to_env(gate: str, new_val) -> None:
    cfg = GATES[gate]
    if isinstance(cfg["step"], int):
        val_str = str(int(new_val))
    else:
        # Round to avoid floating point noise
        decimals = len(str(cfg["step"]).rstrip("0").split(".")[-1]) if "." in str(cfg["step"]) else 0
        val_str = f"{new_val:.{decimals}f}"

    ENV_FILE.parent.mkdir(parents=True, exist_ok=True)
    try:
        with ENV_FILE.open() as f:
            lines = f.readlines()
    except FileNotFoundError:
        lines = []

    pattern = re.compile(rf"^{re.escape(gate)}=")
    found = False
    new_lines = []
    for line in lines:
        if pattern.match(line):
            new_lines.append(f"{gate}={val_str}\n")
            found = True
        else:
            new_lines.append(line)
    if not found:
        new_lines.append(f"{gate}={val_str}\n")

    tmp = ENV_FILE.with_suffix(".tmp")
    with tmp.open("w") as f:
        f.writelines(new_lines)
    os.replace(tmp, ENV_FILE)
    log.info("Wrote %s=%s to %s", gate, val_str, ENV_FILE)

# ---------------------------------------------------------------------------
# Step application
# ---------------------------------------------------------------------------

def apply_step(current, direction: str, cfg: dict):
    """Return new value after one step. direction = 'relax' or 'tighten'."""
    relax_dir = cfg["relax"]
    step = cfg["step"]
    lo = cfg["min"]
    hi = cfg["max"]

    if direction == "relax":
        if relax_dir == "decrease":
            new_val = current - step
        else:
            new_val = current + step
    else:  # tighten
        if relax_dir == "decrease":
            new_val = current + step
        else:
            new_val = current - step

    # Clamp
    new_val = max(lo, min(hi, new_val))
    # Round to avoid float drift
    if isinstance(step, int):
        new_val = int(round(new_val))
    else:
        decimals = len(str(step).rstrip("0").split(".")[-1]) if "." in str(step) else 0
        new_val = round(new_val, decimals)
    return new_val

def direction_sign(direction: str, cfg: dict) -> int:
    """Return +1 if relax_steps should increase, -1 if decrease."""
    if direction == "relax":
        return 1
    return -1

# ---------------------------------------------------------------------------
# Scorer kick
# ---------------------------------------------------------------------------

def kick_scorer() -> None:
    uid = os.getuid()
    label = f"gui/{uid}/com.paisal.wilson-scorer"
    try:
        result = subprocess.run(
            ["launchctl", "kickstart", "-k", label],
            capture_output=True, text=True, timeout=10
        )
        log.info("Kicked scorer %s: rc=%d stdout=%s stderr=%s",
                 label, result.returncode, result.stdout.strip(), result.stderr.strip())
    except Exception as e:
        log.warning("Failed to kick scorer: %s", e)

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    log.info("--- gate-controller run start ---")
    state = load_state()
    metrics = load_metrics()

    log.info("Metrics: lb_size=%d win_rate_7d=%s resolved_7d=%d disq=%s",
             metrics["leaderboard_size"],
             f"{metrics['win_rate_7d']:.2f}" if metrics["win_rate_7d"] is not None else "N/A",
             metrics["resolved_7d"],
             metrics["disq"])

    # Track drought window
    track_drought_start(metrics, state)

    mode = classify_mode(metrics, state)
    state["mode"] = mode
    log.info("Mode: %s", mode)

    action = decide_action(mode, metrics, state)

    if action:
        gate = action["gate"]
        cfg = GATES[gate]
        current_val = read_gate_from_env(gate, cfg["default"])
        new_val = apply_step(current_val, action["direction"], cfg)

        if new_val != current_val:
            write_gate_to_env(gate, new_val)
            kick_scorer()
            adj = {
                "gate": gate,
                "old": current_val,
                "new": new_val,
                "reason": action["reason"],
            }
            state["last_adjustment"] = adj
            state["last_adjustment_ts"] = now_iso()
            sign = direction_sign(action["direction"], cfg)
            state["relax_steps"][gate] = max(0, state["relax_steps"].get(gate, 0) + sign)
            log.info("Adjusted %s: %s → %s (%s) relax_steps=%d",
                     gate, current_val, new_val, action["reason"], state["relax_steps"][gate])
            summary = (f"[gate-ctrl] {mode}: {cfg['label']} {current_val} → {new_val} "
                       f"({action['direction']}) reason={action['reason']}")
        else:
            log.info("Step would not change value for %s (already at boundary)", gate)
            summary = f"[gate-ctrl] {mode}: no change (boundary) for {gate}"
    else:
        summary = f"[gate-ctrl] {mode}: no action"

    state["ts"] = now_iso()
    save_state(state)
    print(summary)
    log.info("--- gate-controller run end ---")


if __name__ == "__main__":
    main()
