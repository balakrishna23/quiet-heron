"""
polymarket_hourly_loop.py — Hourly orchestrated analysis + auto-retrain.

Runs every hour:
    1. Check paper bot health (restart if dead)
    2. Snapshot dashboard
    3. Run drift detection
    4. Export analysis snapshot
    5. Run Qwen analysis on snapshot → recommendations
    6. If drift detected → retrain + recalibrate
    7. Log everything to /tmp/polymarket_hourly.log + DB

Designed for cron / launchd / Claude CronCreate.

CLI:
    python3 -m agents.polymarket.polymarket_hourly_loop --once
    python3 -m agents.polymarket.polymarket_hourly_loop --daemon  # internal loop
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    from .polymarket_store import Store
    from . import polymarket_drift as drift_mod
    from . import polymarket_analysis_export as ae_mod
    from . import polymarket_dashboard as dash_mod
    from . import polymarket_auto_apply as aa_mod
    from . import polymarket_self_improve as si_mod
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import polymarket_drift as drift_mod
    from agents.polymarket import polymarket_analysis_export as ae_mod
    from agents.polymarket import polymarket_dashboard as dash_mod
    from agents.polymarket import polymarket_auto_apply as aa_mod
    from agents.polymarket import polymarket_self_improve as si_mod

log = logging.getLogger("hourly_loop")

PROJECT_ROOT = Path(__file__).parent.parent.parent
LOG_PATH = Path("/tmp/polymarket_hourly.log")
PAPER_BOT_PID_FILE = Path("/tmp/polymarket_paper.pid")
PAPER_BOT_LOG = Path("/tmp/polymarket_paper.log")
HOURLY_REPORT_DIR = Path(__file__).parent / "data" / "hourly_reports"


def _now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _is_bot_alive() -> tuple[bool, int | None]:
    """Check if paper bot is running. Returns (alive, pid)."""
    try:
        out = subprocess.check_output(
            ["pgrep", "-f", "polymarket_cli paper"], text=True
        ).strip()
        if out:
            pid = int(out.split("\n")[0])
            return True, pid
    except subprocess.CalledProcessError:
        pass
    return False, None


def _restart_bot() -> int | None:
    """Spawn paper bot. Returns new PID or None on failure."""
    cmd = [
        "/opt/homebrew/bin/python3", "-m",
        "agents.polymarket.polymarket_cli", "paper",
    ]
    log_f = open(PAPER_BOT_LOG, "a")
    proc = subprocess.Popen(
        cmd, cwd=str(PROJECT_ROOT),
        stdout=log_f, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    time.sleep(3)
    if proc.poll() is None:
        PAPER_BOT_PID_FILE.write_text(str(proc.pid))
        return proc.pid
    return None


def step_health() -> dict:
    """Bot health check + auto-restart."""
    alive, pid = _is_bot_alive()
    if alive:
        return {"alive": True, "pid": pid, "action": "none"}
    log.warning("paper bot dead — restarting")
    new_pid = _restart_bot()
    return {"alive": new_pid is not None, "pid": new_pid,
            "action": "restarted" if new_pid else "restart_failed"}


def step_dashboard() -> dict:
    """Regenerate dashboard HTML."""
    try:
        out = dash_mod.write_dashboard(include_whale=False)
        return {"ok": True, "path": str(out)}
    except Exception as e:
        return {"ok": False, "error": str(e)[:200]}


def step_drift() -> dict:
    """Run drift check."""
    try:
        return drift_mod.check_all()
    except Exception as e:
        return {"error": str(e)[:200]}


def step_analysis_export() -> dict:
    """Export analysis snapshot."""
    try:
        snap = ae_mod.export()
        return {
            "ok": True,
            "total_rows": snap["data_coverage"]["total_labeled_rows"],
            "overall_wr": snap["win_rate_breakdown"]["total"].get("wr"),
        }
    except Exception as e:
        return {"ok": False, "error": str(e)[:200]}


def step_llm_analysis(provider: str = "claude",
                       model: str | None = None) -> dict:
    """Run LLM analysis on snapshot — captures recommendations text.
    Default provider=claude (Anthropic API); fallback to qwen if unavailable."""
    import os
    # Try sourcing paisal env file if key not set
    if provider == "claude" and not os.environ.get("ANTHROPIC_API_KEY"):
        env_file = Path("~/.config/paisal/agents.env").expanduser()
        if env_file.exists():
            for line in env_file.read_text().splitlines():
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, _, v = line.partition("=")
                    os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
    # Auto-fallback to qwen if claude requested but no API key
    if provider == "claude" and not os.environ.get("ANTHROPIC_API_KEY"):
        provider = "qwen"
        model = model or "qwen3:8b"
    if model is None:
        model = "claude-sonnet-4-5" if provider == "claude" else "qwen3:8b"

    cmd = [
        "/opt/homebrew/bin/python3", "-m",
        "agents.polymarket.polymarket_analysis_qwen",
        "--provider", provider, "--model", model,
    ]
    try:
        r = subprocess.run(
            cmd, cwd=str(PROJECT_ROOT),
            capture_output=True, text=True, timeout=600,
        )
        recos_path = Path(__file__).parent / "data" / "analysis_recommendations.txt"
        recos = recos_path.read_text()[:2000] if recos_path.exists() else ""
        return {"ok": r.returncode == 0, "provider": provider, "model": model,
                "recos_preview": recos[:500]}
    except subprocess.TimeoutExpired:
        # Fallback to local qwen on timeout
        if provider == "claude":
            log.warning("claude timeout — falling back to qwen")
            return step_llm_analysis(provider="qwen")
        return {"ok": False, "error": "llm_timeout", "provider": provider}
    except Exception as e:
        return {"ok": False, "error": str(e)[:200], "provider": provider}


# Backwards compat alias
step_qwen_analysis = step_llm_analysis


def step_maybe_retrain(drift_status: dict) -> dict:
    """Retrain ONLY when drift detected. Avoids unnecessary churn."""
    if not drift_status.get("should_retrain"):
        return {"triggered": False, "reason": "no_drift"}
    log.info("drift detected — triggering retrain")
    cmd = [
        "/opt/homebrew/bin/python3", "-m",
        "agents.polymarket.polymarket_walkforward", "--calibrate", "--exclude-histback",
    ]
    try:
        r = subprocess.run(
            cmd, cwd=str(PROJECT_ROOT),
            capture_output=True, text=True, timeout=1800,
        )
        # Re-snapshot drift reference after retrain
        drift_mod.fit_reference()
        return {"triggered": True, "ok": r.returncode == 0,
                "stdout_tail": r.stdout[-500:] if r.stdout else "",
                "stderr_tail": r.stderr[-500:] if r.stderr else ""}
    except subprocess.TimeoutExpired:
        return {"triggered": True, "ok": False, "error": "retrain_timeout"}
    except Exception as e:
        return {"triggered": True, "ok": False, "error": str(e)[:200]}


def step_scalp_refresh() -> dict:
    """Fold fresh live logger data into the scalp dataset + retrain the
    meta-labeling model so the MR filter learns from new markets."""
    try:
        from . import polymarket_scalp_data as sd
    except ImportError:
        from agents.polymarket import polymarket_scalp_data as sd
    try:
        return sd.refresh()
    except Exception as e:
        return {"error": str(e)[:200]}


def run_once(qwen_model: str = "qwen3:8b") -> dict:
    """Execute full hourly cycle once. Returns combined report."""
    t0 = time.time()
    report = {"started_at": _now_str(), "steps": {}}

    log.info("step 1/6 — bot health")
    report["steps"]["health"] = step_health()

    log.info("step 2/6 — dashboard regen")
    report["steps"]["dashboard"] = step_dashboard()

    log.info("step 3/6 — drift check")
    drift = step_drift()
    report["steps"]["drift"] = drift

    log.info("step 4/6 — analysis snapshot")
    report["steps"]["analysis_export"] = step_analysis_export()

    log.info("step 5/6 — LLM analysis (skipped — Claude-Code cron at :17 owns this)")
    report["steps"]["qwen"] = {"ok": True, "provider": "claude-code",
                                "note": "handled by CronCreate at :17"}

    log.info("step 6/7 — conditional retrain")
    report["steps"]["retrain"] = step_maybe_retrain(drift)

    log.info("step 6b — scalp dataset refresh + meta-model retrain")
    report["steps"]["scalp_refresh"] = step_scalp_refresh()

    log.info("step 6c — scalp LLM strategist (advisory review)")
    try:
        from . import polymarket_scalp_strategist as strat
        r = strat.review()
        report["steps"]["scalp_strategist"] = {
            "status": r.get("status"),
            "diagnosis": (r.get("review") or {}).get("diagnosis"),
        }
    except Exception as e:
        report["steps"]["scalp_strategist"] = {"error": str(e)[:200]}

    log.info("step 7/8 — auto-apply analyzer recommendations")
    try:
        report["steps"]["auto_apply"] = aa_mod.check_and_apply()
    except Exception as e:
        report["steps"]["auto_apply"] = {"error": str(e)[:200]}

    log.info("step 8/9 — self-improve search (budget 4 min)")
    try:
        report["steps"]["self_improve"] = si_mod.improve(
            iterations=40, time_budget_sec=240, patience=15, min_delta=0.003,
        )
    except Exception as e:
        report["steps"]["self_improve"] = {"error": str(e)[:200]}

    log.info("step 9/10 — hypothesis-engine rule miner")
    try:
        from . import polymarket_hypothesis_engine as he
        r = he.mine_rules(top_k=20, max_predicates=2,
                          min_support=100, min_wr=0.55)
        report["steps"]["hypothesis_engine"] = {
            "n_evaluated": r.get("n_evaluated"),
            "n_winners": r.get("n_winners"),
        }
    except Exception as e:
        report["steps"]["hypothesis_engine"] = {"error": str(e)[:200]}

    log.info("step 10/10 — evolution loop (budget 6 min, target 70%)")
    try:
        from . import polymarket_evolution_loop as evo
        r = evo.evolve(target_wr=0.70, max_iterations=15,
                       time_budget_sec=360, patience=8,
                       min_trades=50,
                       use_claude=bool(os.environ.get("ANTHROPIC_API_KEY")))
        report["steps"]["evolution"] = {
            "iterations_run": r.get("iterations_run"),
            "best_wr": r.get("best_wr"),
            "best_wilson": r.get("best_score_wilson"),
            "reached_target": r.get("reached_target"),
        }
    except Exception as e:
        report["steps"]["evolution"] = {"error": str(e)[:200]}

    report["duration_sec"] = round(time.time() - t0, 1)
    report["completed_at"] = _now_str()

    # Persist report
    HOURLY_REPORT_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    rpath = HOURLY_REPORT_DIR / f"report_{ts}.json"
    with open(rpath, "w") as f:
        json.dump(report, f, indent=2)
    # Also write "latest" pointer
    latest = HOURLY_REPORT_DIR / "report_latest.json"
    with open(latest, "w") as f:
        json.dump(report, f, indent=2)

    # Persist hourly stats to state DB for dashboard
    try:
        st = Store()
        st.set_state("last_hourly_loop", {
            "ts": int(time.time()),
            "duration_sec": report["duration_sec"],
            "bot_alive": report["steps"]["health"].get("alive"),
            "drift_detected": drift.get("should_retrain", False),
            "retrain_triggered": report["steps"]["retrain"].get("triggered", False),
        })
    except Exception:
        pass

    log.info("cycle done in %.1fs → %s", report["duration_sec"], rpath)
    return report


def daemon(interval_sec: int = 3600, qwen_model: str = "qwen3:8b"):
    """Sleep-loop variant for non-cron environments. cron is preferred."""
    log.info("daemon started — interval %ds", interval_sec)
    while True:
        try:
            run_once(qwen_model=qwen_model)
        except Exception as e:
            log.exception("loop error: %s", e)
        time.sleep(interval_sec)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
        handlers=[
            logging.FileHandler(LOG_PATH),
            logging.StreamHandler(),
        ],
    )
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--interval", type=int, default=3600,
                    help="Daemon interval seconds (default 3600 = 1h)")
    ap.add_argument("--model", default="qwen3:8b")
    args = ap.parse_args()
    if args.daemon:
        daemon(interval_sec=args.interval, qwen_model=args.model)
    elif args.once:
        result = run_once(qwen_model=args.model)
        print(json.dumps({
            "duration_sec": result["duration_sec"],
            "bot_alive": result["steps"]["health"].get("alive"),
            "drift_detected": result["steps"]["drift"].get("should_retrain"),
            "retrain_triggered": result["steps"]["retrain"].get("triggered"),
            "qwen_ok": result["steps"]["qwen"].get("ok"),
        }, indent=2))
    else:
        print("Specify --once or --daemon")


if __name__ == "__main__":
    main()
