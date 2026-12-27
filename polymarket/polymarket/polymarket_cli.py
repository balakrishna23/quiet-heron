"""
cli.py — Command-line entry.

Subcommands:
    validate   walk-forward on historical
    paper      paper-trade live
    live       real money
    train      retrain model from feature_log + outcomes
    stats      WR/PnL by version
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time

from . import polymarket_main as orchestrator
from . import polymarket_model as model_mod
from .polymarket_store import Store

log = logging.getLogger("polymarket.cli")


def cmd_validate(args):
    """Walk-forward validation on historical data (decisions joined with outcomes)."""
    st = Store()
    rows = st.decisions_for_training(since_ts=0)
    rows = [r for r in rows if r.get("won") is not None]
    if not rows:
        print("no resolved decisions to validate against")
        return 1
    print(f"validating on {len(rows)} resolved rows")
    # Replay with current model
    try:
        mdl = model_mod.load_latest() or model_mod.empty_model()
    except Exception as e:
        print(f"could not load model: {e}")
        return 2
    correct = 0
    for r in rows:
        if not r.get("features_json"):
            continue
        feats = json.loads(r["features_json"])
        ctx = json.loads(r.get("context_json") or "{}")
        pred = model_mod.predict(mdl, feats, ctx)
        pred_up = pred["p_up"] >= 0.5
        if pred_up == bool(r.get("won")):
            correct += 1
    print(f"replay accuracy: {correct}/{len(rows)} = {correct/len(rows):.3f}")
    return 0


def cmd_paper(args):
    """Run the bot in paper mode (no real orders)."""
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    orchestrator.main_loop(paper=True, interval=args.interval)
    return 0


def cmd_live(args):
    """Run with real money. Requires POLYMARKET_PRIVATE_KEY / FUNDER env vars."""
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    import os
    if not os.environ.get("POLYMARKET_PRIVATE_KEY"):
        print("POLYMARKET_PRIVATE_KEY not set; refusing to run live")
        return 2
    orchestrator.main_loop(paper=False, interval=args.interval)
    return 0


def cmd_train(args):
    """Retrain XGB from store's feature_log + outcomes."""
    st = Store()
    rows = st.decisions_for_training(since_ts=args.since)
    train_rows = []
    for r in rows:
        if r.get("won") is None or not r.get("features_json"):
            continue
        # actual_up: did the market resolve Up?
        # we stored direction (UP/DOWN) and won (0/1). reconstruct actual_up.
        won = int(r["won"])
        # if we bet UP and won -> Up; if bet DOWN and won -> Down (so actual_up=0)
        bet_up = (r.get("direction") == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
        train_rows.append({
            "features": json.loads(r["features_json"]),
            "context": json.loads(r.get("context_json") or "{}"),
            "actual_up": actual_up,
        })
    if len(train_rows) < 50:
        print(f"not enough rows ({len(train_rows)}, need 50+)")
        return 1
    try:
        mdl = model_mod.train_regime_models(train_rows)
    except RuntimeError as e:
        print(f"training failed: {e}")
        return 2
    path = mdl.save()
    n_specialists = len(mdl.regime_models)
    print(f"trained regime model v={mdl.version[:8]} n={mdl.n_train} "
          f"specialists={n_specialists} → {path}")
    return 0


def cmd_stats(args):
    """Show win-rate / PnL summary + per-version breakdown."""
    st = Store()
    summary = st.stats_summary()
    print("=== summary ===")
    print(f"resolved: {summary['trades_resolved']}")
    print(f"wins:     {summary['wins']}")
    print(f"WR:       {summary['wr']:.3f}")
    print(f"PnL:      ${summary['pnl']:.2f}")
    print()
    print("=== by model version ===")
    for row in st.stats_by_version():
        wr = (row["wins"] / row["n"]) if row["n"] else 0
        v = (row["model_version"] or "(none)")[:12]
        print(f"  {v:>12}  n={row['n']:>4}  WR={wr:.3f}  PnL=${row['total_pnl'] or 0:.2f}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="polymarket",
                                description="Polymarket binary trading bot v2")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("validate", help="walk-forward on historical")
    sp.set_defaults(func=cmd_validate)

    sp = sub.add_parser("paper", help="paper-trade live (no real orders)")
    sp.add_argument("--interval", type=int, default=60)
    sp.set_defaults(func=cmd_paper)

    sp = sub.add_parser("live", help="real money")
    sp.add_argument("--interval", type=int, default=60)
    sp.set_defaults(func=cmd_live)

    sp = sub.add_parser("train", help="retrain XGB")
    sp.add_argument("--since", type=int, default=0,
                    help="unix ts lower bound (0 = all)")
    sp.set_defaults(func=cmd_train)

    sp = sub.add_parser("stats", help="WR / PnL")
    sp.set_defaults(func=cmd_stats)
    return p


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
