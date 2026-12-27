#!/usr/bin/env python3
"""
polymarket_copytrade_bandit.py — Thompson sampling bandit for per-wallet copy sizing.

PHASE 2 (shadow mode): observed only. Does NOT alter actual trade sizes.
  - Warm-start from copy_scores.json (real historical copy outcomes).
  - Live updates from copy_resolved events in events.db.
  - On each copy decision, emits bandit_shadow event with (α, β, sampled_p, multiplier).

PHASE 3 (go-live, future): flip a feature flag to apply the multiplier to actual size.

Design notes (why this exists)
------------------------------
Today sizing is a hand-tuned constant with some gate-based modulation. We have 89
wallets with historical copy outcomes and a live stream of copy_resolved events.
Thompson sampling is a near-optimal policy for this kind of
exploit-vs-explore-across-arms problem, and Beta posteriors make it trivial to
update incrementally. Shadow mode lets us compare recommended vs actual size
without taking on model-risk.

No external dependencies — stdlib only (random, sqlite3, json, pathlib).

Safe to import. All heavy I/O is lazy; failures are caught and return neutral
values so a broken bandit can never break live trading.
"""
from __future__ import annotations

import polymarket_copytrade_fast_json as _json  # 3-10x faster json via orjson (stdlib fallback)
import random
import sqlite3
import time
from pathlib import Path
from typing import Any, Optional

# ─────────────────────────── paths ───────────────────────────
from polymarket_copytrade_paths import DATA as _AGENTS_DIR  # noqa: E402
DEFAULT_SCORES_PATH = _AGENTS_DIR / "copy_scores.json"
DEFAULT_DB_PATH = _AGENTS_DIR / "events.db"

# ─────────────────────────── tunables ───────────────────────────
import os as _os

# Prior cap — if we've copied a wallet 200 times, treating every past outcome
# as a fresh Bernoulli observation makes the posterior pathologically narrow.
# Cap at 30 so we always keep SOME uncertainty and the bandit keeps exploring.
PRIOR_CAP = 30

# Multiplier range. p=0.5 → 1.0x. Outside range clipped. Tune later.
MIN_MULT = 0.50   # raised 0.25→0.50: prevents bandit shrink-to-zero on loss streak
MAX_MULT = 1.50   # lowered 2.0→1.50: caps over-confidence (works with hard MAX_TRADE_PCT)

# How often to re-read copy_scores.json from disk (only read if mtime changed).
SCORES_REFRESH_SEC = 300

# Phase flag:
#   2 = shadow mode (observe only, no size change — default)
#   3 = live mode (apply multiplier to actual trade size via polymarket_copytrade_main.py)
# Set BANDIT_PHASE=3 in agents.env to activate live sizing.
BANDIT_PHASE = int(_os.getenv("BANDIT_PHASE", "2"))


# ═══════════════════════════════════════════════════════════════════════════
#  ThompsonBandit
# ═══════════════════════════════════════════════════════════════════════════
class ThompsonBandit:
    """
    Per-wallet Beta(α, β) posterior over "probability this copy is profitable".

    Posterior sources (additive, capped):
      1. Historical copy outcomes from copy_scores.json — warm start.
      2. Live copy_resolved events in events.db since warm-start timestamp.

    Sampling:
      p ~ Beta(α, β)
      multiplier = linear_map(p, [0, 0.5, 1] → [MIN, 1, MAX])

    Attributes
    ----------
    scores_path : Path to copy_scores.json
    db_path     : Path to events.db (for live copy_resolved stream)
    warm_start_ts : epoch; live events accumulated only for ts > this value.
    """

    def __init__(
        self,
        scores_path: Path | str = DEFAULT_SCORES_PATH,
        db_path: Path | str = DEFAULT_DB_PATH,
        prior_cap: int = PRIOR_CAP,
        min_mult: float = MIN_MULT,
        max_mult: float = MAX_MULT,
        scores_refresh_sec: int = SCORES_REFRESH_SEC,
    ) -> None:
        self.scores_path = Path(scores_path)
        self.db_path = Path(db_path)
        self.prior_cap = prior_cap
        self.min_mult = min_mult
        self.max_mult = max_mult
        self.scores_refresh_sec = scores_refresh_sec

        # warm_start_ts anchors where "historical" ends and "live" begins.
        # Live counts are computed from events.db since this ts so we do not
        # double-count outcomes that are ALSO in copy_scores.json.
        self.warm_start_ts: float = time.time()

        # Cached scores file — refreshed only on mtime change.
        self._scores_cache: dict[str, Any] = {}
        self._scores_mtime: float = 0.0
        self._scores_last_check: float = 0.0

        # RNG. Separate instance so tests can reseed without touching global random.
        self._rng = random.Random()

    # ─────────────────────────── scores warm-start ───────────────────────────
    def _load_scores(self) -> dict[str, Any]:
        """Read copy_scores.json with mtime-aware caching."""
        now = time.time()
        if (
            self._scores_cache
            and (now - self._scores_last_check) < self.scores_refresh_sec
        ):
            return self._scores_cache
        self._scores_last_check = now
        try:
            mtime = self.scores_path.stat().st_mtime
        except FileNotFoundError:
            return self._scores_cache  # keep whatever we had
        if mtime == self._scores_mtime and self._scores_cache:
            return self._scores_cache
        try:
            with open(self.scores_path, "r", encoding="utf-8") as f:
                data = _json.load(f)
            if not isinstance(data, dict):
                return self._scores_cache
            self._scores_cache = data
            self._scores_mtime = mtime
            return data
        except Exception:
            return self._scores_cache

    def _prior_counts(self, wallet: str) -> tuple[int, int]:
        """Warm-start (wins, losses) from copy_scores.json for this wallet."""
        scores = self._load_scores()
        entry = scores.get(wallet)
        if not isinstance(entry, dict):
            return 0, 0
        try:
            wins = int(entry.get("copy_wins", 0))
            losses = int(entry.get("copy_losses", 0))
        except (TypeError, ValueError):
            return 0, 0
        return min(wins, self.prior_cap), min(losses, self.prior_cap)

    # ─────────────────────────── live events ───────────────────────────
    def _live_counts(self, wallet: str) -> tuple[int, int]:
        """
        copy_resolved events in events.db for this wallet since warm_start_ts.
        Returns (wins, losses). Losses include break-even.
        """
        if not self.db_path.exists():
            return 0, 0
        try:
            conn = sqlite3.connect(
                f"file:{self.db_path}?mode=ro", uri=True, timeout=2.0
            )
        except sqlite3.OperationalError:
            return 0, 0
        try:
            cur = conn.execute(
                "SELECT payload_json FROM events "
                "WHERE type=? AND wallet=? AND ts>?",
                ("copy_resolved", wallet, self.warm_start_ts),
            )
            wins = losses = 0
            for (payload_json,) in cur:
                try:
                    p = _json.loads(payload_json)
                    pnl = float(p.get("realized_pnl_usdc", 0.0))
                except Exception:
                    continue
                if pnl > 0:
                    wins += 1
                else:
                    losses += 1
            return wins, losses
        except sqlite3.Error:
            return 0, 0
        finally:
            try:
                conn.close()
            except Exception:
                pass

    # ─────────────────────────── posterior ───────────────────────────
    def posterior(self, wallet: str) -> tuple[float, float, dict[str, Any]]:
        """
        Compute Beta(α, β) for a wallet by summing warm-start + live counts
        on top of a uniform Beta(1, 1) base prior.

        Returns
        -------
        (alpha, beta, info_dict)
        """
        prior_w, prior_l = self._prior_counts(wallet)
        live_w, live_l = self._live_counts(wallet)
        alpha = 1.0 + prior_w + live_w
        beta = 1.0 + prior_l + live_l
        info = {
            "prior_wins": prior_w,
            "prior_losses": prior_l,
            "live_wins": live_w,
            "live_losses": live_l,
            "alpha": round(alpha, 4),
            "beta": round(beta, 4),
            "posterior_mean": round(alpha / (alpha + beta), 4),
        }
        return alpha, beta, info

    # ─────────────────────────── sampling ───────────────────────────
    def _map_p_to_multiplier(self, p: float) -> float:
        """
        Piecewise-linear map: p=0 → min, p=0.5 → 1, p=1 → max.
        Anchored at 1.0 so an uninformed prior (Beta(1,1), mean=0.5) → 1.0x.
        """
        if p <= 0.5:
            mult = self.min_mult + (1.0 - self.min_mult) * (p / 0.5)
        else:
            mult = 1.0 + (self.max_mult - 1.0) * ((p - 0.5) / 0.5)
        return max(self.min_mult, min(self.max_mult, mult))

    def sample_multiplier(self, wallet: str) -> tuple[float, dict[str, Any]]:
        """
        Thompson sample a sizing multiplier for this wallet.

        Returns
        -------
        (multiplier, info_dict)
            info_dict has: prior_wins, prior_losses, live_wins, live_losses,
                           alpha, beta, posterior_mean, sampled_p, multiplier.
        """
        alpha, beta, info = self.posterior(wallet)
        try:
            p = self._rng.betavariate(alpha, beta)
        except Exception:
            # betavariate can in theory hit pathological params; fall back safe.
            p = alpha / (alpha + beta)
        mult = self._map_p_to_multiplier(p)
        info["sampled_p"] = round(p, 4)
        info["multiplier"] = round(mult, 4)
        return mult, info

    def shadow_size(
        self, wallet: str, base_usdc: float
    ) -> tuple[float, float, dict[str, Any]]:
        """
        Convenience wrapper for shadow-mode integration.

        Parameters
        ----------
        wallet : leader address
        base_usdc : the actual size the copy executor is going to use

        Returns
        -------
        (multiplier, shadow_usdc, info)
            shadow_usdc = base_usdc * multiplier
            Real executor ignores these in Phase 2; Phase 3 will apply.
        """
        mult, info = self.sample_multiplier(wallet)
        shadow = float(base_usdc) * mult
        info["base_usdc"] = round(float(base_usdc), 4)
        info["shadow_usdc"] = round(shadow, 4)
        return mult, shadow, info

    # ─────────────────────────── diagnostics ───────────────────────────
    def snapshot(self) -> dict[str, Any]:
        """Top-level stats for logs/health endpoints."""
        scores = self._load_scores()
        return {
            "scores_file": str(self.scores_path),
            "scores_file_exists": self.scores_path.exists(),
            "scored_wallets": len(scores),
            "warm_start_ts": self.warm_start_ts,
            "prior_cap": self.prior_cap,
            "mult_range": [self.min_mult, self.max_mult],
            "db": str(self.db_path),
            "db_exists": self.db_path.exists(),
        }


# ═══════════════════════════════════════════════════════════════════════════
#  module-level singleton
# ═══════════════════════════════════════════════════════════════════════════
_BANDIT: Optional[ThompsonBandit] = None


def get_bandit() -> ThompsonBandit:
    """Lazy singleton — copy_trade calls this once per decision."""
    global _BANDIT
    if _BANDIT is None:
        _BANDIT = ThompsonBandit()
    return _BANDIT


def shadow_size(wallet: str, base_usdc: float) -> tuple[float, float, dict[str, Any]]:
    """Convenience passthrough so copy_trade can `from polymarket_copytrade_bandit import shadow_size`."""
    return get_bandit().shadow_size(wallet, base_usdc)


# ═══════════════════════════════════════════════════════════════════════════
#  CLI — quick introspection
# ═══════════════════════════════════════════════════════════════════════════
def _cli() -> None:
    import argparse

    p = argparse.ArgumentParser(description="Inspect the Thompson bandit.")
    p.add_argument("cmd", choices=["snapshot", "sample", "top", "posterior"])
    p.add_argument("--wallet", default=None, help="wallet for sample/posterior")
    p.add_argument("--base", type=float, default=1.0, help="base_usdc for sample")
    p.add_argument("--n", type=int, default=10, help="rows for top")
    args = p.parse_args()

    b = get_bandit()

    if args.cmd == "snapshot":
        print(_json.dumps(b.snapshot(), indent=2))
        return

    if args.cmd == "sample":
        if not args.wallet:
            p.error("--wallet required")
        mult, shadow, info = b.shadow_size(args.wallet, args.base)
        print(_json.dumps(info, indent=2))
        print(f"\nmult={mult:.4f}  base=${args.base:.2f}  shadow=${shadow:.4f}")
        return

    if args.cmd == "posterior":
        if not args.wallet:
            p.error("--wallet required")
        a, be, info = b.posterior(args.wallet)
        print(_json.dumps(info, indent=2))
        return

    if args.cmd == "top":
        scores = b._load_scores()
        rows = []
        for w, entry in scores.items():
            if not isinstance(entry, dict):
                continue
            wins = int(entry.get("copy_wins", 0))
            losses = int(entry.get("copy_losses", 0))
            n = wins + losses
            if n == 0:
                continue
            a, be, info = b.posterior(w)
            rows.append((w[:14], wins, losses, n, round(info["posterior_mean"], 3),
                         round(a, 2), round(be, 2)))
        rows.sort(key=lambda r: -r[4])
        print(f"{'wallet':16}{'w':>5}{'l':>5}{'n':>5}{'post_mean':>12}{'alpha':>8}{'beta':>8}")
        for r in rows[: args.n]:
            print(f"{r[0]:16}{r[1]:>5}{r[2]:>5}{r[3]:>5}{r[4]:>12.3f}{r[5]:>8.2f}{r[6]:>8.2f}")


if __name__ == "__main__":
    _cli()
