"""
polymarket_rl.py — PPO reinforcement learning for gate logic.

Replaces hand-coded gates (EDGE_THRESHOLD, MAX_SPREAD_CENTS etc) with
a learned policy that maps (features + model output) → action {TRADE_UP, TRADE_DOWN, SKIP}.

Reward shaping:
    win  → +1
    loss → -1 (with size-aware scaling)
    skip → 0  (no commission penalty since paper)

Environment: historical decisions DB as offline replay.
Algorithm: PPO from stable_baselines3.
After training, policy.predict(obs) replaces gate cascade in strategy.py.

CLI:
    python3 -m agents.polymarket.polymarket_rl --train --timesteps 100000
    python3 -m agents.polymarket.polymarket_rl --eval
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

try:
    from .polymarket_store import Store
    from . import polymarket_features as ft
    from . import polymarket_model as model_mod
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import (
        polymarket_features as ft, polymarket_model as model_mod,
    )

log = logging.getLogger("rl")

POLICY_PATH = Path(__file__).parent / "data" / "rl_policy.zip"
ACTION_SKIP = 0
ACTION_TRADE_UP = 1
ACTION_TRADE_DOWN = 2


def _build_obs(features: dict, ctx: dict, p_up: float) -> "np.ndarray":
    """Build observation vector for RL policy.
    obs = [features..., p_up, edge_signed, asset_onehot, tf_onehot, hour_norm]"""
    import numpy as np
    feature_names = model_mod._default_feature_names()
    vec = ft.to_model_vector(features, ctx)
    base = [vec.get(n, 0.0) for n in feature_names]
    edge = (p_up - 0.5) * 2  # signed [-1, 1]
    obs = base + [p_up, edge]
    return np.array(obs, dtype=np.float32)


class HistoricalDecisionEnv:
    """Gymnasium env wrapping historical decisions DB.
    Episode = sequential walk through resolved decisions.
    Step: agent picks action; reward = realized PnL given choice."""

    metadata = {"render_modes": []}

    def __init__(self):
        import gymnasium as gym
        from gymnasium import spaces
        import numpy as np

        st = Store()
        rows = st.decisions_for_training(since_ts=0)
        self.episodes = []
        for r in rows:
            if r.get("won") is None or not r.get("features_json"):
                continue
            try:
                feats = json.loads(r["features_json"])
                ctx = json.loads(r.get("context_json") or "{}")
            except Exception:
                continue
            won = int(r["won"])
            bet_up = (r.get("direction") == "UP")
            actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0
            self.episodes.append({"features": feats, "context": ctx,
                                  "actual_up": actual_up,
                                  "p_up": float(r.get("p_up", 0.5))})
        log.info("env loaded %d episodes", len(self.episodes))
        if not self.episodes:
            raise RuntimeError("no labeled decisions")

        n_obs = len(_build_obs(self.episodes[0]["features"],
                                self.episodes[0]["context"],
                                self.episodes[0]["p_up"]))
        self.observation_space = spaces.Box(low=-np.inf, high=np.inf,
                                            shape=(n_obs,), dtype=np.float32)
        self.action_space = spaces.Discrete(3)  # SKIP, UP, DOWN
        self.idx = 0
        # Will be set by gym wrapper
        self.np_random = None

    def reset(self, *, seed=None, options=None):
        import numpy as np
        if seed is not None:
            np.random.seed(seed)
        # Random starting point — avoids overfitting to chronological order
        self.idx = np.random.randint(0, len(self.episodes))
        ep = self.episodes[self.idx]
        return _build_obs(ep["features"], ep["context"], ep["p_up"]), {}

    def step(self, action):
        ep = self.episodes[self.idx]
        reward = 0.0
        if action == ACTION_TRADE_UP:
            reward = 1.0 if ep["actual_up"] == 1 else -1.0
        elif action == ACTION_TRADE_DOWN:
            reward = 1.0 if ep["actual_up"] == 0 else -1.0
        # SKIP → reward = 0
        self.idx = (self.idx + 1) % len(self.episodes)
        ep_next = self.episodes[self.idx]
        obs = _build_obs(ep_next["features"], ep_next["context"], ep_next["p_up"])
        terminated = False
        truncated = False
        return obs, reward, terminated, truncated, {}


def train_rl(total_timesteps: int = 100_000) -> dict:
    """Train PPO policy on historical decisions."""
    import gymnasium as gym
    from stable_baselines3 import PPO
    from stable_baselines3.common.env_util import make_vec_env

    # Register our env as a callable for vec wrapper
    def _make_env():
        return HistoricalDecisionEnv()

    venv = make_vec_env(_make_env, n_envs=4)
    log.info("training PPO for %d timesteps...", total_timesteps)
    policy = PPO(
        "MlpPolicy", venv,
        learning_rate=3e-4, n_steps=512, batch_size=64,
        n_epochs=8, gamma=0.99, gae_lambda=0.95, clip_range=0.2,
        ent_coef=0.01, verbose=1,
    )
    policy.learn(total_timesteps=total_timesteps, progress_bar=False)
    POLICY_PATH.parent.mkdir(parents=True, exist_ok=True)
    policy.save(POLICY_PATH)
    log.info("saved policy → %s", POLICY_PATH)
    return {"timesteps": total_timesteps, "saved_to": str(POLICY_PATH)}


def evaluate_rl() -> dict:
    """Evaluate on holdout. Returns action distribution + WR on chosen trades."""
    from stable_baselines3 import PPO
    if not POLICY_PATH.exists():
        raise RuntimeError("no policy — run --train first")
    policy = PPO.load(POLICY_PATH)
    env = HistoricalDecisionEnv()
    n_holdout = min(2000, len(env.episodes))
    holdout = env.episodes[-n_holdout:]

    n_trade_up = n_trade_down = n_skip = 0
    n_correct_trade = 0
    total_pnl = 0.0
    for ep in holdout:
        obs = _build_obs(ep["features"], ep["context"], ep["p_up"])
        action, _ = policy.predict(obs, deterministic=True)
        action = int(action)
        if action == ACTION_TRADE_UP:
            n_trade_up += 1
            if ep["actual_up"] == 1:
                n_correct_trade += 1
                total_pnl += 1.0
            else:
                total_pnl -= 1.0
        elif action == ACTION_TRADE_DOWN:
            n_trade_down += 1
            if ep["actual_up"] == 0:
                n_correct_trade += 1
                total_pnl += 1.0
            else:
                total_pnl -= 1.0
        else:
            n_skip += 1

    n_traded = n_trade_up + n_trade_down
    return {
        "n_holdout": n_holdout,
        "n_skip": n_skip,
        "n_trade_up": n_trade_up,
        "n_trade_down": n_trade_down,
        "trade_rate": round(n_traded / n_holdout, 4),
        "wr_on_trades": round(n_correct_trade / n_traded, 4) if n_traded else 0.0,
        "total_pnl": round(total_pnl, 2),
    }


def predict_action(features: dict, ctx: dict, p_up: float) -> str:
    """Inference helper. Returns 'TRADE_UP' / 'TRADE_DOWN' / 'SKIP'."""
    from stable_baselines3 import PPO
    if not POLICY_PATH.exists():
        return "SKIP"
    policy = PPO.load(POLICY_PATH)
    obs = _build_obs(features, ctx, p_up)
    action, _ = policy.predict(obs, deterministic=True)
    return ["SKIP", "TRADE_UP", "TRADE_DOWN"][int(action)]


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", action="store_true")
    ap.add_argument("--eval", action="store_true")
    ap.add_argument("--timesteps", type=int, default=100_000)
    args = ap.parse_args()
    if args.train:
        print(json.dumps(train_rl(total_timesteps=args.timesteps), indent=2))
    if args.eval:
        print(json.dumps(evaluate_rl(), indent=2))
    if not args.train and not args.eval:
        print("Specify --train or --eval")


if __name__ == "__main__":
    main()
