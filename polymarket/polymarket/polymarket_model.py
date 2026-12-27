"""
model.py — Single XGBoost classifier.

CRITICAL: label is `actual_up` (was the market resolved Up?), NOT `correct`
(did our bet win?). v1 had this bug — model was learning "what did I do right"
instead of "where does the market go".

Features = 15 signals (numeric/encoded) + asset one-hot + tf one-hot + hour_utc.
Output = P(market resolves Up).

Version hash = sha256(feature_list + params). Tagged on every trade for
post-hoc analysis.
"""

from __future__ import annotations

import hashlib
import json
import pickle
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

try:
    import xgboost as xgb
    HAS_XGB = True
except ImportError:
    HAS_XGB = False

try:
    import numpy as np
    HAS_NP = True
except ImportError:
    HAS_NP = False

MODEL_DIR = Path(__file__).parent / "data"
MODEL_DIR.mkdir(parents=True, exist_ok=True)


DEFAULT_PARAMS = {
    "max_depth": 4,
    "n_estimators": 200,
    "learning_rate": 0.05,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "objective": "binary:logistic",
    "eval_metric": "logloss",
    "tree_method": "hist",
}


@dataclass
class Model:
    booster: Any  # xgb.XGBClassifier or None
    feature_names: list[str]
    params: dict
    version: str
    trained_at: int
    n_train: int
    train_metric: float = 0.0
    calibrator: Any = None  # sklearn IsotonicRegression or None (global fallback)
    tf_calibrators: Any = None  # dict[str, IsotonicRegression] keyed by tf ("15m","1h")

    def _detect_tf_from_vec(self, vec: dict) -> str:
        for t in ("15m", "1h"):
            if vec.get(f"tf_{t}", 0.0) > 0.5:
                return t
        return "15m"

    def predict_proba_up(self, vec: dict) -> float:
        """Returns P(market resolves Up). 0.5 if model untrained.
        Applies tf-specific isotonic calibration if tf_calibrators is set,
        else falls back to single global calibrator if set."""
        if self.booster is None or not HAS_XGB:
            return 0.5
        if not HAS_NP:
            return 0.5
        row = [[vec.get(n, 0.0) for n in self.feature_names]]
        arr = np.array(row, dtype=float)
        p = float(self.booster.predict_proba(arr)[0, 1])
        # Prefer tf-specific calibrator if available
        iso = None
        if self.tf_calibrators:
            tf = self._detect_tf_from_vec(vec)
            iso = self.tf_calibrators.get(tf)
        if iso is None:
            iso = self.calibrator
        if iso is not None:
            try:
                p = float(iso.predict([p])[0])
                p = max(0.001, min(0.999, p))
            except Exception:
                pass
        return p

    def _as_dict(self) -> dict:
        return {
            "booster": self.booster,
            "feature_names": self.feature_names,
            "params": self.params,
            "version": self.version,
            "trained_at": self.trained_at,
            "n_train": self.n_train,
            "train_metric": self.train_metric,
            "calibrator": self.calibrator,
            "tf_calibrators": self.tf_calibrators,
        }

    def save(self, path: Path | None = None) -> Path:
        path = path or (MODEL_DIR / f"model_{self.version[:8]}.pkl")
        payload = self._as_dict()
        with open(path, "wb") as f:
            pickle.dump(payload, f)
        import shutil
        shutil.copy2(path, MODEL_DIR / "model_latest.pkl")
        return path


@dataclass
class RegimeModel:
    """Per-regime + per-tf specialist XGB models with cascading fallback.

    Hierarchy (most-specific → least-specific):
        1. tf_regime specialist (e.g. "15m_chop")   — 8 max: (15m,1h) × (flat,chop,mid,trend)
        2. tf specialist        (e.g. "15m")        — 2 max: per-tf global
        3. regime specialist    (e.g. "chop")       — 4 max: per-regime cross-tf
        4. global model                              — 1 fallback

    Each level only used if n_train >= MIN_REGIME_SAMPLES.
    """
    global_model: Model
    regime_models: dict   # str → Model
                          # keys: tf_regime ("15m_flat"), tf only ("15m"),
                          # regime only ("flat"), all combos that have ≥ MIN samples
    feature_names: list
    version: str
    trained_at: int
    n_train: int

    MIN_REGIME_SAMPLES = 100

    def _detect_regime(self, vec: dict) -> str:
        for r in ("trend", "mid", "chop", "flat"):
            if vec.get(f"regime_{r}", 0.0) > 0.5:
                return r
        return "flat"

    def _detect_tf(self, vec: dict) -> str:
        for t in ("15m", "1h"):
            if vec.get(f"tf_{t}", 0.0) > 0.5:
                return t
        return "15m"

    def predict_proba_up(self, vec: dict) -> float:
        regime = self._detect_regime(vec)
        tf = self._detect_tf(vec)
        # Cascade: tf_regime → tf → regime → global
        for key in (f"{tf}_{regime}", tf, regime):
            spec = self.regime_models.get(key)
            if spec and spec.n_train >= self.MIN_REGIME_SAMPLES and spec.booster is not None:
                return spec.predict_proba_up(vec)
        return self.global_model.predict_proba_up(vec)

    def _as_dict(self) -> dict:
        return {
            "type": "regime",
            "global_model": self.global_model._as_dict(),
            "regime_models": {k: v._as_dict() for k, v in self.regime_models.items()},
            "feature_names": self.feature_names,
            "version": self.version,
            "trained_at": self.trained_at,
            "n_train": self.n_train,
        }

    def save(self, path=None) -> Path:
        path = path or (MODEL_DIR / f"regime_model_{self.version[:8]}.pkl")
        payload = self._as_dict()
        with open(path, "wb") as f:
            pickle.dump(payload, f)
        import shutil
        shutil.copy2(path, MODEL_DIR / "model_latest.pkl")
        return path


def version_hash(feature_names: list[str], params: dict) -> str:
    blob = json.dumps({"feats": feature_names, "params": params}, sort_keys=True)
    return hashlib.sha256(blob.encode()).hexdigest()


def _model_from_dict(d: dict) -> Model:
    """Build Model from pickled dict, tolerating missing fields (e.g. calibrator
    absent on pre-Tier1 pickles)."""
    return Model(
        booster=d.get("booster"),
        feature_names=d.get("feature_names", []),
        params=d.get("params", {}),
        version=d.get("version", ""),
        trained_at=d.get("trained_at", 0),
        n_train=d.get("n_train", 0),
        train_metric=d.get("train_metric", 0.0),
        calibrator=d.get("calibrator"),
        tf_calibrators=d.get("tf_calibrators"),
    )


def load_latest() -> Model | RegimeModel | None:
    p = MODEL_DIR / "model_latest.pkl"
    if not p.exists():
        return None
    try:
        with open(p, "rb") as f:
            d = pickle.load(f)
        if isinstance(d, dict) and d.get("type") == "regime":
            global_m = _model_from_dict(d["global_model"])
            regime_ms = {k: _model_from_dict(v) for k, v in d["regime_models"].items()}
            return RegimeModel(
                global_model=global_m,
                regime_models=regime_ms,
                feature_names=d["feature_names"],
                version=d["version"],
                trained_at=d["trained_at"],
                n_train=d["n_train"],
            )
        return _model_from_dict(d)
    except Exception:
        return None


def empty_model() -> Model:
    """Returns a 'null' model that always predicts 0.5. Used before first train."""
    params = dict(DEFAULT_PARAMS)
    feats = _default_feature_names()
    return Model(
        booster=None,
        feature_names=feats,
        params=params,
        version=version_hash(feats, params),
        trained_at=0,
        n_train=0,
    )


def _default_feature_names() -> list[str]:
    # Mirror features.to_model_vector
    base = [
        "rsi_div", "macd_div", "vwap_fade", "bb_revert", "obv_div", "cvd_div",
        "book_imbalance", "poly_velocity", "smart_money",
        "funding_extreme", "news_blackout", "liq_cluster",
        "htf_align", "time_elapsed_pct",
        "htf_rsi", "htf_macd", "htf_bb_pos",
        "book_depth_ratio", "book_wall", "poly_implied_p", "poly_spread_pct",
        # Tier-1 upgrade signals
        "poly_book_imbalance", "rel_strength_btc",
        # Tier-2 microstructure / regime signals
        "ofi", "realized_vol", "funding_momentum", "oi_delta",
        # Tier-3 asymmetric-data signals (free public APIs, leading indicators)
        "spot_perp_basis", "stable_mint_flow", "funding_divergence",
        # Tier-4 pro-trader positioning + forced flow
        "top_trader_lsr", "taker_lsr", "liquidation_imbalance",
        # Tier-5 Hyperliquid on-chain perp microstructure
        "hl_book_imbalance", "hl_taker_flow", "hl_funding_premium", "hl_oi_velocity",
    ]
    regime = [f"regime_{r}" for r in ("flat", "chop", "mid", "trend")]
    assets = [f"asset_{a}" for a in ("BTC", "ETH", "SOL")]
    tfs = [f"tf_{t}" for t in ("15m", "1h")]
    return base + regime + assets + tfs + ["hour_utc"]


# ─────────────────────────────────────────────────────────────────────────────
# Training
# ─────────────────────────────────────────────────────────────────────────────
def train(rows: list[dict], params: dict | None = None) -> Model:
    """
    Train XGBoost on (features, actual_up) pairs.

    rows = [{"features": {...}, "context": {...}, "actual_up": 0|1}, ...]
    """
    if not HAS_XGB or not HAS_NP:
        raise RuntimeError("xgboost + numpy required for training")
    params = {**DEFAULT_PARAMS, **(params or {})}
    feature_names = _default_feature_names()

    X, y = [], []
    for r in rows:
        if "actual_up" not in r or r["actual_up"] is None:
            continue
        from . import polymarket_features as ft
        vec = ft.to_model_vector(r.get("features", {}), r.get("context", {}))
        X.append([vec.get(n, 0.0) for n in feature_names])
        y.append(int(r["actual_up"]))

    if len(X) < 50:
        raise RuntimeError(f"Not enough labeled rows to train (got {len(X)}, need 50+)")

    X_arr = np.array(X, dtype=float)
    y_arr = np.array(y, dtype=int)
    clf = xgb.XGBClassifier(**params)
    clf.fit(X_arr, y_arr)
    train_pred = clf.predict_proba(X_arr)[:, 1]
    # simple log loss
    eps = 1e-7
    p = np.clip(train_pred, eps, 1 - eps)
    loss = float(-np.mean(y_arr * np.log(p) + (1 - y_arr) * np.log(1 - p)))

    ver = version_hash(feature_names, params)
    return Model(
        booster=clf,
        feature_names=feature_names,
        params=params,
        version=ver,
        trained_at=int(time.time()),
        n_train=len(X),
        train_metric=loss,
    )


def train_regime_models(rows: list[dict], params: dict | None = None) -> RegimeModel:
    """
    Train per-regime specialist XGBs + global fallback.

    rows = [{"features": {...}, "context": {...}, "actual_up": 0|1}, ...]

    Regime is extracted from features["regime"] string.
    Trains one XGB per regime with enough samples (>= 100), plus one global.
    """
    if not HAS_XGB or not HAS_NP:
        raise RuntimeError("xgboost + numpy required for training")

    params = {**DEFAULT_PARAMS, **(params or {})}
    feature_names = _default_feature_names()

    from . import polymarket_features as ft

    # Build full dataset
    all_X, all_y, all_regimes, all_tfs = [], [], [], []
    for r in rows:
        if "actual_up" not in r or r["actual_up"] is None:
            continue
        vec = ft.to_model_vector(r.get("features", {}), r.get("context", {}))
        x_row = [vec.get(n, 0.0) for n in feature_names]
        reg = r.get("features", {}).get("regime") or "flat"
        tf = r.get("context", {}).get("tf") or "15m"
        all_X.append(x_row)
        all_y.append(int(r["actual_up"]))
        all_regimes.append(reg)
        all_tfs.append(tf)

    if len(all_X) < 50:
        raise RuntimeError(f"Not enough rows (got {len(all_X)}, need 50+)")

    X_all = np.array(all_X, dtype=float)
    y_all = np.array(all_y, dtype=int)
    eps = 1e-7

    # Train global model on everything
    global_clf = xgb.XGBClassifier(**params)
    global_clf.fit(X_all, y_all)
    gp = np.clip(global_clf.predict_proba(X_all)[:, 1], eps, 1 - eps)
    global_loss = float(-np.mean(y_all * np.log(gp) + (1 - y_all) * np.log(1 - gp)))
    ver = version_hash(feature_names, params)
    global_model = Model(
        booster=global_clf, feature_names=feature_names, params=params,
        version=ver, trained_at=int(time.time()), n_train=len(all_X),
        train_metric=global_loss,
    )

    def _train_subset(indices: list[int], key: str) -> Model | None:
        """Fit XGB on subset. Returns None if too few samples."""
        if len(indices) < 100:
            return None
        X_r = X_all[indices]; y_r = y_all[indices]
        # Require both classes present (else XGB fails / overfits)
        if len(set(y_r.tolist())) < 2:
            return None
        clf_r = xgb.XGBClassifier(**params)
        clf_r.fit(X_r, y_r)
        rp = np.clip(clf_r.predict_proba(X_r)[:, 1], eps, 1 - eps)
        r_loss = float(-np.mean(y_r * np.log(rp) + (1 - y_r) * np.log(1 - rp)))
        return Model(
            booster=clf_r, feature_names=feature_names, params=params,
            version=ver, trained_at=int(time.time()), n_train=len(indices),
            train_metric=r_loss,
        )

    regime_models: dict[str, Model] = {}

    # Layer 1: tf × regime specialists (most specific)
    for tf in ("15m", "1h"):
        for reg in ("flat", "chop", "mid", "trend"):
            idx = [i for i in range(len(all_X))
                   if all_tfs[i] == tf and all_regimes[i] == reg]
            m = _train_subset(idx, f"{tf}_{reg}")
            if m is not None:
                regime_models[f"{tf}_{reg}"] = m

    # Layer 2: tf-only specialists (regime-agnostic per tf)
    for tf in ("15m", "1h"):
        idx = [i for i in range(len(all_X)) if all_tfs[i] == tf]
        m = _train_subset(idx, tf)
        if m is not None:
            regime_models[tf] = m

    # Layer 3: regime-only specialists (tf-agnostic per regime)
    for reg in ("flat", "chop", "mid", "trend"):
        idx = [i for i in range(len(all_X)) if all_regimes[i] == reg]
        m = _train_subset(idx, reg)
        if m is not None:
            regime_models[reg] = m

    return RegimeModel(
        global_model=global_model,
        regime_models=regime_models,
        feature_names=feature_names,
        version=ver,
        trained_at=int(time.time()),
        n_train=len(all_X),
    )


# ─────────────────────────────────────────────────────────────────────────────
# Calibration (isotonic regression on out-of-fold predictions)
# ─────────────────────────────────────────────────────────────────────────────
def fit_calibrator(oof_preds: list[float], oof_labels: list[int]):
    """Fit IsotonicRegression mapping raw model p -> empirical P(label=1).
    Returns fitted IsotonicRegression or None if sklearn unavailable / data too small.

    Usage in walkforward: collect (raw_pred, actual_up) per fold, then call this
    on the pooled OOF set. Attach the returned object to model.calibrator before save.
    """
    if len(oof_preds) < 100 or len(oof_preds) != len(oof_labels):
        return None
    try:
        from sklearn.isotonic import IsotonicRegression
        iso = IsotonicRegression(out_of_bounds="clip", y_min=0.001, y_max=0.999)
        iso.fit(oof_preds, oof_labels)
        return iso
    except Exception:
        return None


def attach_calibrator(mdl, calibrator) -> None:
    """Attach a fitted calibrator to a Model or every leaf Model of a RegimeModel.

    Accepts:
        - single sklearn IsotonicRegression → set as global `.calibrator`
        - dict {tf: IsotonicRegression}      → set as `.tf_calibrators` (per-tf)
    """
    if calibrator is None:
        return
    is_dict = isinstance(calibrator, dict)
    leaves = []
    if isinstance(mdl, RegimeModel):
        leaves.append(mdl.global_model)
        leaves.extend(mdl.regime_models.values())
    elif isinstance(mdl, Model):
        leaves.append(mdl)
    for m in leaves:
        if is_dict:
            m.tf_calibrators = calibrator
        else:
            m.calibrator = calibrator


def fit_tf_calibrators(preds_by_tf: dict[str, list[tuple[float, int]]]) -> dict:
    """Fit one IsotonicRegression per timeframe.
    preds_by_tf: {"15m": [(p, y), ...], "1h": [(p, y), ...]}
    Returns {tf: fitted_iso} for tfs with sufficient data, else empty dict."""
    out = {}
    for tf, lst in preds_by_tf.items():
        if not lst:
            continue
        ps = [p for p, _ in lst]
        ys = [int(y) for _, y in lst]
        iso = fit_calibrator(ps, ys)
        if iso is not None:
            out[tf] = iso
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Inference (the canonical predict path used by strategy)
# ─────────────────────────────────────────────────────────────────────────────
def predict(model: Model, features_dict: dict, context: dict) -> dict:
    """
    Returns:
        {p_up, edge, version}
    where edge = |p_up - 0.5|.
    """
    from . import polymarket_features as ft
    vec = ft.to_model_vector(features_dict, context)
    p_up = model.predict_proba_up(vec)
    return {
        "p_up": p_up,
        "edge": abs(p_up - 0.5),
        "version": model.version,
    }
