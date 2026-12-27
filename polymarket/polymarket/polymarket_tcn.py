"""
polymarket_tcn.py — Temporal Convolutional Network on raw klines.

Replaces hand-crafted features with end-to-end learned representations.

Architecture:
    Input: (batch, n_features=6, seq_len=120)   — close/high/low/volume/taker_buy/return
    → TCN: 4 dilated conv blocks (kernel=3, dilations=1/2/4/8) with residual
    → Global avg pool
    → MLP head with asset/TF/regime embeddings concatenated
    → Sigmoid → p_up

Training: AdamW + cosine LR + early stopping on holdout log-loss.
Inference: fast (~5ms on CPU) since TCN is just convolutions.

CLI:
    python3 -m agents.polymarket.polymarket_tcn --train --epochs 30
    python3 -m agents.polymarket.polymarket_tcn --predict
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
    from . import polymarket_feed as feed
    from .polymarket_constants import ASSET_TO_BINANCE
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket.polymarket_store import Store
    from agents.polymarket import polymarket_feed as feed
    from agents.polymarket.polymarket_constants import ASSET_TO_BINANCE

log = logging.getLogger("tcn")

TCN_MODEL_PATH = Path(__file__).parent / "data" / "tcn_model.pt"
SEQ_LEN = 120
N_INPUT_FEATURES = 6   # close, high, low, volume, taker_buy_ratio, log_return
ASSETS_LIST = ["BTC", "ETH", "SOL"]
TFS_LIST = ["15m", "1h"]
EMBED_DIM = 8


# ─────────────────────────────────────────────────────────────────────────────
# Model definition
# ─────────────────────────────────────────────────────────────────────────────
def _build_model():
    """Construct TCN model. Imports torch lazily so module loads without torch."""
    import torch
    import torch.nn as nn

    class Chomp1d(nn.Module):
        """Trim trailing pad introduced by causal padding."""
        def __init__(self, chomp_size: int):
            super().__init__()
            self.chomp_size = chomp_size
        def forward(self, x):
            return x[:, :, :-self.chomp_size].contiguous()

    class TCNBlock(nn.Module):
        def __init__(self, n_in, n_out, kernel=3, dilation=1, dropout=0.1):
            super().__init__()
            pad = (kernel - 1) * dilation
            self.conv1 = nn.Conv1d(n_in, n_out, kernel, padding=pad, dilation=dilation)
            self.chomp1 = Chomp1d(pad)
            self.relu1 = nn.ReLU()
            self.drop1 = nn.Dropout(dropout)
            self.conv2 = nn.Conv1d(n_out, n_out, kernel, padding=pad, dilation=dilation)
            self.chomp2 = Chomp1d(pad)
            self.relu2 = nn.ReLU()
            self.drop2 = nn.Dropout(dropout)
            self.shortcut = nn.Conv1d(n_in, n_out, 1) if n_in != n_out else nn.Identity()
            self.relu_out = nn.ReLU()
        def forward(self, x):
            out = self.drop1(self.relu1(self.chomp1(self.conv1(x))))
            out = self.drop2(self.relu2(self.chomp2(self.conv2(out))))
            return self.relu_out(out + self.shortcut(x))

    class TCN(nn.Module):
        def __init__(self, n_in=N_INPUT_FEATURES, n_hidden=32, n_levels=4,
                     n_assets=len(ASSETS_LIST), n_tfs=len(TFS_LIST), embed_dim=EMBED_DIM):
            super().__init__()
            layers = []
            in_c = n_in
            for i in range(n_levels):
                dil = 2 ** i
                layers.append(TCNBlock(in_c, n_hidden, dilation=dil))
                in_c = n_hidden
            self.tcn = nn.Sequential(*layers)
            self.pool = nn.AdaptiveAvgPool1d(1)
            self.asset_emb = nn.Embedding(n_assets, embed_dim)
            self.tf_emb = nn.Embedding(n_tfs, embed_dim)
            self.head = nn.Sequential(
                nn.Linear(n_hidden + 2 * embed_dim, 32),
                nn.ReLU(),
                nn.Dropout(0.2),
                nn.Linear(32, 1),
            )
        def forward(self, x, asset_idx, tf_idx):
            # x: (B, n_in, seq_len)
            h = self.tcn(x)
            h = self.pool(h).squeeze(-1)  # (B, n_hidden)
            ae = self.asset_emb(asset_idx)
            te = self.tf_emb(tf_idx)
            z = torch.cat([h, ae, te], dim=1)
            return torch.sigmoid(self.head(z)).squeeze(-1)

    return TCN()


# ─────────────────────────────────────────────────────────────────────────────
# Data building
# ─────────────────────────────────────────────────────────────────────────────
def _build_dataset(max_rows: int | None = None):
    """Fetch klines for histback samples + build (X, asset, tf, y) tensors."""
    import numpy as np
    import torch

    st = Store()
    with st._conn() as cx:
        rows = cx.execute(
            """SELECT d.id, d.ts, d.asset, d.tf, t.direction, o.won
               FROM decisions d
               JOIN trades t ON t.decision_id = d.id
               JOIN outcomes o ON o.trade_id = t.id
               WHERE d.condition_id LIKE 'histback_%'
               ORDER BY d.ts"""
        ).fetchall()
    rows = [dict(r) for r in rows]
    if max_rows:
        rows = rows[:max_rows]
    log.info("loading klines for %d rows...", len(rows))

    X, asset_idx, tf_idx, y = [], [], [], []
    for i, r in enumerate(rows):
        symbol = ASSET_TO_BINANCE.get(r["asset"])
        if not symbol:
            continue
        end_ms = int(r["ts"]) * 1000
        kl = feed.fetch_binance_klines_until(symbol, r["tf"], end_ms, limit=SEQ_LEN + 1)
        if not kl or len(kl) < SEQ_LEN + 1:
            continue

        kl = kl[-(SEQ_LEN + 1):]
        # Build feature matrix: 6 features × SEQ_LEN bars
        closes = np.array([k["close"] for k in kl], dtype=np.float32)
        highs = np.array([k["high"] for k in kl], dtype=np.float32)
        lows = np.array([k["low"] for k in kl], dtype=np.float32)
        vols = np.array([k["volume"] for k in kl], dtype=np.float32)
        takers = np.array([k["taker_buy_volume"] for k in kl], dtype=np.float32)

        # Normalize to last close
        ref = closes[-1] if closes[-1] > 0 else 1.0
        log_returns = np.log(closes[1:] / closes[:-1] + 1e-9)
        closes_n = closes[:-1] / ref - 1.0
        highs_n = highs[:-1] / ref - 1.0
        lows_n = lows[:-1] / ref - 1.0
        vol_n = vols[:-1] / (vols[:-1].mean() + 1e-9) - 1.0
        taker_ratio = takers[:-1] / (vols[:-1] + 1e-9)

        feats = np.stack([closes_n, highs_n, lows_n, vol_n, taker_ratio, log_returns],
                         axis=0)  # (6, SEQ_LEN)

        won = int(r["won"])
        bet_up = (r["direction"] == "UP")
        actual_up = 1 if (bet_up and won) or (not bet_up and not won) else 0

        X.append(feats)
        asset_idx.append(ASSETS_LIST.index(r["asset"]))
        tf_idx.append(TFS_LIST.index(r["tf"]))
        y.append(actual_up)

        if (i + 1) % 500 == 0:
            log.info("  fetched %d/%d", i + 1, len(rows))

    return (
        torch.tensor(np.array(X), dtype=torch.float32),
        torch.tensor(asset_idx, dtype=torch.long),
        torch.tensor(tf_idx, dtype=torch.long),
        torch.tensor(y, dtype=torch.float32),
    )


# ─────────────────────────────────────────────────────────────────────────────
# Training
# ─────────────────────────────────────────────────────────────────────────────
def train_tcn(epochs: int = 30, batch_size: int = 128, lr: float = 1e-3,
              max_rows: int | None = None, save: bool = True) -> dict:
    import torch
    import torch.nn.functional as F
    from torch.utils.data import DataLoader, TensorDataset

    X, asset_idx, tf_idx, y = _build_dataset(max_rows=max_rows)
    log.info("dataset: X=%s y=%s pos_rate=%.3f", X.shape, y.shape, float(y.mean()))

    # 90/10 chronological split
    n = len(X)
    n_train = int(n * 0.9)
    train_ds = TensorDataset(X[:n_train], asset_idx[:n_train], tf_idx[:n_train], y[:n_train])
    val_ds = TensorDataset(X[n_train:], asset_idx[n_train:], tf_idx[n_train:], y[n_train:])
    train_dl = DataLoader(train_ds, batch_size=batch_size, shuffle=True)
    val_dl = DataLoader(val_ds, batch_size=batch_size)

    model = _build_model()
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)

    best_val = float("inf")
    best_epoch = -1
    history = []
    for ep in range(epochs):
        # Train
        model.train()
        tr_loss = 0.0
        n_seen = 0
        for xb, ab, tb, yb in train_dl:
            opt.zero_grad()
            pred = model(xb, ab, tb)
            loss = F.binary_cross_entropy(pred, yb)
            loss.backward()
            opt.step()
            tr_loss += loss.item() * len(xb)
            n_seen += len(xb)
        tr_loss /= max(n_seen, 1)
        # Val
        model.eval()
        val_loss = 0.0
        val_correct = 0
        val_n = 0
        with torch.no_grad():
            for xb, ab, tb, yb in val_dl:
                pred = model(xb, ab, tb)
                val_loss += F.binary_cross_entropy(pred, yb).item() * len(xb)
                val_correct += ((pred > 0.5).float() == yb).sum().item()
                val_n += len(xb)
        val_loss /= max(val_n, 1)
        val_wr = val_correct / max(val_n, 1)
        sched.step()
        log.info("ep %d/%d  train=%.4f  val=%.4f  val_wr=%.3f",
                 ep + 1, epochs, tr_loss, val_loss, val_wr)
        history.append({"epoch": ep + 1, "train_loss": tr_loss,
                        "val_loss": val_loss, "val_wr": val_wr})
        if val_loss < best_val:
            best_val = val_loss
            best_epoch = ep + 1
            if save:
                TCN_MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
                torch.save({
                    "state_dict": model.state_dict(),
                    "best_val_loss": best_val,
                    "best_epoch": best_epoch,
                    "history": history,
                    "trained_at": int(time.time()),
                    "n_train": n_train, "n_val": n - n_train,
                }, TCN_MODEL_PATH)

    log.info("best val loss: %.4f at epoch %d", best_val, best_epoch)
    return {"best_val_loss": best_val, "best_epoch": best_epoch,
            "n_train": n_train, "n_val": n - n_train}


def load_tcn():
    """Load saved TCN. Returns model in eval mode, or None."""
    import torch
    if not TCN_MODEL_PATH.exists():
        return None
    model = _build_model()
    payload = torch.load(TCN_MODEL_PATH, map_location="cpu", weights_only=False)
    model.load_state_dict(payload["state_dict"])
    model.eval()
    return model


def predict_tcn(klines: list[dict], asset: str, tf: str) -> float:
    """Run TCN inference on raw klines. Returns p_up."""
    import numpy as np
    import torch
    model = load_tcn()
    if model is None or not klines or len(klines) < SEQ_LEN + 1:
        return 0.5
    kl = klines[-(SEQ_LEN + 1):]
    closes = np.array([k["close"] for k in kl], dtype=np.float32)
    highs = np.array([k["high"] for k in kl], dtype=np.float32)
    lows = np.array([k["low"] for k in kl], dtype=np.float32)
    vols = np.array([k["volume"] for k in kl], dtype=np.float32)
    takers = np.array([k["taker_buy_volume"] for k in kl], dtype=np.float32)
    ref = closes[-1] if closes[-1] > 0 else 1.0
    log_returns = np.log(closes[1:] / closes[:-1] + 1e-9)
    feats = np.stack([
        closes[:-1] / ref - 1.0,
        highs[:-1] / ref - 1.0,
        lows[:-1] / ref - 1.0,
        vols[:-1] / (vols[:-1].mean() + 1e-9) - 1.0,
        takers[:-1] / (vols[:-1] + 1e-9),
        log_returns,
    ], axis=0)
    x = torch.tensor(feats[None, :, :], dtype=torch.float32)
    ai = torch.tensor([ASSETS_LIST.index(asset) if asset in ASSETS_LIST else 0])
    ti = torch.tensor([TFS_LIST.index(tf) if tf in TFS_LIST else 0])
    with torch.no_grad():
        return float(model(x, ai, ti)[0])


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", action="store_true")
    ap.add_argument("--predict", action="store_true")
    ap.add_argument("--epochs", type=int, default=30)
    ap.add_argument("--batch-size", type=int, default=128)
    ap.add_argument("--max-rows", type=int, default=None,
                    help="Cap dataset for faster smoke testing")
    args = ap.parse_args()
    if args.train:
        print(json.dumps(train_tcn(epochs=args.epochs, batch_size=args.batch_size,
                                    max_rows=args.max_rows), indent=2))
    if args.predict:
        # Smoke test: predict on a fresh BTC/15m kline window
        kl = feed.fetch_binance_klines("BTCUSDT", "15m", limit=SEQ_LEN + 1)
        p = predict_tcn(kl or [], "BTC", "15m")
        print(f"p_up = {p:.4f}")
    if not args.train and not args.predict:
        print("Specify --train or --predict")


if __name__ == "__main__":
    main()
