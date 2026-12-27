"""
polymarket_pretrain.py — Self-supervised pre-training for TCN encoder.

Pre-trains TCN encoder on a LARGE unlabeled Binance kline corpus
(years of history across many symbols).
Objective: masked-bar reconstruction (analog of MLM in BERT).

After pre-training, fine-tune the encoder on Polymarket-labeled rows
via polymarket_tcn.

Why: Polymarket has only ~30k labeled outcomes. Binance has unlimited
unlabeled klines. Pre-training learns market structure cheaply,
fine-tuning specializes for binary direction.

CLI:
    python3 -m agents.polymarket.polymarket_pretrain --build-corpus
    python3 -m agents.polymarket.polymarket_pretrain --train --epochs 20
    python3 -m agents.polymarket.polymarket_pretrain --finetune
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

try:
    from . import polymarket_feed as feed
    from .polymarket_tcn import _build_model, SEQ_LEN, N_INPUT_FEATURES
except ImportError:
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))
    from agents.polymarket import polymarket_feed as feed
    from agents.polymarket.polymarket_tcn import (
        _build_model, SEQ_LEN, N_INPUT_FEATURES,
    )

log = logging.getLogger("pretrain")

CORPUS_PATH = Path(__file__).parent / "data" / "pretrain_corpus.npz"
PRETRAINED_PATH = Path(__file__).parent / "data" / "tcn_pretrained.pt"

# Diverse symbol set across market caps — gives model variety
CORPUS_SYMBOLS = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
    "DOGEUSDT", "AVAXUSDT", "DOTUSDT", "MATICUSDT", "LINKUSDT", "TRXUSDT",
]
CORPUS_TFS = ["15m", "1h", "4h"]
WINDOWS_PER_FETCH = 200    # klines per API call (Binance max=1500)
N_FETCHES_PER_SYMBOL = 50  # → 10k bars per symbol per TF
MASK_RATIO = 0.15          # mask 15% of bars during pre-training


def build_corpus(min_bars: int = 5000) -> dict:
    """Fetch Binance klines across symbols/TFs → save as .npz tensor."""
    import numpy as np

    all_X = []
    for sym in CORPUS_SYMBOLS:
        for tf in CORPUS_TFS:
            log.info("fetching %s/%s ...", sym, tf)
            sym_bars = []
            end_ms = int(time.time() * 1000)
            for _ in range(N_FETCHES_PER_SYMBOL):
                kl = feed.fetch_binance_klines_until(sym, tf, end_ms,
                                                      limit=WINDOWS_PER_FETCH)
                if not kl or len(kl) < 10:
                    break
                sym_bars = kl + sym_bars
                end_ms = int(kl[0]["open_time"]) - 1
                time.sleep(0.05)
            log.info("  collected %d bars", len(sym_bars))
            if len(sym_bars) < min_bars:
                continue
            # Slice into non-overlapping SEQ_LEN+1 windows
            for i in range(0, len(sym_bars) - SEQ_LEN - 1, SEQ_LEN):
                kl = sym_bars[i: i + SEQ_LEN + 1]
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
                if np.isfinite(feats).all():
                    all_X.append(feats)

    if not all_X:
        raise RuntimeError("no bars collected")

    X = np.array(all_X, dtype=np.float32)
    log.info("corpus shape: %s", X.shape)
    CORPUS_PATH.parent.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(CORPUS_PATH, X=X)
    log.info("saved → %s (%.1f MB)", CORPUS_PATH,
             CORPUS_PATH.stat().st_size / 1e6)
    return {"n_windows": len(X), "n_symbols": len(CORPUS_SYMBOLS),
            "n_tfs": len(CORPUS_TFS)}


# ─────────────────────────────────────────────────────────────────────────────
# Masked pre-training
# ─────────────────────────────────────────────────────────────────────────────
def _build_pretrain_model():
    """TCN encoder + reconstruction head (no asset/TF embeddings)."""
    import torch.nn as nn
    base = _build_model()

    class Pretrainer(nn.Module):
        def __init__(self, base_tcn):
            super().__init__()
            self.tcn = base_tcn.tcn  # reuse conv stack
            self.recon_head = nn.Conv1d(32, N_INPUT_FEATURES, kernel_size=1)
        def forward(self, x):
            h = self.tcn(x)
            return self.recon_head(h)
        def get_encoder(self):
            return self.tcn

    return Pretrainer(base)


def train_pretrain(epochs: int = 20, batch_size: int = 64,
                   lr: float = 1e-3) -> dict:
    import numpy as np
    import torch
    import torch.nn.functional as F
    from torch.utils.data import DataLoader, TensorDataset

    if not CORPUS_PATH.exists():
        raise RuntimeError("no corpus — run --build-corpus first")
    npz = np.load(CORPUS_PATH)
    X = torch.tensor(npz["X"])
    log.info("corpus: %s", X.shape)

    ds = TensorDataset(X)
    dl = DataLoader(ds, batch_size=batch_size, shuffle=True)

    model = _build_pretrain_model()
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)

    for ep in range(epochs):
        model.train()
        total_loss = 0.0
        n_seen = 0
        for (xb,) in dl:
            # Random masking: zero out 15% of timesteps
            mask = (torch.rand(xb.shape[0], 1, xb.shape[2]) < MASK_RATIO).float()
            xb_masked = xb * (1 - mask)
            recon = model(xb_masked)
            # Only compute loss on masked positions
            loss = ((recon - xb) ** 2 * mask).sum() / (mask.sum() + 1e-9)
            opt.zero_grad()
            loss.backward()
            opt.step()
            total_loss += loss.item() * xb.shape[0]
            n_seen += xb.shape[0]
        avg = total_loss / max(n_seen, 1)
        log.info("ep %d/%d  recon_loss=%.5f", ep + 1, epochs, avg)

    # Save encoder state for fine-tune
    PRETRAINED_PATH.parent.mkdir(parents=True, exist_ok=True)
    torch.save({
        "encoder_state": model.tcn.state_dict(),
        "trained_at": int(time.time()),
        "n_windows": len(X),
    }, PRETRAINED_PATH)
    log.info("saved encoder → %s", PRETRAINED_PATH)
    return {"final_loss": avg, "n_windows": len(X)}


def finetune_tcn() -> dict:
    """Load pretrained encoder weights into TCN, then fine-tune on Polymarket data."""
    import torch
    from . import polymarket_tcn as tcn_mod

    if not PRETRAINED_PATH.exists():
        raise RuntimeError("no pretrained encoder — run --train first")

    model = _build_model()
    payload = torch.load(PRETRAINED_PATH, map_location="cpu", weights_only=False)
    model.tcn.load_state_dict(payload["encoder_state"])
    log.info("loaded pretrained encoder (%d windows)", payload["n_windows"])

    # Save partial-init model for polymarket_tcn to pick up
    torch.save({
        "state_dict": model.state_dict(),
        "best_val_loss": float("inf"),
        "pretrained": True,
        "trained_at": int(time.time()),
    }, tcn_mod.TCN_MODEL_PATH)
    log.info("model with pretrained encoder seeded → %s. Now run:", tcn_mod.TCN_MODEL_PATH)
    log.info("  python3 -m agents.polymarket.polymarket_tcn --train --epochs 10")
    return {"pretrained_encoder_loaded": True}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--build-corpus", action="store_true")
    ap.add_argument("--train", action="store_true")
    ap.add_argument("--finetune", action="store_true")
    ap.add_argument("--epochs", type=int, default=20)
    args = ap.parse_args()
    if args.build_corpus:
        print(json.dumps(build_corpus(), indent=2))
    if args.train:
        print(json.dumps(train_pretrain(epochs=args.epochs), indent=2))
    if args.finetune:
        print(json.dumps(finetune_tcn(), indent=2))
    if not any([args.build_corpus, args.train, args.finetune]):
        print("Specify --build-corpus, --train, or --finetune")


if __name__ == "__main__":
    main()
