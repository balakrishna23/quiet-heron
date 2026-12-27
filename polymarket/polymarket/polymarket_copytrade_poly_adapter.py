"""
poly_adapter.py — Polymarket CLOB adapter layer.

Single module that owns all SDK coupling.  The rest of the codebase calls
PolyAdapter methods; swapping the underlying SDK (V1→V2→V3) only touches
this file.

Current backend: py_clob_client_v2  (CLOB API version 2)
Signature type:  2 = POLY_GNOSIS_SAFE  (our funder is a minimal-proxy
                 pointing to a Gnosis Safe implementation, 1-of-1 threshold)

Normalized response contract
─────────────────────────────
Every order method returns an OrderResult dict:
  {
    "success":      bool,
    "order_id":     str,          # "" if unknown
    "status":       str,          # "live" | "filled" | "cancelled" | "error"
    "usdc_spent":   float,        # USDC committed (BUY) or recovered (SELL)
    "shares_filled":float,        # shares received (BUY) or sold (SELL)
    "resting":      bool,         # True when order is on-book but not filled
    "error":        str,          # "" on success
  }
"""

from __future__ import annotations

import os
import json
import time
import uuid
import logging
import threading
from pathlib import Path
from dataclasses import dataclass, field
from typing import Optional

log = logging.getLogger(__name__)

# ── Paper-trade / DRY_RUN gate ─────────────────────────────────────────────────
# Unless DRY_RUN=0 is set in env, all order-placing methods return simulated success
# without touching CLOB. Sim trades append to data/sim_trades.jsonl.
# get_balance() still hits CLOB (read-only, safe).
PAPER_TRADE = os.getenv("DRY_RUN", "1") != "0"
_SIM_LOG_DIR = Path(__file__).resolve().parent.parent / "data"
_SIM_LOG_DIR.mkdir(parents=True, exist_ok=True)
_SIM_JOURNAL_PATH = _SIM_LOG_DIR / "sim_trades.jsonl"
_SIM_LOCK = threading.Lock()


def _sim_log(rec: dict) -> None:
    """Append simulated trade to sim journal."""
    try:
        rec.setdefault("ts", time.time())
        rec.setdefault("ts_iso", time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()))
        with _SIM_LOCK, open(_SIM_JOURNAL_PATH, "a") as f:
            f.write(json.dumps(rec) + "\n")
    except Exception as e:
        log.warning(f"sim_log failed: {e}")


def _sim_ok(side: str, token_id: str, price: float, size: float,
            order_type: str, simulated_fill: bool = True,
            condition_id: str = "", market: str = "",
            direction: str = "", source_wallet: str = "") -> dict:
    """Build a simulated OrderResult that mimics a successful CLOB response.
    Sim assumes the order fills immediately at the requested limit price
    (since copy agent always prices at best_ask + slippage)."""
    fake_oid = "sim_" + uuid.uuid4().hex[:24]
    if side == "BUY":
        usdc_spent = size * price
        shares_filled = size
    else:
        usdc_spent = size * price   # USDC recovered
        shares_filled = size        # shares sold
    _sim_log({
        "event": f"SIM_{side}",
        "order_id": fake_oid,
        "token_id": token_id,
        "condition_id": condition_id,
        "market": market,
        "direction": direction,
        "source_wallet": source_wallet,
        "sim_entry": price,
        "size_usdc": usdc_spent,
        "shares": size,
        "price": price,
        "size_shares": size,
        "usdc_value": usdc_spent,
        "order_type": order_type,
        "simulated_fill": simulated_fill,
    })
    return {
        "success":       True,
        "order_id":      fake_oid,
        "status":        "filled" if simulated_fill else "live",
        "usdc_spent":    usdc_spent if side == "BUY" else 0.0,
        "shares_filled": shares_filled if side == "SELL" else shares_filled,
        "resting":       not simulated_fill,
        "error":         "",
        "_paper":        True,
    }

# ── SDK ────────────────────────────────────────────────────────────────────────
# Imported here so ALL version coupling lives in this module.
from py_clob_client_v2.client import ClobClient
from py_clob_client_v2.clob_types import (
    AssetType,
    BalanceAllowanceParams,
    OrderArgs,
    MarketOrderArgs,
    OrderPayload,
    OrderType,
)

_SIGNATURE_TYPE = 2   # POLY_GNOSIS_SAFE — Polymarket proxy = minimal EIP-1167
                      # pointing to Gnosis Safe impl, EOA is sole owner.

# ── Result type ───────────────────────────────────────────────────────────────

def _ok(resp: dict, side: str = "BUY") -> dict:
    """Normalise a successful CLOB API response into OrderResult."""
    taking_raw = float(resp.get("takingAmount") or 0)
    making_raw = float(resp.get("makingAmount") or 0)
    # Amounts may arrive as micro-units (>1000) or as decimals already
    def _normalise(v: float) -> float:
        return v / 1e6 if v > 1000 else v

    if side == "BUY":
        usdc_spent    = _normalise(making_raw)
        shares_filled = _normalise(taking_raw)
    else:
        usdc_spent    = _normalise(taking_raw)
        shares_filled = _normalise(making_raw)

    order_id = resp.get("orderID") or resp.get("orderId") or ""
    status   = resp.get("status", "live")
    resting  = (shares_filled == 0 and status == "live")

    return {
        "success":       True,
        "order_id":      order_id,
        "status":        status,
        "usdc_spent":    usdc_spent,
        "shares_filled": shares_filled,
        "resting":       resting,
        "error":         "",
    }


def _err(msg: str) -> dict:
    return {
        "success":       False,
        "order_id":      "",
        "status":        "error",
        "usdc_spent":    0.0,
        "shares_filled": 0.0,
        "resting":       False,
        "error":         msg,
    }


# ── Adapter ────────────────────────────────────────────────────────────────────

class PolyAdapter:
    """
    Thread-safe wrapper around py_clob_client_v2.ClobClient.

    Parameters
    ----------
    host:        CLOB API base URL, e.g. "https://clob.polymarket.com"
    private_key: EOA private key (0x-prefixed hex)
    chain_id:    137 (Polygon mainnet) or 80002 (Amoy testnet)
    funder:      Proxy wallet address that holds pUSD (the Gnosis Safe).
                 Defaults to the EOA's derived address if None.
    """

    def __init__(
        self,
        host: str,
        private_key: str,
        chain_id: int,
        funder: Optional[str] = None,
    ):
        self._host    = host
        self._pk      = private_key
        self._chain   = chain_id
        self._funder  = funder
        self._lock    = threading.Lock()
        self._client: Optional[ClobClient] = None
        self._init()

    # ── Initialisation ────────────────────────────────────────────────────────

    def _init(self) -> None:
        """Build and wire the CLOB client.  Raises on hard failure."""
        # Derive API creds (create falls back to derive automatically)
        seed_client = ClobClient(
            self._host,
            key=self._pk,
            chain_id=self._chain,
            signature_type=_SIGNATURE_TYPE,
            funder=self._funder,
        )
        creds = seed_client.create_or_derive_api_key()

        client = ClobClient(
            self._host,
            key=self._pk,
            chain_id=self._chain,
            signature_type=_SIGNATURE_TYPE,
            funder=self._funder,
            creds=creds,
        )

        # Tell the CLOB server to re-read on-chain pUSD allowance.
        # Non-fatal — the order will be rejected at placement if allowance
        # is actually missing.
        try:
            client.update_balance_allowance(
                params=BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
            )
            log.info("poly_adapter: pUSD allowance refreshed on CLOB")
        except Exception as exc:
            log.warning(f"poly_adapter: allowance refresh failed (non-fatal): {exc}")

        self._client = client
        log.info(
            f"poly_adapter: ready  sig_type={_SIGNATURE_TYPE}  "
            f"funder={self._funder or 'EOA'}  chain={self._chain}"
        )

    def _c(self) -> ClobClient:
        """Return live client (thread-safe)."""
        with self._lock:
            if self._client is None:
                self._init()
            return self._client

    # ── Raw client passthrough (for prewarm / compatibility) ──────────────────

    @property
    def client(self) -> ClobClient:
        """Escape hatch — direct SDK access for callers not yet migrated."""
        return self._c()

    # ── Market metadata ───────────────────────────────────────────────────────

    def prewarm(self, token_id: str) -> None:
        """
        Pre-populate the CLOB client's internal caches for a token.
        Non-fatal — create_order fetches on demand if this is skipped.
        """
        c = self._c()
        try:
            c.get_tick_size(token_id)
        except Exception:
            pass
        try:
            c.get_neg_risk(token_id)
        except Exception:
            pass
        try:
            c.get_fee_rate_bps(token_id)
        except Exception:
            pass

    # ── Balance ───────────────────────────────────────────────────────────────

    def get_balance(self) -> float:
        """Return pUSD (collateral) balance in USDC float.  0.0 on error."""
        try:
            raw = self._c().get_balance_allowance(
                params=BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
            )
            return int(raw.get("balance", 0)) / 1e6
        except Exception as exc:
            log.warning(f"poly_adapter.get_balance: {exc}")
            return 0.0

    # ── Orders ────────────────────────────────────────────────────────────────

    def place_limit(
        self,
        token_id: str,
        price: float,
        size: float,
        side: str,                       # "BUY" | "SELL"
        order_type: str = "GTC",         # "GTC" | "GTD" | "FOK" | "FAK"
        expiration: int = 0,             # unix seconds, 0 = no expiry
        condition_id: str = "",          # paper-trade metadata (no-op in live)
        market: str = "",
        direction: str = "",
        source_wallet: str = "",
    ) -> dict:
        """
        Sign and submit a limit order.

        Returns an OrderResult dict (see module docstring).
        """
        if PAPER_TRADE:
            log.info(
                f"  📝 PAPER place_limit: {side} {size:.4f} @ {price:.4f} "
                f"token={token_id[:14]}... type={order_type}"
            )
            res = _sim_ok(side, token_id, price, size, order_type, simulated_fill=True,
                          condition_id=condition_id, market=market,
                          direction=direction, source_wallet=source_wallet)
            # Enrich sim log with cid + market metadata
            try:
                _sim_log({
                    "event": f"SIM_{side}_META",
                    "order_id": res["order_id"],
                    "token_id": token_id,
                    "condition_id": condition_id,
                    "market": market[:80],
                    "direction": direction,
                    "source_wallet": source_wallet,
                })
            except Exception:
                pass
            return res
        ot = _order_type(order_type)
        try:
            args   = OrderArgs(
                token_id=token_id,
                price=price,
                size=size,
                side=side,
                expiration=expiration,
            )
            signed = self._c().create_order(args)
            resp   = self._c().post_order(signed, ot)
            if resp and resp.get("success"):
                return _ok(resp, side=side)
            err = resp.get("error") or resp.get("errorMsg") or str(resp)
            return _err(err)
        except Exception as exc:
            return _err(str(exc))

    def place_market(
        self,
        token_id: str,
        amount: float,         # USDC for BUY, shares for SELL
        side: str,             # "BUY" | "SELL"
        price: float = 0.0,   # required for FOK price calculation; 0 = auto
    ) -> dict:
        """
        Sign and submit a FOK market order.

        Returns an OrderResult dict.
        """
        if PAPER_TRADE:
            sim_price = price if price > 0 else 0.50
            sim_shares = amount / sim_price if side == "BUY" else amount
            log.info(
                f"  📝 PAPER place_market: {side} amount={amount:.4f} "
                f"price~{sim_price:.4f} token={token_id[:14]}..."
            )
            return _sim_ok(side, token_id, sim_price, sim_shares, "FOK", simulated_fill=True)
        try:
            # Auto-calculate market price if not provided
            if price <= 0:
                price = self._c().calculate_market_price(
                    token_id,
                    side,
                    amount,
                    "FOK",
                )
            args   = MarketOrderArgs(
                token_id=token_id,
                amount=amount,
                side=side,
                price=price,
            )
            signed = self._c().create_market_order(args)
            resp   = self._c().post_order(signed, OrderType.FOK)
            if resp and resp.get("success"):
                return _ok(resp, side=side)
            err = resp.get("error") or resp.get("errorMsg") or str(resp)
            return _err(err)
        except Exception as exc:
            return _err(str(exc))

    def cancel(self, order_id: str) -> dict:
        """
        Cancel a resting order.

        Returns {"success": bool, "error": str}.
        """
        if PAPER_TRADE:
            _sim_log({"event": "SIM_CANCEL", "order_id": order_id})
            return {"success": True, "error": "", "_paper": True}
        try:
            resp = self._c().cancel_order(OrderPayload(orderID=order_id))
            cancelled = resp.get("canceled", [])
            if order_id in cancelled:
                return {"success": True, "error": ""}
            not_c = resp.get("not_canceled", {})
            reason = not_c.get(order_id, "unknown reason")
            return {"success": False, "error": reason}
        except Exception as exc:
            return {"success": False, "error": str(exc)}

    def cancel_all(self) -> int:
        """Cancel all open orders.  Returns count cancelled."""
        if PAPER_TRADE:
            _sim_log({"event": "SIM_CANCEL_ALL"})
            return 0
        try:
            resp = self._c().cancel_all()
            return len(resp.get("canceled", []))
        except Exception as exc:
            log.warning(f"poly_adapter.cancel_all: {exc}")
            return 0


# ── Helpers ───────────────────────────────────────────────────────────────────

def _order_type(ot: str) -> str:
    mapping = {
        "GTC": OrderType.GTC,
        "GTD": OrderType.GTD,
        "FOK": OrderType.FOK,
        "FAK": OrderType.FAK,
    }
    return mapping.get(ot.upper(), OrderType.GTC)


# ── Factory ───────────────────────────────────────────────────────────────────

def build_adapter(
    host: str,
    private_key: str,
    chain_id: int,
    funder: Optional[str] = None,
) -> Optional[PolyAdapter]:
    """
    Construct a PolyAdapter, returning None on failure.
    Use this instead of constructing PolyAdapter directly so callers
    get a clean None rather than an exception when keys are missing.
    """
    if not private_key:
        log.warning("poly_adapter: no private key — Polymarket disabled")
        return None
    try:
        return PolyAdapter(host, private_key, chain_id, funder)
    except Exception as exc:
        log.error(f"poly_adapter: init failed: {exc}")
        return None
