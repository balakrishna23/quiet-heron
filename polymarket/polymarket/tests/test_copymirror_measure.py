"""
Tests for the copy-mirror walk-forward measurement harness.

Run (repo root):
  PYTHONPATH=$PWD PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python3 -m pytest agents/polymarket/tests/test_copymirror_measure.py -q
"""
import pytest

from agents.polymarket import polymarket_copymirror_measure as M


def _trade(ts, won, pnl, wallet="0xabc", size=10.0):
    return {"exit_ts": ts, "won": int(won), "pnl": pnl, "wallet": wallet, "size_usd": size}


# ── stats ─────────────────────────────────────────────────────────────────────
def test_stats_empty():
    s = M._stats([])
    assert s["n"] == 0 and s["wr"] is None


def test_stats_basic():
    s = M._stats([_trade(1, 1, 5), _trade(2, 0, -3), _trade(3, 1, 4)])
    assert s["n"] == 3 and s["wr"] == pytest.approx(0.667, abs=0.01)
    assert s["total_pnl"] == pytest.approx(6.0)


# ── verdict ladder ────────────────────────────────────────────────────────────
def test_verdict_monitoring_below_min():
    full = {"n": 4}
    assert M._verdict(full, {"n": 2}, {"n": 2}) == "monitoring"


def test_verdict_decayed_in_sample_only():
    # early half profitable, late half loses → decayed (fitting the past)
    full = {"n": 16}
    early = {"n": 8, "pnl_per_trade": 1.2}
    late = {"n": 8, "pnl_per_trade": -0.9, "wr_lower": 0.3, "shuffle_p": 0.6}
    assert M._verdict(full, early, late) == "decayed"


def test_verdict_edge_survives_out_of_sample():
    full = {"n": 20}
    early = {"n": 10, "pnl_per_trade": 0.8}
    late = {"n": 10, "pnl_per_trade": 0.9, "wr_lower": 0.55, "shuffle_p": 0.05}
    assert M._verdict(full, early, late) == "edge"


def test_verdict_degraded_middle():
    full = {"n": 14}
    early = {"n": 7, "pnl_per_trade": 0.1}
    late = {"n": 7, "pnl_per_trade": 0.1, "wr_lower": 0.45, "shuffle_p": 0.3}
    assert M._verdict(full, early, late) == "degraded"


# ── attribution ───────────────────────────────────────────────────────────────
def test_attribution_per_wallet_sorted():
    trades = [_trade(1, 1, 10, "0xWIN"), _trade(2, 1, 8, "0xWIN"),
              _trade(3, 0, -5, "0xLOSE")]
    attr = M._attribution(trades)
    assert attr[0]["wallet"].startswith("0xWIN") and attr[0]["pnl"] == 18
    assert attr[-1]["pnl"] == -5


# ── full measure roundtrip writes DB kv ───────────────────────────────────────
def test_measure_writes_kv(monkeypatch):
    trades = [_trade(i, i % 2, 1.0 if i % 2 else -0.5, f"0x{i%3}") for i in range(20)]
    monkeypatch.setattr(M.db, "log_read", lambda stream: trades)
    written = {}
    monkeypatch.setattr(M.db, "kv_set", lambda k, v: written.update({k: v}))
    snap = M.measure()
    assert "copymirror_measure" in written
    assert snap["full"]["n"] == 20
    assert "in_sample" in snap and "out_of_sample" in snap
    assert snap["verdict"] in ("edge", "degraded", "decayed", "monitoring")


def test_measure_empty_is_monitoring(monkeypatch):
    monkeypatch.setattr(M.db, "log_read", lambda stream: [])
    monkeypatch.setattr(M.db, "kv_set", lambda k, v: None)
    assert M.measure()["verdict"] == "monitoring"
