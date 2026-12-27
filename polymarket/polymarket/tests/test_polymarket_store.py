"""Smoke tests for store.py — schema + round-trip."""

from __future__ import annotations

import tempfile
import time
from pathlib import Path

from agents.polymarket.polymarket_store import Decision, Outcome, Store, Trade


def _tmp_store():
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".db")
    tmp.close()
    return Store(path=tmp.name), tmp.name


def test_init_creates_tables():
    st, _ = _tmp_store()
    # If schema didn't apply we'd get an error here.
    assert st.stats_summary() == {"trades_resolved": 0, "wins": 0, "wr": 0.0, "pnl": 0.0}


def test_log_decision_and_retrieve():
    st, _ = _tmp_store()
    d = Decision(
        ts=int(time.time()), asset="BTC", tf="15m",
        condition_id="cid1", p_up=0.62, edge=0.12,
        action="TRADE", direction="UP", reason="all_gates_passed",
        gates_passed="edge,spread", gates_failed="",
        model_version="abc123", config_version="v2.0.0",
    )
    did = st.log_decision(d, features={"rsi_div": 1.0}, context={"asset": "BTC"})
    assert did > 0
    recents = st.recent_decisions(limit=5)
    assert len(recents) == 1
    assert recents[0]["asset"] == "BTC"


def test_log_trade_and_outcome():
    st, _ = _tmp_store()
    d = Decision(
        ts=int(time.time()), asset="ETH", tf="1h",
        condition_id="cid2", p_up=0.55, edge=0.05,
        action="TRADE", direction="UP", reason="ok",
        gates_passed="", gates_failed="",
        model_version="v1", config_version="v2.0.0",
    )
    did = st.log_decision(d)
    t = Trade(
        ts=int(time.time()), decision_id=did, asset="ETH", tf="1h",
        condition_id="cid2", token_id="tok1", direction="UP",
        entry_price=0.55, size_usd=1.0, status="OPEN",
        order_id="ord1", model_version="v1", config_version="v2.0.0",
    )
    tid = st.log_trade(t)
    st.log_outcome(Outcome(trade_id=tid, won=1, pnl=0.82,
                            exit_price=1.0, resolved_ts=int(time.time()),
                            source="oracle"))
    s = st.stats_summary()
    assert s["trades_resolved"] == 1
    assert s["wins"] == 1


def test_state_kv():
    st, _ = _tmp_store()
    st.set_state("daily_pnl", 1.23)
    assert st.get_state("daily_pnl") == 1.23
    state = st.load_state()
    assert state["daily_pnl"] == 1.23
