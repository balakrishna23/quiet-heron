"""Practice mode of the main copy trader, run for real: a followed trade becomes a practice buy at book prices."""
import json
import os
import socket
import sys
import time
import types
from pathlib import Path

import pytest

for package in ("web3", "eth_account", "orjson", "cachetools", "websocket"):
    pytest.importorskip(package)


@pytest.fixture(scope="module")
def main():
    """Import the trader with a made-up key, no internet and no DNS changes."""
    env = {"DRY_RUN": "1", "POLYMARKET_PRIVATE_KEY": "0x" + "1" * 64}
    before = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    sys.modules["polymarket_copytrade_dns"] = types.SimpleNamespace(install=lambda: None)
    real = socket.socket.connect

    def blocked(self, address):
        raise OSError("no internet in tests")

    socket.socket.connect = blocked
    try:
        import polymarket_copytrade_main as m
        yield m
    finally:
        socket.socket.connect = real
        sys.modules.pop("polymarket_copytrade_dns", None)
        for k, v in before.items():
            os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)


@pytest.mark.parametrize("open_positions", [0, 5])          # the normal path and the "20% below" path
@pytest.mark.parametrize("asks,filled", [([(0.38, 5000.0)], True), ([], False)])
def test_practice_buy(main, monkeypatch, tmp_path, open_positions, asks, filled):
    journal = tmp_path / "sim.jsonl"
    monkeypatch.setattr(main, "_SIM_JOURNAL", str(journal))
    monkeypatch.setattr(main, "check_poly_market_safety", lambda *a, **k: (True, "ok"))
    monkeypatch.setattr(main, "_chain_only_duration_check", lambda cid: (True, "ok"))
    monkeypatch.setattr(main, "_wallet_profile_get", lambda a: None)
    monkeypatch.setattr(main, "_evlog_emit", lambda *a, **k: None)
    monkeypatch.setitem(main._orderbook_cache, "111", (time.time() + 60, ([(0.37, 5000.0)], asks, None)))
    client = types.SimpleNamespace(prewarm=lambda t: None, place_limit=lambda **k: {"success": True, "shares_filled": 0.0, "order_id": "sim"})
    trade = dict(token_id="111", condition_id="0xc", direction="YES", question="Will it rain?", price=0.50, source_wallet="0xw", timestamp=time.time())
    got = main.execute_polymarket_copy(trade, client, open_nonexp_count=open_positions, market_end_ts=time.time() + 1800)
    if open_positions == 0:
        assert bool(got) == filled and journal.exists() == filled
        if filled:
            bet = json.loads(journal.read_text())
            assert bet["sim_entry"] == pytest.approx(0.38) and bet["fee_usdc"] > 0
    elif not filled:
        assert got is False
