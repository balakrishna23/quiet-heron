"""
Tests that copy-mirror books resolved markets at their real payout, net of fees.

Before this fix, a losing token with no order book left was recorded at its entry
price, so a total loss showed up as $0.
"""
import json
import time

import pytest

from agents.polymarket import polymarket_copymirror as cm


@pytest.fixture
def book(monkeypatch):
    """In-memory DB and stubbed network. Returns (records, setup)."""
    records = []
    monkeypatch.setattr(cm.db, "log_add", lambda stream, rec: records.append(rec))

    def setup(order_book=None, market=None):
        monkeypatch.setattr(cm.feed, "fetch_polymarket_book", lambda token: order_book)
        monkeypatch.setattr(cm.feed, "_get_json", lambda url, params=None, **k: market)

    return records, setup


def _pos():
    return {"wallet": "0xw", "token_id": "111", "condition_id": "0xc",
            "entry_ts": time.time() - 7 * 3600, "entry_px": 0.55,
            "shares": 20.0, "size_usd": 11.0}


def _market(ours, other):
    return [{"closed": True, "clobTokenIds": json.dumps(["111", "222"]),
             "outcomePrices": json.dumps([str(ours), str(other)])}]


ENTRY_FEE = 20.0 * cm.TAKER_FEE_RATE * 0.55 * 0.45 if hasattr(cm, "TAKER_FEE_RATE") else 0


def test_resolved_loser_is_a_full_loss(book):
    records, setup = book
    setup(market=_market(0, 1))
    assert cm._manage_open([_pos()], []) == []
    assert records[0]["exit_reason"] == "settled" and records[0]["won"] == 0
    assert records[0]["pnl"] == pytest.approx(-11.0 - ENTRY_FEE, abs=1e-3)


def test_resolved_winner_pays_one_dollar_a_share(book):
    records, setup = book
    setup(market=_market(1, 0))
    cm._manage_open([_pos()], [])
    assert records[0]["won"] == 1
    assert records[0]["pnl"] == pytest.approx(9.0 - ENTRY_FEE, abs=1e-3)


@pytest.mark.parametrize("market", [None, [], [{"closed": False}]])
def test_unpriceable_position_stays_open(book, market):
    records, setup = book
    setup(market=market)
    assert len(cm._manage_open([_pos()], [])) == 1
    assert records == []


def test_flat_round_trip_loses_the_fees(book):
    records, setup = book
    setup(order_book={"bids": [[0.55, 100]], "asks": [[0.56, 100]]})
    cm._manage_open([_pos()], [])
    assert records[0]["exit_reason"] == "time_stop" and records[0]["won"] == 0
    assert records[0]["pnl"] == pytest.approx(-2 * ENTRY_FEE, abs=1e-3)
