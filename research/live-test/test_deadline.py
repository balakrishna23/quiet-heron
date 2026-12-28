import sys, pathlib, pytest, live, deadline
from test_live import NOW, market
sys.path.append(str(pathlib.Path(__file__).parents[1] / "slow-ideas-test"))


def q(text="Will X resign by June 30?", **k):
    return market(neg=False, question=text, bid=.18, ask=.20, **k)


def test_same_words_as_the_test_that_passed():
    import ideas
    assert deadline.WORDS == ideas.DEADLINE


def test_which_questions():
    assert deadline.fits(q(), NOW)
    for text in ("Will X resign?", "Will Bitcoin hit $200k by June 30?", "Lakers vs. Celtics by June 30?"):
        assert not deadline.fits(q(text), NOW), text
    assert not deadline.fits(q() | dict(neg=True), NOW) and not deadline.fits(q() | dict(bid=.40), NOW) and not deadline.fits(q(e0=NOW + 29 * live.DAY), NOW)


def test_round_keeps_its_own_record(monkeypatch, tmp_path):
    done = [False]
    def fake(method, url, **k):
        if url.endswith("/books"):
            return [dict(asset_id=t["token_id"], bids=[dict(price="0.80", size="500")], asks=[dict(price="0.82", size="50")]) for t in k["json"]]
        return dict(markets=[dict(id="1", closed=done[0], outcomePrices='["0","1"]')])
    monkeypatch.setattr(live, "ask", fake); monkeypatch.setattr(live, "HERE", tmp_path); monkeypatch.setattr(live, "DB", tmp_path / "live.db")
    assert "1 bets, $41" in deadline.run(NOW, [q(), market(m=2)])
    assert "1 bets, $41" in deadline.run(NOW + 3600, [q()])                                 # one bet per market
    done[0] = True
    early = deadline.run(NOW + 7200, [q()])
    assert "Date passed: 0 right, 0 wrong, profit $+0" in early and "not counted yet: 1 right" in early
    late = deadline.run(NOW + 61 * live.DAY, [])
    assert "Date passed: 1 right, 0 wrong, profit $+9" in late and "not counted yet: 0 right" in late
    assert (tmp_path / "deadline.db").exists() and not (tmp_path / "live.db").exists()


def test_main_rule_unchanged_by_the_new_settings():
    assert live.fits(market(), NOW) and not live.fits(market(bid=.18), NOW)
    assert live.buy(([(.80, 5)], [(.82, 9)])) is None and live.buy(([(.80, 5)], [(.82, 9)]), .75, .90)[4] == pytest.approx(.82)
