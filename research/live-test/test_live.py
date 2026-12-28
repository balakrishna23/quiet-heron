import json, time, numpy as np, pytest, live

NOW = 1_800_000_000.
def market(**k):
    d = dict(m=1, neg=True, question="Will A win?", slug="a", outcomes='["Yes", "No"]', c0=NOW - 5 * live.DAY, e0=NOW + 60 * live.DAY, bid=.38, ask=.40, open=True, volume=10., token="T", event_id="9", event="ev")
    return d | k


def test_rule():
    assert live.fits(market(), NOW)
    for bad in (dict(c0=NOW - 3600), dict(e0=NOW + 29 * live.DAY), dict(bid=.7), dict(bid=None), dict(open=False), dict(volume=0.), dict(outcomes='["A", "B"]'), dict(slug="btc-updown-5m")):
        assert not live.fits(market(**bad), NOW), bad


def test_buy_uses_only_what_is_on_sale():
    p, spent, shares, bid, ask = live.buy(([(.58, 500)], [(.60, 50), (.61, 20), (.63, 9999)]))
    assert spent == pytest.approx(50 * .60 + 20 * .61) and shares == pytest.approx(70) and p == pytest.approx(spent / 70)
    assert live.buy(([(.58, 5)], [(.60, 9999)]))[1] == pytest.approx(100)
    assert live.buy(([(.50, 5)], [(.60, 9)])) is None                       # buyers and sellers too far apart
    assert live.buy(([(.74, 5)], [(.75, 9)])) is None and live.buy(([(.48, 5)], [(.49, 9)])) is None and live.buy(([], [(.6, 9)])) is None


def test_whole_round_with_a_fake_feed(monkeypatch, tmp_path):
    feed = dict(closed=False, prices='["0.4","0.6"]')
    def fake(method, url, **k):
        if url.endswith("/books"):
            return [dict(asset_id=q["token_id"], bids=[dict(price="0.58", size="500")], asks=[dict(price="0.60", size="500")]) for q in k["json"]]
        if url.endswith("/events"):
            return [dict(id="9", markets=[dict(createdAt="2026-01-01T00:00:00Z")] * 4)]
        return dict(markets=[dict(id="1", closed=feed["closed"], outcomePrices=feed["prices"])])
    monkeypatch.setattr(live, "ask", fake)
    monkeypatch.setattr(live, "HERE", tmp_path)
    models = tmp_path / "models.json"
    b = [0.] * 18
    models.write_text(json.dumps(dict(live=[dict(name="old", made=NOW - 9, b=b), dict(name="future", made=NOW + 9, b=b)])))
    monkeypatch.setattr(live, "MODELS", models)
    db = live.database(tmp_path / "x.db")
    assert live.place(db, NOW, [market()]) == 1 and live.place(db, NOW + 1, [market()]) == 0       # one bet per market
    x = live.score(db).iloc[0]
    assert x.model == "old" and x.learner == 0 and x.status == "waiting"   # a model with no lessons sees no profit after the fee
    assert x.if_sold == pytest.approx(100 / .6 * .58 - 100 - 100 * .05 * .4)
    feed.update(closed=True, prices='["0","1"]')
    live.refresh(db, NOW + 5)
    x = live.score(db).iloc[0]
    assert x.status == "right" and x.profit == pytest.approx(100 / .6 - 100 - 2)
    feed.update(prices='["1","0"]')
    live.refresh(db, NOW + 6)
    x = live.score(db).iloc[0]
    assert x.status == "wrong" and x.profit == pytest.approx(-102) and x.corrected == 1
    live.report(db, NOW + 7, "")
    assert "Will A win?" in (tmp_path / "live.html").read_text(encoding="utf-8") and (tmp_path / "live-bets.csv").exists()


def test_a_market_can_end_between_yes_and_no(tmp_path, monkeypatch):
    m = dict(id="1", closed=True, fallbackResolutionType="lfmp", outcomePrices='["0.3", "0.7"]')
    assert live.settled_between(m) == .3
    for other in (dict(closed=False), dict(fallbackResolutionType="none"), dict(fallbackResolutionType=None), dict(outcomePrices=""), dict(outcomePrices='["0.3", "0.3"]')):
        assert live.settled_between(m | other) == -1
    db = live.database(tmp_path / "x.db")
    db.execute("insert into bets(m,question,event_id,event,token,grp,bought,ends,price,spent,shares,bid0,ask0,chance,model,learner,bid,ask,seen) "
               "values(1,'Q?','9','e','T','new',?,?,.6,60,100,.58,.6,.7,'x',1,.58,.6,?)", (NOW, NOW + 9e6, NOW))
    monkeypatch.setattr(live, "ask", lambda method, url, **k: [] if url.endswith("/books") else dict(markets=[m]))
    live.refresh(db, NOW + 5)
    x = live.score(db).iloc[0]
    assert x.answer == .3 and x.status == "right" and x.profit == pytest.approx(100 * .7 - 60 - 100 * .05 * .24)


def test_telegram_notes_are_sent_once(monkeypatch, tmp_path):
    db = live.database(tmp_path / "x.db")
    db.execute("insert into bets(m,question,event_id,event,token,grp,bought,ends,price,spent,shares,bid0,ask0,chance,model,learner,bid,ask,seen,answer,answered) "
               "values(1,'Q?','9','e','T','new',?,?,.6,60,100,.58,.6,.7,'x',1,.58,.6,?,0,?)", (NOW, NOW + 9e6, NOW, NOW + 50))
    sent, up = [], [False]
    monkeypatch.setattr(live.telegram_link, "send", lambda s: up[0] and not sent.append(s))
    monkeypatch.setattr(live, "HERE", tmp_path)
    go = lambda: live.tell(db, NOW + 60, live.score(db), live.report(db, NOW + 60, ""))
    go()
    assert sent == []                    # not connected yet: nothing sent, and nothing marked as sent
    up[0] = True
    go(); go()
    assert len(sent) == 2 and "1 of 300" in sent[0] and "1 right, 0 wrong, $+39" in sent[1]


def test_a_rehearsal_never_touches_the_real_record(monkeypatch, tmp_path):
    monkeypatch.setattr(live, "DB", tmp_path / "rehearsal.db")
    live.database().close()
    assert (tmp_path / "rehearsal.db").exists()


def test_side_count_sells_once_at_85_and_leaves_the_real_record_alone(monkeypatch, tmp_path):
    bid = ["0.84"]
    def fake(method, url, **k):
        if url.endswith("/books"):
            return [dict(asset_id=q["token_id"], bids=[dict(price=bid[0], size="30"), dict(price="0.80", size="999")], asks=[dict(price="0.90", size="5")]) for q in k["json"]]
        return dict(markets=[])
    monkeypatch.setattr(live, "ask", fake)
    db = live.database(tmp_path / "x.db")
    db.execute("insert into bets(m,question,event_id,token,bought,ends,price,spent,shares,bid0,ask0,learner,bid,ask) values(1,'q','9','T',?,?,.6,60,100,.58,.6,1,.58,.6)", (NOW, NOW + 1e6))
    live.refresh(db, NOW + 600)
    assert not db.execute("select * from early").fetchall() and "no bet" in live.early_words(db, live.score(db))
    bid[0] = "0.85"; live.refresh(db, NOW + 1200)
    bid[0] = "0.95"; live.refresh(db, NOW + 1800)
    assert db.execute("select m,ts,price,shares from early").fetchall() == [(1, NOW + 1200, .85, 30.)]          # only 30 shares had a buyer near the best price
    b = live.score(db)
    assert b.status[0] == "waiting" and b.spent[0] == 60 and b.shares[0] == 100
    want = 30 * (.85 - .05 * .85 * .15) + 70 * .95 - 60 - 100 * .05 * .6 * .4
    assert f"${want:+,.0f}." in live.early_words(db, b)
