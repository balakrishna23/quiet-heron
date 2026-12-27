import json, pytest, fast, stream

W = 900_000


@pytest.fixture
def bot(tmp_path, monkeypatch):
    db = stream.database(tmp_path / "s.db")
    db.execute("insert into markets(slug,m,w,coin,up,down,rate) values('btc-x',1,?,'btc','U','D',.05)", (W,))
    now = [W + 300.]
    b = stream.Bot(db, lambda: now[0])
    b.now = now
    assert sorted(b.load(W)) == ["D", "U"]
    monkeypatch.setattr(fast, "fair", lambda sec, close, w, t: (.70, 1.))
    b.px["btc"].add(now[0], 100.)
    return b


def book(token, bid, ask, size="500"):
    return json.dumps([dict(event_type="book", asset_id=token, bids=[dict(price=bid, size="500")], asks=[dict(price=ask, size=size)])])


def change(token, side, price, size, best):
    return json.dumps(dict(event_type="price_change", price_changes=[dict(asset_id=token, side=side, price=price, size=size, best_ask=best)]))


def tick(b, seconds=0.):
    b.now[0] += seconds
    b.coin(json.dumps(dict(data=dict(s="BTCUSDT", b="100", a="100"))))
    b.step()


def test_three_speeds_pay_the_price_of_their_moment(bot):
    bot.poly(book("U", ".49", ".50")); bot.poly(book("D", ".50", ".51"))
    tick(bot); tick(bot)                                              # sees 50c, worth 70c; "no delay" buys at once
    bot.poly(change("U", "SELL", ".51", "500", ".50")); bot.poly(change("U", "SELL", ".50", "0", ".51"))
    tick(bot, .26)                                                    # 0.25 s later it costs 51c
    bot.poly(change("U", "SELL", ".60", "500", ".51")); bot.poly(change("U", "SELL", ".51", "0", ".60"))
    tick(bot, .8)                                                     # 1 s later it has run away
    got = dict(bot.db.execute("select bot, price from bets"))
    assert got == {"instant": pytest.approx(.50), "fast": pytest.approx(.51)}
    tick(bot, 5); tick(bot, 5)
    assert bot.db.execute("select count(*) from signals").fetchone()[0] == 1      # one chance per market


def test_no_bet_on_dead_streams_or_outside_the_window(bot):
    bot.poly(book("U", ".49", ".50")); bot.poly(book("D", ".50", ".51"))
    bot.now[0] += 3; bot.changed.add("btc-x"); bot.step()             # coin prices went quiet
    tick(bot, 30)                                                     # Polymarket went quiet
    bot.now[0] = W + 100.; bot.poly("PONG"); tick(bot)                # too early in the round
    bot.now[0] = W + 850.; bot.poly("PONG"); tick(bot)                # too late in the round
    assert bot.db.execute("select count(*) from signals").fetchone()[0] == 0


def test_a_wrong_copy_of_the_prices_is_noticed(bot):
    bot.poly(book("U", ".49", ".50"))
    assert bot.poly(change("U", "SELL", ".52", "10", ".50")) is True
    assert bot.poly(change("U", "SELL", ".53", "10", ".48")) is False


def test_one_price_per_second():
    p = stream.Prices()
    p.add(100.2, 5.); p.add(100.9, 6.); p.add(103.1, 7.)
    sec, close = p.since(101)
    assert list(sec) == [101, 102, 103] and list(close) == [6., 6., 7.]
    p.add(120., 9.)                                                   # a long gap: start again
    assert p.close == [9.] and p.first == 120
    p.add(200.)
    assert p.first == 120                                             # no invented prices


def test_missed_seconds_are_filled_and_live_prices_kept():
    p = stream.Prices()
    p.fill([10, 11, 13], [1., 2., 4.])                                # nothing yet: take the history
    assert (p.first, p.close) == (10, [1., 2., 3., 4.])
    p.add(40., 9.); p.add(41., 9.5)                                   # a cut, then live again
    assert p.first == 40
    p.fill(list(range(20, 42)), [5.] * 22)
    assert p.first == 20 and p.close == [5.] * 20 + [9., 9.5]
    p.fill(list(range(30, 42)), [7.] * 12)                            # already known: no change
    assert p.first == 20 and p.close == [5.] * 20 + [9., 9.5]
    p.fill(list(range(90, 101)), [8.] * 11)                           # our own prices are old: replace them
    assert p.first == 90 and p.close == [8.] * 11


def test_page(bot, tmp_path, monkeypatch):
    monkeypatch.setattr(fast, "HERE", tmp_path)
    bot.poly(book("U", ".49", ".50")); bot.poly(book("D", ".50", ".51"))
    tick(bot); tick(bot, .3); tick(bot, 1.)
    bot.db.execute("update markets set answer=1"); bot.db.commit()
    t = stream.report(bot.db)
    assert list(t.index if "Fast bot (0.25 s)" in t.index else t.columns) == list(stream.NAMES.values())
    assert "It saw 1 chances and got 1" in (tmp_path / "stream.html").read_text(encoding="utf-8")
