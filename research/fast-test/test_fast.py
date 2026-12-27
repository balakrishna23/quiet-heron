import concurrent.futures as cf, time, types, numpy as np, pandas as pd, pytest, fast


def test_fair_chance():
    g, w = np.random.default_rng(1), 900_000
    sec = np.arange(w - 60, w + 600)
    p = 100 * np.exp(np.cumsum(g.normal(0, 1e-4, len(sec))))
    p = p / p[:60].mean()
    level = lambda move: fast.fair(sec, np.r_[p[:-1], (1 + move)], w, w + 600)[0]
    assert level(0) == pytest.approx(.5, abs=.02) and level(.003) > .8 and level(-.003) < .2
    assert fast.fair(sec, p, w, w + 640) is None                       # an old coin price is not used


def test_choose_counts_the_fee():
    assert fast.choose(.60, .54, .47, .05, .05) is None                # 6c better, but the fee takes more than 1c
    assert fast.choose(.62, .54, .47, .05, .05) == ("up", .54)
    assert fast.choose(.30, .54, .47, .05, .05) == ("down", .47)


def test_buy_after_the_price_moved():
    assert fast.buy(([], [(.55, 10), (.56, 10), (.57, 999)]), .55) == pytest.approx((11.1 / 20, 11.1, 20))
    assert fast.buy(([], [(.58, 999)]), .55) is None                   # it ran away: no bet


def fake(n, wrong, seed):
    """Markets priced fairly, or (wrong=1) priced as if the formula were half true."""
    g = np.random.default_rng(seed)
    f = g.uniform(.1, .9, n)
    mid = 1 / (1 + np.exp(-fast.logit(f) * (.5 if wrong else 1) - (0 if wrong else g.normal(0, .3, n))))
    return pd.DataFrame(dict(t=g.choice(fast.LOOKS, n), bid=mid - .01, ask=mid + .01, dask=1 - mid + .01, fair=f, push=g.normal(size=n), coin="eth",
                             answer=(g.random(n) < (f if wrong else mid)).astype(float)))


def test_learner_finds_a_real_mistake_and_ignores_noise():
    def bets(wrong):
        b, d = fast.teach(fake(3000, wrong, 1)), fake(4000, wrong, 2)
        q = fast.chance(b, d)
        got = [(fast.choose(q[i], r.ask, r.dask, .05, .02), r.answer) for i, r in enumerate(d.itertuples())]
        return [(a if c[0] == "up" else 1 - a) - c[1] - .05 * c[1] * (1 - c[1]) for c, a in got if c]
    good, noise = bets(1), bets(0)
    assert len(good) > 1000 and np.mean(good) > .04
    assert len(noise) < 1000


def test_a_whole_round(monkeypatch, tmp_path):
    w = int(time.time() // 900 * 900)
    db = fast.database(tmp_path / "f.db")
    closed = [False]
    def ask(method, url, **k):
        if "binance" in url:
            s = int(time.time()) - w + 60
            return [[(w - 60 + i) * 1000, 0, 0, 0, str(100 + .01 * (i % 2) + (1 if i > 60 else 0))] for i in range(max(s, 80))]
        if url.endswith("/books"):
            return [dict(asset_id=q["token_id"], bids=[dict(price=".49", size="99")], asks=[dict(price=".51", size="99")]) for q in k["json"]]
        m = dict(slug=f"btc-updown-15m-{w}", id="5", clobTokenIds='["U","D"]', outcomes='["Up", "Down"]', feeSchedule=dict(rate=.05), closed=closed[0], outcomePrices='["1","0"]')
        return dict(markets=[m]) if "keyset" in url else [m]
    monkeypatch.setattr(fast.live, "ask", ask)
    monkeypatch.setattr(fast, "HERE", tmp_path)
    monkeypatch.setattr(fast, "fair", lambda *a: (.7, 1.))
    now, fresh = [w + 205.], []
    monkeypatch.setattr(fast.live.web, "close", lambda: fresh.append(1))
    monkeypatch.setattr(fast, "time", types.SimpleNamespace(time=lambda: now[0]))
    fast.new_markets(db, w)
    with cf.ThreadPoolExecutor(2) as pool:
        assert fast.look(db, w, 180, None, pool) == 0 and not db.execute("select count(*) from bets").fetchone()[0]    # 25 s late: skipped
        assert fresh == [1]                                            # every look starts on new connections
        now[0] = w + 181.
        assert fast.look(db, w, 180, None, pool) == 1
        fast.look(db, w, 420, None, pool)
    assert dict(db.execute("select bot, count(*) from bets group by bot")) == dict(toss=1, formula=1)      # one bet per bot and market
    assert fast.settle(db, w + 1000) == 0 and fast.score(db)["mark"].eq("waiting").all()
    closed[0] = True
    assert fast.settle(db, w + 1000) == 1
    f = fast.score(db).set_index("bot").loc["formula"]
    assert f["mark"] == "right" and f.profit == pytest.approx(20 / .51 * (1 - .05 * .51 * .49) - 20)
    assert len(fast.lessons(db)) == 2
    fast.report(db, "")
    assert "Bitcoin" in (tmp_path / "fast.html").read_text(encoding="utf-8")
