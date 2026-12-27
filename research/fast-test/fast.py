"""Dummy bets on 15-minute "Up or Down" coin markets. See PLAN.md. Public prices only: no login, wallet or order code.
Runs until stopped. Windows starts it again if it ever ends. The record is %LOCALAPPDATA%/polymarket-tracker/fast.db."""
import concurrent.futures as cf, datetime as dt, html, json, math, pathlib, random, sqlite3, sys, time, traceback
import numpy as np, pandas as pd
sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "live-test"))
import live

HERE, DB = pathlib.Path(__file__).parent, live.DB.with_name("fast.db")
COINS = dict(btc="Bitcoin", eth="Ethereum", sol="Solana", xrp="XRP", doge="Dogecoin", bnb="BNB", zec="Zcash", hype="Hyperliquid")
LOOKS, LATE, STAKE, SLIP = (180, 420, 660, 810), 20, 20., .01
BOTS = dict(formula="Formula", learner="Learner", toss="Coin toss")
EDGE, LESSONS, Z = dict(formula=.05, learner=.02), 300, 2.24
SQL = """
create table if not exists markets(slug text primary key, m integer, w integer, coin text, up text, down text, rate real, answer real default -1);
create table if not exists looks(slug text, w integer, t integer, ts real, bid real, ask real, dbid real, dask real, fair real, push real, primary key(slug, t));
create table if not exists bets(bot text, slug text, w integer, t integer, side text, seen real, price real, spent real, shares real, chance real, delay real, primary key(bot, slug));"""


def logit(p):
    p = np.clip(p, .01, .99)
    return np.log(p / (1 - p))


def fair(sec, close, w, now):
    """Chance of "Up" from one price per second. The end is an average over 60 seconds, which takes 40 seconds off the wait."""
    start = close[(sec >= w - 60) & (sec < w)]
    if len(start) < 40 or now - sec[-1] > 10:
        return None
    r = np.diff(np.log(close[::-1][::10][::-1]))
    jump = max(r.std() / math.sqrt(10), 1e-6)
    left = w + 900 - now - 40
    x = math.log(close[-1] / start.mean()) / (jump * math.sqrt(left))
    back = close[max(0, len(close) - 61)]
    return .5 * (1 + math.erf(x / math.sqrt(2))), math.log(close[-1] / back) / (jump * math.sqrt(60))


def spot(coin, w):
    k = live.ask("GET", "https://data-api.binance.vision/api/v3/klines", params=dict(symbol=coin.upper() + "USDT", interval="1s", startTime=(w - 60) * 1000, limit=1000))
    a = np.array([(x[0] // 1000, float(x[4])) for x in k])
    return a[:, 0], a[:, 1]


def new_markets(db, w):
    j = live.ask("GET", live.GAMMA + "/markets", params=[("slug", f"{c}-updown-15m-{w}") for c in COINS] + [("limit", 20)])
    for m in j:
        t = json.loads(m.get("clobTokenIds") or "[]")
        if len(t) == 2 and json.loads(m["outcomes"]) == ["Up", "Down"]:
            db.execute("insert or ignore into markets(slug,m,w,coin,up,down,rate) values(?,?,?,?,?,?,?)", (m["slug"], int(m["id"]), w, m["slug"].split("-")[0], t[0], t[1], float((m.get("feeSchedule") or {}).get("rate") or .05)))
    db.commit()


def inputs(d):
    late, mid = (d.t >= 660).astype(float), logit((d.bid + d.ask) / 2)
    off = logit(d.fair) - mid
    return np.column_stack([np.ones(len(d)), off, off * late, mid, mid * late, d.push.clip(-4, 4), d.push.clip(-4, 4) * late, (d.coin == "btc") * off]), mid.to_numpy()


def teach(d, shrink=30.):
    """Corrections to the market's own chance. No lessons means no corrections."""
    x, base = inputs(d)
    y, b = d.answer.to_numpy(), np.zeros(x.shape[1])
    for _ in range(25):
        q = 1 / (1 + np.exp(-(base + x @ b)))
        step = np.linalg.solve((x * (q * (1 - q))[:, None]).T @ x + shrink * np.eye(len(b)), x.T @ (y - q) - shrink * b)
        b += step
        if np.abs(step).max() < 1e-8:
            break
    return b


def chance(b, d):
    x, base = inputs(d)
    return 1 / (1 + np.exp(-(base + x @ b)))


def lessons(db):
    return pd.read_sql("select l.*, coin, answer from looks l join markets using(slug) where answer in (0, 1) and fair is not null", db)


def choose(q, up, down, rate, edge):
    """The better side, if its chance beats the price plus fee by `edge` a share."""
    cost = lambda p: p + rate * p * (1 - p)
    best = max((q - cost(up), "up", up), (1 - q - cost(down), "down", down))
    return best[1:] if best[0] >= edge and .02 <= best[2] <= .98 else None


def buy(book, seen):
    """What $20 really gets when the order arrives: only up to 1c above the price we decided on."""
    left, shares = STAKE, 0.
    for p, s in book[1]:
        if p > seen + SLIP + 1e-9 or left <= 1e-9:
            break
        take = min(s, left / p)
        shares, left = shares + take, left - take * p
    spent = STAKE - left
    return (spent / shares, spent, shares) if spent >= 1 else None


def look(db, w, t, brain, pool):
    ms = pd.read_sql("select * from markets where w=?", db, params=(w,))
    if not len(ms):
        return 0
    live.web.close()                                     # idle connections die quietly; waiting on a dead one costs 21 seconds
    prices = {c: pool.submit(spot, c, w) for c in ms.coin}
    book = live.books(list(ms.up) + list(ms.down))
    if time.time() - w - t > LATE:                       # slow internet: the plan says to skip a late look
        return 0
    rows, picks = [], []
    for m in ms.itertuples():
        u, d = book.get(m.up, ([], [])), book.get(m.down, ([], []))
        if not (u[0] and u[1] and d[0] and d[1]):
            continue
        try:
            f = fair(*prices[m.coin].result(), w, time.time())
        except Exception:
            f = None
        r = dict(slug=m.slug, w=w, t=t, ts=time.time(), bid=u[0][0][0], ask=u[1][0][0], dbid=d[0][0][0], dask=d[1][0][0], fair=f and f[0], push=f and f[1])
        db.execute("insert or ignore into looks values(:slug,:w,:t,:ts,:bid,:ask,:dbid,:dask,:fair,:push)", r)
        rows.append(r)
        had = {x[0] for x in db.execute("select bot from bets where slug=?", (m.slug,))}
        if t == LOOKS[0]:
            s = random.choice(("up", "down"))
            picks.append(("toss", m, (s, r["ask"] if s == "up" else r["dask"]), .5, r["ts"]))
        if f and "formula" not in had and (c := choose(f[0], r["ask"], r["dask"], m.rate, EDGE["formula"])):
            picks.append(("formula", m, c, f[0], r["ts"]))
        if f and brain is not None and "learner" not in had:
            q = float(chance(brain, pd.DataFrame([r | dict(coin=m.coin)]))[0])
            if c := choose(q, r["ask"], r["dask"], m.rate, EDGE["learner"]):
                picks.append(("learner", m, c, q, r["ts"]))
    if picks:
        again = live.books(sorted({getattr(m, c[0]) for _, m, c, _, _ in picks}))
        for bot, m, (side, seen), q, ts in picks:
            if got := buy(again.get(getattr(m, side), ([], [])), seen):
                db.execute("insert or ignore into bets values(?,?,?,?,?,?,?,?,?,?,?)", (bot, m.slug, w, t, side, seen, *got, q if side == "up" else 1 - q, time.time() - ts))
    db.commit()
    return len(rows)


def settle(db, now):
    old = [r[0] for r in db.execute("select slug from markets where answer=-1 and w<? order by w desc limit 100", (now - 930,))]
    if not old:
        return 0
    n = 0
    for x in live.ask("GET", live.GAMMA + "/markets/keyset", params=[("slug", s) for s in old] + [("closed", "any"), ("limit", 100)])["markets"]:
        p = [float(v) for v in json.loads(x.get("outcomePrices") or "[]")]
        if x.get("closed") and p in ([1., 0.], [0., 1.], [.5, .5]):
            db.execute("update markets set answer=? where slug=?", (p[0], x["slug"]))
            n += 1
    db.commit()
    return n


def score(db):
    b = pd.read_sql("select b.*, coin, rate, answer from bets b join markets using(slug)", db)
    pay = np.where(b.side == "up", b.answer, 1 - b.answer)
    b["fee"] = b.shares * b.rate * b.price * (1 - b.price)
    b["profit"] = np.where(b.answer < 0, 0, b.shares * pay - b.spent - b.fee)
    b["mark"] = np.where(b.answer < 0, "waiting", np.where(pay > b.price, "right", "wrong"))
    return b


def summary(b, bots=BOTS, info=("toss",), z=Z):
    out = {}
    for k, name in bots.items():
        f = b[(b.bot == k) & (b.answer >= 0)]
        r = {"Finished bets": f"{len(f):,}", "Right": f"{(f['mark'] == 'right').mean():.0%}" if len(f) else "-", "Needed to break even": f"{((f.spent + f.fee).sum() / f.shares.sum()):.0%}" if len(f) else "-",
             "Pretend money bet": f"${f.spent.sum():,.0f}", "Profit": f"${f.profit.sum():+,.2f}", "Profit per dollar": "-", "Verdict": "just for comparison" if k in info else "too early"}
        if len(f) >= 30:
            mu = f.profit.sum() / f.spent.sum()
            ci = z * np.sqrt(((f.profit - mu * f.spent).groupby(f.w).sum()**2).sum()) / f.spent.sum()
            r["Profit per dollar"] = f"{mu:+.1%} ± {ci:.1%}"
            if k not in info and len(f) >= 1000:
                first = f.sort_values(["w", "slug"]).head(1000)                       # judged once, on the first 1,000
                mu = first.profit.sum() / first.spent.sum()
                ci = z * np.sqrt(((first.profit - mu * first.spent).groupby(first.w).sum()**2).sum()) / first.spent.sum()
                r["Verdict"] = "PASS" if mu > ci else "FAIL"
        out[name] = r
    return pd.DataFrame(out)


def report(db, note):
    n = db.execute("select count(*) from looks join markets using(slug) where answer in (0,1) and fair is not null").fetchone()[0]
    return page(db, "fast", "15-minute dummy bots", f"{note} The learner has studied {n:,} finished looks{'' if n >= LESSONS else f' and starts betting at {LESSONS}'}. A verdict needs 1,000 finished bets per bot.")


def page(db, file, title, words, bots=BOTS, info=("toss",), z=Z):
    b, e = score(db), html.escape
    t = summary(b, bots, info, z)
    row = lambda c, tag="td": "<tr>" + "".join(f"<{tag}>{v}</{tag}>" for v in c) + "</tr>"
    x = b.sort_values(["w", "slug"], ascending=False)
    start = lambda w: dt.datetime.fromtimestamp(w).strftime("%d %b %H:%M")
    table = "".join(row([start(r.w), COINS[r.coin], bots[r.bot], r.side.title(), f"{100 * r.price:.1f}¢", f"${r.spent:.2f}", f"{r.chance:.0%}", r.mark, f"${r.profit:+.2f}" if r.answer >= 0 else ""]) for r in x.head(150).itertuples())
    live.save(HERE / f"{file}.html", f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta http-equiv="refresh" content="30"><meta name="viewport" content="width=device-width"><title>{title}</title>
<style>body{{font:16px/1.5 system-ui,sans-serif;max-width:1000px;margin:2rem auto;padding:0 1rem;color:#1b1f24;background:#fff}}table{{border-collapse:collapse;margin:1rem 0 2rem;font-variant-numeric:tabular-nums}}th,td{{text-align:left;padding:.4rem 1.2rem .4rem 0;border-bottom:1px solid #d8dde3}}th{{font-weight:600}}.wide{{overflow-x:auto}}@media(prefers-color-scheme:dark){{body{{color:#e6e9ed;background:#15181c}}th,td{{border-color:#363c44}}}}</style>
<h1>{title}</h1><p>No real money. Updated {dt.datetime.now():%d %B %Y, %H:%M:%S}.</p><p>{e(words)}</p>
<div class="wide"><table>{row([''] + list(t.columns), 'th')}{''.join(row([k] + [e(str(v)) for v in r]) for k, r in zip(t.index, t.to_numpy()))}</table></div><h2>Latest bets</h2><div class="wide"><table>{row(['Round', 'Coin', 'Bot', 'Side', 'Paid', 'Amount', 'Its chance', 'Answer', 'Profit'], 'th')}{table}</table></div></html>""")
    x.assign(round=x.w.map(start))[["round", "coin", "bot", "side", "seen", "price", "spent", "chance", "delay", "mark", "profit"]].round(4).pipe(lambda z: live.save(HERE / f"{file}-bets.csv", z.to_csv(index=False, lineterminator="\n")))
    return t


def database(path=None):
    db = sqlite3.connect(path or DB, timeout=30)
    db.executescript(SQL)
    return db


def log(text):
    with open(DB.with_name("fast-log.txt"), "a", encoding="utf-8") as f:
        f.write(f"{dt.datetime.now():%Y-%m-%d %H:%M:%S} {text}\n")


def main():
    db, pool, brain, done, ready, last, told = database(), cf.ThreadPoolExecutor(8), None, set(), None, 0, 0
    log("started")
    while True:
        try:
            now = time.time()
            w = int(now // 900 * 900)
            if ready != w and now - w > 5:
                new_markets(db, w)
                x = lessons(db)
                brain = teach(x) if len(x) >= LESSONS else None
                ready = w
            for t in LOOKS:
                if (w, t) not in done and 0 <= time.time() - w - t <= LATE:
                    done.add((w, t))
                    n = look(db, w, t, brain, pool)
                    if t == LOOKS[-1]:
                        log(f"OK round {dt.datetime.fromtimestamp(w):%H:%M}, {n} coins seen, bets {db.execute('select count(*) from bets where w=?', (w,)).fetchone()[0]}")
            if time.time() - last > 60 and not any(-30 < time.time() - w - t <= LATE for t in LOOKS if (w, t) not in done):
                last = time.time()
                settle(db, last)
                report(db, "")
            done = {d for d in done if d[0] >= w}
            time.sleep(1)
        except live.requests.RequestException as e:         # no connection: one line, at most every 10 minutes
            if time.time() - told > 600:
                told = time.time()
                log(f"NO CONNECTION, still trying: {str(e)[:150]}")
            time.sleep(20)
        except Exception:
            log("FAILED\n" + traceback.format_exc())
            time.sleep(20)


if __name__ == "__main__":
    main()
