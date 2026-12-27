"""The "Fast" dummy bot. Prices are pushed to it live, and it watches all the time. See PLAN-FAST.md.
Public prices only: no login, wallet or order code. The record is %LOCALAPPDATA%/polymarket-tracker/stream.db."""
import asyncio, json, time, traceback
import numpy as np, websockets
import fast

DB, LOG = fast.DB.with_name("stream.db"), fast.DB.with_name("stream-log.txt")
POLY, COIN = "wss://ws-subscriptions-clob.polymarket.com/ws/market", "wss://data-stream.binance.vision/stream?streams="
SPEEDS = dict(instant=0., fast=.25, late=1.)                   # seconds from decision to purchase
NAMES = dict(instant="Impossible: no delay", fast="Fast bot (0.25 s)", late="Slow copy (1 s)")
FIRST, LAST, EDGE = 180, 840, fast.EDGE["formula"]
SIGNALS = "create table if not exists signals(slug text primary key, w integer, t real, ts real, side text, seen real, chance real);"


def log(text):
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {text}\n")


def database(path=None):
    db = fast.database(path or DB)
    db.executescript(SIGNALS)
    return db


class Prices:
    """One coin: the last price in each second."""
    def __init__(self):
        self.first, self.close = 0, []

    def add(self, now, price=None):
        s = int(now)
        end = self.first + len(self.close) - 1
        if not self.close or s - end > 10:                      # start, or a gap in the stream: old prices are no guide
            if price is not None:
                self.first, self.close = s, [price]
            return
        self.close += [self.close[-1]] * (s - end)
        if price is not None:
            self.close[-1] = price
        if len(self.close) > 4000:
            self.first, self.close = self.first + 2000, self.close[2000:]

    def fill(self, sec, close):
        """Seconds missed at the start or in a cut, from Binance's price history. Live prices already seen are kept."""
        a, old = int(sec[0]), np.interp(np.arange(sec[0], sec[-1] + 1), sec, close).tolist()
        if not self.close or self.first + len(self.close) - 1 < sec[-1] - 10:
            self.first, self.close = a, old
        elif a < self.first <= sec[-1] + 1:
            self.first, self.close = a, old[:self.first - a] + self.close

    def since(self, t):
        i = max(0, t - self.first)
        c = np.array(self.close[i:])
        return self.first + i + np.arange(len(c)), c


class Bot:
    def __init__(self, db, clock=time.time):
        self.db, self.clock = db, clock
        self.px, self.book, self.owner, self.markets = {c: Prices() for c in fast.COINS}, {}, {}, {}
        self.changed, self.used, self.waiting = set(), set(), []
        self.heard = dict(poly=0., coin=0.)
        self.wrong = 0

    def load(self, w):
        rows = self.db.execute("select slug,coin,up,down,rate from markets where w=?", (w,)).fetchall()
        self.markets = {s: dict(w=w, coin=c, up=u, down=d, rate=r) for s, c, u, d, r in rows}
        self.owner = {t: s for s, m in self.markets.items() for t in (m["up"], m["down"])}
        self.book, self.waiting = {}, []
        self.used = {r[0] for r in self.db.execute("select slug from signals where w=?", (w,))}
        return list(self.owner)

    def poly(self, text):
        self.heard["poly"] = self.clock()
        if text[:1] not in "[{":
            return True                                         # the answer to our "still there?"
        x, good = json.loads(text), True
        for e in x if isinstance(x, list) else [x]:
            kind = e.get("event_type")
            if kind == "book" and e["asset_id"] in self.owner:
                self.book[e["asset_id"]] = [{float(v["price"]): float(v["size"]) for v in e.get(s) or []} for s in ("bids", "asks")]
                self.changed.add(self.owner[e["asset_id"]])
            elif kind == "price_change":
                for v in e["price_changes"]:
                    b = self.book.get(v["asset_id"])
                    if b is None:
                        continue
                    side, p, n = b[v["side"] == "SELL"], float(v["price"]), float(v["size"])
                    side.pop(p, None) if n <= 0 else side.__setitem__(p, n)
                    self.changed.add(self.owner[v["asset_id"]])
                for v in {v["asset_id"]: v for v in e["price_changes"]}.values():
                    b = self.book.get(v["asset_id"])            # our copy must match what Polymarket says is best
                    if b and b[1] and v.get("best_ask") and abs(min(b[1]) - float(v["best_ask"])) > 1e-6:
                        self.wrong, good = self.wrong + 1, False
        return good

    def coin(self, text):
        now = self.heard["coin"] = self.clock()
        d = json.loads(text)["data"]
        c = d["s"][:-4].lower()
        self.px[c].add(now, (float(d["b"]) + float(d["a"])) / 2)
        self.changed |= {s for s, m in self.markets.items() if m["coin"] == c}

    def sorted_book(self, token):
        b = self.book.get(token)
        return (sorted(b[0].items(), reverse=True), sorted(b[1].items())) if b else ([], [])

    def live(self, now):
        return now - self.heard["coin"] < 2 and now - self.heard["poly"] < 15

    def step(self):
        """Runs about 50 times a second: finish purchases that are due, then look for new ones."""
        now = self.clock()
        for job in [j for j in self.waiting if j[0] <= now]:
            self.waiting.remove(job)
            _, name, slug, m, t, side, seen, chance, ts = job
            if self.live(now) and (got := fast.buy(self.sorted_book(m[side]), seen)):
                self.db.execute("insert or ignore into bets values(?,?,?,?,?,?,?,?,?,?,?)", (name, slug, m["w"], int(t), side, seen, *got, chance, now - ts))
        todo, self.changed = self.changed, set()
        for slug in todo if self.live(now) else ():
            m = self.markets.get(slug)
            if m is None or slug in self.used or not FIRST <= now - m["w"] <= LAST:
                continue
            up, down = self.book.get(m["up"]), self.book.get(m["down"])
            if not (up and down and up[0] and up[1] and down[0] and down[1]):
                continue
            self.px[m["coin"]].add(now)
            f = fast.fair(*self.px[m["coin"]].since(m["w"] - 60), m["w"], now) if self.px[m["coin"]].close else None
            if f and (c := fast.choose(f[0], min(up[1]), min(down[1]), m["rate"], EDGE)):
                side, seen = c
                chance, t = f[0] if side == "up" else 1 - f[0], now - m["w"]
                self.used.add(slug)
                self.db.execute("insert or ignore into signals values(?,?,?,?,?,?,?)", (slug, m["w"], t, now, side, seen, chance))
                self.waiting += [(now + d, k, slug, m, t, side, seen, chance, now) for k, d in SPEEDS.items()]
        if todo or self.waiting:
            self.db.commit()


def report(db):
    n, got = (db.execute(q).fetchone()[0] for q in ("select count(*) from signals", "select count(*) from bets where bot='fast'"))
    return fast.page(db, "stream", "Fast dummy bot", f"Same formula as the slow bot, but with live prices all the time. It saw {n:,} chances and got {got:,} of them before the price moved away. All three rows are the same chances, bought at different speeds. The verdict is only for the Fast bot, after 1,000 finished bets.", NAMES, ("instant", "late"), 1.96)


def upkeep(job, w=0):
    """Slow website calls, in their own thread with their own connection to the record."""
    db = database()
    try:
        return fast.new_markets(db, w) if job == "markets" else (fast.settle(db, time.time()), report(db))
    finally:
        db.close()


async def catch_up(bot):
    """After every new connection: without the minute before the round starts, the formula cannot work."""
    await asyncio.sleep(2)
    w = int(time.time() // 900 * 900)
    got = await asyncio.gather(*(asyncio.to_thread(fast.spot, c, w) for c in fast.COINS), return_exceptions=True)
    for c, x in zip(fast.COINS, got):
        if not isinstance(x, BaseException) and len(x[0]):
            bot.px[c].fill(*x)
    bad = sum(isinstance(x, BaseException) for x in got)
    log(f"coin prices connected, history read for {len(got) - bad} of {len(got)} coins")


async def coins(bot):
    url = COIN + "/".join(f"{c}usdt@bookTicker" for c in fast.COINS)
    async with websockets.connect(url) as s:
        job = asyncio.create_task(catch_up(bot))
        try:
            async for m in s:
                bot.coin(m)
        finally:
            job.cancel()


async def poly(bot):
    """A new connection for every 15-minute round, opened a little before it starts to matter."""
    while True:
        w = int(time.time() // 900 * 900)
        tokens = bot.load(w)
        if not tokens:
            await asyncio.sleep(5)
            continue
        async with websockets.connect(POLY, max_size=None) as s:
            await s.send(json.dumps(dict(assets_ids=tokens, type="market")))
            asked = time.time()
            while time.time() < w + 900:
                if time.time() - asked > 8:
                    asked = time.time()
                    await s.send("PING")
                try:
                    if not bot.poly(await asyncio.wait_for(s.recv(), 1)):
                        await asyncio.sleep(2)
                        break                                   # our copy of the prices went wrong: start again
                except asyncio.TimeoutError:
                    pass


async def rounds(bot):
    """Fetch each round's markets early, mark finished bets and write the page."""
    have, last = set(), 0
    while True:
        now = time.time()
        w = int(now // 900 * 900)
        for x in (w, w + 900):
            if x not in have and (x == w or now > w + 600):
                await asyncio.to_thread(upkeep, "markets", x)
                if bot.db.execute("select count(*) from markets where w=?", (x,)).fetchone()[0]:
                    have.add(x)
        if now - last > 60:
            last = now
            await asyncio.to_thread(upkeep, "settle")
        await asyncio.sleep(5)


async def engine(bot):
    while True:
        bot.step()
        await asyncio.sleep(.02)


async def forever(job, bot, told={}):
    while True:
        try:
            await job(bot)
        except (OSError, websockets.WebSocketException, fast.live.requests.RequestException) as e:
            if time.time() - told.get(job, 0) > 600:            # one line per 10 minutes
                told[job] = time.time()
                log(f"NO CONNECTION ({job.__name__}), still trying: {str(e)[:150]}")
        except Exception:
            log("FAILED\n" + traceback.format_exc())
            await asyncio.sleep(15)
        await asyncio.sleep(5 if job is not rounds else 30)


async def main():
    log("started")
    bot = Bot(database())
    await asyncio.gather(*(forever(j, bot) for j in (coins, poly, rounds, engine)))


if __name__ == "__main__":
    asyncio.run(main())
