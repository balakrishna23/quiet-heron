"""Live dummy bets. See PLAN.md. Reads public prices only: there is no login, wallet or order code here.
   python live.py          one round (Windows runs this every 10 minutes)
   python live.py --scan   also look for new bets, even if the last look was under an hour ago"""
import concurrent.futures as cf, datetime as dt, html, json, os, pathlib, re, sqlite3, sys, time, traceback
import numpy as np, pandas as pd, requests
HERE = pathlib.Path(__file__).parent
sys.path[:0] = [str(HERE.parent / "learning-test"), str(HERE.parent / "slow-market-test"), str(HERE.parents[1] / "telegram")]
import answers, learn, telegram_link, watch

GAMMA, CLOB = "https://gamma-api.polymarket.com", "https://clob.polymarket.com"
DB = pathlib.Path(os.environ["LOCALAPPDATA"]) / "polymarket-tracker" / "live.db"
MODELS = HERE.parent / "slow-market-test" / "tracker" / "models.json"
DAY, NEW_FROM = 86400, pd.Timestamp("2026-12-24", tz="UTC").timestamp()
STAKE, SLIP, MAX_GAP = 100., .01, .05
EARLY = .85                                                  # side count only: sell once "No" fetches this much
web = requests.Session()


def ask(method, url, **k):
    for a in range(6):                                       # about 30 seconds of patience in all
        try:
            r = web.request(method, url, timeout=30, **k)
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"{r.status_code} from {url}")
            r.raise_for_status()
            return r.json()
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            if a == 5 or (getattr(e, "response", None) is not None and e.response.status_code < 500):
                raise
            time.sleep(2 * (a + 1))


def when(s):
    return pd.Timestamp(s).timestamp() if s else np.nan


def pages(lo, hi):
    out, cur = [], None
    while True:
        p = dict(limit=100, closed="false", volume_num_min=1, end_date_min=lo)
        if hi:
            p["end_date_max"] = hi
        if cur:
            p["after_cursor"] = cur
        j = ask("GET", GAMMA + "/markets/keyset", params=p)
        out += [slim(m) for m in j["markets"]]
        cur = j.get("next_cursor")
        if not cur or not j["markets"]:
            return out


def slim(m):
    t, e = json.loads(m.get("clobTokenIds") or "[]"), (m.get("events") or [{}])[0]
    return dict(m=int(m["id"]), neg=bool(m.get("negRisk")), question=m["question"], slug=m.get("slug") or "", outcomes=m.get("outcomes"), c0=when(m.get("createdAt")), e0=when(m.get("endDate")),
                bid=m.get("bestBid"), ask=m.get("bestAsk"), open=bool(m.get("acceptingOrders")), volume=float(m.get("volumeNum") or 0),
                token=t[1] if len(t) == 2 else None, event_id=str(e.get("id", "")), event=e.get("slug", ""))


def scan(now):
    """All open markets with more than 30 days left, read in four date slices at once. neg: one answer of several."""
    iso = lambda d: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now + d * DAY))
    cuts = [iso(30), iso(90), iso(200), iso(400), None]
    with cf.ThreadPoolExecutor(4) as ex:
        got = [m for part in ex.map(lambda i: pages(cuts[i], cuts[i + 1]), range(4)) for m in part]
    return list({m["m"]: m for m in got}.values())


def fits(m, now, low=.50, high=.75):
    if not (m["open"] and m["token"] and m["outcomes"] and json.loads(m["outcomes"]) == ["Yes", "No"] and m["volume"] > 0) or m["bid"] is None:
        return False
    if "updown" in m["slug"].lower() or "up-or-down" in m["slug"].lower():
        return False
    return now - m["c0"] >= DAY and m["e0"] - m["c0"] >= 3 * DAY and m["e0"] - now > 30 * DAY and low - .01 <= 1 - m["bid"] < high + .01


def books(tokens):
    out = {}
    for i in range(0, len(tokens), 100):
        for b in ask("POST", CLOB + "/books", json=[{"token_id": t} for t in tokens[i:i + 100]]):
            side = lambda s, r: sorted(((float(x["price"]), float(x["size"])) for x in b.get(s) or []), reverse=r)
            out[b["asset_id"]] = (side("bids", True), side("asks", False))
    return out


def buy(book, low=.50, high=.75):
    """What a $100 order would really get now: (average price, dollars, shares, best bid, best ask), or None."""
    bids, asks = book
    if not bids or not asks:
        return None
    best = asks[0][0]
    if not low - 1e-9 <= best < high - 1e-9 or best - bids[0][0] > MAX_GAP + 1e-9:
        return None
    left, shares = STAKE, 0.
    for p, s in asks:
        if p > best + SLIP + 1e-9 or left <= 1e-9:
            break
        take = min(s, left / p)
        shares, left = shares + take, left - take * p
    spent = STAKE - left
    return (spent / shares, spent, shares, bids[0][0], best) if spent > 0 else None


def database(path=None):
    db = sqlite3.connect(path or DB)
    db.executescript("""
    create table if not exists bets(m integer primary key, question text, event_id text, event text, token text, grp text, bought real, ends real,
      price real, spent real, shares real, bid0 real, ask0 real, chance real, model text, learner integer, bid real, ask real, seen real,
      answer real default -1, answered real, corrected integer default 0);
    create table if not exists prices(m integer, ts real, bid real, ask real);
    create table if not exists early(m integer primary key, ts real, price real, shares real);
    create table if not exists state(k text primary key, v real);""" + watch.SQL)
    return db


def place(db, now, markets):
    have = {r[0] for r in db.execute("select m from bets")}
    found = [m for m in markets if fits(m, now) and m["m"] not in have]
    bk = books([m["token"] for m in found])
    got = [(m, b) for m in found if (b := buy(bk.get(m["token"], ([], []))))]
    if not got:
        return 0
    ids = sorted({m["event_id"] for m, _ in got})
    n = {}
    for i in range(0, len(ids), 20):
        for e in ask("GET", GAMMA + "/events", params=[("id", x) for x in ids[i:i + 20]] + [("limit", 20)]):
            n[str(e["id"])] = sum(when(x.get("createdAt")) <= now for x in e.get("markets") or [])
    d = pd.DataFrame([dict(m=m["m"], question=m["question"], px2=b[4], left=(m["e0"] - now) / DAY, age=(now - m["c0"]) / DAY, n=max(1, n.get(m["event_id"], 1))) for m, b in got])
    d = learn.add_topics(d)
    model = [x for x in json.loads(MODELS.read_text())["live"] if x["made"] <= now][-1]
    chance = learn.chance_simple(np.array(model["b"]), d)
    yes = learn.expected(chance, d.px2.to_numpy()) > 0
    for (m, b), c, y in zip(got, chance, yes):
        db.execute("insert or ignore into bets(m,question,event_id,event,token,grp,bought,ends,price,spent,shares,bid0,ask0,chance,model,learner,bid,ask,seen) values(" + ",".join("?" * 19) + ")",
                   (m["m"], m["question"], m["event_id"], m["event"], m["token"], "new" if m["c0"] >= NEW_FROM else "existing", now, m["e0"], b[0], b[1], b[2], b[3], b[4], float(c), model["name"], int(y), b[3], b[4], now))
    db.commit()
    return len(got)


def settled_between(x):
    """Some markets now end at their "last fair market price" when the event is cancelled: Yes pays 0.30 and No 0.70, say. -1 = no such ending."""
    if not x.get("closed") or x.get("fallbackResolutionType") != "lfmp":
        return -1.
    try:
        a = [float(v) for v in json.loads(x.get("outcomePrices") or "[]")]
    except ValueError:
        return -1.
    return a[0] if len(a) == 2 and abs(sum(a) - 1) < .002 else -1.


def sell(bids, shares):
    """What selling these shares would really bring now: (average price, shares sold), at most 1 cent below the best offer."""
    got, sold = 0., 0.
    for p, s in bids:
        if p < bids[0][0] - SLIP - 1e-9 or shares - sold <= 1e-9:
            break
        take = min(s, shares - sold)
        got, sold = got + take * p, sold + take
    return got / sold, sold


def refresh(db, now):
    """New prices for open bets, and answers. Answers from the last 30 days are read again, in case one is corrected."""
    rows = db.execute("select m,token,answer from bets where answer<0 or answered>?", (now - 30 * DAY,)).fetchall()
    if not rows:
        return
    waiting = {t: m for m, t, a in rows if a < 0}
    keep = dict(db.execute("select m,shares from bets where m not in (select m from early)"))
    for t, bk in books(list(waiting)).items():
        m = waiting[t]
        b, a = bk[0][0][0] if bk[0] else None, bk[1][0][0] if bk[1] else None
        if b is not None and a is not None:
            db.execute("update bets set bid=?,ask=?,seen=? where m=?", (b, a, now, m))
            db.execute("insert into prices values(?,?,?,?)", (m, now, b, a))
            if b >= EARLY - 1e-9 and m in keep:
                db.execute("insert into early values(?,?,?,?)", (m, now, *sell(bk[0], keep[m])))
    old = {m: a for m, _, a in rows}
    ids = list(old)
    for i in range(0, len(ids), 100):
        j = ask("GET", GAMMA + "/markets/keyset", params=[("id", x) for x in ids[i:i + 100]] + [("closed", "any"), ("limit", 100)])["markets"]
        if j:
            f = pd.DataFrame(dict(m=[int(x["id"]) for x in j], closed=[int(bool(x.get("closed"))) for x in j], outcome_prices=[x.get("outcomePrices") or "" for x in j]))
            for m, r in zip(f.m, [settled_between(x) if r < 0 else r for x, r in zip(j, answers.result(f))]):
                if r != old[m]:
                    db.execute("update bets set answer=?, answered=?, corrected=corrected+? where m=?", (float(r), None if r < 0 else now, int(old[m] >= 0), int(m)))
    db.commit()


def score(db):
    b = pd.read_sql("select * from bets", db)
    b["fee"] = b.shares * .05 * b.price * (1 - b.price)
    b["mid0"], b["mid"] = (b.bid0 + b.ask0) / 2, (b.bid + b.ask) / 2
    no = np.where(b.answer < 0, np.nan, 1 - b.answer)
    b["status"] = np.where(b.answer < 0, "waiting", np.where(no > b.price, "right", "wrong"))
    b["profit"] = np.where(b.answer < 0, 0, b.shares * np.nan_to_num(no) - b.spent - b.fee)
    b["if_sold"] = np.where(b.answer < 0, b.shares * b.bid - b.spent - b.fee, b.profit)
    b["move"] = np.where(b.answer < 0, b.mid, no) - b.mid0
    return b


def drift(x):
    """Average price move in cents since the bet, with a 95% margin that treats bets on the same event as linked."""
    if len(x) < 2:
        return "-"
    e = (x["move"] - x["move"].mean()) / len(x)
    return f"{100 * x['move'].mean():+.1f}¢ ± {196 * np.sqrt((e.groupby(x.event_id).sum()**2).sum()):.1f}"


def summary(b):
    out = {}
    for name, x in (("Our rule", b), ("Our rule + learning", b[b.learner == 1]), ("Skipped by learning", b[b.learner == 0])):
        f, o = x[x.answer >= 0], x[x.answer < 0]
        out[name] = {"Dummy bets": f"{len(x)}", "Money bet": f"${x.spent.sum():,.0f}", "Right / wrong": f"{(f.status == 'right').sum()} / {(f.status == 'wrong').sum()}",
                     "Profit on finished bets": f"${f.profit.sum():+,.0f}", "Still waiting": f"{len(o)}",
                     "Open bets if sold now": f"${o.if_sold.sum():+,.0f}", "Average price move our way": drift(x)}
    return pd.DataFrame(out)


def early_words(db, b):
    """The side count: the same bets, but sold at 85 cents. Shares that found no buyer are held like the rest."""
    x = b.merge(pd.read_sql("select m, ts as sold_at, price as sold_for, shares as sold from early", db), on="m")
    if not len(x):
        return "Side count, selling at 85¢: no bet has reached 85¢ yet."
    rest = np.where(x.answer < 0, x.bid, 1 - x.answer)
    early = x.sold * (x.sold_for - .05 * x.sold_for * (1 - x.sold_for)) + (x.shares - x.sold) * rest - x.spent - x.fee
    return f"Side count, selling at 85¢: {len(x)} bets sold, profit ${early.sum():+,.0f}. The same bets if held: ${x.if_sold.sum():+,.0f} so far."


def save(path, text):
    """Reports are copies; the record itself is the database. A file open in Excel must not stop the bot."""
    try:
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(path)
    except OSError:
        pass


def report(db, now, note):
    b = score(db)
    t = summary(b)
    lesson = "".join(f"<li>{html.escape(w)}</li>" for w in watch.words(watch.marks(db)))
    clock = dt.datetime.fromtimestamp(now).strftime("%d %B %Y, %H:%M")
    day = lambda s: dt.datetime.fromtimestamp(s).strftime("%d %b %Y %H:%M") if s == s and s else ""
    x = b.assign(bought=b.bought.map(day), ends=b.ends.map(day), answered=b.answered.map(day), learning=np.where(b.learner == 1, "bet", "skip"))
    save(HERE / "live-bets.csv", "\ufeff" + x[["bought", "question", "grp", "price", "spent", "chance", "model", "learning", "bid", "ask", "move", "if_sold", "status", "profit", "ends", "answered", "corrected", "m"]].round(4).to_csv(index=False, lineterminator="\n"))
    n = int((b.answer >= 0).sum())
    e = html.escape
    side = DB.with_name("deadline.txt")
    side = side.read_text(encoding="utf-8") if side.exists() else ""
    row = lambda c, tag="td": "<tr>" + "".join(f"<{tag}>{v}</{tag}>" for v in c) + "</tr>"
    head = row([""] + list(t.columns), "th") + "".join(row([k] + [e(v) for v in r]) for k, r in zip(t.index, t.to_numpy()))
    lines = "".join(row([f'<a href="https://polymarket.com/event/{e(r.event)}">{e(r.question)}</a>', f"{100 * r.price:.1f}¢", f"${r.spent:.0f}", f"{100 * r.chance:.0f}% {r.learning}",
                         f"{100 * r['mid']:.1f}¢" if r.answer < 0 else "-", f"{100 * r['move']:+.1f}¢", r.status, f"${r.if_sold:+.2f}", r.bought, r.ends[:11]]) for _, r in x.sort_values("bought", ascending=False).iterrows())
    save(HERE / "live.html", f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta http-equiv="refresh" content="60"><meta name="viewport" content="width=device-width"><title>Live dummy bets</title>
<style>body{{font:16px/1.5 system-ui,sans-serif;max-width:1200px;margin:2rem auto;padding:0 1rem;color:#1b1f24;background:#fff}}table{{border-collapse:collapse;margin:1rem 0 2rem;font-variant-numeric:tabular-nums}}th,td{{text-align:left;padding:.4rem .9rem .4rem 0;border-bottom:1px solid #d8dde3;vertical-align:top}}th{{font-weight:600}}.wide{{overflow-x:auto}}a{{color:#0b57a4}}@media(prefers-color-scheme:dark){{body{{color:#e6e9ed;background:#15181c}}th,td{{border-color:#363c44}}a{{color:#8ab8ee}}}}</style>
<h1>Live dummy bets</h1><p>No real money. Last check: {clock}. {e(note)}</p><p><strong>Verdict: {'ready to judge' if n >= 300 else f'too early ({n} of 300 finished bets)'}.</strong> Price moves are only a hint until bets finish.</p><p>{e(early_words(db, b))}</p><p>{e(side)}</p>
<div class="wide"><table>{head}</table></div><h2>What the fast learner sees</h2><p>It guesses price moves for every market near our rule and marks itself. It places no bets.</p><ul>{lesson}</ul><h2>Every bet (always on "No")</h2><div class="wide"><table>{row(['Question', 'Paid', 'Amount', 'Learner: chance of No', 'Price now', 'Moved', 'Answer', 'Profit if sold now', 'Bought', 'Ends'], 'th')}{lines}</table></div></html>""")
    return t


def tell(db, now, b, t):
    """Telegram: a summary once a day from 19:00, and a note when bets finish. Silent until Telegram is connected."""
    get = lambda k: (db.execute("select v from state where k=?", (k,)).fetchone() or [0])[0]
    put = lambda k, v: (db.execute("insert or replace into state values(?,?)", (k, v)), db.commit())
    local = dt.datetime.fromtimestamp(now)
    day = local.toordinal() if local.hour >= 19 else local.toordinal() - 1
    if get("summary_day") < day and len(b):
        lines = [f"Dummy bets, {local:%d %b %H:%M}", ""]
        for name in ("Our rule", "Our rule + learning"):
            lines += [name] + [f"  {k}: {v}" for k, v in t[name].items()] + [""]
        n = int((b.answer >= 0).sum())
        lines.append(f"{n} of 300 finished bets needed for a verdict. No real money.")
        if telegram_link.send("\n".join(lines)):
            put("summary_day", day)
    since = get("told_answers") or b.bought.min() if len(b) else 0
    f = b[(b.answer >= 0) & (b.answered > since)]
    if len(f):
        lines = [f"{len(f)} dummy bet{'s' if len(f) > 1 else ''} finished: {(f.status == 'right').sum()} right, {(f.status == 'wrong').sum()} wrong, ${f.profit.sum():+,.0f}"]
        lines += [f"- {r.status}, ${r.profit:+,.0f}: {r.question}" for _, r in f.head(10).iterrows()]
        if telegram_link.send("\n".join(lines)):
            put("told_answers", float(f.answered.max()))


def main():
    now = time.time()
    DB.parent.mkdir(parents=True, exist_ok=True)
    db = database()
    last = db.execute("select v from state where k='scan'").fetchone()
    refresh(db, now)
    note = ""
    if "--scan" in sys.argv or not last or now - last[0] > 3500:
        everything = scan(now)
        markets = [m for m in everything if m["neg"]]
        k = place(db, now, markets)
        try:                                                # the fast learner must never stop the bets
            seen = watch.record(db, markets, now)
            watch.study(db, now)
        except Exception:
            seen = 0
            with open(DB.with_name("live-log.txt"), "a", encoding="utf-8") as f:
                f.write("FAILED fast learner\n" + traceback.format_exc())
        try:                                                # nor may the deadline bot
            import deadline
            DB.with_name("deadline.txt").write_text(deadline.run(now, everything), encoding="utf-8")
        except Exception:
            with open(DB.with_name("live-log.txt"), "a", encoding="utf-8") as f:
                f.write("FAILED deadline bot\n" + traceback.format_exc())
        db.execute("insert or replace into state values('scan',?)", (now,))
        db.commit()
        note = f"New bets this round: {k}. Markets watched: {seen}."
    t = report(db, now, note)
    tell(db, now, score(db), t)
    return f"{dt.datetime.now():%Y-%m-%d %H:%M} OK {note} total {t.iloc[0, 0]}, waiting {t.loc['Still waiting'].iloc[0]}, move {t.loc['Average price move our way'].iloc[0]} ({time.time() - now:.0f}s)"


if __name__ == "__main__":
    try:
        message, code = main(), 0
    except Exception:
        message, code = f"{dt.datetime.now():%Y-%m-%d %H:%M} FAILED\n{traceback.format_exc()}", 1
        mark = DB.with_name("live-failed.txt")
        if not mark.exists() or time.time() - mark.stat().st_mtime > 6 * 3600:
            mark.write_text(message, encoding="utf-8")
            telegram_link.send("The live dummy bets had a problem and will try again in 10 minutes. Ask me to look if this repeats.")
    with open(DB.with_name("live-log.txt"), "a", encoding="utf-8") as f:
        f.write(message + "\n")
    if sys.stdout:
        sys.stdout.reconfigure(encoding="utf-8")
        print(message)
    sys.exit(code)
