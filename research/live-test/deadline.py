"""The deadline bot. See PLAN-DEADLINE.md. Runs inside live.py's hourly scan and keeps its own record. Dummy bets only."""

import live

LOW, HIGH = .75, .90
MATCH = r"\bvs\.?\b|spread|handicap|o/u|over/under|moneyline"                # the same words as in the test
COIN, COIN2 = r"bitcoin|ethereum|solana|\bxrp\b|dogecoin|\bbtc\b|\beth\b", r"price|reach|dip|hit|above|below|between|\$"
WORDS = r"\b(?:by|before)\b (?:the )?(?:end of|early|mid|late|january|february|march|april|may|june|july|august|september|october|november|december|jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec|q[1-4]|20\d\d|\d{1,2}/\d|\w+ (?:\d{1,2}|20\d\d)\b)"


def fits(m, now):
    q = m["question"].lower()
    has = lambda r: live.re.search(r, q) is not None
    if m["neg"] or not has(WORDS) or has(MATCH) or (has(COIN) and has(COIN2)):
        return False
    return live.fits(m, now, LOW, HIGH)


def run(now, markets):
    """One hourly round: new prices and answers for open bets, then new bets. Returns a sentence for the page."""
    db = live.database(live.DB.with_name("deadline.db"))
    try:
        live.refresh(db, now)
        have = {r[0] for r in db.execute("select m from bets")}
        found = [m for m in markets if m["m"] not in have and fits(m, now)]
        bk = live.books([m["token"] for m in found])
        for m in found:
            b = live.buy(bk.get(m["token"], ([], [])), LOW, HIGH)
            if b:
                db.execute("insert or ignore into bets(m,question,event_id,event,token,grp,bought,ends,price,spent,shares,bid0,ask0,bid,ask,seen) values(" + ",".join("?" * 16) + ")",
                           (m["m"], m["question"], m["event_id"], m["event"], m["token"], "new" if m["c0"] >= live.NEW_FROM else "existing", now, m["e0"], b[0], b[1], b[2], b[3], b[4], b[3], b[4], now))
        db.commit()
        return report(db, now)
    finally:
        db.close()


def report(db, now):
    b = live.score(db)
    if not len(b):
        return "Deadline bot: no bets yet."
    x = b.assign(bought=live.pd.to_datetime(b.bought, unit="s").dt.strftime("%Y-%m-%d %H:%M UTC"), ends=live.pd.to_datetime(b.ends, unit="s").dt.strftime("%Y-%m-%d"))
    live.save(live.HERE / "deadline-bets.csv", "\ufeff" + x[["bought", "question", "grp", "price", "spent", "bid", "ask", "move", "if_sold", "status", "profit", "ends", "m"]].round(4).to_csv(index=False, lineterminator="\n"))
    f, wait = b[(b.answer >= 0) & (b.ends <= now)], b[(b.answer >= 0) & (b.ends > now)]         # early answers lean towards "Yes"; see the plan
    return (f"Deadline bot (separate count): {len(b)} bets, ${b.spent.sum():,.0f}. Date passed: {(f.status == 'right').sum()} right, {(f.status == 'wrong').sum()} wrong, profit ${f.profit.sum():+,.0f}. "
            f"Answered before their date, not counted yet: {(wait.status == 'right').sum()} right, {(wait.status == 'wrong').sum()} wrong. "
            f"Average price move our way: {live.drift(b)}. Verdict after 300 bets whose date has passed.")
