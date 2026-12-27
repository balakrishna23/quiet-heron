"""The answer book and the weekly learning step. Dummy bets only. Called by ../slow-market-test/weekly.py.

Every week:
  1. bring the lesson book up to date with new prices and new results
  2. mark every dummy bet: right, wrong or waiting (and note it if a result is later corrected)
  3. learn again from all known answers and save the new model with its date
  4. a saved model only judges bets that come AFTER it was made, so it can never be marked on answers it has seen"""
import json, time, pathlib, numpy as np, pandas as pd, pyarrow.dataset as ds, learn, slow
from money import fill

WARM = pd.Timestamp("2026-11-04", tz="UTC"); OFFICIAL = pd.Timestamp("2026-12-24", tz="UTC")
KEY = ["bot", "m"]
COLS = ["bot", "group", "m", "question", "bought", "ends", "price", "chance", "model", "spent", "answer", "mark", "profit",
        "first_recorded", "answered_on", "times_corrected"]


def result(m):
    """1 = "Yes" happened, 0 = "No" happened, .5 = split, -1 = waiting."""
    def one(v):
        try:
            a = [float(y) for y in v.strip("[]").replace("'", "").replace('"', "").split(",")]
        except ValueError:
            return -1
        return .5 if a == [.5, .5] else 1 if a[0] >= .99 else 0 if a[0] <= .01 and len(a) == 2 and a[1] >= .99 else -1
    table = {v: one(v) for v in m.outcome_prices.unique()}
    return np.where(m.closed == 1, m.outcome_prices.map(table).astype(float), -1.)


def update_lessons(path, folders):
    """Add new market-days, then refresh every result from the newest public data."""
    d = pd.read_parquet(path)
    new = []
    for f in folders:
        if not any((f / "daily").glob("*.parquet")):
            continue
        slow.H = f
        x = slow.load()
        x = x[(x.type == "one of several") & ~x.t1 & x.px2.between(.10, .90)]
        if not len(x):
            continue
        mk = pd.read_parquet(f / "mk.parquet", columns=["m", "question", "event_id", "c0"])
        last = ds.dataset(f / "daily").to_table(columns=["m", "ts"]).group_by("m").aggregate([("ts", "max")]).to_pandas().set_index("m").ts_max
        x["known"] = np.maximum(x.e0, x.m.map(last)) + 3 * 86400
        x["n"] = learn.answers_so_far(x, mk)
        x = x.merge(learn.add_topics(mk[mk.m.isin(x.m)][["m", "question"]].copy()).drop(columns="question"), on="m")
        x["res_no"] = np.nan
        new.append(x[d.columns])
    if new:
        n = pd.concat(new)
        seen = d.groupby("m").known.max()
        d = pd.concat([d, n]).drop_duplicates(["m", "ts"], keep="first")
        latest = n.groupby("m").known.max()
        d["known"] = np.maximum(d.known, d.m.map(latest).fillna(0)).astype("int64")
    mk = pd.read_parquet(folders[0] / "mk.parquet", columns=["m", "closed", "outcome_prices"])
    r = pd.Series(result(mk), index=mk.m)
    d["res"] = d.m.map(r).fillna(d.res)
    d["res_no"] = np.where(d.res < 0, np.nan, 1 - d.res)
    d["roi"] = np.where(d.res < 0, np.nan, d.res_no / d.px2 - 1 - learn.FEE * (1 - d.px2))
    d = d.sort_values("ts", kind="stable").reset_index(drop=True)
    tmp = path.with_suffix(".tmp")
    d.to_parquet(tmp, index=False)
    tmp.replace(path)
    return d


def train(d, asof):
    past = learn.lesson_rows(d[(d.known < asof) & d.res_no.notna()])
    return learn.fit_simple(past), len(past)


def warmup_models(d):
    """Models for the warm-up, each taught only with answers known when it starts."""
    out = []
    for start in (WARM, pd.Timestamp("2026-12-01", tz="UTC")):
        b, n = train(d, start.timestamp())
        out.append(dict(name=f"warm-up {start.date()}", made=start.timestamp(), lessons=n, b=b.tolist()))
    return out


def learner_bets(d, models, created_from, created_to):
    """Our rule, minus bets the model expects to lose. Each day is judged by the newest model that existed before it."""
    x = d[(d.band == 3) & (d["lt"] == 2) & (d.c0 >= created_from) & (d.c0 < created_to)].copy()
    x["chance"], x["model"] = np.nan, ""
    for md in sorted(models, key=lambda z: z["made"]):
        k = x.ts >= md["made"]
        if k.any():
            x.loc[k, "chance"], x.loc[k, "model"] = learn.chance_simple(np.array(md["b"]), x[k]), md["name"]
    judged = x[x.chance.notna()]
    return judged[learn.expected(judged.chance, judged.px2) > 0].drop_duplicates("m")


def merge_book(old, new, today):
    """Never change what was bet. Only the amount filled, the answer, the mark and the profit may be updated."""
    new = new.drop_duplicates(KEY).set_index(KEY)
    if old is None or not len(old):
        new["first_recorded"], new["times_corrected"] = today, 0
        new["answered_on"] = np.where(new.answer == "waiting", "", today)
        return new.reset_index()[COLS]
    book = old.set_index(KEY)
    book["answered_on"] = book.answered_on.fillna("").astype(object)
    for k, r in new.iterrows():
        if k not in book.index:
            for c in COLS[2:]:
                if c in new.columns and c != "m":
                    book.loc[k, c] = r[c]
            book.loc[k, "group"] = r["group"]
            book.loc[k, "first_recorded"], book.loc[k, "times_corrected"] = today, 0
            book.loc[k, "answered_on"] = "" if r.answer == "waiting" else today
            continue
        was = book.at[k, "answer"]
        if was != r.answer:
            if was != "waiting":
                book.loc[k, "times_corrected"] += 1
            book.loc[k, "answered_on"] = "" if r.answer == "waiting" else today
        for c in ("spent", "answer", "mark"):
            book.loc[k, c] = r[c]
        roi = {"No": 1., "Yes": 0., "split": .5}.get(r.answer)
        p = book.at[k, "price"]
        book.loc[k, "profit"] = 0. if roi is None else round(r.spent * (roi / p - 1 - learn.FEE * (1 - p)), 2)
    return book.reset_index()[COLS]


def rows(bot, group, x, spent, question):
    a = np.select([x.res == 0, x.res == 1, x.res == .5], ["No", "Yes", "split"], "waiting")
    p = x.px2.to_numpy()
    roi = np.select([a == "No", a == "Yes", a == "split"], [1 / p - 1, -1., .5 / p - 1], 0.) - np.where(a == "waiting", 0, learn.FEE * (1 - p))
    day = lambda s: pd.to_datetime(s, unit="s").dt.strftime("%Y-%m-%d")
    return pd.DataFrame(dict(bot=bot, group=group, m=x.m.to_numpy(), question=x.m.map(question).to_numpy(), bought=day(x.ts).to_numpy(),
                             ends=day(x.e0).to_numpy(), price=p.round(4), chance=np.round(x.chance.to_numpy(), 4) if "chance" in x else np.nan,
                             model=x.model.to_numpy() if "model" in x else "", spent=np.round(spent, 2), answer=a,
                             mark=np.where(a == "waiting", "waiting", np.where(spent * roi > 0, "right", "wrong")), profit=np.round(spent * roi, 2)))


def table(book, group):
    out = ["| | Our rule | Our rule + learning |", "|---|---|---|"]
    c = {b: book[(book.bot == b) & (book.group == group)] for b in ("rule", "learner")}
    f = {b: x[x.answer != "waiting"] for b, x in c.items()}
    out += ["| Dummy bets | " + " | ".join(str(len(c[b])) for b in c) + " |",
            "| Marked right / wrong | " + " | ".join(f"{(f[b].mark == 'right').sum()} / {(f[b].mark == 'wrong').sum()}" for b in c) + " |",
            "| Still waiting | " + " | ".join(str((c[b].answer == 'waiting').sum()) for b in c) + " |",
            "| Profit on marked bets | " + " | ".join(f"${f[b].profit.sum():+,.0f} on ${f[b].spent.sum():,.0f}" for b in c) + " |"]
    return out


def run(data, folders, out):
    """folders: {'warm-up': path, 'official': path} for the newest public data."""
    school = data.parent
    d = update_lessons(school / "lessons.parquet", list(folders.values()))
    now, today = time.time(), time.strftime("%Y-%m-%d")
    end = int(d.ts.max())
    mfile = out / "models.json"
    saved = json.loads(mfile.read_text()) if mfile.exists() else dict(warmup=warmup_models(d), live=[])
    new = []
    for g, (a, b, models) in {"warm-up": (WARM, OFFICIAL, saved["warmup"]), "official": (OFFICIAL, pd.Timestamp("2100-01-01", tz="UTC"), saved["live"])}.items():
        a, b = a.timestamp(), b.timestamp()
        sizes = [pd.read_parquet(p) for p in (folders[g] / "size").glob("*.parquet")]
        if not sizes:
            continue
        x = pd.concat(sizes)
        q = pd.read_parquet(folders[g] / "mk.parquet", columns=["m", "question"]).set_index("m").question
        ours = d[(d.band == 3) & (d["lt"] == 2) & (d.c0 >= a) & (d.c0 < b)].drop_duplicates("m")
        for bot, bets in (("rule", ours), ("learner", learner_bets(d, models, a, b))):
            if len(bets):
                new.append(rows(bot, g, bets, fill(bets, x, 100), q))
    bfile = out / "answer-book.csv"
    book = pd.read_csv(bfile, dtype={"model": object, "answered_on": object}) if bfile.exists() else None
    if new:
        book = merge_book(book, pd.concat(new, ignore_index=True), today)
        tmp = bfile.with_suffix(".tmp")
        book.sort_values(["bot", "group", "bought", "m"]).to_csv(tmp, index=False, encoding="utf-8-sig")
        tmp.replace(bfile)
    beta, lessons = train(d, end)
    if not saved["live"] or saved["live"][-1]["lessons"] != lessons:
        saved["live"].append(dict(name=time.strftime("live %Y-%m-%d %H:%M", time.localtime(now)), made=now, lessons=lessons, b=beta.tolist()))
    tmp = mfile.with_suffix(".tmp")
    tmp.write_text(json.dumps(saved, indent=1))
    tmp.replace(mfile)                                         # the live bot may be reading it
    text = ["## Learning", "", f"The learner has studied {lessons:,} answered lessons. Newest model: {saved['live'][-1]['name']}. "
            "It only judges bets placed after it was made.", ""]
    for g in ("official", "warm-up"):
        has = book is not None and (book.group == g).any()
        text += [f"**{g.capitalize()}**", ""] + (table(book, g) if has else ["No bets yet."]) + [""]
    if book is not None and book.times_corrected.sum():
        text += [f"Results corrected after first being marked: {int(book.times_corrected.sum())}.", ""]
    return text
