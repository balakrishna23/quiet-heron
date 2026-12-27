"""See PLAN.md. Args: lesson book. Learns month by month from answers known by then; bets on the next month."""
import sys, concurrent.futures as cf, numpy as np, pandas as pd, learn
Z = 2.394                                                       # 98.3% two-sided, three learners
MONTHS = pd.date_range("2025-01-01", "2026-10-01", freq="MS", tz="UTC")
FAIR = pd.Timestamp("2026-05-01", tz="UTC").timestamp()
NAMES = {"F": "frozen rule, no learning", "N": 'always "No", 10-90c', "A": "A simple learner", "B": "B trees", "C": "C our rule + learning"}


def month(job):
    path, start = job
    a, b = start.timestamp(), (start + pd.offsets.MonthBegin(1)).timestamp()
    d = pd.read_parquet(path)
    past = learn.lesson_rows(d[(d.known < a) & d.res_no.notna()])
    now = d[(d.ts >= a) & (d.ts < b)].copy()
    beta, trees = learn.fit_simple(past), learn.fit_trees(past)
    now["qA"], now["qB"] = learn.chance_simple(beta, now), learn.chance_trees(trees, now)
    return now, dict(month=start.strftime("%Y-%m"), lessons=len(past), right=past.res_no.mean(), price=past.px2.mean())


def margin(x, e):
    """x: the bets; e: each bet's share of the error in the estimate."""
    e = pd.Series(np.asarray(e))
    return 100 * Z * np.sqrt(max((e.groupby(x[g].to_numpy()).sum()**2).sum() for g in ("event_id", "week")))


def line(x):
    x = x[x.res >= 0]
    if len(x) < 30:
        return 0, 0, len(x), 0
    mu = x.roi.mean()
    return 100 * mu, margin(x, (x.roi - mu) / len(x)), len(x), x.event_id.nunique()


def gap(x, y):
    x, y = x[x.res >= 0], y[y.res >= 0]
    a = pd.concat([x.assign(e=(x.roi - x.roi.mean()) / len(x)), y.assign(e=-(y.roi - y.roi.mean()) / len(y))])
    return 100 * (x.roi.mean() - y.roi.mean()), margin(a, a.e)


if __name__ == "__main__":
    with cf.ProcessPoolExecutor(4) as ex:
        out = list(ex.map(month, [(sys.argv[1], s) for s in MONTHS]))
    print(pd.DataFrame([o[1] for o in out]).iloc[::3].round(3).to_string(index=False))
    d = pd.concat([o[0] for o in out]).sort_values("ts", kind="stable")
    ours = (d.band == 3) & (d["lt"] == 2)
    eA, eB = learn.expected(d.qA, d.px2), learn.expected(d.qB, d.px2)
    pick = {"F": ours, "N": ours | True, "A": eA > learn.BAR, "B": eB > learn.BAR, "C": ours & (eA > 0)}
    bets = {k: d[v].drop_duplicates("m") for k, v in pick.items()}
    print(f"\n{'':28}{'all months':>30}{'Jan 2025-Apr 2026':>30}{'May-Oct 2026 (fair)':>30}")
    for k, x in bets.items():
        cells = [line(x), line(x[x.ts < FAIR]), line(x[x.ts >= FAIR])]
        ok = cells[0][0] > cells[0][1] > 0 and cells[1][0] > 0 and cells[2][0] > 0
        print(f"{NAMES[k]:28}" + "".join(f"{f'{m:+.1f}% +/-{c:.1f} ({n:,})':>30}" for m, c, n, _ in cells) + ("" if k in "FN" else "  makes money: " + ("PASS" if ok else "FAIL")))
    print("\nLearning against the frozen rule, May-October 2026")
    f = bets["F"][bets["F"].ts >= FAIR]
    for k in "ABC":
        g, c = gap(bets[k][bets[k].ts >= FAIR], f)
        print(f"  {NAMES[k]:26} {g:+.1f}% +/-{c:.1f}  learning helps: {'PASS' if g > c else 'FAIL'}")
    print("\nNo answer yet:", {k: f"{(x.res < 0).mean():.1%}" for k, x in bets.items()})
    pd.concat([x.assign(who=k) for k, x in bets.items() if k != "N"])[["who", "m", "ts", "px2", "left", "qA", "qB", "res", "roi", "event_id", "week"]].to_parquet(sys.argv[1].replace("lessons", "replay"), index=False)
