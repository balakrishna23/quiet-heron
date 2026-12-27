"""Weekly run of the practice tracker. Dummy bets only: public data, no wallet, no orders, no contact with Polymarket.

Two groups, fixed on 27 December 2026 before either was looked at:
  official  markets created since 24 December 2026. Only this group counts for the verdict.
  warm-up   markets created 4 November - 23 December 2026. No earlier test used them. For information only.

The betting rule lives in forward.py and is not changed here. Reports go to tracker/, downloads to
%LOCALAPPDATA%/polymarket-tracker (outside OneDrive)."""
import contextlib, datetime as dt, io, os, pathlib, shutil, sys, traceback
import pandas as pd
import forward, slow
sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "learning-test"))
import answers

OUT = pathlib.Path(__file__).parent / "tracker"
DATA = pathlib.Path(os.environ["LOCALAPPDATA"]) / "polymarket-tracker" / "data"
GROUPS = {"warm-up": ("2026-11-04", "2026-12-24"), "official": ("2026-12-24", None)}


def last_prices(folder, bets):
    """Latest price anyone paid for "No" in each market we hold."""
    parts = []
    for p in (folder / "size").glob("*.parquet"):
        t = pd.read_parquet(p, columns=["m", "ts", "px"])
        parts.append(t[t.m.isin(bets.m)])
    t = pd.concat(parts).sort_values("ts", kind="stable")
    return t.groupby("m").px.last()


def summarise(bets, prices):
    """Dollar totals. Open bets are valued at the last price paid, after the entry fee."""
    b = bets.copy()
    b["last"] = b.m.map(prices)
    b["fee"] = b.spent * .05 * (1 - b.price)
    b["paper"] = b.spent * b["last"] / b.price - b.spent - b.fee
    done, live = b[b.status == "finished"], b[b.status == "open"]
    return b, dict(signals=len(b), typical=b.spent.median(), finished=len(done), won=int((done.profit > 0).sum()),
                   spent_done=done.spent.sum(), profit_done=done.profit.sum(),
                   open=len(live), spent_open=live.spent.sum(), paper_open=live.paper.sum())


def run_group(name, tag):
    start, created_before = GROUPS[name]
    folder = DATA / f"{start}_{tag}"
    text = io.StringIO()
    sys.argv = ["forward.py", "--start", start]
    with contextlib.redirect_stdout(text):
        forward.main()
    log = text.getvalue()
    f = folder / "bets.csv"
    if not f.exists():
        return log, None
    bets = pd.read_csv(f)
    if created_before:
        m = pd.read_parquet(folder / "mk.parquet", columns=["m", "c0"])
        bets = bets[bets.m.isin(m.m[m.c0 < slow.ts(created_before)])]
    b, s = summarise(bets, last_prices(folder, bets))
    b.round(4).to_csv(OUT / f"bets-{name}.csv", index=False)
    return log, s


def section(name, log, s):
    if s is None:
        return [f"## {name.capitalize()}", "", "No bets yet: the public data has no signals for these markets so far.", ""]
    out = [f"## {name.capitalize()}", "", "| | |", "|---|---|",
           f"| Dummy bets | {s['signals']}, typically ${s['typical']:,.0f} each (up to $100, limited by what was for sale) |",
           f"| Finished | {s['finished']} ({s['won']} won) |",
           f"| Money in finished bets | ${s['spent_done']:,.0f} |",
           f"| Profit on finished bets | ${s['profit_done']:+,.0f} |",
           f"| Still open | {s['open']} |",
           f"| Money in open bets | ${s['spent_open']:,.0f} |",
           f"| Open bets at the last price seen | ${s['paper_open']:+,.0f} (a guess, not a result) |", ""]
    verdict = [x for x in log.splitlines() if x.startswith(("Verdict", "finished bets"))]
    if name == "official":
        out += verdict + [""]
    else:
        out += ["For information only. It does not count for the verdict. Bets that finish early are not typical, so this will move.", ""]
    return out


def main():
    OUT.mkdir(exist_ok=True)
    DATA.mkdir(parents=True, exist_ok=True)
    forward.HOME = DATA
    now = dt.datetime.now().strftime("%d %B %Y, %H:%M")
    tag, base = forward.newest()
    forward.newest = lambda: (tag, base)          # both groups use the same data version
    lines, log_all = ["# Practice tracker report", "", f"Run on {now}. Public data version {tag}, up to about {base.rstrip('/').split('/')[-1]}.",
                      "Dummy bets only. No real money.", ""], []
    for name in ("official", "warm-up"):
        folder = DATA / f"{GROUPS[name][0]}_{tag}"
        for attempt in (1, 2):
            try:
                log, s = run_group(name, tag)
                break
            except Exception:
                if attempt == 2:
                    raise
                shutil.rmtree(folder, ignore_errors=True)      # a half-written download; start this group again
        log_all.append(f"[{name}]\n{log}")
        lines += section(name, log, s)
    lines += answers.run(DATA, {n: DATA / f"{g[0]}_{tag}" for n, g in GROUPS.items()}, OUT)
    (OUT / "report.md").write_text("\n".join(lines), encoding="utf-8")
    keep = {f"{g[0]}_{tag}" for g in GROUPS.values()}
    for p in DATA.iterdir():                                   # only this tracker's own downloads live here
        if p.is_dir() and p.name not in keep:
            shutil.rmtree(p, ignore_errors=True)
    return f"{now}: OK, data {tag}\n" + "\n".join(log_all)


if __name__ == "__main__":
    try:
        message = main()
        code = 0
    except Exception:
        message, code = f"{dt.datetime.now():%d %B %Y, %H:%M}: FAILED\n{traceback.format_exc()}", 1
    OUT.mkdir(exist_ok=True)
    with open(OUT / "log.txt", "a", encoding="utf-8") as f:
        f.write(message + "\n")
    if sys.stdout:
        print(message)
    sys.exit(code)
