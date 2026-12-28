"""Looks for "No on every answer" bundles that cannot lose, at prices and amounts really on sale now. Public prices only; no orders.
At most one answer of a several-answer question can win, so n "No" shares pay at least n-1 dollars."""
import collections, concurrent.futures as cf, json, pathlib, sys, time
import pandas as pd
sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "live-test"))
import live


def slim(m):
    e, t = (m.get("events") or [{}])[0], json.loads(m.get("clobTokenIds") or "[]")
    if not m.get("negRisk") or not m.get("acceptingOrders") or len(t) != 2 or json.loads(m.get("outcomes") or "[]") != ["Yes", "No"]:
        return None
    f = m.get("feeSchedule") or {}
    return dict(m=int(m["id"]), q=m["question"], ev=str(m.get("negRiskMarketID") or ""), event=e.get("slug", ""), no=t[1], bid=float(m.get("bestBid") or 0),
                rate=float(f.get("rate") or 0) if m.get("feesEnabled") or f else 0., end=live.when(m.get("endDate")))


def every():
    cuts = [-400, 2, 5, 10, 20, 35, 60, 120, 250, 400, None]
    iso = lambda d: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + d * 86400))

    def part(i):
        out, cur = [], None
        while True:
            p = dict(limit=100, closed="false", end_date_min=iso(cuts[i])) | ({"end_date_max": iso(cuts[i + 1])} if cuts[i + 1] is not None else {}) | ({"after_cursor": cur} if cur else {})
            j = live.ask("GET", live.GAMMA + "/markets/keyset", params=p)
            out += [s for m in j["markets"] if (s := slim(m))]
            cur = j.get("next_cursor")
            if not cur or not j["markets"]:
                return out
    with cf.ThreadPoolExecutor(4) as ex:
        return list({m["m"]: m for part_ in ex.map(part, range(len(cuts) - 1)) for m in part_}.values())


def bundle(asks, rates):
    """asks: for each answer, the "No" offers [(price, shares)] cheapest first. Buys equal shares of every "No" while each extra set still pays.
    Returns (sets, dollars spent, sure profit)."""
    asks, i, sets, cost = [list(a) for a in asks], [0] * len(asks), 0., 0.
    left = [a[0][1] if a else 0 for a in asks]
    while all(i[k] < len(a) for k, a in enumerate(asks)):
        one = sum(asks[k][i[k]][0] + rates[k] * asks[k][i[k]][0] * (1 - asks[k][i[k]][0]) for k in range(len(asks)))
        if one >= len(asks) - 1 - 1e-9:
            break
        n = min(left)
        sets, cost = sets + n, cost + n * one
        for k in range(len(asks)):
            left[k] -= n
            if left[k] <= 1e-9:
                i[k] += 1
                left[k] = asks[k][i[k]][1] if i[k] < len(asks[k]) else 0
    return sets, cost, sets * (len(asks) - 1) - cost


def main():
    t0, ev = time.time(), collections.defaultdict(list)
    for m in every():
        if m["ev"] and m["bid"] > 0:
            ev[m["ev"]].append(m)
    ev = {k: v for k, v in ev.items() if len(v) >= 2}
    total = {k: sum(m["bid"] for m in v) for k, v in ev.items()}
    after = {k: sum(m["bid"] - m["rate"] * m["bid"] * (1 - m["bid"]) for m in v) for k, v in ev.items()}
    s = pd.Series(total)
    print(f"questions {len(s):,}, markets {sum(map(len, ev.values())):,}, read in {time.time() - t0:.0f}s. Yes offers add up to: middle {s.median():.3f}, above $1: {(s > 1).sum()}, above $1 after fees: {sum(v > 1 for v in after.values())}")
    out = []
    for k in sorted(after, key=after.get, reverse=True)[:40]:
        if after[k] <= .995:
            break
        v = ev[k]
        b = live.books([m["no"] for m in v])
        asks = [b.get(m["no"], ([], []))[1] for m in v]
        keep = [j for j, a in enumerate(asks) if a]                 # leaving an answer out is safe: at most one can win
        if len(keep) < 2:
            continue
        sets, cost, win = bundle([asks[j] for j in keep], [v[j]["rate"] for j in keep])
        days = max((max(m["end"] for m in v) - time.time()) / 86400, 1)
        out.append(dict(event=v[0]["event"][:60], answers=len(keep), feed=round(after[k], 3), sets=round(sets, 1), cost=round(cost, 2), profit=round(win, 2), pct=round(100 * win / cost, 2) if cost else 0, days=round(days)))
    print(pd.DataFrame(out).to_string(index=False) if out else "no candidates")


if __name__ == "__main__":
    main()
