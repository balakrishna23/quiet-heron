"""Every purchase of "Yes" in the rule's markets for 14 days after the signal: the trades that would fill an offer to buy "No".
Args: work folder (holds cand.parquet), processes, a:b:c, seconds."""
import sys, time, pathlib, concurrent.futures as cf, numpy as np, pandas as pd, pyarrow.parquet as pq, pyarrow.compute as pc, fsspec
BASE = "https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/v2026-12-24/2026-12-24/"
COL = ["timestamp", "market_id", "price", "token_amount", "taker_direction", "nonusdc_side"]
_pf = _c = None


def keep(m, ts, price, amount, buy, first, ids, t0):
    i = np.minimum(np.searchsorted(ids, m), len(ids) - 1)
    ok = (ids[i] == m) & (ts >= t0[i] + 60) & (ts <= t0[i] + 14 * 86400) & (buy == first)
    no = np.where(buy, 1 - price, price)          # buying Yes at p, or selling No at 1-p, both hand someone a "No" at this price
    return pd.DataFrame(dict(m=m[ok], ts=ts[ok], no=no[ok], usd=(no * amount)[ok]))


def run(job):
    global _pf, _c
    w, k = job
    o = pathlib.Path(w) / "yes" / f"{k}.parquet"
    if o.exists():
        return 0
    if _c is None:
        _c = pd.read_parquet(pathlib.Path(w) / "cand.parquet").sort_values("m")
    for a in range(4):
        try:
            if _pf is None:
                _pf = pq.ParquetFile(fsspec.open(BASE + "trades.parquet", block_size=2**20).open(), pre_buffer=True)
            t = _pf.read_row_group(k, columns=COL)
            break
        except Exception:
            _pf = None
            if a == 3:
                raise
            time.sleep(3 * (a + 1))
    f = lambda c, v: pc.equal(t[c], v).to_numpy(zero_copy_only=False)
    x = keep(pc.cast(t["market_id"], "int64").to_numpy(), t["timestamp"].to_numpy().astype("int64"), t["price"].to_numpy(), t["token_amount"].to_numpy(),
             f("taker_direction", "BUY"), f("nonusdc_side", "token1"), _c.m.to_numpy(), _c.ts.to_numpy())
    x.to_parquet(o, index=False)
    return len(x)


if __name__ == "__main__":
    w = pathlib.Path(sys.argv[1]); (w / "yes").mkdir(parents=True, exist_ok=True)
    ks, t0, n, done = list(range(*map(int, sys.argv[3].split(":")))), time.time(), 0, 0
    ex = cf.ProcessPoolExecutor(int(sys.argv[2])); fs = [ex.submit(run, (str(w), k)) for k in ks]
    try:
        for f in cf.as_completed(fs, timeout=float(sys.argv[4])):
            n += f.result(); done += 1
    except cf.TimeoutError:
        print("time limit; rerun to resume")
    ex.shutdown(wait=True, cancel_futures=True); print("blocks", done, "/", len(ks), "trades", n, "secs", round(time.time() - t0))
