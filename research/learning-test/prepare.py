"""Build the lesson book from the slow-market study's files. Args: study folder, output file."""
import sys, pathlib, numpy as np, pandas as pd, pyarrow.dataset as ds, learn
S = pathlib.Path(sys.argv[1])
m = pd.read_parquet(S / "mk.parquet", columns=["m", "question", "event_id", "c0", "neg_risk"])
d = pd.read_parquet(S / "all.parquet", columns=["m", "ts", "t1", "px2", "res", "type", "event_id", "c0", "e0", "age", "left", "roi", "band", "lt"],
                    filters=[("t1", "==", False), ("type", "==", "one of several")])
d = d[d.px2.between(.10, .90)].drop(columns=["t1", "type"])
last = ds.dataset(S / "daily").to_table(columns=["m", "ts"]).group_by("m").aggregate([("ts", "max")]).to_pandas().set_index("m").ts_max
d["known"] = np.maximum(d.e0, d.m.map(last)) + 3 * 86400
d["n"] = learn.answers_so_far(d, m)
q = learn.add_topics(m[m.m.isin(d.m)][["m", "question"]].copy()).drop(columns="question")
d = d.merge(q, on="m")
d["week"] = d.e0 // 604800
d["res_no"] = np.where(d.res < 0, np.nan, 1 - d.res)
d.sort_values("ts", kind="stable").to_parquet(sys.argv[2], index=False)
print(f"market-days {len(d):,}, markets {d.m.nunique():,}, events {d.event_id.nunique():,}")
