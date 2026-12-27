"""Download market names, end times and results (about 100 MB)."""
import pathlib
import fsspec,numpy as np,pandas as pd,pyarrow.parquet as pq
U="https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data/resolve/v2026-12-24/2026-12-24/markets.parquet"
H=pathlib.Path(__file__).parent; (H/"copies").mkdir(exist_ok=True)
t=pq.ParquetFile(fsspec.open(U,block_size=2**22).open(),pre_buffer=True).read(columns=["id","question","slug","closed","outcome_prices","created_at","end_date","neg_risk"])
pq.write_table(t,H/"markets.parquet")
m=t.select(["id","end_date"]).to_pandas(); i=m.id.astype("int64").to_numpy(); x=np.zeros(i.max()+1,dtype="int64")
x[i]=m.end_date.astype("datetime64[s, UTC]").astype("int64").to_numpy(); np.save(H/"end.npy",x)
