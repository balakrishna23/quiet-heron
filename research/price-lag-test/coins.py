"""Binance close price for each second, one float32 file per coin. Public data, no account."""
import io,sys,zipfile,time,pathlib,urllib.request,concurrent.futures as cf
import numpy as np,pandas as pd
H=pathlib.Path(__file__).parent; OUT=H/"coins"; OUT.mkdir(exist_ok=True)
T0=int(pd.Timestamp("2026-08-31",tz="UTC").timestamp()); DAYS=[d.strftime("%Y-%m-%d") for d in pd.date_range("2026-08-31","2026-12-23")]
def day(c,d):
    u=f"https://data.binance.vision/data/spot/daily/klines/{c}USDT/1s/{c}USDT-1s-{d}.zip"
    for a in range(3):
        try: z=zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(u,timeout=60).read())); break
        except Exception as e:
            if a==2: return d,None
            time.sleep(2)
    x=pd.read_csv(z.open(z.namelist()[0]),header=None,usecols=[0,4]); t=x[0].to_numpy("int64"); t=t//1_000_000 if t[0]>10**14 else t//1000
    return d,(t-T0,x[4].to_numpy("float64"))
if __name__=="__main__":
    for c in sys.argv[1].split(","):
        if (OUT/f"{c}.npy").exists(): continue
        t0=time.time(); a=np.full(len(DAYS)*86400,np.nan); bad=[]
        with cf.ThreadPoolExecutor(6) as ex:
            for d,r in ex.map(lambda d:day(c,d),DAYS):
                if r is None: bad.append(d)
                else: a[r[0]]=r[1]
        np.save(OUT/f"{c}.npy",a); print(c,"missing days",bad,"empty seconds",round(float(np.isnan(a).mean()),4),"secs",round(time.time()-t0),flush=True)
