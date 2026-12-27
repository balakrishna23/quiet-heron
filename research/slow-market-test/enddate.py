"""Was the listed end date changed afterwards? Compare it with the date written in the question, for Yes and No results."""
import pandas as pd,numpy as np,re,slow
m=pd.read_parquet("mk.parquet"); d=slow.load(); r=d.drop_duplicates("m")[["m","res","type"]]
last=pd.concat([pd.read_parquet(p,columns=["m","ts"]) for p in slow.H.joinpath("daily").glob("*.parquet")]).groupby("m").ts.max().rename("last"); x=m.merge(r,on="m").merge(last,on="m"); x=x[(x.type=="single yes/no")&x.res.isin([0,1])].copy()
x["gap"]=(x.e0-x["last"])/86400; print("end date minus last trading day, single yes/no:"); print(x.groupby("res").gap.describe(percentiles=[.1,.25,.5,.75,.9]).round(1).to_string())
q=x.question.str.extract(r"(?:by|before) (January|February|March|April|May|June|July|August|September|October|November|December) (\d{1,2})(?:,? (\d{4}))?\??$"); k=q[0].notna(); y=x[k].copy(); q=q[k]; yr=q[2].fillna(pd.to_datetime(y.c0,unit="s").dt.year.astype(str)); t=pd.to_datetime(q[0]+" "+q[1]+" "+yr,errors="coerce"); t=t.where(t>=pd.to_datetime(y.c0,unit="s").dt.normalize(),t+pd.DateOffset(years=1)); y["off"]=(pd.to_datetime(y.e0,unit="s")-t).dt.total_seconds()/86400
print("\n'by DATE' markets",len(y),"Yes share",round(y.res.mean(),3)); 
for v,g in y.groupby("res"): print("Yes" if v else "No ","listed end 2+ days BEFORE the date in the question:",round((g.off<-1.01).mean(),3),"| within 2 days",round(g.off.between(-1.01,2).mean(),3),"| later",round((g.off>2).mean(),3),"| traded until 3+ days before end",round((g.gap>3).mean(),3))
print("\nYes share by planned length, all single yes/no:"); x["len"]=pd.cut((x.e0-x.c0)/86400,[0,3.5,7,14,30,60,120,400]); print(x.groupby("len",observed=True).res.agg(["size","mean"]).round(3).to_string())
print("\nexamples Yes, listed end before question date"); [print(" ",a,"| listed",pd.to_datetime(b,unit="s").date()) for a,b in y[(y.res==1)&(y.off<-3)][["question","e0"]].head(8).values]
z=m[~m.closed.eq(1)]; z=z[z.m.isin(d.m)]; print("\nstill open markets in data",len(z),"with end date already past",(z.e0<slow.ts("2026-12-23")).sum())
o=d[(d.res<0)].drop_duplicates("m").merge(m[["m","closed","outcome_prices"]],on="m"); print("no-result kinds:",o.groupby(["closed"]).size().to_dict(),o[o.closed==1].outcome_prices.value_counts().head(5).to_dict())
