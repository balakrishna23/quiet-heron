"""Perfectly fair made-up prices: any 'profit' here is a fault in the method, not an edge."""
import numpy as np
from scipy.special import ndtr
rng=np.random.default_rng(0); n,T=60000,200; w=np.cumsum(rng.normal(0,1,(n,T)),1); t=np.arange(1,T+1); p=ndtr(w[:,:-1]/np.sqrt(T-t[:-1])); won=(w[:,-1]>0)[:,None]
for a,b in((.05,.2),(.2,.4),(.4,.6),(.6,.8),(.8,.95)):
    k=(p>=a)&(p<b); roi=np.where(k,won/p-1,0); c=k.sum(1); h=c>0; f=k[h].argmax(1); r=roi[h]
    print(f"{round(100*a)}-{round(100*b)}c: average of all bets per market {100*(r.sum(1)/c[h]).mean():+.1f}% | first bet per market {100*r[np.arange(h.sum()),f].mean():+.1f}% +/- {196*r[np.arange(h.sum()),f].std()/np.sqrt(h.sum()):.1f} | every bet equal {100*roi.sum()/c.sum():+.1f}%")
