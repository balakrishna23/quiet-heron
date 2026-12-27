"""The lag bot. All decisions at second s use coin prices completed by s and trades recorded by s."""
import numpy as np
from scipy.special import ndtr
STALE=10; WAIT=10; LAST=15; THR=(.02,.04,.08)
def fair_up(c,s0,L,look=1800,gap=10):
    """c: coin price per second (c[i] = close of second i, known at i+1); s0: index of the opening second. Returns [market, second]."""
    s=s0[:,None]+np.arange(L)[None]; x=np.log(c); d=np.zeros(len(c)); d[gap:]=(x[gap:]-x[:-gap])**2; cs=np.concatenate([[0],np.cumsum(np.nan_to_num(d))])
    var=(cs[s]-cs[s-look])/look/gap                              # uses seconds s-look .. s-1
    return ndtr((x[s-1]-x[s0-1][:,None])/np.sqrt(np.maximum(var,1e-14)*(L-np.arange(L))[None]))
def grids(mi,r,up,px,n,L):
    """last price paid (nan if older than STALE) at each second, and lowest price paid in each second; per outcome."""
    W=L+30; out={}
    for u in(True,False):
        k=(up==u)&(r>=0)&(r<W); a,b,p=mi[k],r[k],px[k]; last=np.full((n,W),np.nan); last[a,b]=p; low=np.full((n,W),np.inf); np.minimum.at(low,(a,b),p)
        idx=np.where(np.isnan(last),-10**6,np.arange(W)[None]); idx=np.maximum.accumulate(idx,1); age=np.arange(W)[None]-idx
        v=np.take_along_axis(last,np.maximum(idx,0),1); v[age>STALE]=np.nan; out[u]=(v[:,:L],low)
    return out
def trade(F,G,L,rate,D):
    """First fill per market for each threshold and time window: list of (thr, window, market, second, outcome, price, fair)."""
    n=len(F); res=[]; sec=np.arange(L)
    e={}
    for u in(True,False):
        p,low=G[u]; f=F if u else 1-F; w=np.full((n,L),np.inf)
        for j in range(D,D+WAIT+1):
            t=low[:,j:j+L]; w[:,:t.shape[1]]=np.minimum(w[:,:t.shape[1]],t)
        with np.errstate(invalid="ignore"): e[u]=(np.where((p>=.03)&(p<=.97)&(w<=p+1e-6),f-p-rate[:,None]*p*(1-p),-1),p,f)
    for thr in THR:
        for wn,(a,b) in {"whole":(1,L-LAST),"first half":(1,L//2),"second half":(L//2,L-LAST)}.items():
            hit={u:(e[u][0]>=thr)&(sec>=a)&(sec<b)[None] for u in e}; h=hit[True]|hit[False]; i=np.flatnonzero(h.any(1)); s=h[i].argmax(1); u=hit[True][i,s]
            res.append((thr,wn,i,s,u,np.where(u,e[True][1][i,s],e[False][1][i,s]),np.where(u,e[True][2][i,s],e[False][2][i,s])))
    return res
