import numpy as np
from sim import *
def test_fair_uses_only_the_past():
    rng=np.random.default_rng(0); c=100*np.exp(np.cumsum(rng.normal(0,1e-4,4000))); s0=np.array([3000]); F=fair_up(c,s0,300); assert abs(F[0,0]-.5)<1e-9
    c2=c.copy(); c2[3100:]*=1.05; F2=fair_up(c2,s0,300); assert np.allclose(F[0,:101],F2[0,:101]) and F2[0,101]>.999
def test_fair_is_calibrated():
    rng=np.random.default_rng(1); c=np.exp(np.cumsum(rng.normal(0,1e-4,2_000_000))); s0=np.arange(2000,1_990_000,300); F=fair_up(c,s0,300)[:,200]; w=c[s0+299]>=c[s0-1]
    for a in(.1,.3,.5,.7): k=(F>=a)&(F<a+.2); assert abs(w[k].mean()-F[k].mean())<.03
def g(rows,L=300): m,r,u,p=map(np.array,zip(*rows)); return grids(m,r,u,p,1,L)
def run(rows,F,D=5): return {(a,b):(i,s,u,p) for a,b,i,s,u,p,f in trade(np.full((1,300),F),g(rows),300,np.array([.01]),D)}
def test_needs_a_later_trade_at_our_price():
    assert len(run([(0,50,True,.5)],.7)[(.02,"whole")][0])==0
    i,s,u,p=run([(0,50,True,.5),(0,57,True,.5)],.7)[(.02,"whole")]; assert s[0]==50 and u[0] and p[0]==.5
    assert len(run([(0,50,True,.5),(0,57,True,.6)],.6)[(.02,"whole")][0])==0
    assert len(run([(0,50,True,.5),(0,53,True,.5)],.7,D=14)[(.02,"whole")][0])==0
def test_down_side_and_no_edge():
    i,s,u,p=run([(0,200,False,.4),(0,206,False,.4)],.4)[(.08,"second half")]; assert not u[0] and np.isclose(p[0],.4)
    assert len(run([(0,200,False,.6),(0,206,False,.6)],.4)[(.02,"whole")][0])==0
