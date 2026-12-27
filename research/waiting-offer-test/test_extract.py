"""Hand-made trades with known answers."""
import numpy as np
from extract import orders
END=np.zeros(10,"int64"); END[5]=10000; END[6]=10000   # orders at 4 min: T=9760, live from 9770
def go(rows): return orders(*[np.array(c) for c in zip(*rows)],END).query("tau==240").set_index(["m","t1"])
base=[(9750,5,.52,True,True),(9755,5,.50,False,True)]  # ask .52, bid .50
def test_quotes():
    x=go(base); assert np.isclose(x.loc[(5,True),"bid"],.50) and np.isclose(x.loc[(5,True),"ask"],.52)
    assert np.isclose(x.loc[(5,False),"bid"],.48) and np.isclose(x.loc[(5,False),"ask"],.50); assert np.isinf(x.lo_l).all()
def test_fill_from_sale_and_from_buying_the_other_side():
    x=go(base+[(9780,5,.49,False,True)]); assert np.isclose(x.loc[(5,True),"lo_s"],.49) and np.isinf(x.loc[(5,False),"lo_s"])
    x=go(base+[(9780,5,.51,True,False)]); assert np.isclose(x.loc[(5,True),"lo_s"],.49) and np.isinf(x.loc[(5,False),"lo_s"])
    x=go(base+[(9780,5,.55,True,True)]); assert np.isclose(x.loc[(5,False),"lo_s"],.45) and np.isinf(x.loc[(5,True),"lo_s"])
def test_timing_and_other_markets():
    x=go(base+[(9765,5,.40,False,True),(9850,5,.30,False,True),(9895,5,.10,False,True),(9780,6,.01,False,True)])
    r=x.loc[(5,True)]; assert np.isinf(r.lo_s) and np.isclose(r.lo_l,.30); assert 6 not in x.index.get_level_values(0)
def test_stale_quotes_are_skipped(): assert len(go([(9600,5,.52,True,True),(9755,5,.50,False,True)]))==0
from refresh import fills
def rf(rows,**k):
    x=fills(*[np.array(c) for c in zip(*rows)],END); 
    for a,b in {"tau":240,"off":0,"R":5,**k}.items(): x=x[x[a]==b] if len(x) else x
    return x
def test_refresh_fill_strict_and_touch():
    x=rf(base+[(9780,5,.49,False,True)]); assert len(x)==2 and set(x.p)=={.5} and x.t1.all() and set(x.strict)=={True,False}
    x=rf(base+[(9780,5,.50,False,True)]); assert list(x.strict)==[False]
def test_refresh_follows_the_price_down():      # .45 sale at 9770 beats the .50 offer; the next offer is .45, so .44 fills nothing new
    x=rf(base+[(9770,5,.45,False,True),(9790,5,.44,False,True)],strict=True); assert x.p.tolist()==[.5]
def test_refresh_does_not_send_crossing_offers(): # ask drops to .48 before the offer goes live
    assert len(rf(base+[(9756,5,.48,True,True),(9780,5,.47,False,True)],t1=True))==0
def test_refresh_other_outcome_and_window():
    x=rf(base+[(9780,5,.55,True,True)],strict=True); assert x.p.tolist()==[.48] and not x.t1.any()
    assert len(rf(base+[(9890,5,.40,False,True)]))==0      # after half the time left
    assert len(rf(base+[(9761,5,.40,False,True)]))==0      # before the first offer is live
