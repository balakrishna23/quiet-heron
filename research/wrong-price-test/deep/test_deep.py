import numpy as np
from deep import fills
E=np.zeros(10,"int64"); E[5]=100000
def go(rows,L=.10): x=fills(*[np.array(c) for c in zip(*rows)],E); return x[x.L==L]
b=[(90000,5,.30,True,True)]
def test_touch_strict_and_side():
    assert go(b+[(91000,5,.10,False,True)]).strict.tolist()==[False]; assert sorted(go(b+[(91000,5,.09,False,True)]).strict)==[False,True]
    assert len(go(b+[(91000,5,.09,True,True)]))==0                 # someone BUYING at 9c does not fill our buy offer
    assert len(go(b+[(91000,5,.91,True,False)]))==2                # buying the other outcome at 91c does
def test_window_and_start_price():
    assert len(go(b+[(99900,5,.05,False,True)]))==0; assert len(go(b+[(90005,5,.05,False,True)]))==0
    assert len(go([(90000,5,.10,True,True),(91000,5,.05,False,True)]))==0; assert len(go([(10000,5,.30,True,True)]+[(12000,5,.05,False,True)]))==0
