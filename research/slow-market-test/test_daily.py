import numpy as np
from daily import pick
def go(r): return pick(*[np.array(c) for c in zip(*r)],np.array([7]))
D=86400*20000
def test_first_and_delayed_price():
    x=go([(D+5,7,.30,True,True),(D+30,7,.40,True,True),(D+70,7,.31,True,True),(D+80,8,.9,True,True)]); assert len(x)==1 and x.px[0]==.30 and x.px2[0]==.31 and x.t1[0]
def test_sale_is_a_purchase_of_the_other_outcome():
    x=go([(D+5,7,.30,False,True)]); assert not x.t1[0] and np.isclose(x.px[0],.70) and np.isnan(x.px2[0])
def test_days_are_separate():
    x=go([(D+86390,7,.3,True,True),(D+86401,7,.5,True,True),(D+86500,7,.6,True,True)]); assert x.px.tolist()==[.3,.5] and np.isnan(x.px2[0]) and x.px2[1]==.6
