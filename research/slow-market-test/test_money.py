import numpy as np,pandas as pd
from money import fill
def test_only_real_later_money_at_our_price_counts():
    c=pd.DataFrame({"m":[1,2],"ts":[1000,1000],"px2":[.5,.5]}); x=pd.DataFrame({"m":[1]*5,"ts":[1030,1100,1200,1300,1000+4*86400],"px":[.5,.5,.51,.4,.5],"usd":[1000.,100.,1000.,60.,1000.]})
    assert fill(c,x,100).tolist()==[40.,0.]; assert fill(c,x,20).tolist()==[20.,0.]
