import numpy as np,pandas as pd
from slow import stat
def test_no_edge_no_false_alarm_and_event_grouping():
    rng=np.random.default_rng(0); hit=0
    for i in range(200):
        ev=np.repeat(np.arange(100),10); w=np.repeat(rng.random(100)<.5,10)*1.; g=pd.DataFrame({"roi":w/.5-1,"gross":0.,"ev":ev,"week":ev,"left":1.}); a=stat(g,[],1.96).iloc[0]; hit+=abs(a.mu)>a.ci
    assert hit<=22      # ten copies of the same result must count as one
