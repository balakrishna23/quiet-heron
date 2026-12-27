"""Do people who wait with an offer (makers) beat people who take one (takers)?"""
import pathlib
src=(pathlib.Path(__file__).parent/"analyse.py").read_text(); exec(src[:src.index("S0,S1=")].replace("__file__",repr(__file__)))
H1=d.ts<ts("2026-11-01")
def line(nm,z,fee):
    r=z.r.to_numpy() if fee else 0; p=(z.won/z.px-1-r*(1-z.px)).to_numpy("float64"); c=(z.end//3600).to_numpy(); mu=p.mean()
    e=pd.Series(p-mu).groupby(c).sum().to_numpy(); print(f"{nm:46s} bets {len(p):>9,}  {100*mu:+.1f}% +/- {196*np.sqrt((e**2).sum())/len(p):.1f}")
for nm,mask in(("Sep-Oct",H1),("Nov-Dec",~H1)):
    line(nm+" takers, after fee",d[mask&d.tk],True); line(nm+" makers, no fee",d[mask&~d.tk],False)
    line(nm+" makers, crypto only",d[mask&~d.tk&d.cr],False); line(nm+" makers, non-crypto",d[mask&~d.tk&~d.cr],False)
g=d[~d.tk&H1].groupby("w").agg(n=("won","size"),mu=("roi","mean"),sd=("roi","std")); g=g[g.n>=50]; g["t"]=g.mu/(g.sd/np.sqrt(g.n))
for K in(50,200): line(f"best {K} makers of Sep-Oct, in Nov-Dec",d[~d.tk&~H1&d.w.isin(g.sort_values('t').index[-K:])],False)
R=pd.read_csv(H/"results.csv"); R=R[R.rule!="everyone active"]; print("strategies",len(R),"net>0:",(R.net>0).sum(),"net>0 beyond error:",(R.net-R.ci>0).sum(),"clearly losing:",(R.net+R.ci<0).sum(),"both halves>0:",((R.h1>0)&(R.h2>0)).sum())
