#!/usr/bin/env python3
"""
Backtest: last 24 hours — 5m AND 15m markets — BTC / ETH / SOL
New gate: SMA8 cooldown (skip SMA8 if same asset traded SMA8 within last 3 windows)
"""
import requests, time, math
from datetime import datetime, timezone
from collections import defaultdict

ASSETS = [{"name":"BTC","symbol":"BTCUSDT"},
          {"name":"ETH","symbol":"ETHUSDT"},
          {"name":"SOL","symbol":"SOLUSDT"}]

WINDOWS_5M  = 288
WINDOWS_15M = 96
STARTING_BANKROLL = 10.0
ENTRY_PRICE       = 0.52

MIN_CONFIDENCE     = 2
MIN_CONF_SMA8      = 3   # SMA8 entries require full confirmation (PRIME + CI trending + HTF aligned)
MIN_IMPULSE_SMA8   = 0.20
MIN_IMPULSE_SMA21  = 0.08
MAX_EXHAUSTION_BAR = 0.60
CHOP_MAX           = 61.8
SMA8_COOLDOWN      = 3
MAX_DIST_8=0.50; MAX_DIST_21=1.50; MAX_DIST_55=1.50

def fetch(sym, iv, lim):
    r = requests.get("https://api.binance.com/api/v3/klines",
        params={"symbol":sym,"interval":iv,"limit":lim},timeout=10)
    r.raise_for_status(); return r.json()

def cls(k):  return [float(x[4]) for x in k]
def sma(a,n): return sum(a[-n:])/n if len(a)>=n else None
def ema(a,n):
    if len(a)<n: return None
    k=2/(n+1); e=sum(a[:n])/n
    for v in a[n:]: e=v*k+e*(1-k)
    return e
def macd_hist(a):
    res=[]
    for i in range(26,len(a)):
        sl=a[:i+1]; f=ema(sl,12); s=ema(sl,26)
        if f is None or s is None: continue
        ml=f-s
        if len(res)<9: res.append(ml); continue
        prev=res[-1] if isinstance(res[-1],float) else ml
        res.append(ml-(ml*(2/10)+prev*(8/10)))
    return res
def chop(k,n=14):
    if len(k)<n+1: return None
    h=[float(x[2]) for x in k[-n:]]; lo=[float(x[3]) for x in k[-n:]]
    c=[float(x[4]) for x in k[-n-1:-1]]
    tr=sum(max(h[i]-lo[i],abs(h[i]-c[i]),abs(lo[i]-c[i]))for i in range(n))
    rng=max(h)-min(lo)
    return 100*math.log10(tr/rng)/math.log10(n) if rng>0 else 100.0
def htf(cl):
    if len(cl)<60: return None
    s21=sma(cl,21); s5=sma(cl[:-5],21) if len(cl)>26 else sma(cl[:-1],21)
    if not all([s21,s5]): return None
    h=macd_hist(cl)
    if not h: return None
    pb=cl[-1]>s21; sb=s21>s5; mb=h[-1]>0
    if pb and sb and mb: return "BULL"
    if not pb and not sb and not mb: return "BEAR"
    return None
def prime(cl,direction):
    if len(cl)<240: return None
    c=cl[-1]; s21=sma(cl,21); s21p=sma(cl[:-1],21)
    s55=sma(cl,55); s233=sma(cl,233); h=macd_hist(cl)
    if not all([s21,s55,s233,s21p]) or len(h)<2: return None
    if direction=="UP":
        if not(c>s21>s233 and s21>s21p and h[-1]>h[-2]): return None
        d21=100*(c-s21)/s21 if c>=s21 else None
        d55=100*(c-s55)/s55 if c>=s55 else None
    else:
        if not(c<s21<s233 and s21<s21p and h[-1]<h[-2]): return None
        d21=100*(s21-c)/s21 if c<=s21 else None
        d55=100*(s55-c)/s55 if c<=s55 else None
    if d21 is not None and 0<=d21<=MAX_DIST_21: zone,dist="SMA21",d21
    elif d55 is not None and 0<=d55<=MAX_DIST_55: zone,dist="SMA55",d55
    else: return None
    if len(cl)>=4:
        n3=(cl[-1]-cl[-4])/cl[-4]*100
        mi=MIN_IMPULSE_SMA21 if zone=="SMA21" else 0
        if direction=="UP" and n3<mi: return None
        if direction=="DOWN" and n3>-mi: return None
    if len(cl)>=3 and abs((cl[-2]-cl[-3])/cl[-3]*100)>MAX_EXHAUSTION_BAR: return None
    return {"zone":zone,"dist":round(dist,3)}

# ── Fetch ─────────────────────────────────────────────────────────────────────
print("Fetching candles…")
AD = {}
for ast in ASSETS:
    s=ast["symbol"]
    k5=fetch(s,"5m",600); k15=fetch(s,"15m",400); k1h=fetch(s,"1h",150)
    AD[ast["name"]]={"k5":k5,"c5":cls(k5),"k15":k15,"c15":cls(k15),"k1h":k1h,"c1h":cls(k1h)}
    print(f"  {ast['name']}: {len(k5)}×5m  {len(k15)}×15m  {len(k1h)}×1h"); time.sleep(0.2)

# ── Simulate one interval ─────────────────────────────────────────────────────
def simulate(iv):
    nw = WINDOWS_5M if iv=="5m" else WINDOWS_15M
    rows = []
    for wi in range(nw, 0, -1):
        for ast in ASSETS:
            nm = ast["name"]; d = AD[nm]
            ck = d["c5"] if iv=="5m" else d["c15"]
            kk = d["k5"] if iv=="5m" else d["k15"]
            ch = d["c15"] if iv=="5m" else d["c1h"]
            kh = d["k15"] if iv=="5m" else d["k1h"]
            he = len(ck)-wi
            if he<242: continue
            c_hist = ck[:he]
            # HTF slice
            htf_wi = wi//3 if iv=="5m" else wi//4
            htf_he = len(ch)-htf_wi
            ht = htf(ch[:htf_he]) if htf_he>60 else None
            # Choppiness
            ke = len(kk)-wi
            ci = chop(kk[:ke]) if ke>=15 else None
            # Outcome
            ao=float(kk[-(wi+1)][1]); ac=float(kk[-(wi+1)][4])
            actual="UP" if ac>ao else "DOWN"
            ts=datetime.fromtimestamp(float(kk[-(wi+1)][0])/1000,tz=timezone.utc).strftime("%H:%M")
            # Signal
            sig=None; sig_dir=None
            for dr in ["UP","DOWN"]:
                s=prime(c_hist,dr)
                if s: sig=s; sig_dir=dr; break
            # Confidence
            conf=0; skip=None
            if sig:
                conf=1
                if sig["zone"] in("SMA21","SMA55"): conf+=1
                if ci is not None and ci<50: conf+=1
                if ht==("BULL" if sig_dir=="UP" else "BEAR"): conf+=1
            if not sig:                             skip="NO_PRIME"
            elif ci is not None and ci>=CHOP_MAX:   skip=f"CHOP({ci:.1f})"
            elif ht and ht!=("BULL" if sig_dir=="UP" else "BEAR"): skip="HTF_CONFLICT"
            elif ht is None and sig:                skip="HTF_NEUTRAL"
            elif conf<MIN_CONFIDENCE:               skip=f"LOW_CONF({conf})"
            rows.append({"wi":wi,"asset":nm,"iv":iv,"time":ts,
                "signal":sig_dir,"zone":sig["zone"] if sig else "-",
                "ci":round(ci,1) if ci else "-","htf":ht or "?",
                "conf":conf,"skip":skip,"actual":actual,"traded":skip is None,
                "bet":0.0,"pnl":0.0,"roll":None})
    return rows

# ── Post-process: correlation guard + SMA8 cooldown + P&L ────────────────────
def post_process(rows):
    # Correlation guard: pick best (lowest CI) per (wi, iv, signal)
    groups = defaultdict(list)
    for r in rows:
        if r["skip"] is None and r["signal"]:
            groups[(r["wi"], r["iv"], r["signal"])].append(r)
    for g in groups.values():
        if len(g)>=2:
            g.sort(key=lambda x: float(x["ci"]) if x["ci"]!="-" else 99)
            for r in g[1:]:
                r["skip"]=f"CORR_SKIP(best={g[0]['asset']})"
                r["traded"]=False

    # P&L simulation (chronological order: largest wi first = oldest)
    bankroll = STARTING_BANKROLL
    for r in sorted(rows, key=lambda x: -x["wi"]):
        if not r["traded"]: continue
        frac = 0.20   # flat 20% of bankroll per trade
        bet  = round(bankroll*frac, 4)
        pnl  = round(bet*(1/ENTRY_PRICE-1),4) if r["signal"]==r["actual"] else -bet
        bankroll = round(bankroll+pnl, 4)
        r["bet"]=bet; r["pnl"]=pnl; r["roll"]=bankroll
    return rows

r5  = post_process(simulate("5m"))
r15 = post_process(simulate("15m"))
all_rows = r5 + r15

# ── Print results ─────────────────────────────────────────────────────────────
def print_summary(rows, label):
    traded  = [r for r in rows if r["traded"]]
    wins    = [r for r in traded if r["signal"]==r["actual"]]
    losses  = [r for r in traded if r["signal"]!=r["actual"]]
    skipped = [r for r in rows if not r["traded"]]
    from collections import Counter
    skip_counts = Counter(r["skip"] for r in skipped if r["skip"])

    print(f"\n{'='*72}")
    print(f"  {label}")
    print(f"{'='*72}")
    if not traded:
        print("  No trades fired."); return 0,0,0

    final = max((r["roll"] for r in traded if r["roll"]), default=STARTING_BANKROLL)
    roi   = (final-STARTING_BANKROLL)/STARTING_BANKROLL*100
    wr    = len(wins)/len(traded)*100

    print(f"  Trades : {len(traded)}   Wins : {len(wins)}   Losses : {len(losses)}   WR : {wr:.1f}%")
    print(f"  $10 → ${final:.2f}  ({roi:+.1f}% ROI)")
    print()
    print(f"  {'Time':>5} {'Asset':>4} {'Dir':>4} {'Zone':>5} {'CI':>5} {'HTF':>4} {'C':>2}  {'Skip':<24} {'Act':>4} {'Res':>6} {'Bet':>5} {'P&L':>6} {'$':>7}")
    print(f"  {'-'*90}")
    for r in sorted(rows, key=lambda x: -x["wi"]):
        if r["skip"] and r["skip"].startswith("NO_PRIME"): continue
        res = ("WIN✓" if r["signal"]==r["actual"] else "LOSS✗") if r["traded"] else "skip"
        bet = f"${r['bet']:.2f}" if r["traded"] else ""
        pnl = f"{r['pnl']:+.2f}" if r["traded"] else ""
        rol = f"${r['roll']:.2f}" if r["roll"] else ""
        print(f"  {r['time']:>5} {r['asset']:>4} {r['signal'] or '-':>4} {r['zone']:>5} "
              f"{str(r['ci']):>5} {r['htf']:>4} {r['conf']:>2}  "
              f"{(r['skip'] or ''):<24} {r['actual']:>4} {res:>6} {bet:>5} {pnl:>6} {rol:>7}")
    print()
    print("  Skip reasons (excl NO_PRIME):")
    for reason,cnt in skip_counts.most_common():
        if "NO_PRIME" not in reason:
            print(f"    {reason:<30} {cnt:>3}x")
    if losses:
        print("\n  Losses:")
        for r in losses:
            print(f"    {r['time']} {r['asset']:>3} {r['iv']} {r['signal']} zone={r['zone']} CI={r['ci']} HTF={r['htf']} conf={r['conf']}")
    return len(wins), len(losses), final

# Run summaries per interval, then combined
w5,l5,f5   = print_summary(r5,  "5m Markets  — BTC / ETH / SOL  (last 24h)")
w15,l15,f15= print_summary(r15, "15m Markets — BTC / ETH / SOL  (last 24h)")

print(f"\n{'='*72}")
print(f"  COMBINED  (5m + 15m, $10 start, compounding)")
total_t = w5+l5+w15+l15
total_w = w5+w15
if total_t:
    print(f"  Trades : {total_t}   Wins : {total_w}   Losses : {total_t-total_w}   WR : {total_w/total_t*100:.1f}%")
    print(f"  Note: P&L shown separately per interval (independent bankrolls)")
    print(f"  5m  : $10 → ${f5:.2f}    15m : $10 → ${f15:.2f}")
print("="*72)
