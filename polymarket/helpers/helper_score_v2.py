#!/usr/bin/env python3
"""
SCORING v2: All candles predict 15m outcome (since we trade 15m binaries)
Also test 5m candles → 15m outcome, and per-asset breakdowns
"""
import requests, time, math
from collections import defaultdict

SYMBOLS = ["BTCUSDT","ETHUSDT","SOLUSDT"]
DAYS = 7

def fetch_1m(sym, days=12):
    url = "https://api.binance.com/api/v3/klines"
    end = int(time.time()*1000); start = end - days*86400000
    out = []; cur = start
    while cur < end:
        d = requests.get(url,params={"symbol":sym,"interval":"1m",
            "startTime":cur,"endTime":end,"limit":1000},timeout=10).json()
        if not d: break
        for k in d: out.append((k[0],float(k[1]),float(k[2]),float(k[3]),float(k[4]),float(k[5])))
        cur = d[-1][0]+1
        if len(d)<1000: break
        time.sleep(0.05)
    return out

def agg(bars, tf):
    if tf == 1: return bars
    ms = tf*60000; grp = defaultdict(list)
    for b in bars: grp[(b[0]//ms)*ms].append(b)
    return [(k,g[0][1],max(x[2] for x in g),min(x[3] for x in g),g[-1][4],sum(x[5] for x in g))
            for k,g in sorted(grp.items()) if len(g)>=max(1,tf//2)]

def sma(v,n): return sum(v[-n:])/n if len(v)>=n else None

def rsi(closes, n=14):
    if len(closes)<n+1: return 50
    g=[]; l=[]
    for i in range(len(closes)-n, len(closes)):
        d=closes[i]-closes[i-1]; g.append(max(d,0)); l.append(max(-d,0))
    ag=sum(g)/n; al=sum(l)/n
    return 100 - 100/(1+ag/al) if al>0 else 100

def score_bar(bars, i, htf_bars, htf_i, all_closes):
    if i < 25 or htf_i < 22: return 0
    ts,o,h,l,c,vol = bars[i]
    _,po,ph,pl,pc,pv = bars[i-1]
    body = c-o; ab=abs(body); full=h-l
    d = 1 if body > 0 else (-1 if body < 0 else 0)
    if d == 0: return 0
    score = 0

    # F1: Candlestick
    if full > 0:
        if ab/full >= 0.85: score += d
        elif ab/full >= 0.70: score += d*0.5
        lo_w=min(o,c)-l; up_w=h-max(o,c)
        if lo_w>0.6*full and ab<0.25*full: score += 1
        if up_w>0.6*full and ab<0.25*full: score -= 1

    # F2: Engulfing
    if pc<po and c>o and o<=pc and c>=po: score += 1
    if pc>po and c<o and o>=pc and c<=po: score -= 1

    # F3: Streak reversal
    if i >= 5:
        if all(bars[i-1-j][4]>bars[i-1-j][1] for j in range(4)) and body<0: score -= 1.5
        if all(bars[i-1-j][4]<bars[i-1-j][1] for j in range(4)) and body>0: score += 1.5
        if all(bars[i-1-j][4]>bars[i-1-j][1] for j in range(3)) and body<0: score -= 0.5
        if all(bars[i-1-j][4]<bars[i-1-j][1] for j in range(3)) and body>0: score += 0.5

    # F4: Volume
    if i >= 20:
        avg_v = sum(bars[j][5] for j in range(i-20,i))/20
        if avg_v > 0:
            vr = vol/avg_v
            if vr >= 2.5: score += d
            elif vr >= 1.8: score += d*0.5

    # F5: RSI
    r = rsi(all_closes[:i+1], 14)
    if r <= 25: score += 1
    elif r <= 35: score += 0.5
    elif r >= 75: score -= 1
    elif r >= 65: score -= 0.5

    # F6: HTF trend
    if htf_i >= 22:
        hc = [htf_bars[j][4] for j in range(htf_i-21, htf_i+1)]
        s21 = sum(hc)/len(hc)
        s21p = sum(hc[:-1])/21
        if hc[-1]>s21 and s21>s21p: score += 0.5
        elif hc[-1]<s21 and s21<s21p: score -= 0.5

    # F7: Bollinger
    if i >= 20:
        s20 = all_closes[i-19:i+1]
        m = sum(s20)/20; sd = (sum((x-m)**2 for x in s20)/20)**0.5
        if sd > 0:
            if c <= m-1.8*sd and d>0: score += 1
            if c >= m+1.8*sd and d<0: score -= 1

    # F8: Big bar
    if i >= 10:
        avg_r = sum(bars[j][2]-bars[j][3] for j in range(i-10,i))/10
        if avg_r > 0 and full >= 1.5*avg_r: score += d*0.5

    return score

def run():
    t0 = time.time()
    cutoff = int((time.time()-DAYS*86400)*1000)
    thresholds = [2.0, 2.5, 3.0, 3.5, 4.0, 4.5, 5.0]

    # results[scan_tf][outcome_min][thresh][asset] = [n, w]
    R = defaultdict(lambda: defaultdict(lambda: defaultdict(
        lambda: defaultdict(lambda: [0,0]))))

    for sym in SYMBOLS:
        label = sym.replace("USDT","")
        print(f"Fetching {sym}...", flush=True)
        raw = fetch_1m(sym, DAYS+5)
        print(f"  {len(raw)} 1m bars", flush=True)
        px = {b[0]:b[4] for b in raw}

        for scan_tf in [3, 5, 10, 15]:
            bars = agg(raw, scan_tf)
            n = len(bars)
            htf_tf = max(scan_tf*3, 15)
            htf_bars = agg(raw, htf_tf)
            htf_ms = htf_tf*60000
            htf_ts = [b[0] for b in htf_bars]
            all_closes = [b[4] for b in bars]

            for i in range(25, n):
                ts = bars[i][0]
                if ts < cutoff: continue

                # HTF index
                htf_i = None
                lo2,hi2 = 0, len(htf_ts)-1
                while lo2 <= hi2:
                    mid=(lo2+hi2)//2
                    if htf_ts[mid]<=ts: htf_i=mid; lo2=mid+1
                    else: hi2=mid-1
                if htf_i is None: continue

                sc = score_bar(bars, i, htf_bars, htf_i, all_closes)
                asc = abs(sc)

                # Test BOTH 5m and 15m outcomes
                for om in [5, 15]:
                    target = ts + om*60000
                    ep = px.get(target)
                    if ep is None:
                        for dt in [60000,-60000]:
                            ep = px.get(target+dt)
                            if ep: break
                    if ep is None: continue

                    price = bars[i][4]
                    win = (sc>0 and ep>price) or (sc<0 and ep<price)

                    for thresh in thresholds:
                        if asc >= thresh:
                            R[scan_tf][om][thresh][label][0] += 1
                            if win: R[scan_tf][om][thresh][label][1] += 1
                            R[scan_tf][om][thresh]["ALL"][0] += 1
                            if win: R[scan_tf][om][thresh]["ALL"][1] += 1

            print(f"  {sym} {scan_tf}m done", flush=True)

    # ── Print per-asset detail for each scan_tf → outcome combo ──
    print(f"\n{'='*80}")
    print(f"  SCORING v2 — Per-Asset Breakdown | Last {DAYS} Days")
    print(f"  Target: ~50 signals/day combined across BTC+ETH+SOL, 70%+ win rate")
    print(f"{'='*80}")

    for scan_tf in [3, 5, 10, 15]:
        for om in [5, 15]:
            print(f"\n  ── Scan: {scan_tf}m candles → Trade: {om}m binary ──")
            print(f"  {'Thresh':>7} │ {'ALL':^16} │ {'BTC':^16} │ {'ETH':^16} │ {'SOL':^16}")
            print(f"  {'':>7} │ {'Sigs  /Day  Win%':^16} │ {'Sigs  /Day  Win%':^16} │ {'Sigs  /Day  Win%':^16} │ {'Sigs  /Day  Win%':^16}")
            print(f"  {'─'*7}─┼─{'─'*16}─┼─{'─'*16}─┼─{'─'*16}─┼─{'─'*16}")
            for thresh in thresholds:
                parts = []
                for asset in ["ALL","BTC","ETH","SOL"]:
                    n,w = R[scan_tf][om][thresh][asset]
                    wr = w/n*100 if n>0 else 0
                    pd = n/DAYS
                    flag = "★" if wr>=70 and n>=10 else (" " if wr>=65 else " ")
                    parts.append(f"{n:>4} {pd:>4.0f} {wr:>5.1f}%{flag}")
                print(f"  ≥{thresh:>4.1f} │ {parts[0]} │ {parts[1]} │ {parts[2]} │ {parts[3]}")

    # ── Best combos summary ──
    print(f"\n{'='*80}")
    print(f"  TOP COMBOS: 65%+ win rate with 5+ signals")
    print(f"{'='*80}")
    rows = []
    for scan_tf in [3,5,10,15]:
        for om in [5,15]:
            for thresh in thresholds:
                for asset in ["ALL","BTC","ETH","SOL"]:
                    n,w = R[scan_tf][om][thresh][asset]
                    if n >= 5:
                        wr = w/n*100
                        if wr >= 65:
                            rows.append((wr, n, scan_tf, om, thresh, asset))
    rows.sort(key=lambda x: (-x[0], -x[1]))
    print(f"  {'Win%':>6} {'Sigs':>5} {'/Day':>5} {'ScanTF':>6} {'Trade':>5} {'Thresh':>6} {'Asset':<6}")
    print(f"  {'-'*48}")
    for wr, n, stf, om, th, asset in rows[:30]:
        print(f"  {wr:>5.1f}% {n:>5} {n/DAYS:>4.1f}  {stf:>4}m  {om:>3}m  ≥{th:.1f}  {asset}")

    print(f"\n  Scan took {time.time()-t0:.0f}s")

if __name__ == "__main__":
    run()
