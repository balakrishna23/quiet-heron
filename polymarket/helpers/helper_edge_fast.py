#!/usr/bin/env python3
"""FAST edge scanner — precomputes everything, no inner-loop searches"""
import requests, time, sys, math
from collections import defaultdict

SYMBOLS = ["BTCUSDT","ETHUSDT","SOLUSDT"]
TFS = [1,2,3,5,10,15,20,30]
OUTCOMES = [5,15]
DAYS = 7

def fetch_1m(sym, days=12):
    url = "https://api.binance.com/api/v3/klines"
    end = int(time.time()*1000); start = end - days*86400000
    out = []; cur = start
    while cur < end:
        d = requests.get(url,params={"symbol":sym,"interval":"1m","startTime":cur,"endTime":end,"limit":1000},timeout=10).json()
        if not d: break
        for k in d: out.append((k[0],float(k[1]),float(k[2]),float(k[3]),float(k[4]),float(k[5])))
        cur = d[-1][0]+1
        if len(d)<1000: break
        time.sleep(0.05)
    return out  # (ts,o,h,l,c,vol)

def agg(bars, tf):
    if tf == 1: return bars
    ms = tf*60000; grp = defaultdict(list)
    for b in bars: grp[(b[0]//ms)*ms].append(b)
    return [(k,g[0][1],max(x[2] for x in g),min(x[3] for x in g),g[-1][4],sum(x[5] for x in g))
            for k,g in sorted(grp.items()) if len(g) >= max(1,tf//2)]

def run():
    t0 = time.time()
    cutoff = int((time.time()-DAYS*86400)*1000)
    R = defaultdict(lambda:[0,0])  # (pat,tf,om,sym,filt) -> [n,w]

    for sym in SYMBOLS:
        print(f"Fetching {sym}...",flush=True)
        raw = fetch_1m(sym, DAYS+5)
        print(f"  {len(raw)} bars",flush=True)
        # Build 1m price lookup: ts -> close
        px = {b[0]:b[4] for b in raw}

        for tf in TFS:
            bars = agg(raw, tf)
            n = len(bars)
            if n < 50: continue

            # Precompute HTF trend: use 3x TF, min 15m
            htf_tf = max(tf*3, 15)
            hbars = agg(raw, htf_tf)
            # Build HTF trend array indexed by timestamp
            htf_trend = {}  # ts -> "bull"/"bear"/None
            hc = [b[4] for b in hbars]
            for hi in range(21, len(hbars)):
                s21 = sum(hc[hi-20:hi+1])/21
                s21p = sum(hc[hi-21:hi])/21
                p = hc[hi]
                if p > s21 and s21 > s21p: htf_trend[hbars[hi][0]] = "bull"
                elif p < s21 and s21 < s21p: htf_trend[hbars[hi][0]] = "bear"

            # Map each primary bar to nearest HTF bar
            htf_ms = htf_tf*60000
            bar_htf = {}  # index -> htf trend
            for i in range(n):
                bucket = (bars[i][0]//htf_ms)*htf_ms
                bar_htf[i] = htf_trend.get(bucket)

            # Precompute volume ratio
            vols = [b[5] for b in bars]

            for i in range(5, n):
                ts,o,h,l,c,vol = bars[i]
                if ts < cutoff: continue

                _,po,ph,pl,pc,pv = bars[i-1]
                _,ppo,pph,ppl,ppc,ppv = bars[i-2]
                body = c-o; ab = abs(body); full = h-l
                ht = bar_htf.get(i)

                # Get outcome prices
                out_prices = {}
                for om in OUTCOMES:
                    target = ts + om*60000
                    for dt in [0,60000,-60000]:
                        ep = px.get(target+dt)
                        if ep: out_prices[om]=ep; break

                if not out_prices: continue

                # ── Patterns ──
                sigs = []
                if full > 0:
                    r = ab/full
                    if r >= 0.85: sigs.append(("maru85","bull" if body>0 else "bear"))
                    if r >= 0.70 and r < 0.85: sigs.append(("maru70","bull" if body>0 else "bear"))
                    lo_wick = min(o,c)-l; up_wick = h-max(o,c)
                    if lo_wick > 0.6*full and ab < 0.25*full: sigs.append(("pinbar","bull"))
                    if up_wick > 0.6*full and ab < 0.25*full: sigs.append(("pinbar","bear"))
                    if ab > 0 and r <= 0.35:
                        if lo_wick >= 2*ab and c > o: sigs.append(("hammer","bull"))
                        if up_wick >= 2*ab and c < o: sigs.append(("shootstar","bear"))

                # Engulfing
                if pc<po and c>o and o<=pc and c>=po: sigs.append(("engulf","bull"))
                if pc>po and c<o and o>=pc and c<=po: sigs.append(("engulf","bear"))

                # 3 soldiers/crows
                if i >= 3:
                    if ppc>ppo and pc>po and c>o and pc>ppc and c>pc: sigs.append(("3soldiers","bull"))
                    if ppc<ppo and pc<po and c<o and pc<ppc and c<pc: sigs.append(("3crows","bear"))

                # Streak4
                if i >= 4:
                    s4u = all(bars[i-j][4]>bars[i-j][1] for j in range(4))
                    s4d = all(bars[i-j][4]<bars[i-j][1] for j in range(4))
                    if s4u: sigs.append(("streak4","bull"))
                    if s4d: sigs.append(("streak4","bear"))
                    # Reversal
                    s4pu = all(bars[i-1-j][4]>bars[i-1-j][1] for j in range(4))
                    s4pd = all(bars[i-1-j][4]<bars[i-1-j][1] for j in range(4))
                    if s4pu and body < 0: sigs.append(("streak4rev","bear"))
                    if s4pd and body > 0: sigs.append(("streak4rev","bull"))

                # Volume spike
                if i >= 20:
                    avg_v = sum(vols[i-20:i])/20
                    vr = vol/avg_v if avg_v > 0 else 1
                    if vr >= 2.0 and body != 0:
                        sigs.append(("volspike","bull" if body>0 else "bear"))
                    if vr >= 2.0 and full > 0 and ab/full >= 0.85:
                        sigs.append(("maru_vol","bull" if body>0 else "bear"))
                    if vr >= 2.0:
                        if pc<po and c>o and o<=pc and c>=po: sigs.append(("eng_vol","bull"))
                        if pc>po and c<o and o>=pc and c<=po: sigs.append(("eng_vol","bear"))

                # Record
                for pat, d in sigs:
                    for om, ep in out_prices.items():
                        win = (d=="bull" and ep>c) or (d=="bear" and ep<c)
                        R[(pat,tf,om,sym,"raw")][0] += 1
                        if win: R[(pat,tf,om,sym,"raw")][1] += 1
                        if ht == d:
                            R[(pat,tf,om,sym,"htf")][0] += 1
                            if win: R[(pat,tf,om,sym,"htf")][1] += 1

            print(f"  {sym} {tf}m done",flush=True)

    # Combine assets
    for key in list(R):
        pat,tf,om,sym,filt = key
        n2,w2 = R[key]
        R[(pat,tf,om,"BTC+ETH",filt)][0] += n2 if sym in ["BTCUSDT","ETHUSDT"] else 0
        R[(pat,tf,om,"BTC+ETH",filt)][1] += w2 if sym in ["BTCUSDT","ETHUSDT"] else 0
        R[(pat,tf,om,"ALL",filt)][0] += n2
        R[(pat,tf,om,"ALL",filt)][1] += w2

    # Collect and sort
    rows = []
    for key,val in R.items():
        n2,w2 = val
        if n2 < 7: continue
        wr = w2/n2*100
        if wr >= 55:
            pat,tf,om,sym,filt = key
            rows.append((wr,n2,pat,tf,om,sym,filt))
    rows.sort(key=lambda x:(-x[0],-x[1]))

    # Print tiers
    for tier, lo, hi, label in [(1,80,101,"🔥🔥 80%+"),(2,70,80,"🔥 70-80%"),(3,60,70,"⚡ 60-70%"),(4,55,60,"55-60%")]:
        subset = [r for r in rows if lo <= r[0] < hi]
        if not subset: print(f"\n{label}: none found"); continue
        print(f"\n{'='*75}")
        print(f"  {label} WIN RATE (min 7 signals)")
        print(f"{'='*75}")
        print(f"  {'Pattern':<14} {'TF':>4} {'Out':>4} {'Asset':<10} {'HTF':>4} {'Sigs':>6} {'/Day':>6} {'Win%':>6}")
        print(f"  {'-'*60}")
        shown = 0
        for wr,n2,pat,tf,om,sym,filt in subset:
            htl = "Y" if filt=="htf" else "-"
            print(f"  {pat:<14} {tf:>3}m {om:>3}m {sym:<10} {htl:>4} {n2:>6} {n2/DAYS:>5.1f}  {wr:>5.1f}%")
            shown += 1
            if shown >= 30: break

    print(f"\nScan: {time.time()-t0:.0f}s | Total combos >= 55%: {len(rows)}")

if __name__ == "__main__":
    run()
