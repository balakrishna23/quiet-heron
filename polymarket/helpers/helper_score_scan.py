#!/usr/bin/env python3
"""
SCORING SYSTEM: Stack multiple conditions per candle
Only trade when score >= threshold
Target: ~50 signals/day across BTC+ETH+SOL on 5m+15m, 70%+ win rate
"""
import requests, time, math
from collections import defaultdict
from datetime import datetime, timezone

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

def sma(v,n):
    return sum(v[-n:])/n if len(v)>=n else None

def rsi(closes, n=14):
    if len(closes)<n+1: return 50
    g=[]; l=[]
    for i in range(len(closes)-n, len(closes)):
        d=closes[i]-closes[i-1]; g.append(max(d,0)); l.append(max(-d,0))
    ag=sum(g)/n; al=sum(l)/n
    if al==0: return 100
    return 100 - 100/(1+ag/al)

def score_bar(bars, i, htf_bars, htf_i, all_closes):
    """
    Score a bar from -N to +N.  Positive = bullish, Negative = bearish.
    Each factor adds +1/-1.  Only trade when |score| >= threshold.
    """
    if i < 25 or htf_i < 22: return 0, []
    ts,o,h,l,c,vol = bars[i]
    _,po,ph,pl,pc,pv = bars[i-1]
    body = c-o; ab=abs(body); full=h-l
    direction = 1 if body > 0 else (-1 if body < 0 else 0)
    if direction == 0: return 0, []

    score = 0
    reasons = []

    # ── Factor 1: Candlestick pattern ──
    if full > 0:
        # Marubozu (strong body)
        if ab/full >= 0.85:
            score += direction; reasons.append("Maru85")
        elif ab/full >= 0.70:
            score += direction * 0.5; reasons.append("Maru70")
        # Pin bar (wick rejection)
        lo_w = min(o,c)-l; up_w = h-max(o,c)
        if lo_w > 0.6*full and ab < 0.25*full:
            score += 1; reasons.append("PinBull")
        if up_w > 0.6*full and ab < 0.25*full:
            score -= 1; reasons.append("PinBear")

    # Engulfing
    if pc<po and c>o and o<=pc and c>=po:
        score += 1; reasons.append("EngBull")
    if pc>po and c<o and o>=pc and c<=po:
        score -= 1; reasons.append("EngBear")

    # ── Factor 2: Streak reversal (mean reversion) ──
    if i >= 5:
        prev4_up = all(bars[i-1-j][4]>bars[i-1-j][1] for j in range(4))
        prev4_dn = all(bars[i-1-j][4]<bars[i-1-j][1] for j in range(4))
        if prev4_up and body < 0: score -= 1.5; reasons.append("Streak4Rev↓")
        if prev4_dn and body > 0: score += 1.5; reasons.append("Streak4Rev↑")
        # 3-bar streak
        prev3_up = all(bars[i-1-j][4]>bars[i-1-j][1] for j in range(3))
        prev3_dn = all(bars[i-1-j][4]<bars[i-1-j][1] for j in range(3))
        if prev3_up and body < 0: score -= 0.5; reasons.append("Streak3Rev↓")
        if prev3_dn and body > 0: score += 0.5; reasons.append("Streak3Rev↑")

    # ── Factor 3: Volume spike ──
    if i >= 20:
        avg_v = sum(bars[j][5] for j in range(i-20,i))/20
        if avg_v > 0:
            vr = vol/avg_v
            if vr >= 2.5: score += direction; reasons.append(f"Vol{vr:.1f}x")
            elif vr >= 1.8: score += direction*0.5; reasons.append(f"Vol{vr:.1f}x")

    # ── Factor 4: RSI ──
    r = rsi(all_closes[:i+1], 14)
    if r <= 25: score += 1; reasons.append(f"RSI{r:.0f}")
    elif r <= 35: score += 0.5; reasons.append(f"RSI{r:.0f}")
    elif r >= 75: score -= 1; reasons.append(f"RSI{r:.0f}")
    elif r >= 65: score -= 0.5; reasons.append(f"RSI{r:.0f}")

    # ── Factor 5: HTF trend alignment ──
    if htf_i >= 22:
        htf_closes = [htf_bars[j][4] for j in range(htf_i-21, htf_i+1)]
        s21 = sum(htf_closes)/len(htf_closes)
        s21p = sum(htf_closes[:-1])/21 if len(htf_closes)>21 else s21
        htf_price = htf_closes[-1]
        if htf_price > s21 and s21 > s21p:
            score += 0.5; reasons.append("HTF↑")
        elif htf_price < s21 and s21 < s21p:
            score -= 0.5; reasons.append("HTF↓")

    # ── Factor 6: Bollinger band position ──
    if len(all_closes) >= i+1 and i >= 20:
        slice20 = all_closes[i-19:i+1]
        m = sum(slice20)/20
        var = sum((x-m)**2 for x in slice20)/20
        sd = var**0.5
        if sd > 0:
            if c <= m - 1.8*sd and direction > 0:
                score += 1; reasons.append("BB_low")
            if c >= m + 1.8*sd and direction < 0:
                score -= 1; reasons.append("BB_high")

    # ── Factor 7: Bar size relative to recent bars ──
    if i >= 10:
        avg_range = sum(bars[j][2]-bars[j][3] for j in range(i-10,i))/10
        if avg_range > 0 and full >= 1.5 * avg_range:
            score += direction * 0.5; reasons.append("BigBar")

    return score, reasons

def run():
    t0 = time.time()
    cutoff = int((time.time()-DAYS*86400)*1000)

    # Test multiple thresholds
    thresholds = [2.0, 2.5, 3.0, 3.5, 4.0, 4.5, 5.0]
    # results[tf][threshold] = {"n":0, "w":0, per_asset counts}
    results = defaultdict(lambda: defaultdict(lambda: {"n":0,"w":0,
        "BTC":{"n":0,"w":0},"ETH":{"n":0,"w":0},"SOL":{"n":0,"w":0}}))

    for sym in SYMBOLS:
        label = sym.replace("USDT","")
        print(f"Fetching {sym}...", flush=True)
        raw = fetch_1m(sym, DAYS+5)
        print(f"  {len(raw)} 1m bars", flush=True)
        px = {b[0]:b[4] for b in raw}

        for tf in [5, 15]:
            bars = agg(raw, tf)
            n = len(bars)
            # HTF = 3x, min 15m
            htf_tf = max(tf*3, 15)
            htf_bars = agg(raw, htf_tf)
            htf_ms = htf_tf*60000
            htf_ts = [b[0] for b in htf_bars]
            all_closes = [b[4] for b in bars]

            for i in range(25, n):
                ts = bars[i][0]
                if ts < cutoff: continue

                # Find HTF index
                htf_i = None
                bucket = (ts//htf_ms)*htf_ms
                lo2,hi2 = 0, len(htf_ts)-1
                while lo2 <= hi2:
                    mid = (lo2+hi2)//2
                    if htf_ts[mid] <= ts: htf_i=mid; lo2=mid+1
                    else: hi2=mid-1

                if htf_i is None: continue

                score, reasons = score_bar(bars, i, htf_bars, htf_i, all_closes)
                abs_score = abs(score)

                # Determine outcome: what happens in the NEXT tf minutes?
                # For 5m bar: outcome = price after 5m. For 15m: after 15m
                outcome_ts = ts + tf*60000
                ep = px.get(outcome_ts)
                if ep is None:
                    for dt in [60000,-60000]:
                        ep = px.get(outcome_ts+dt)
                        if ep: break
                if ep is None: continue

                price = bars[i][4]
                went_up = ep > price
                went_down = ep < price
                predicted_bull = score > 0
                predicted_bear = score < 0

                win = (predicted_bull and went_up) or (predicted_bear and went_down)

                for thresh in thresholds:
                    if abs_score >= thresh:
                        results[tf][thresh]["n"] += 1
                        if win: results[tf][thresh]["w"] += 1
                        results[tf][thresh][label]["n"] += 1
                        if win: results[tf][thresh][label]["w"] += 1

            print(f"  {sym} {tf}m done", flush=True)

    # Print results
    print(f"\n{'='*75}")
    print(f"  SCORING SYSTEM RESULTS — Last {DAYS} Days")
    print(f"  Target: ~50 signals/day combined, 70%+ win rate")
    print(f"{'='*75}")

    for tf in [5, 15]:
        print(f"\n  ── {tf}m candles (outcome: next {tf}m) ──")
        print(f"  {'Threshold':>9} {'Total':>6} {'/Day':>6} {'Win%':>6}  "
              f"{'BTC':>5} {'ETH':>5} {'SOL':>5}  Target?")
        print(f"  {'-'*65}")
        for thresh in thresholds:
            r = results[tf][thresh]
            n = r["n"]; w = r["w"]
            wr = w/n*100 if n > 0 else 0
            pd = n/DAYS
            btc_n = r["BTC"]["n"]; btc_w = r["BTC"]["w"]
            eth_n = r["ETH"]["n"]; eth_w = r["ETH"]["w"]
            sol_n = r["SOL"]["n"]; sol_w = r["SOL"]["w"]
            btc_wr = btc_w/btc_n*100 if btc_n>0 else 0
            eth_wr = eth_w/eth_n*100 if eth_n>0 else 0
            sol_wr = sol_w/sol_n*100 if sol_n>0 else 0
            hit = ""
            if wr >= 70 and pd >= 5: hit = " ✅ 70%+"
            elif wr >= 65 and pd >= 10: hit = " ⚡ 65%+"
            print(f"  Score≥{thresh:>3.1f}  {n:>6} {pd:>5.1f}  {wr:>5.1f}%  "
                  f"{btc_wr:>4.0f}% {eth_wr:>4.0f}% {sol_wr:>4.0f}%{hit}")

    # Combined 5m+15m
    print(f"\n  ── COMBINED 5m + 15m ──")
    print(f"  {'Threshold':>9} {'Total':>6} {'/Day':>6} {'Win%':>6}  Target?")
    print(f"  {'-'*50}")
    for thresh in thresholds:
        n = results[5][thresh]["n"] + results[15][thresh]["n"]
        w = results[5][thresh]["w"] + results[15][thresh]["w"]
        wr = w/n*100 if n > 0 else 0
        pd = n/DAYS
        hit = ""
        if wr >= 70 and pd >= 30: hit = " ✅ TARGET HIT!"
        elif wr >= 65 and pd >= 30: hit = " ⚡ CLOSE"
        print(f"  Score≥{thresh:>3.1f}  {n:>6} {pd:>5.1f}  {wr:>5.1f}%{hit}")

    print(f"\n  Scan took {time.time()-t0:.0f}s")

if __name__ == "__main__":
    run()
