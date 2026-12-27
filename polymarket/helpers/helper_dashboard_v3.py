#!/usr/bin/env python3
"""
LIVE SIGNAL DASHBOARD v3 — SCORING SYSTEM
BTC/ETH/SOL | 15m binary trades | Multi-TF scoring
Only shows signals where |score| >= threshold → 70%+ backtest win rate
"""
import requests, time, json, os, sys
from datetime import datetime, timezone
from collections import defaultdict

SYMBOLS   = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
SYM_LABEL = {"BTCUSDT":"BTC", "ETHUSDT":"ETH", "SOLUSDT":"SOL"}

# Asset-specific thresholds from backtest (70%+ win rate combos)
RULES = [
    # (scan_tf, asset, min_score, backtest_wr, label)
    (5,  "BTC", 4.0, 71.4, "5m→15m BTC ≥4.0"),
    (5,  "BTC", 4.5, 70.0, "5m→15m BTC ≥4.5"),
    (15, "BTC", 3.5, 81.2, "15m→15m BTC ≥3.5"),
    (10, "ETH", 4.5, 77.8, "10m→15m ETH ≥4.5"),
    # Tier 2: 65%+
    (5,  "BTC", 3.5, 65.8, "5m→15m BTC ≥3.5"),
    (3,  "BTC", 4.5, 65.5, "3m→15m BTC ≥4.5"),
    (10, "ETH", 3.5, 62.1, "10m→15m ETH ≥3.5"),
    (5,  "ETH", 4.0, 58.8, "5m→15m ETH ≥4.0"),
]

REFRESH = 30
LOOKBACK = 3  # check last N completed candles

def fetch_1m(sym, limit=250):
    try:
        r = requests.get("https://api.binance.com/api/v3/klines",
            params={"symbol":sym,"interval":"1m","limit":limit}, timeout=8)
        return [(k[0],float(k[1]),float(k[2]),float(k[3]),float(k[4]),float(k[5])) for k in r.json()]
    except: return []

def agg(bars, tf):
    if tf==1: return bars
    ms=tf*60000; grp=defaultdict(list)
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
    return 100-100/(1+ag/al) if al>0 else 100

def score_bar(bars, i, htf_bars, htf_i, all_closes):
    """Score a candle: positive=bull, negative=bear. |score|>=4 → 70%+ edge on BTC 15m"""
    if i < 25 or htf_i < 22: return 0, []
    ts,o,h,l,c,vol = bars[i]
    _,po,ph,pl,pc,pv = bars[i-1]
    body=c-o; ab=abs(body); full=h-l
    d = 1 if body>0 else (-1 if body<0 else 0)
    if d==0: return 0, []
    score=0; reasons=[]

    # F1: Candlestick body strength
    if full>0:
        if ab/full>=0.85: score+=d; reasons.append("Maru85")
        elif ab/full>=0.70: score+=d*0.5; reasons.append("Maru70")
        lo_w=min(o,c)-l; up_w=h-max(o,c)
        if lo_w>0.6*full and ab<0.25*full: score+=1; reasons.append("PinBull")
        if up_w>0.6*full and ab<0.25*full: score-=1; reasons.append("PinBear")

    # F2: Engulfing
    if pc<po and c>o and o<=pc and c>=po: score+=1; reasons.append("EngBull")
    if pc>po and c<o and o>=pc and c<=po: score-=1; reasons.append("EngBear")

    # F3: Streak reversal (strongest single factor)
    if i>=5:
        if all(bars[i-1-j][4]>bars[i-1-j][1] for j in range(4)) and body<0:
            score-=1.5; reasons.append("Streak4Rev↓")
        if all(bars[i-1-j][4]<bars[i-1-j][1] for j in range(4)) and body>0:
            score+=1.5; reasons.append("Streak4Rev↑")
        if all(bars[i-1-j][4]>bars[i-1-j][1] for j in range(3)) and body<0:
            score-=0.5; reasons.append("Streak3↓")
        if all(bars[i-1-j][4]<bars[i-1-j][1] for j in range(3)) and body>0:
            score+=0.5; reasons.append("Streak3↑")

    # F4: Volume spike
    if i>=20:
        avg_v=sum(bars[j][5] for j in range(i-20,i))/20
        if avg_v>0:
            vr=vol/avg_v
            if vr>=2.5: score+=d; reasons.append(f"Vol{vr:.1f}x")
            elif vr>=1.8: score+=d*0.5; reasons.append(f"Vol{vr:.1f}x")

    # F5: RSI extreme
    r=rsi(all_closes[:i+1],14)
    if r<=25: score+=1; reasons.append(f"RSI{r:.0f}")
    elif r<=35: score+=0.5; reasons.append(f"RSI{r:.0f}")
    elif r>=75: score-=1; reasons.append(f"RSI{r:.0f}")
    elif r>=65: score-=0.5; reasons.append(f"RSI{r:.0f}")

    # F6: HTF trend
    if htf_i>=22:
        hc=[htf_bars[j][4] for j in range(htf_i-21,htf_i+1)]
        s21=sum(hc)/len(hc); s21p=sum(hc[:-1])/21
        if hc[-1]>s21 and s21>s21p: score+=0.5; reasons.append("HTF↑")
        elif hc[-1]<s21 and s21<s21p: score-=0.5; reasons.append("HTF↓")

    # F7: Bollinger band
    if i>=20:
        s20=all_closes[i-19:i+1]; m=sum(s20)/20
        sd=(sum((x-m)**2 for x in s20)/20)**0.5
        if sd>0:
            if c<=m-1.8*sd and d>0: score+=1; reasons.append("BB_low")
            if c>=m+1.8*sd and d<0: score-=1; reasons.append("BB_high")

    # F8: Big bar relative to recent
    if i>=10:
        avg_r=sum(bars[j][2]-bars[j][3] for j in range(i-10,i))/10
        if avg_r>0 and full>=1.5*avg_r: score+=d*0.5; reasons.append("BigBar")

    return score, reasons

def scan_now():
    """Scan all symbols across multiple TFs, score each candle"""
    alerts = []
    now = datetime.now(timezone.utc)
    seen = set()

    for sym in SYMBOLS:
        label = SYM_LABEL[sym]
        bars_1m = fetch_1m(sym, limit=250)
        if len(bars_1m) < 50: continue

        scan_tfs = set(r[0] for r in RULES if r[1]==label or r[1]=="ALL")
        if not scan_tfs: scan_tfs = {5, 15}  # fallback

        htf_needed = set(max(tf*3,15) for tf in scan_tfs)
        all_tfs = scan_tfs | htf_needed
        tf_bars = {tf: agg(bars_1m, tf) for tf in all_tfs}

        for scan_tf in scan_tfs:
            bars = tf_bars.get(scan_tf, [])
            if len(bars) < 30: continue

            htf_tf = max(scan_tf*3, 15)
            htf_bars = tf_bars.get(htf_tf, [])
            htf_ts = [b[0] for b in htf_bars]
            all_closes = [b[4] for b in bars]

            # Check last few completed candles
            for offset in range(1, LOOKBACK+2):
                idx = len(bars)-1-offset
                if idx < 25: continue

                bar = bars[idx]
                bar_time = datetime.fromtimestamp(bar[0]/1000, tz=timezone.utc)
                age_min = (now - bar_time).total_seconds() / 60

                # Skip if signal is too old (past the 15m trade window)
                if age_min > 15 + scan_tf: continue

                # HTF index via binary search
                htf_i = None
                lo2,hi2 = 0, len(htf_ts)-1
                while lo2<=hi2:
                    mid=(lo2+hi2)//2
                    if htf_ts[mid]<=bar[0]: htf_i=mid; lo2=mid+1
                    else: hi2=mid-1
                if htf_i is None: continue

                sc, reasons = score_bar(bars, idx, htf_bars, htf_i, all_closes)
                asc = abs(sc)

                # Find matching rules
                for stf, asset, min_sc, bt_wr, rule_label in RULES:
                    if stf != scan_tf: continue
                    if asset != label and asset != "ALL": continue
                    if asc < min_sc: continue

                    key = (label, scan_tf, bar[0], rule_label)
                    if key in seen: continue
                    seen.add(key)

                    direction = "UP" if sc > 0 else "DOWN"
                    tier = 1 if bt_wr >= 70 else 2

                    alerts.append({
                        "sym": label,
                        "dir": direction,
                        "score": asc,
                        "scan_tf": scan_tf,
                        "bt_wr": bt_wr,
                        "rule": rule_label,
                        "price": bar[4],
                        "bar_time": bar_time,
                        "age": age_min,
                        "tier": tier,
                        "reasons": reasons,
                    })
    return alerts

CAPITAL_ALLOC = 0.30  # 30% of capital for BTC up/down

def display(alerts):
    now = datetime.now(timezone.utc)
    os.system("clear")
    W = 78

    print("╔" + "═"*W + "╗")
    print("║" + "  SIGNAL DASHBOARD v3 — SCORING SYSTEM".center(W) + "║")
    print("║" + f"  {now.strftime('%Y-%m-%d %H:%M:%S UTC')}  |  Refresh: {REFRESH}s  |  BTC alloc: {CAPITAL_ALLOC:.0%}".center(W) + "║")
    print("╠" + "═"*W + "╣")

    if not alerts:
        print("║" + "".center(W) + "║")
        print("║" + "  Scanning... no high-confidence signals right now.".center(W) + "║")
        print("║" + "  Waiting for score ≥3.5+ across BTC/ETH/SOL".center(W) + "║")
        print("║" + "".center(W) + "║")
    else:
        t1 = [a for a in alerts if a["tier"]==1]
        t2 = [a for a in alerts if a["tier"]==2]

        if t1:
            print("║" + "  ★ TIER 1 — 70%+ Backtest Win Rate (HIGH CONFIDENCE)".ljust(W) + "║")
            print("║" + ("  " + "─"*74).ljust(W) + "║")
            for a in t1:
                reasons_str = " ".join(a["reasons"][:4])
                ln = (f"  {a['sym']:>4} {a['dir']:>4}  "
                      f"Score:{a['score']:>4.1f}  {a['scan_tf']:>2}m→15m  "
                      f"${a['price']:>10,.2f}  "
                      f"bt:{a['bt_wr']:.0f}%  {int(a['age'])}m ago")
                print("║" + ln.ljust(W) + "║")
                print("║" + f"         {reasons_str}".ljust(W) + "║")

        if t1 and t2:
            print("║" + "".ljust(W) + "║")

        if t2:
            print("║" + "  ◆ TIER 2 — 60-70% Backtest Win Rate".ljust(W) + "║")
            print("║" + ("  " + "─"*74).ljust(W) + "║")
            for a in t2:
                reasons_str = " ".join(a["reasons"][:4])
                ln = (f"  {a['sym']:>4} {a['dir']:>4}  "
                      f"Score:{a['score']:>4.1f}  {a['scan_tf']:>2}m→15m  "
                      f"${a['price']:>10,.2f}  "
                      f"bt:{a['bt_wr']:.0f}%  {int(a['age'])}m ago")
                print("║" + ln.ljust(W) + "║")
                print("║" + f"         {reasons_str}".ljust(W) + "║")

    print("╠" + "═"*W + "╣")
    print("║" + "  SCORING FACTORS:  Maru85/70 EngBull/Bear Streak4Rev".ljust(W) + "║")
    print("║" + "  VolSpike RSI BB_low/high HTF PinBar BigBar".ljust(W) + "║")
    print("║" + "".ljust(W) + "║")
    print("║" + "  RULES:  Tier1 = Score≥4.0 BTC, ≥3.5 BTC 15m, ≥4.5 ETH".ljust(W) + "║")
    print("║" + "  All trades: 15m binary | BTC capital alloc: 30%".ljust(W) + "║")
    print("╚" + "═"*W + "╝")

    # JSON log for bot integration
    if alerts:
        log = [{"sym":a["sym"],"dir":a["dir"],"score":a["score"],
                "scan_tf":a["scan_tf"],"bt_wr":a["bt_wr"],"price":a["price"],
                "reasons":a["reasons"],"tier":a["tier"],
                "ts":a["bar_time"].isoformat()} for a in alerts]
        with open("/private/tmp/signals_live.json","w") as f:
            json.dump(log, f, indent=2)

def main():
    print("Starting Signal Dashboard v3 (Scoring System)...")
    print(f"Capital allocation: {CAPITAL_ALLOC:.0%} for BTC up/down")
    print("Ctrl+C to stop\n")
    while True:
        try:
            alerts = scan_now()
            alerts.sort(key=lambda x: (x["tier"], -x["score"], x["age"]))
            display(alerts)
            time.sleep(REFRESH)
        except KeyboardInterrupt:
            print("\nDashboard stopped.")
            break
        except Exception as e:
            print(f"\nError: {e}")
            import traceback; traceback.print_exc()
            time.sleep(5)

if __name__ == "__main__":
    main()
