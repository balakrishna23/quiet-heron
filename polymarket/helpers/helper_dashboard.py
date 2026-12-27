#!/usr/bin/env python3
"""
LIVE TRADING SIGNAL DASHBOARD v2
Top patterns from 7-day backtest scan for BTC, ETH, SOL
Monitors 5m and 15m binary trade opportunities
Shows signals from last N candles (not just the very last one)
"""
import requests, time, json, os, sys
from datetime import datetime, timezone
from collections import defaultdict

SYMBOLS   = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
SYM_LABEL = {"BTCUSDT": "BTC", "ETHUSDT": "ETH", "SOLUSDT": "SOL"}

SIGNALS = [
    {"name":"Streak4 Reversal","scan_tf":5, "outcome":15,"wr":66.7,"tier":1},
    {"name":"Streak4 Reversal","scan_tf":10,"outcome":15,"wr":66.7,"tier":1},
    {"name":"Engulf+VolSpike", "scan_tf":5, "outcome":5, "wr":66.7,"tier":1},
    {"name":"Engulf+VolSpike", "scan_tf":10,"outcome":15,"wr":66.7,"tier":1},
    {"name":"ShootingStar",    "scan_tf":10,"outcome":15,"wr":65.8,"tier":1},
    {"name":"Streak4 Reversal","scan_tf":2, "outcome":15,"wr":59.9,"tier":2},
    {"name":"Marubozu85",      "scan_tf":15,"outcome":15,"wr":62.1,"tier":2},
    {"name":"Engulfing",       "scan_tf":15,"outcome":15,"wr":58.2,"tier":2},
    {"name":"PinBar",          "scan_tf":3, "outcome":15,"wr":57.1,"tier":2},
]

REFRESH_SECS = 30
HTF_MULT     = 3
# How many recent candles to check per signal
LOOKBACK_CANDLES = 3

def fetch_1m(symbol, limit=200):
    url = "https://api.binance.com/api/v3/klines"
    try:
        r = requests.get(url, params={"symbol":symbol,"interval":"1m","limit":limit}, timeout=8)
        return [(k[0],float(k[1]),float(k[2]),float(k[3]),float(k[4]),float(k[5])) for k in r.json()]
    except: return []

def agg(bars_1m, tf):
    if tf == 1: return bars_1m
    ms = tf * 60000; grp = defaultdict(list)
    for b in bars_1m: grp[(b[0]//ms)*ms].append(b)
    return [(k,g[0][1],max(x[2] for x in g),min(x[3] for x in g),g[-1][4],sum(x[5] for x in g))
            for k,g in sorted(grp.items()) if len(g) >= max(1,tf//2)]

def htf_trend(closes):
    if len(closes) < 22: return None
    s21 = sum(closes[-21:])/21; s21p = sum(closes[-22:-1])/21
    if closes[-1] > s21 and s21 > s21p: return "bull"
    if closes[-1] < s21 and s21 < s21p: return "bear"
    return None

def detect_streak4rev(bars, i):
    if i < 5: return None
    body = bars[i][4] - bars[i][1]
    if all(bars[i-1-j][4] > bars[i-1-j][1] for j in range(4)) and body < 0: return "bear"
    if all(bars[i-1-j][4] < bars[i-1-j][1] for j in range(4)) and body > 0: return "bull"
    return None

def detect_engulf_vol(bars, i):
    if i < 20: return None
    ts,o,h,l,c,v = bars[i]; _,po,ph,pl,pc,pv = bars[i-1]
    avg_v = sum(bars[j][5] for j in range(i-20,i))/20
    if avg_v == 0 or v/avg_v < 2.0: return None
    if pc<po and c>o and o<=pc and c>=po: return "bull"
    if pc>po and c<o and o>=pc and c<=po: return "bear"
    return None

def detect_shooting_star(bars, i):
    ts,o,h,l,c,v = bars[i]
    full=h-l; body=abs(c-o)
    if full==0 or body==0 or body/full>0.35: return None
    if (h-max(o,c)) >= 2*body and c<o: return "bear"
    return None

def detect_marubozu85(bars, i):
    ts,o,h,l,c,v = bars[i]
    full=h-l; body=c-o; ab=abs(body)
    if full>0 and ab/full>=0.85: return "bull" if body>0 else "bear"
    return None

def detect_engulfing(bars, i):
    if i<1: return None
    ts,o,h,l,c,v = bars[i]; _,po,ph,pl,pc,pv = bars[i-1]
    if pc<po and c>o and o<=pc and c>=po: return "bull"
    if pc>po and c<o and o>=pc and c<=po: return "bear"
    return None

def detect_pinbar(bars, i):
    ts,o,h,l,c,v = bars[i]
    full=h-l; ab=abs(c-o)
    if full==0: return None
    if (min(o,c)-l)>0.6*full and ab<0.25*full: return "bull"
    if (h-max(o,c))>0.6*full and ab<0.25*full: return "bear"
    return None

DETECTORS = {
    "Streak4 Reversal": detect_streak4rev,
    "Engulf+VolSpike":  detect_engulf_vol,
    "ShootingStar":     detect_shooting_star,
    "Marubozu85":       detect_marubozu85,
    "Engulfing":        detect_engulfing,
    "PinBar":           detect_pinbar,
}

def scan_now():
    alerts = []
    now = datetime.now(timezone.utc)
    seen = set()  # dedup

    for sym in SYMBOLS:
        label = SYM_LABEL[sym]
        bars_1m = fetch_1m(sym, limit=200)
        if len(bars_1m) < 50: continue

        tfs = set(); htfs = set()
        for s in SIGNALS: tfs.add(s["scan_tf"]); htfs.add(max(s["scan_tf"]*HTF_MULT,15))
        tf_bars = {tf: agg(bars_1m, tf) for tf in tfs | htfs}

        for sig in SIGNALS:
            stf = sig["scan_tf"]
            bars = tf_bars.get(stf, [])
            det = DETECTORS.get(sig["name"])
            if not det or len(bars) < 25: continue

            # Check last LOOKBACK_CANDLES completed bars
            for offset in range(1, LOOKBACK_CANDLES + 2):
                idx = len(bars) - 1 - offset
                if idx < 5: continue

                d = det(bars, idx)
                if d is None: continue

                bar = bars[idx]
                bar_time = datetime.fromtimestamp(bar[0]/1000, tz=timezone.utc)
                age_min = (now - bar_time).total_seconds() / 60

                # Only show signals still within trade window
                if age_min > sig["outcome"] + sig["scan_tf"]:
                    continue

                # HTF filter
                htf_tf = max(stf * HTF_MULT, 15)
                htf_b = tf_bars.get(htf_tf, [])
                htf_c = [b[4] for b in htf_b] if len(htf_b) >= 22 else []
                ht = htf_trend(htf_c) if htf_c else None
                htf_ok = (ht == d)

                conf = sig["wr"]
                if htf_ok: conf = min(sig["wr"] + 3, 70)

                key = (label, sig["name"], stf, d, bar[0])
                if key in seen: continue
                seen.add(key)

                alerts.append({
                    "sym": label, "pat": sig["name"], "stf": stf,
                    "dir": "UP" if d == "bull" else "DOWN",
                    "out": sig["outcome"], "price": bar[4],
                    "bar_time": bar_time, "age": age_min,
                    "tier": sig["tier"], "wr": sig["wr"],
                    "conf": conf, "htf": htf_ok,
                })
    return alerts

def display(alerts):
    now = datetime.now(timezone.utc)
    os.system("clear")

    W = 76
    print("╔" + "═"*W + "╗")
    print("║" + "  LIVE SIGNAL DASHBOARD — BTC / ETH / SOL".center(W) + "║")
    print("║" + f"  {now.strftime('%Y-%m-%d %H:%M:%S UTC')}  |  Auto-refresh: {REFRESH_SECS}s".center(W) + "║")
    print("╠" + "═"*W + "╣")

    if not alerts:
        print("║" + "".center(W) + "║")
        print("║" + "  No active signals. Watching for patterns...".center(W) + "║")
        print("║" + "".center(W) + "║")
    else:
        t1 = [a for a in alerts if a["tier"] == 1]
        t2 = [a for a in alerts if a["tier"] == 2]

        if t1:
            print("║" + "  ★ TIER 1 — High Confidence (63-67% backtest)".ljust(W) + "║")
            print("║" + ("  " + "-"*72).ljust(W) + "║")
            for a in t1:
                htf = "HTF✓" if a["htf"] else " -- "
                ln = (f"  {a['sym']:>4} {a['dir']:>4}  {a['pat']:<18} "
                      f"{a['stf']:>2}m→{a['out']}m  "
                      f"${a['price']:>10,.2f}  {htf}  "
                      f"{a['conf']:.0f}%  {int(a['age'])}m ago")
                print("║" + ln.ljust(W) + "║")

        if t1 and t2:
            print("║" + "".ljust(W) + "║")

        if t2:
            print("║" + "  ◆ TIER 2 — Moderate Confidence (57-63% backtest)".ljust(W) + "║")
            print("║" + ("  " + "-"*72).ljust(W) + "║")
            for a in t2:
                htf = "HTF✓" if a["htf"] else " -- "
                ln = (f"  {a['sym']:>4} {a['dir']:>4}  {a['pat']:<18} "
                      f"{a['stf']:>2}m→{a['out']}m  "
                      f"${a['price']:>10,.2f}  {htf}  "
                      f"{a['conf']:.0f}%  {int(a['age'])}m ago")
                print("║" + ln.ljust(W) + "║")

    print("╠" + "═"*W + "╣")
    print("║" + "  PATTERNS:                    USAGE:".ljust(W) + "║")
    print("║" + "  Streak4Rev = Mean reversion   5m→15m = scan on 5m, trade 15m binary".ljust(W) + "║")
    print("║" + "  Engulf+Vol = Engulf + 2x vol  HTF✓ = trend-aligned (higher conf)".ljust(W) + "║")
    print("║" + "  ShootStar  = Wick rejection   Tier 1: trade with confidence".ljust(W) + "║")
    print("║" + "  Maru85/Eng = Momentum/reversal Tier 2: confirm with other factors".ljust(W) + "║")
    print("╚" + "═"*W + "╝")

    # JSON log
    if alerts:
        log = [{"sym":a["sym"],"dir":a["dir"],"pat":a["pat"],"tf":a["stf"],
                "out":a["out"],"price":a["price"],"wr":a["conf"],"htf":a["htf"],
                "ts":a["bar_time"].isoformat()} for a in alerts]
        with open("/private/tmp/signals_live.json","w") as f:
            json.dump(log, f, indent=2)

def main():
    print("Starting live dashboard... Ctrl+C to stop\n")
    while True:
        try:
            alerts = scan_now()
            alerts.sort(key=lambda x: (x["tier"], -x["conf"], x["age"]))
            display(alerts)
            time.sleep(REFRESH_SECS)
        except KeyboardInterrupt:
            print("\nDashboard stopped.")
            break
        except Exception as e:
            print(f"\nError: {e}")
            time.sleep(5)

if __name__ == "__main__":
    main()
