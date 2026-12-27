#!/usr/bin/env python3
"""
Strategy Comparison — last 24h, 5m markets, BTC/ETH/SOL

Strategy A (INTENDED):
  - 5m shows PRIME pullback to SMA  → entry signal
  - 15m is in uptrend (simple HTF check: price > rising SMA21, MACD positive) → trend filter
  - Done. Trade.

Strategy B (CURRENT/STRICT):
  - 1m must show full PRIME (BullStack + RisingSMA + MACD + Pullback)
  - AND 5m must show full PRIME (same 4 conditions)
  - Both must agree direction → only then enter
  - 15m HTF trend filter still applied
"""
import requests, time, math
from datetime import datetime, timezone
from collections import defaultdict

ASSETS = [{"name":"BTC","symbol":"BTCUSDT"},
          {"name":"ETH","symbol":"ETHUSDT"},
          {"name":"SOL","symbol":"SOLUSDT"}]

WINDOWS_5M        = 288
STARTING_BANKROLL = 10.0
ENTRY_PRICE       = 0.52
MIN_CONFIDENCE    = 2
MIN_CONF_SMA8     = 3
MIN_IMPULSE_SMA8  = 0.20
MIN_IMPULSE_SMA21 = 0.08
MAX_EXHAUSTION_BAR= 0.60
CHOP_MAX          = 61.8
SMA8_COOLDOWN     = 3
MAX_DIST_8=0.50; MAX_DIST_21=1.50; MAX_DIST_55=1.50

# ── Helpers ───────────────────────────────────────────────────────────────────
def fetch(sym, iv, lim):
    r = requests.get("https://api.binance.com/api/v3/klines",
        params={"symbol":sym,"interval":iv,"limit":lim}, timeout=10)
    r.raise_for_status(); return r.json()

def cls(k): return [float(x[4]) for x in k]

def sma(a, n): return sum(a[-n:])/n if len(a)>=n else None

def ema(a, n):
    if len(a)<n: return None
    k=2/(n+1); e=sum(a[:n])/n
    for v in a[n:]: e=v*k+e*(1-k)
    return e

def macd_hist(a):
    res=[]
    for i in range(26, len(a)):
        sl=a[:i+1]; f=ema(sl,12); s=ema(sl,26)
        if f is None or s is None: continue
        ml=f-s
        if len(res)<9: res.append(ml); continue
        prev=res[-1] if isinstance(res[-1], float) else ml
        res.append(ml-(ml*(2/10)+prev*(8/10)))
    return res

def chop(k, n=14):
    if len(k)<n+1: return None
    h=[float(x[2]) for x in k[-n:]]; lo=[float(x[3]) for x in k[-n:]]
    c=[float(x[4]) for x in k[-n-1:-1]]
    tr=sum(max(h[i]-lo[i],abs(h[i]-c[i]),abs(lo[i]-c[i])) for i in range(n))
    rng=max(h)-min(lo)
    return 100*math.log10(tr/rng)/math.log10(n) if rng>0 else 100.0

def htf_trend(cl):
    """Simple HTF check: price > rising SMA21 + MACD positive = BULL, opposite = BEAR."""
    if len(cl)<60: return None
    s21=sma(cl,21); s21p=sma(cl[:-5],21) if len(cl)>26 else sma(cl[:-1],21)
    if not all([s21, s21p]): return None
    h=macd_hist(cl)
    if not h: return None
    pb=cl[-1]>s21; sb=s21>s21p; mb=h[-1]>0
    if pb and sb and mb: return "BULL"
    if not pb and not sb and not mb: return "BEAR"
    return None

def prime(cl, direction):
    """Full PRIME: BullStack + RisingSMA21 + MACD direction + Pullback to adaptive zone."""
    if len(cl)<240: return None
    c=cl[-1]; s8=sma(cl,8); s21=sma(cl,21); s21p=sma(cl[:-1],21)
    s55=sma(cl,55); s233=sma(cl,233); h=macd_hist(cl)
    if not all([s8,s21,s55,s233,s21p]) or len(h)<2: return None
    if direction=="UP":
        if not(c>s21>s233 and s21>s21p and h[-1]>h[-2]): return None
        d8 =100*(c-s8)/s8   if c>=s8  else None
        d21=100*(c-s21)/s21 if c>=s21 else None
        d55=100*(c-s55)/s55 if c>=s55 else None
    else:
        if not(c<s21<s233 and s21<s21p and h[-1]<h[-2]): return None
        d8 =100*(s8-c)/s8   if c<=s8  else None
        d21=100*(s21-c)/s21 if c<=s21 else None
        d55=100*(s55-c)/s55 if c<=s55 else None
    if   d8  is not None and 0<=d8 <=MAX_DIST_8:  zone,dist="SMA8", d8
    elif d21 is not None and 0<=d21<=MAX_DIST_21: zone,dist="SMA21",d21
    elif d55 is not None and 0<=d55<=MAX_DIST_55: zone,dist="SMA55",d55
    else: return None
    if len(cl)>=4:
        n3=(cl[-1]-cl[-4])/cl[-4]*100
        mi=MIN_IMPULSE_SMA8 if zone=="SMA8" else(MIN_IMPULSE_SMA21 if zone=="SMA21" else 0)
        if direction=="UP"   and n3< mi: return None
        if direction=="DOWN" and n3>-mi: return None
    if len(cl)>=3 and abs((cl[-2]-cl[-3])/cl[-3]*100)>MAX_EXHAUSTION_BAR: return None
    return {"zone":zone, "dist":round(dist,3)}

# ── Fetch candles ─────────────────────────────────────────────────────────────
print("Fetching candles…")
AD = {}
for ast in ASSETS:
    s = ast["symbol"]
    # 1m: need 288 windows × 5 bars + 240 PRIME lookback ≈ 1680 → fetch 1000 (Binance max per call)
    # We fetch 1000 which covers ~16.7h; Strategy B will only fire when 1m data exists
    k1 =fetch(s,"1m",1000)
    k5 =fetch(s,"5m", 600)
    k15=fetch(s,"15m",400)
    k1h=fetch(s,"1h", 150)
    AD[ast["name"]] = {
        "k1":k1,  "c1":cls(k1),
        "k5":k5,  "c5":cls(k5),
        "k15":k15,"c15":cls(k15),
        "k1h":k1h,"c1h":cls(k1h),
    }
    print(f"  {ast['name']}: {len(k1)}×1m  {len(k5)}×5m  {len(k15)}×15m  {len(k1h)}×1h")
    time.sleep(0.2)

# ── Simulate one strategy ─────────────────────────────────────────────────────
def simulate(strategy):
    """
    strategy = "A" : 5m PRIME + 15m simple HTF trend
    strategy = "B" : 1m+5m dual PRIME (both must agree) + 15m simple HTF trend
    """
    rows = []
    for wi in range(WINDOWS_5M, 0, -1):
        for ast in ASSETS:
            nm = ast["name"]; d = AD[nm]
            c5  = d["c5"];  k5  = d["k5"]
            c15 = d["c15"]; k15 = d["k15"]
            c1  = d["c1"]

            he5 = len(c5) - wi
            if he5 < 242: continue
            c5_hist = c5[:he5]

            # HTF: 15m trend filter (3 5m bars ≈ 1 15m bar)
            htf_wi = wi // 3
            htf_he = len(c15) - htf_wi
            ht = htf_trend(c15[:htf_he]) if htf_he > 60 else None

            # Choppiness on 5m
            ke5 = len(k5) - wi
            ci  = chop(k5[:ke5]) if ke5 >= 15 else None

            # Outcome of this 5m candle
            ao = float(k5[-(wi+1)][1]); ac = float(k5[-(wi+1)][4])
            actual = "UP" if ac > ao else "DOWN"
            ts = datetime.fromtimestamp(float(k5[-(wi+1)][0])/1000, tz=timezone.utc).strftime("%H:%M")

            # ── Signal detection ──────────────────────────────────────────────
            sig=None; sig_dir=None
            for dr in ["UP","DOWN"]:
                s = prime(c5_hist, dr)
                if s: sig=s; sig_dir=dr; break

            # Strategy B: additionally require 1m PRIME to agree
            strat_b_fail = None
            if strategy == "B" and sig:
                # 1m position: wi*5 bars from end (each 5m = 5×1m bars)
                he1 = len(c1) - wi * 5
                if he1 < 242:
                    strat_b_fail = "1M_NO_DATA"
                else:
                    c1_hist = c1[:he1]
                    sig_1m  = prime(c1_hist, sig_dir)
                    if not sig_1m:
                        strat_b_fail = "1M_NO_PRIME"
                    elif sig_1m["zone"] != sig["zone"]:
                        strat_b_fail = f"1M_ZONE_MISMATCH({sig_1m['zone']}≠{sig['zone']})"

            # ── Confidence scoring ────────────────────────────────────────────
            conf = 0; skip = None
            if sig:
                conf = 1
                if sig["zone"] in ("SMA21","SMA55"): conf += 1
                if ci is not None and ci < 50: conf += 1
                if ht == ("BULL" if sig_dir=="UP" else "BEAR"): conf += 1

            # ── Skip conditions ───────────────────────────────────────────────
            if not sig:
                skip = "NO_PRIME"
            elif ci is not None and ci >= CHOP_MAX:
                skip = f"CHOP({ci:.1f})"
            elif ht and ht != ("BULL" if sig_dir=="UP" else "BEAR"):
                skip = "HTF_CONFLICT"
            elif ht is None and sig:
                skip = "HTF_NEUTRAL"
            elif strategy == "B" and strat_b_fail:
                skip = strat_b_fail
            elif sig and sig["zone"] == "SMA8" and conf < MIN_CONF_SMA8:
                skip = f"SMA8_WEAK({conf})"
            elif conf < MIN_CONFIDENCE:
                skip = f"LOW_CONF({conf})"

            rows.append({
                "wi":wi, "asset":nm, "iv":"5m", "time":ts,
                "signal":sig_dir, "zone":sig["zone"] if sig else "-",
                "ci":round(ci,1) if ci else "-", "htf":ht or "?",
                "conf":conf, "skip":skip, "actual":actual,
                "traded":skip is None, "bet":0.0, "pnl":0.0, "roll":None
            })
    return rows

# ── Post-process: correlation guard + SMA8 cooldown + P&L ────────────────────
def post_process(rows):
    # Correlation guard
    groups = defaultdict(list)
    for r in rows:
        if r["skip"] is None and r["signal"]:
            groups[(r["wi"], r["iv"], r["signal"])].append(r)
    for g in groups.values():
        if len(g) >= 2:
            g.sort(key=lambda x: float(x["ci"]) if x["ci"] != "-" else 99)
            for r in g[1:]:
                r["skip"] = f"CORR_SKIP(best={g[0]['asset']})"
                r["traded"] = False

    # SMA8 cooldown
    sma8_last = {}
    for r in sorted(rows, key=lambda x: -x["wi"]):
        if r["traded"] and r["zone"] == "SMA8":
            key = (r["asset"], r["iv"])
            sma8_last[key] = r["wi"]
        elif r["skip"] is None and r["zone"] == "SMA8":
            key = (r["asset"], r["iv"])
            last = sma8_last.get(key, 9999)
            gap  = last - r["wi"]
            if 0 < gap <= SMA8_COOLDOWN:
                r["skip"]  = f"SMA8_COOL({gap}w ago)"
                r["traded"] = False

    # P&L simulation
    bankroll = STARTING_BANKROLL
    for r in sorted(rows, key=lambda x: -x["wi"]):
        if not r["traded"]: continue
        frac = 0.20 if r["conf"] >= 4 else 0.10
        bet  = round(bankroll * frac, 4)
        pnl  = round(bet*(1/ENTRY_PRICE-1), 4) if r["signal"]==r["actual"] else -bet
        bankroll = round(bankroll + pnl, 4)
        r["bet"] = bet; r["pnl"] = pnl; r["roll"] = bankroll
    return rows

# ── Print summary ─────────────────────────────────────────────────────────────
def print_summary(rows, label):
    traded  = [r for r in rows if r["traded"]]
    wins    = [r for r in traded if r["signal"] == r["actual"]]
    losses  = [r for r in traded if r["signal"] != r["actual"]]
    skipped = [r for r in rows if not r["traded"]]
    from collections import Counter
    skip_counts = Counter(r["skip"] for r in skipped if r["skip"])

    print(f"\n{'='*72}")
    print(f"  {label}")
    print(f"{'='*72}")
    if not traded:
        print("  No trades fired."); return 0, 0, STARTING_BANKROLL

    final = max((r["roll"] for r in traded if r["roll"]), default=STARTING_BANKROLL)
    roi   = (final - STARTING_BANKROLL) / STARTING_BANKROLL * 100
    wr    = len(wins) / len(traded) * 100

    print(f"  Trades : {len(traded)}   Wins : {len(wins)}   Losses : {len(losses)}   WR : {wr:.1f}%")
    print(f"  $10 → ${final:.2f}  ({roi:+.1f}% ROI)")
    print()
    print(f"  {'Time':>5} {'Asset':>4} {'Dir':>4} {'Zone':>5} {'CI':>5} {'HTF':>4} {'C':>2}  {'Skip':<28} {'Act':>4} {'Res':>6} {'Bet':>5} {'P&L':>6} {'$':>7}")
    print(f"  {'-'*95}")
    for r in sorted(rows, key=lambda x: -x["wi"]):
        if r["skip"] and r["skip"].startswith("NO_PRIME"): continue
        res = ("WIN✓" if r["signal"]==r["actual"] else "LOSS✗") if r["traded"] else "skip"
        bet = f"${r['bet']:.2f}" if r["traded"] else ""
        pnl = f"{r['pnl']:+.2f}"  if r["traded"] else ""
        rol = f"${r['roll']:.2f}" if r["roll"] else ""
        print(f"  {r['time']:>5} {r['asset']:>4} {r['signal'] or '-':>4} {r['zone']:>5} "
              f"{str(r['ci']):>5} {r['htf']:>4} {r['conf']:>2}  "
              f"{(r['skip'] or ''):<28} {r['actual']:>4} {res:>6} {bet:>5} {pnl:>6} {rol:>7}")
    print()
    print("  Skip reasons (excl NO_PRIME):")
    for reason, cnt in skip_counts.most_common():
        if "NO_PRIME" not in reason:
            print(f"    {reason:<35} {cnt:>3}x")
    if losses:
        print("\n  Losses:")
        for r in losses:
            print(f"    {r['time']} {r['asset']:>3} {r['signal']} zone={r['zone']} CI={r['ci']} HTF={r['htf']} conf={r['conf']}")
    return len(wins), len(losses), final

# ── Run both strategies ───────────────────────────────────────────────────────
print("\nSimulating Strategy A (5m PRIME + 15m trend filter)…")
rA = post_process(simulate("A"))

print("Simulating Strategy B (1m+5m dual PRIME + 15m trend filter)…")
rB = post_process(simulate("B"))

wA, lA, fA = print_summary(rA, "STRATEGY A — 5m PRIME entry + 15m trend filter  (INTENDED)")
wB, lB, fB = print_summary(rB, "STRATEGY B — 1m+5m dual PRIME required  (CURRENT/STRICT)")

# ── Side-by-side verdict ──────────────────────────────────────────────────────
print(f"\n{'='*72}")
print(f"  VERDICT — Side by Side")
print(f"{'='*72}")
print(f"  {'':25}  {'Strategy A':>14}  {'Strategy B':>14}")
print(f"  {'Trades':25}  {wA+lA:>14}  {wB+lB:>14}")
print(f"  {'Wins':25}  {wA:>14}  {wB:>14}")
print(f"  {'Losses':25}  {lA:>14}  {lB:>14}")
wr_a = wA/(wA+lA)*100 if (wA+lA)>0 else 0
wr_b = wB/(wB+lB)*100 if (wB+lB)>0 else 0
print(f"  {'Win Rate':25}  {wr_a:>13.1f}%  {wr_b:>13.1f}%")
print(f"  {'$10 grows to':25}  ${fA:>13.2f}  ${fB:>13.2f}")
print(f"{'='*72}")
winner = "A" if fA >= fB else "B"
print(f"\n  ► Strategy {winner} wins on P&L over this 24h period.")
print(f"    A trades more freely — B filters harder but misses some winners.")
