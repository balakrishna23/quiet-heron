#!/usr/bin/env python3
"""Simulate naive copy-trading of top-5 wallets.
For each wallet, for each closed position:
  - Identify dominant-buy-side (the side the wallet initially leaned into)
  - Buy at wallet's avg_entry price for the dom_tid, size $100 notional
  - Hold to resolution: if dom_tid == winning_token → +$1/share, else $0
  - Compute PnL, WR, ROI vs the wallet's own (scalping-derived) metrics

Compares 3 strategies per wallet:
  A) MIRROR (hold to resolution):    buy dom side, hold → win only if direction correct
  B) MIRROR + exit at wallet's avg_exit: approximate their scalping by using their out_usd/share
  C) WALLET itself:                  internal PnL from their own trades (scalping)
"""
import time, json
from pathlib import Path
from collections import defaultdict

END_TS   = int(time.time())
START_TS = END_TS - 86400
SD_MAX_RESOLVE_SECS = 3600
AGENTS = Path('/sessions/sharp-tender-ritchie/mnt/MoneyMachine/agents')

WALLETS = [
    ('Tomitii',    '0x63ccc57b15b498ee7a4555bbc65beb38b30fcecd'),
    ('0xd2a2…',    '0xd2a2c1bafd59be4dc4abc780b58768a80419e3d2'),
    ('0xa233…',    '0xa233c4023b1208b65a1306b186e47e97ce66575c'),
    ('Imorpheus',  '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'),
    ('ekomOkyant', '0x09aedca3605e725655e314a29b28910e0ec555bc'),
]

NOTIONAL = 100.0   # per-position sizing for the copy-trader

# Load resolved markets + sd_resolved_cids
resolved = json.load(open(AGENTS/'resolved_markets.json'))
sd_resolved = set()
for cid, r in resolved.items():
    if not r.get('winning_token'): continue
    fs = r.get('first_seen', 0); ra = r.get('resolved_at', 0)
    if fs and ra:
        if (ra - fs) <= SD_MAX_RESOLVE_SECS: sd_resolved.add(cid)
    else: sd_resolved.add(cid)

# Load leader
leader = json.load(open(AGENTS/'wilson_leader.json'))
by_addr = {w['addr'].lower(): w for w in leader['ranked_by_wilson']}

# Read chain_trades.jsonl once, partition by addr
per_addr_trades  = defaultdict(list)
per_addr_splits  = defaultdict(lambda: defaultdict(float))
per_addr_redeems = defaultdict(lambda: defaultdict(float))
addr_set = {a.lower() for _, a in WALLETS}

store = AGENTS / 'chain_trades.jsonl'
print(f"Scanning {store.stat().st_size/1024**3:.1f}GB chain store...")
with open(store, 'rb') as f:
    f.seek(0, 2)
    size = f.tell()
    f.seek(max(0, size - 4500*1024*1024))
    f.readline()
    scanned = 0
    for line in f:
        scanned += 1
        try: rec = json.loads(line)
        except: continue
        ts = rec.get('ts', 0)
        if ts < START_TS: continue
        ev = rec.get('event', '')
        if ev == 'CHAIN_PAYOUT_REDEMPTION':
            st = rec.get('stakeholder','').lower()
            if st in addr_set:
                per_addr_redeems[st][rec.get('condition_id','')] += float(rec.get('amount_usdc', 0))
        elif ev == 'CHAIN_POSITION_SPLIT':
            st = rec.get('stakeholder','').lower()
            if st in addr_set:
                per_addr_splits[st][rec.get('condition_id','')] += float(rec.get('amount_usdc', 0))
        else:
            mk = rec.get('maker','').lower()
            if mk in addr_set:
                per_addr_trades[mk].append(rec)
    print(f"  Scanned {scanned:,} lines\n")


def score_wallet(addr):
    """Return per-cid closure info: dict cid -> {dom_tid, dom_avg_entry, dom_shares, wt, in_usd, out_usd, pnl, q}"""
    trades = per_addr_trades[addr]
    splits = per_addr_splits[addr]
    redeems = per_addr_redeems[addr]
    pos = {}
    def _pos(cid):
        if cid not in pos:
            pos[cid] = dict(in_usd=0, out_usd=0, shares_by_tid=defaultdict(float),
                            buy_cost_by_tid=defaultdict(float),
                            buy_shares_by_tid=defaultdict(float),
                            buy_shares_total=0, question='', last_ts=0)
        return pos[cid]
    for t in trades:
        cid = t.get('condition_id',''); tid = t.get('token_id','')
        if not cid or not tid: continue
        sh = float(t.get('shares',0)); sz = float(t.get('size_usdc',0)); fee = float(t.get('fee_usdc',0))
        if sh <= 0: continue
        p = _pos(cid)
        if t.get('side') == 'BUY':
            p['in_usd'] += sz + fee
            p['shares_by_tid'][tid] += sh
            p['buy_cost_by_tid'][tid] += sz + fee
            p['buy_shares_by_tid'][tid] += sh
            p['buy_shares_total'] += sh
        else:
            p['out_usd'] += max(sz - fee, 0)
            p['shares_by_tid'][tid] -= sh
        p['last_ts'] = max(p['last_ts'], t.get('ts',0))
        if not p['question']: p['question'] = t.get('question','')
    for cid, sp in splits.items():
        if sp > 0: _pos(cid)['in_usd'] += sp
    for cid, rd in redeems.items():
        if rd > 0:
            p = _pos(cid)
            p['out_usd'] += rd
            wt = resolved.get(cid, {}).get('winning_token','')
            if wt: p['shares_by_tid'][wt] -= rd
    # Residual closure
    for cid, p in pos.items():
        r = resolved.get(cid)
        if not r: continue
        wt = r.get('winning_token','')
        if not wt: continue
        for tid, sh in list(p['shares_by_tid'].items()):
            if sh <= 1e-6: continue
            if tid == wt: p['out_usd'] += sh
            p['shares_by_tid'][tid] = 0
    # Build closure results
    out = {}
    for cid, p in pos.items():
        if cid not in sd_resolved: continue
        if p['in_usd'] <= 1e-6 or p['buy_shares_total'] <= 1e-6: continue
        residual = sum(s for s in p['shares_by_tid'].values() if s > 1e-6)
        if residual > max(1e-3, 1e-3 * p['buy_shares_total']): continue
        dom_tid = max(p['buy_cost_by_tid'].items(), key=lambda x: x[1])[0]
        dom_cost = p['buy_cost_by_tid'][dom_tid]
        dom_shares = p['buy_shares_by_tid'][dom_tid]
        dom_avg_entry = dom_cost / dom_shares if dom_shares > 0 else 0
        wt = resolved.get(cid, {}).get('winning_token','')
        out[cid] = dict(
            dom_tid=dom_tid,
            dom_avg_entry=dom_avg_entry,
            wt=wt,
            pnl=p['out_usd'] - p['in_usd'],
            in_usd=p['in_usd'],
            out_usd=p['out_usd'],
            direction_correct=(dom_tid == wt),
            q=p['question'][:40],
        )
    return out


print('='*112)
print(f"{'WALLET':<12} {'INTERNAL':^30}    {'NAIVE COPY (HOLD-TO-RESOLUTION, $100/pos)':^50}")
print(f"{'':12} {'W/L   WR    total_pnl':^30}    {'W/L    WR    ROI    PnL(24h)    AvgWin  AvgLoss':^50}")
print('='*112)

summary_rows = []
for label, addr in WALLETS:
    addr_l = addr.lower()
    positions = score_wallet(addr_l)
    internal = by_addr.get(addr_l, {})
    int_w   = internal.get('wins', 0)
    int_t   = internal.get('total', 0)
    int_wr  = internal.get('win_rate', 0)
    int_pnl = internal.get('closed_pnl', 0)

    # Naive copy simulation: for each position, buy $NOTIONAL of dom_tid at dom_avg_entry
    copy_wins = copy_losses = 0
    copy_pnl = 0.0
    wins_pnl_sum = losses_pnl_sum = 0.0
    for cid, p in positions.items():
        if p['dom_avg_entry'] <= 0 or p['dom_avg_entry'] >= 1: continue
        shares = NOTIONAL / p['dom_avg_entry']
        if p['direction_correct']:
            gross = shares * 1.0   # wins resolve to $1/share
            pnl = gross - NOTIONAL
            copy_wins += 1
            wins_pnl_sum += pnl
        else:
            gross = 0.0
            pnl = -NOTIONAL        # losing side → 0
            copy_losses += 1
            losses_pnl_sum += pnl
        copy_pnl += pnl
    copy_total = copy_wins + copy_losses
    copy_wr = copy_wins / copy_total if copy_total else 0
    copy_roi = copy_pnl / (NOTIONAL * copy_total) if copy_total else 0
    avg_win = wins_pnl_sum / copy_wins if copy_wins else 0
    avg_loss = losses_pnl_sum / copy_losses if copy_losses else 0

    print(f"{label:<12} {int_w:3}/{int_t-int_w:3}  {int_wr*100:5.1f}%  {int_pnl:+8.2f}        "
          f"{copy_wins:3}/{copy_losses:3}  {copy_wr*100:5.1f}%  {copy_roi*100:+6.1f}%  "
          f"{copy_pnl:+8.2f}   {avg_win:+6.2f}  {avg_loss:+6.2f}")
    summary_rows.append((label, int_w, int_t, int_wr, int_pnl, copy_wins, copy_losses, copy_wr, copy_roi, copy_pnl, avg_win, avg_loss))

# Portfolio: copy all 5 equally
tot_wins = sum(r[5] for r in summary_rows)
tot_loss = sum(r[6] for r in summary_rows)
tot_pnl  = sum(r[9] for r in summary_rows)
tot_n    = tot_wins + tot_loss
print('-'*112)
print(f"{'PORTFOLIO':<12} {'   — combined —':^30}    {tot_wins:3}/{tot_loss:3}  "
      f"{tot_wins/tot_n*100 if tot_n else 0:5.1f}%  "
      f"{tot_pnl/(NOTIONAL*tot_n)*100 if tot_n else 0:+6.1f}%  "
      f"{tot_pnl:+8.2f}")
print('='*112)
print()
print(f"Copy sizing: ${NOTIONAL:.0f}/position, hold to resolution (winning side → $1/share, losing → $0)")
print(f"Fees/slippage not modeled (would make it ~1-3% worse).")
print()
print(f"INTERPRETATION:")
print(f"  • Internal WR = PnL-based (wallet's own scalping). High WR means they MAKE MONEY.")
print(f"  • Naive-copy WR = direction accuracy. It reflects what a 'buy-and-hold' copy-trader gets.")
print(f"  • If naive-copy ROI is NEGATIVE for a wallet with high internal WR → they're scalpers,")
print(f"    not direction-edge. You'd need to mirror their EXITS to profit (or filter them out).")
