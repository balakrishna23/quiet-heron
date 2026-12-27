#!/usr/bin/env python3
"""Dual-side accounting audit.

Physical invariants for a single binary-outcome position:

  For each token_id held by the wallet at some point:
    shares_entered  = BUYS_shares(tid) + SPLITS_to(tid)
    shares_exited   = SELLS_shares(tid) + MERGES_from(tid) + REDEEMS(tid as winner)
    net_residual    = shares_entered - shares_exited
  and we require net_residual ≥ -ε  (can't sell shares you never had).

  Per-tid USDC ledger:
    usdc_spent_on_tid = BUYS_size(tid) + fees   # $ paid to acquire token A
    usdc_gained_on_tid = SELLS_size(tid) - fees + REDEEM(if winner)

  Per-cid PnL (ground truth, dual-side safe):
    pnl = Σ usdc_gained - Σ usdc_spent - split_cost + merge_proceeds

If pnl > (theoretical_max_win), we have a scoring bug.

  theoretical_max_win =
    (max shares ever held winning side) × 1.0
    − buy_cost_winning_side
    + sell_proceeds_losing_side
  − fees

Positions violating this are double-counted.
"""
import time, json
from pathlib import Path
from collections import defaultdict

import sys
ADDR = sys.argv[1].lower() if len(sys.argv) > 1 else '0x63ccc57b15b498ee7a4555bbc65beb38b30fcecd'.lower()
END_TS   = int(time.time())
START_TS = END_TS - 86400
SD_MAX_RESOLVE_SECS = 3600
AGENTS = Path('/sessions/sharp-tender-ritchie/mnt/MoneyMachine/agents')

resolved = json.load(open(AGENTS/'resolved_markets.json'))

# Ingest Tomitii events
trades, splits, redeems, merges = [], defaultdict(float), defaultdict(float), defaultdict(float)
store = AGENTS / 'chain_trades.jsonl'
print(f"Scanning {store.stat().st_size/1024**3:.1f}GB for Tomitii...")
with open(store, 'rb') as f:
    f.seek(0, 2)
    size = f.tell()
    f.seek(max(0, size - 4500*1024*1024))
    f.readline()
    for line in f:
        try: rec = json.loads(line)
        except: continue
        ts = rec.get('ts', 0)
        if ts < START_TS: continue
        ev = rec.get('event', '')
        if ev == 'CHAIN_PAYOUT_REDEMPTION':
            if rec.get('stakeholder','').lower() == ADDR:
                redeems[rec.get('condition_id','')] += float(rec.get('amount_usdc', 0))
        elif ev == 'CHAIN_POSITION_SPLIT':
            if rec.get('stakeholder','').lower() == ADDR:
                splits[rec.get('condition_id','')] += float(rec.get('amount_usdc', 0))
        elif ev == 'CHAIN_POSITIONS_MERGE':
            if rec.get('stakeholder','').lower() == ADDR:
                merges[rec.get('condition_id','')] += float(rec.get('amount_usdc', 0))
        else:
            if rec.get('maker','').lower() == ADDR:
                trades.append(rec)

# Per-cid per-tid ledger
per_cid = defaultdict(lambda: {
    'per_tid': defaultdict(lambda: {
        'buy_shares': 0.0, 'buy_usdc': 0.0, 'buy_fee': 0.0,
        'sell_shares': 0.0, 'sell_usdc': 0.0, 'sell_fee': 0.0,
    }),
    'split_usdc': 0.0,
    'redeem_usdc': 0.0,
    'merge_usdc': 0.0,
    'question': '',
    'last_ts': 0,
})

for t in trades:
    cid = t.get('condition_id',''); tid = t.get('token_id','')
    if not cid or not tid: continue
    sh = float(t.get('shares',0)); sz = float(t.get('size_usdc',0)); fee = float(t.get('fee_usdc',0))
    if sh <= 0: continue
    c = per_cid[cid]
    if not c['question']: c['question'] = t.get('question','')[:42]
    c['last_ts'] = max(c['last_ts'], t.get('ts', 0))
    row = c['per_tid'][tid]
    if t.get('side') == 'BUY':
        row['buy_shares'] += sh; row['buy_usdc'] += sz; row['buy_fee'] += fee
    else:
        row['sell_shares'] += sh; row['sell_usdc'] += sz; row['sell_fee'] += fee

for cid, v in splits.items():  per_cid[cid]['split_usdc']  = v
for cid, v in redeems.items(): per_cid[cid]['redeem_usdc'] = v
for cid, v in merges.items():  per_cid[cid]['merge_usdc']  = v

# Compute ground-truth PnL per cid and flag impossibilities
flags = []
ok_count = over_sell_count = impossible_count = 0
total_true_pnl = 0.0
total_daemon_pnl = 0.0

sd_resolved = set()
for c, r in resolved.items():
    if not r.get('winning_token'): continue
    fs = r.get('first_seen',0); ra = r.get('resolved_at',0)
    if (not fs or not ra) or (ra - fs) <= SD_MAX_RESOLVE_SECS:
        sd_resolved.add(c)

for cid, c in per_cid.items():
    if cid not in sd_resolved: continue
    r = resolved.get(cid, {})
    wt = r.get('winning_token', '')
    if not wt: continue

    # ── Daemon-style PnL (what wilson_leader computes) ───────────────────
    in_usd = c['split_usdc']
    out_usd = c['redeem_usdc']  # merge not added in daemon scoring currently
    shares_by_tid = defaultdict(float)
    # From splits, the daemon adds share=split_usdc to every outcome tok.
    # We don't have tokens list here without CLOB; approximate with seen tids.
    buy_shares_total = 0
    for tid, row in c['per_tid'].items():
        in_usd  += row['buy_usdc']  + row['buy_fee']
        out_usd += max(row['sell_usdc'] - row['sell_fee'], 0)
        shares_by_tid[tid] += row['buy_shares'] - row['sell_shares']
        buy_shares_total += row['buy_shares']
    # Approximate split-share add (daemon adds to all outcome tokens)
    if c['split_usdc'] > 0:
        for tid in list(shares_by_tid.keys()):
            shares_by_tid[tid] += c['split_usdc']
    shares_by_tid[wt] -= c['redeem_usdc']
    # Residual closure
    for tid, sh in list(shares_by_tid.items()):
        if sh > 1e-6:
            if tid == wt: out_usd += sh
            shares_by_tid[tid] = 0
    daemon_pnl = out_usd - in_usd

    # ── Physically-bounded "true" PnL ────────────────────────────────────
    # For each tid the wallet touched, max gross realizable:
    #   winning-side:  sell_proceeds + min(max_held, buy+split) × $1
    #   losing-side:   sell_proceeds + 0
    # Cost = buy_usdc (+fee) + allocated_split_cost
    # Note: we DON'T know split allocation per side from on-chain alone, but
    # the invariant holds regardless: split cost is $split/pair → both tids
    # get "free" shares worth $split in aggregate, summing to $split value.
    realized_sell = 0.0
    cost_buy      = 0.0
    winning_side_net_shares = 0.0   # after buys/sells, before split/redeem
    sells_of_losing = 0.0
    sells_of_winning = 0.0
    for tid, row in c['per_tid'].items():
        cost_buy     += row['buy_usdc'] + row['buy_fee']
        realized_sell += max(row['sell_usdc'] - row['sell_fee'], 0)
        if tid == wt:
            winning_side_net_shares = row['buy_shares'] - row['sell_shares']
            sells_of_winning += row['sell_shares']
        else:
            sells_of_losing += row['sell_shares']
    # Impossibility check: for each tid, sells <= buys + split_per_side
    impossibilities = []
    for tid, row in c['per_tid'].items():
        # A split gives each side "split_usdc" worth of shares (at $1 each).
        # So max sellable shares = buy_shares + split_usdc.
        max_sellable = row['buy_shares'] + c['split_usdc']
        if row['sell_shares'] > max_sellable + 1e-6:
            impossibilities.append((tid, row['sell_shares'], max_sellable))
    # Physically-bounded SELL: for each tid, sells can't exceed buys+split (each
    # side of a split is "split_usdc" shares). Extra sells are phantom — they
    # must come from untracked ERC-1155 transfers or wrapped receipts. Those
    # shares had an implicit cost (the seller paid for them elsewhere) so we
    # should SUBTRACT the phantom SELL proceeds from "true" PnL.
    phantom_sell_usdc = 0.0
    for tid, row in c['per_tid'].items():
        max_sellable = row['buy_shares'] + c['split_usdc']
        if row['sell_shares'] > max_sellable + 1e-6:
            excess_shares = row['sell_shares'] - max_sellable
            sell_avg_price = (row['sell_usdc'] / row['sell_shares']) if row['sell_shares'] > 0 else 0
            phantom_sell_usdc += excess_shares * sell_avg_price
    net_winning_residual = max(0, winning_side_net_shares + c['split_usdc']
                                  - c['redeem_usdc'])
    true_pnl = (realized_sell + c['redeem_usdc'] + c['merge_usdc']
                + net_winning_residual * 1.0
                - cost_buy - c['split_usdc']
                - phantom_sell_usdc)    # ← the key correction

    # Net both
    total_daemon_pnl += daemon_pnl
    total_true_pnl   += true_pnl

    diff = daemon_pnl - true_pnl
    if abs(diff) > 0.50:   # >$0.50 divergence
        flags.append((diff, cid, c, daemon_pnl, true_pnl, wt, impossibilities))

    if impossibilities:
        impossible_count += 1
    else:
        ok_count += 1

flags.sort(reverse=True)   # biggest divergence first

print(f"\n=== AUDIT SUMMARY (Tomitii 24h, {len(per_cid)} cids) ===")
print(f"  cids with physical impossibility (sells > buys+split): {impossible_count}")
print(f"  cids clean:                                             {ok_count}")
print(f"  ── PnL totals ──")
print(f"  daemon-style PnL:                   ${total_daemon_pnl:+,.2f}")
print(f"  chain-bounded 'true' PnL:           ${total_true_pnl:+,.2f}")
print(f"  divergence (over-credit by daemon): ${total_daemon_pnl - total_true_pnl:+,.2f}")

print(f"\n=== TOP 10 OVER-CREDITED POSITIONS ===")
print(f"{'diff':>10}  {'daemon':>10}  {'true':>10}  {'impossibility':<30}  question")
for diff, cid, c, d_pnl, t_pnl, wt, imps in flags[:10]:
    imp_str = ''
    if imps:
        tid, sold, maxable = imps[0]
        imp_str = f"sold {sold:.0f} ≤ {maxable:.0f}? NO"
    print(f"  ${diff:>+8.2f}  ${d_pnl:>+8.2f}  ${t_pnl:>+8.2f}  {imp_str:<30}  {c['question']}")

# Specific: show detail on the worst one
if flags:
    diff, cid, c, d_pnl, t_pnl, wt, imps = flags[0]
    print(f"\n=== DEEPEST CASE DETAIL — cid={cid[:20]}… ===")
    print(f"  {c['question']}")
    print(f"  winning_token: ...{wt[-8:]}")
    print(f"  split=${c['split_usdc']:.2f}  redeem=${c['redeem_usdc']:.2f}  merge=${c['merge_usdc']:.2f}")
    for tid, row in c['per_tid'].items():
        flag = '🏆 WIN' if tid == wt else '   '
        print(f"  tok…{tid[-8:]} {flag}  buy_shs={row['buy_shares']:>7.1f}  sell_shs={row['sell_shares']:>7.1f}  "
              f"buy_usdc=${row['buy_usdc']:>8.2f}  sell_usdc=${row['sell_usdc']:>8.2f}")
    print(f"  daemon PnL:     ${d_pnl:+,.2f}")
    print(f"  true-bound PnL: ${t_pnl:+,.2f}")
    print(f"  over-credit:    ${diff:+,.2f}")
