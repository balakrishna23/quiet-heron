#!/usr/bin/env python3
"""Deep inspection: simulate the exact daemon scoring for Imorpheus using
the local chain_trades.jsonl store. This tells us whether the daemon's
on-chain snapshot is MISSING trades for the 51 cids that don't close.
"""
import time, json, subprocess
orjson = json  # fallback
from collections import defaultdict
from pathlib import Path

ADDR = '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'.lower()
END_TS   = int(time.time())
START_TS = END_TS - 86400
SD_MAX_RESOLVE_SECS = 3600
AGENTS = Path('/sessions/sharp-tender-ritchie/mnt/MoneyMachine/agents')

# 1. Read chain_trades.jsonl in reverse (tail) until we have 24h of Imorpheus
imor_trades   = []   # exchange fills
imor_splits   = defaultdict(float)   # cid -> cumulative split usdc
imor_redeems  = defaultdict(float)   # cid -> cumulative redeem usdc
imor_merges   = defaultdict(float)

store = AGENTS / 'chain_trades.jsonl'
print(f"Scanning {store} ({store.stat().st_size / 1024**3:.2f} GB)...")

# Tail read — read last 500 MB of file; 24h window should fit easily
with open(store, 'rb') as f:
    f.seek(0, 2)
    size = f.tell()
    start = max(0, size - 4500 * 1024 * 1024)  # scan near-full file
    f.seek(start)
    f.readline()  # discard partial line
    count = 0
    for line in f:
        count += 1
        try:
            rec = orjson.loads(line)
        except Exception:
            continue
        ts = rec.get('ts', 0)
        if ts < START_TS:
            continue
        ev = rec.get('event', '')
        if ev in ('CHAIN_POSITION_SPLIT', 'CHAIN_PAYOUT_REDEMPTION', 'CHAIN_POSITIONS_MERGE'):
            if rec.get('stakeholder', '').lower() == ADDR:
                cid = rec.get('condition_id', '')
                amt = float(rec.get('amount_usdc', 0))
                if ev == 'CHAIN_POSITION_SPLIT':
                    imor_splits[cid] += amt
                elif ev == 'CHAIN_PAYOUT_REDEMPTION':
                    imor_redeems[cid] += amt
                else:
                    imor_merges[cid] += amt
        else:
            if rec.get('maker', '').lower() == ADDR:
                imor_trades.append(rec)
    print(f"  Scanned {count:,} lines from last 500MB")

print(f"\nImorpheus in chain store (24h window):")
print(f"  trades:    {len(imor_trades):,}")
print(f"  splits:    {len(imor_splits):,} cids, total ${sum(imor_splits.values()):.2f}")
print(f"  redeems:   {len(imor_redeems):,} cids, total ${sum(imor_redeems.values()):.2f}")
print(f"  merges:    {len(imor_merges):,} cids")

chain_cids = set(t.get('condition_id','') for t in imor_trades if t.get('condition_id'))
chain_cids.update(imor_splits.keys())
chain_cids.update(imor_redeems.keys())
chain_cids.discard('')
print(f"  unique cids touched on-chain: {len(chain_cids)}")

# 2. API access is blocked from sandbox — skip API fetch, use chain data only
api_cids = set()
print(f"\n(API fetch skipped — sandbox blocks polymarket.com; using chain-store only)")

# 3. Gap
missing_from_chain = api_cids - chain_cids
extra_in_chain = chain_cids - api_cids
print(f"\n  cids in API but NOT in chain store: {len(missing_from_chain)}")
print(f"  cids in chain store but NOT in API: {len(extra_in_chain)}")

# 4. Load resolved_markets, compute sd_resolved_cids
print("\nLoading resolved_markets.json...")
resolved = json.load(open(AGENTS/'resolved_markets.json'))
sd_resolved = set()
for cid, r in resolved.items():
    if not r.get('winning_token'): continue
    fs = r.get('first_seen', 0); ra = r.get('resolved_at', 0)
    if fs and ra:
        if (ra - fs) <= SD_MAX_RESOLVE_SECS:
            sd_resolved.add(cid)
    else:
        sd_resolved.add(cid)
print(f"  sd_resolved_cids: {len(sd_resolved):,}")

# 5. For each API cid: is it also in chain store? Is it SD-qualifying?
api_cids_in_chain       = api_cids & chain_cids
api_cids_sd             = api_cids & sd_resolved
api_cids_in_chain_sd    = api_cids & chain_cids & sd_resolved
print(f"\nImorpheus 24h breakdown from API side:")
print(f"  total cids traded (API):            {len(api_cids)}")
print(f"  ∈ chain store:                      {len(api_cids_in_chain)}")
print(f"  ∈ sd_resolved_cids:                 {len(api_cids_sd)}")
print(f"  ∈ chain store AND sd_resolved_cids: {len(api_cids_in_chain_sd)}")
print(f"  → These are the cids that SHOULD show as closed positions")
print()
print(f"Actual internal closed positions from wilson_leader:   39 (38W/1L)")
print(f"Expected from API intersect chain∩sd:                  {len(api_cids_in_chain_sd)}")
print(f"Gap:                                                    {len(api_cids_in_chain_sd) - 39}")

# 6. For the gap cids (should-close but don't): sample 10 to diagnose
gap_cids = api_cids_in_chain_sd
print(f"\n=== DEEP DIVE: sample of gap cids that should close ===")
sample = list(gap_cids)[:10]
chain_by_cid = defaultdict(list)
for t in imor_trades:
    chain_by_cid[t.get('condition_id','')].append(t)

for cid in sample:
    trs = chain_by_cid.get(cid, [])
    sp  = imor_splits.get(cid, 0)
    rd  = imor_redeems.get(cid, 0)
    r   = resolved.get(cid, {})
    wt  = r.get('winning_token', '')
    # Compute net shares per tid (chain side)
    shares = defaultdict(float)
    in_usd = out_usd = 0.0
    buy_shs_total = 0.0
    for t in trs:
        tid = t.get('token_id','')
        sh  = float(t.get('shares', 0))
        sz  = float(t.get('size_usdc', 0))
        fee = float(t.get('fee_usdc', 0))
        if t.get('side') == 'BUY':
            shares[tid] += sh; in_usd += sz + fee; buy_shs_total += sh
        else:
            shares[tid] -= sh; out_usd += max(sz - fee, 0)
    if sp > 0:
        in_usd += sp
        # we'd need outcome_tokens; approximate by split-adds-to-all-known-tids
    if rd > 0:
        out_usd += rd
        if wt: shares[wt] -= rd
    # Apply residual closure
    if wt:
        residual_before = sum(s for s in shares.values() if s > 1e-6)
        for tid, sh in list(shares.items()):
            if sh <= 1e-6: continue
            if tid == wt: out_usd += sh
            shares[tid] = 0.0
        residual_after = sum(s for s in shares.values() if s > 1e-6)
    else:
        residual_before = residual_after = -1
    pnl = out_usd - in_usd
    title = (trs[0].get('question','') if trs else '')[:45]
    print(f"  {title}")
    print(f"    cid={cid[:18]}… trades={len(trs)}  split=${sp:.2f}  redeem=${rd:.2f}")
    print(f"    in_usd=${in_usd:.2f}  out_usd=${out_usd:.2f}  pnl=${pnl:+.2f}")
    print(f"    residual_pre_close={residual_before:.2f}  post_close={residual_after:.2f}  buy_total={buy_shs_total:.2f}")
    would_close = (in_usd > 1e-6 and buy_shs_total > 1e-6 and residual_after <= max(1e-3, 1e-3*buy_shs_total))
    print(f"    would close: {would_close}  (expected: True — it's in API+chain+sd)")
