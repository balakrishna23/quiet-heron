#!/usr/bin/env python3
"""
Rank wallets by the user's two rules, sourced from REAL copy-trade history:

  Rule 1: "We should be able to copy them"
          → copy_resolved >= 1 (we have actually copied them at least once
          and the market resolved, so we know if we won or lost)

  Rule 2: "We should make at least 10% per trade"
          → avg_roi_pct in copy_score >= 10%
          (this is measured on OUR copies — actual $1.20 in, real $ out.)

Source: agents/copy_score.json
No network calls. Pure read.
"""
from __future__ import annotations

import json, os, sys, time
from pathlib import Path

HOME = Path.home()
_DEFAULT_SCORE = HOME / 'Documents/Claude/Projects/MoneyMachine/agents/copy_score.json'
SCORE_PATH = Path(os.environ.get('PAISAL_COPY_SCORE_PATH', _DEFAULT_SCORE))

MIN_COPY_RESOLVED = 1       # Rule 1: at least 1 resolved copy
MIN_AVG_ROI_PCT   = 10.0    # Rule 2: ≥10% per trade


def main() -> None:
    cs = json.loads(SCORE_PATH.read_text())
    scores = cs.get('scores', cs)

    rows = []
    for addr, s in scores.items():
        if not isinstance(s, dict):
            continue
        cr = int(s.get('copy_resolved', 0) or 0)
        if cr < MIN_COPY_RESOLVED:
            continue
        cw = int(s.get('copy_wins', 0) or 0)
        wr = cw / cr if cr else 0
        pnl = float(s.get('copy_pnl', 0) or 0)
        roi = float(s.get('avg_roi_pct', 0) or 0)   # the decisive metric
        inv = float(s.get('total_invested', 0) or 0)
        ret = float(s.get('total_returned', 0) or 0)
        cool_until = float(s.get('cooldown_until', 0) or 0)
        cooling = cool_until > time.time()
        name = s.get('name', addr[:10])
        rows.append({
            'addr': addr, 'name': name,
            'cr': cr, 'cw': cw, 'wr': wr,
            'pnl': pnl, 'roi': roi,
            'inv': inv, 'ret': ret, 'cooling': cooling,
        })

    rows.sort(key=lambda r: (-r['roi'], -r['cr']))

    print(f"Source: {SCORE_PATH}")
    print(f"Wallets with any resolved copy: {len(rows)}\n")
    print(f"{'RANK':<4}  {'ADDR':<12}  {'CR':>3}  {'CW':>3}  {'WR%':>5}  "
          f"{'OUR ROI':>8}  {'$IN':>7}  {'$OUT':>7}  {'$PNL':>7}  {'VERDICT'}")
    print('-' * 95)
    survivors = 0
    for i, r in enumerate(rows, 1):
        passes = r['roi'] >= MIN_AVG_ROI_PCT and not r['cooling']
        if passes:
            survivors += 1
            tag = 'PASS'
        else:
            reason = []
            if r['roi'] < MIN_AVG_ROI_PCT:
                reason.append(f'roi {r["roi"]:.1f}% < {MIN_AVG_ROI_PCT:.0f}%')
            if r['cooling']:
                reason.append('in cooldown')
            tag = 'drop: ' + ', '.join(reason)
        print(f"{i:<4}  {r['addr'][:10]:<12}  "
              f"{r['cr']:>3}  {r['cw']:>3}  {r['wr']*100:>4.0f}%  "
              f"{r['roi']:>+7.1f}%  "
              f"${r['inv']:>5.2f}  ${r['ret']:>5.2f}  ${r['pnl']:>+6.2f}  "
              f"{tag}")

    print()
    print('=' * 95)
    print(f"SURVIVORS (meet Rule 1 + Rule 2): {survivors} / {len(rows)}")
    print('=' * 95)

    # Aggregate numbers
    total_inv = sum(r['inv'] for r in rows)
    total_ret = sum(r['ret'] for r in rows)
    total_pnl = sum(r['pnl'] for r in rows)
    total_cr  = sum(r['cr']  for r in rows)
    print()
    print(f"Cumulative across all {len(rows)} copied wallets:")
    print(f"  total copies resolved:  {total_cr}")
    print(f"  total invested:         ${total_inv:,.2f}")
    print(f"  total returned:         ${total_ret:,.2f}")
    print(f"  net P&L:                ${total_pnl:+,.2f}")
    if total_inv > 0:
        print(f"  overall ROI:            {total_pnl/total_inv*100:+.2f}%")


if __name__ == '__main__':
    main()
