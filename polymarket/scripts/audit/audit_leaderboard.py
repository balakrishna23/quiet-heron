#!/usr/bin/env python3
"""
Audit top-N leaderboard wallets by cross-referencing wilson_leader.json
scores against live Polymarket data-api (closed-positions, trades, activity).

Checks:
  A) Data accuracy — does our on-chain ROI match what data-api shows?
  B) Profitability — are these wallets actually winning on Polymarket?
  C) Red flags — perfect WR, suspiciously high ROI, spread-betting, etc.

TEST LAYER ONLY — uses data-api for verification, not production.
"""
from __future__ import annotations
import json, subprocess, sys, time, statistics
from pathlib import Path
from urllib.parse import urlencode
from datetime import datetime, timezone

HOME = Path.home()
LEADER = HOME / 'Documents/Claude/Projects/MoneyMachine/agents/wilson_leader.json'
DATA_API = 'https://data-api.polymarket.com'
TOP_N = 10


def curl_json(url: str, params: dict) -> list | dict | None:
    full = f"{url}?{urlencode(params)}"
    try:
        out = subprocess.check_output(
            ['curl', '-sS', '--max-time', '15', full],
            stderr=subprocess.DEVNULL)
        return json.loads(out)
    except Exception:
        return None


def audit_wallet(addr: str, our: dict) -> dict:
    """Audit one wallet against data-api."""
    result = {
        'addr': addr,
        'our_wilson': our.get('sd_score', 0),
        'our_wins': our.get('wins', 0),
        'our_losses': our.get('losses', 0),
        'our_roi_pct': our.get('avg_roi_pct', 0),
        'our_ev': our.get('ev_per_trade', 0),
        'our_closed_pnl': our.get('total_pnl', 0),
        'our_sharpe': our.get('sharpe', 0),
        'our_wr': our.get('win_rate', 0),
        'our_avg_entry': our.get('avg_entry_price', 0),
        'our_unique_mkts': our.get('unique_markets', 0),
        'our_form': our.get('recent_form', ''),
        'our_sd_trades': our.get('sd_trades', 0),
        'username': our.get('username') or our.get('name', addr[:10]),
    }

    # 1) Check if wallet exists on data-api
    traded = curl_json(f"{DATA_API}/traded", {'user': addr})
    api_traded = 0
    if isinstance(traded, dict):
        api_traded = int(traded.get('traded', 0))
    result['api_traded'] = api_traded
    result['api_indexed'] = api_traded > 0

    if not result['api_indexed']:
        result['api_note'] = 'NOT INDEXED on data-api — chain-only wallet'
        result['api_closed_count'] = 0
        result['api_closed_pnl'] = 0
        result['api_rois'] = []
        result['flags'] = []
        # Still check for flags based on our data
        flags = []
        if our.get('win_rate', 0) == 1.0:
            flags.append(f"PERFECT_WR({our['wins']}/{our['wins']})")
        if our.get('avg_roi_pct', 0) > 50:
            flags.append(f"HIGH_ROI({our['avg_roi_pct']:.1f}%)")
        if our.get('ev_per_trade', 0) < 0 and our.get('avg_roi_pct', 0) > 0:
            flags.append(f"EV_ROI_MISMATCH(ev={our['ev_per_trade']:.4f},roi={our['avg_roi_pct']:.1f}%)")
        result['flags'] = flags
        return result

    # 2) Closed positions — compute their actual ROI from API
    api_closed = []
    for off in (0, 50):
        res = curl_json(f"{DATA_API}/closed-positions",
                        {'user': addr, 'limit': 50, 'offset': off,
                         'sortBy': 'TIMESTAMP', 'sortDirection': 'DESC'})
        if isinstance(res, list):
            api_closed.extend(res)
        if not isinstance(res, list) or len(res) < 50:
            break

    api_rois = []
    api_pnl = 0.0
    api_wins = 0
    api_losses = 0
    for p in api_closed:
        bought = float(p.get('totalBought') or 0)
        rpnl = float(p.get('realizedPnl') or 0)
        api_pnl += rpnl
        if rpnl > 0:
            api_wins += 1
        else:
            api_losses += 1
        if bought > 0:
            api_rois.append(rpnl / bought)

    result['api_closed_count'] = len(api_closed)
    result['api_closed_pnl'] = round(api_pnl, 4)
    result['api_wins'] = api_wins
    result['api_losses'] = api_losses
    result['api_wr'] = round(api_wins / (api_wins + api_losses), 3) if (api_wins + api_losses) > 0 else 0
    result['api_avg_roi_pct'] = round(statistics.mean(api_rois) * 100, 2) if api_rois else 0
    result['api_median_roi_pct'] = round(statistics.median(api_rois) * 100, 2) if api_rois else 0
    result['api_rois'] = api_rois

    # 3) Recent trades — check activity
    trades = curl_json(f"{DATA_API}/trades",
                       {'user': addr, 'takerOnly': 'true', 'limit': 5})
    result['api_recent_taker_trades'] = len(trades) if isinstance(trades, list) else 0

    all_trades = curl_json(f"{DATA_API}/trades",
                           {'user': addr, 'takerOnly': 'false', 'limit': 5})
    result['api_recent_all_trades'] = len(all_trades) if isinstance(all_trades, list) else 0

    # 4) MAKER_REBATE check (is this wallet an MM?)
    mm_check = curl_json(f"{DATA_API}/activity",
                         {'user': addr, 'type': 'MAKER_REBATE', 'limit': 1})
    result['api_is_mm'] = isinstance(mm_check, list) and len(mm_check) > 0

    # 5) Flags
    flags = []

    # Perfect WR with our data
    if our.get('win_rate', 0) == 1.0:
        flags.append(f"PERFECT_WR({our['wins']}/0L)")

    # High ROI
    if our.get('avg_roi_pct', 0) > 50:
        flags.append(f"HIGH_ROI({our['avg_roi_pct']:.1f}%)")

    # EV vs ROI mismatch
    if our.get('ev_per_trade', 0) < 0 and our.get('avg_roi_pct', 0) > 0:
        flags.append(f"EV_ROI_MISMATCH(ev=${our['ev_per_trade']:.2f},roi=+{our['avg_roi_pct']:.1f}%)")

    # Our WR vs API WR divergence
    if result['api_indexed'] and abs(our.get('win_rate', 0) - result.get('api_wr', 0)) > 0.20:
        flags.append(f"WR_DIVERGE(ours={our['win_rate']:.2f},api={result['api_wr']:.3f})")

    # Our ROI vs API ROI divergence
    if result['api_indexed'] and api_rois:
        roi_diff = abs(our.get('avg_roi_pct', 0) - result['api_avg_roi_pct'])
        if roi_diff > 15:
            flags.append(f"ROI_DIVERGE(ours={our['avg_roi_pct']:.1f}%,api={result['api_avg_roi_pct']:.1f}%)")

    # Confirmed MM
    if result.get('api_is_mm'):
        flags.append("CONFIRMED_MM")

    # Low sample
    if our.get('sd_trades', 0) < 10:
        flags.append(f"LOW_SAMPLE(n={our['sd_trades']})")

    # Single market dominance
    if our.get('unique_markets', 0) > 0:
        top_mkt = our.get('top_market_pct', 0)
        if top_mkt > 0.5:
            flags.append(f"CONCENTRATED({top_mkt:.0%}_in_top_mkt)")

    result['flags'] = flags
    return result


def main():
    d = json.loads(LEADER.read_text())
    print(f"Source: {LEADER}")
    print(f"Generated: {d['generated_at']}")
    ranked = d.get('ranked_by_wilson', [])
    print(f"Total ranked: {len(ranked)}, auditing top {TOP_N}\n")

    results = []
    for i, w in enumerate(ranked[:TOP_N], 1):
        addr = w['addr']
        sys.stdout.write(f"[{i:2}/{TOP_N}] {addr[:10]} ({w.get('username') or w.get('name','')})...")
        sys.stdout.flush()
        r = audit_wallet(addr, w)
        results.append(r)
        flag_str = ', '.join(r['flags']) if r['flags'] else 'clean'
        print(f" {flag_str}")

    # Summary table
    print("\n" + "=" * 140)
    print("AUDIT SUMMARY — Top %d Leaderboard" % TOP_N)
    print("=" * 140)
    print("%-4s %-12s %-15s %4s/%1s  %7s  %7s  | %4s/%1s  %7s  %7s  %3s | %s" % (
        'RK', 'ADDR', 'NAME', 'W', 'L', 'OUR_ROI', 'OUR_EV',
        'W', 'L', 'API_ROI', 'API_MED', 'MM', 'FLAGS'))
    print("-" * 140)
    for i, r in enumerate(results, 1):
        if r['api_indexed']:
            api_part = "%4d/%d  %+6.1f%%  %+6.1f%%  %3s" % (
                r.get('api_wins', 0), r.get('api_losses', 0),
                r.get('api_avg_roi_pct', 0), r.get('api_median_roi_pct', 0),
                'YES' if r.get('api_is_mm') else 'no')
        else:
            api_part = "  —  not indexed on data-api    —  "

        flag_str = ', '.join(r['flags']) if r['flags'] else '—'
        print("%-4d %-12s %-15s %4d/%d  %+6.1f%%  %+6.2f  | %s | %s" % (
            i, r['addr'][:10], r['username'][:15],
            r['our_wins'], r['our_losses'],
            r['our_roi_pct'], r['our_ev'],
            api_part, flag_str))

    # Per-wallet deep dive
    print("\n" + "=" * 140)
    print("DEEP DIVE — per-wallet analysis")
    print("=" * 140)
    for i, r in enumerate(results, 1):
        print(f"\n--- #{i} {r['addr'][:10]} ({r['username']}) ---")
        print(f"  OUR: {r['our_wins']}W/{r['our_losses']}L  WR={r['our_wr']:.2f}  ROI={r['our_roi_pct']:+.1f}%  EV=${r['our_ev']:+.4f}  PnL=${r['our_closed_pnl']:+.4f}  Sharpe={r['our_sharpe']:.3f}")
        print(f"  OUR: {r['our_sd_trades']} sd_trades  {r['our_unique_mkts']} unique_mkts  avg_entry={r['our_avg_entry']:.4f}  form={r['our_form']}")
        if r['api_indexed']:
            print(f"  API: {r.get('api_wins',0)}W/{r.get('api_losses',0)}L  WR={r.get('api_wr',0):.3f}  mean_ROI={r.get('api_avg_roi_pct',0):+.1f}%  median_ROI={r.get('api_median_roi_pct',0):+.1f}%  PnL=${r['api_closed_pnl']:+.2f}  ({r['api_closed_count']} closed)")
            print(f"  API: traded={r['api_traded']} markets  taker_trades={r['api_recent_taker_trades']}  all_trades={r['api_recent_all_trades']}  MM={r.get('api_is_mm')}")
        else:
            print(f"  API: NOT INDEXED — chain-only address, no data-api cross-reference possible")

        if r['flags']:
            print(f"  FLAGS: {', '.join(r['flags'])}")
        else:
            print(f"  FLAGS: none — clean")

        # Verdict
        issues = []
        if 'PERFECT_WR' in ' '.join(r['flags']):
            issues.append("perfect WR — could be arb/hedge not caught by spread-bet detector")
        if 'EV_ROI_MISMATCH' in ' '.join(r['flags']):
            issues.append("positive ROI but negative EV — small wins, big losses")
        if 'WR_DIVERGE' in ' '.join(r['flags']):
            issues.append("our WR differs significantly from API — scoring window mismatch or data bug")
        if 'ROI_DIVERGE' in ' '.join(r['flags']):
            issues.append("our ROI differs significantly from API — possible phantom PnL or window effect")
        if not r['api_indexed']:
            issues.append("can't verify — not on data-api")
        if not issues:
            issues.append("LOOKS GOOD")
        for iss in issues:
            print(f"  VERDICT: {iss}")


if __name__ == '__main__':
    main()
