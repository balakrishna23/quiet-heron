#!/usr/bin/env python3
"""
Retrospective backtest of Rules 1+2 as a DISCOVER gate, against real copy history.

Universe: every wallet in copy_score.json (we know the ground-truth copy outcome).
For each, we query Polymarket data-api (TEST LAYER only — production is chain-based)
to compute what our gate WOULD have said at the time we first copied them.

Rule 1 (copyable signal):
  - Had any taker trade in their history            (/trades?takerOnly=true)
  - Was active in the 7d BEFORE first_copy_ts       (/activity?type=TRADE)

Rule 2 (≥10% per trade):
  - Mean or median ROI across N closed positions
    dated STRICTLY BEFORE first_copy_ts             (/closed-positions)
  - No lookahead: we only use info available at decision time.

Knob sweep: {mean, median} × {N >= 5, 10, 20} = 6 cells.
For each cell we report precision / recall / cumulative $PnL vs no-filter baseline.
"""
from __future__ import annotations

import json, os, sys, time, subprocess, statistics
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

HOME = Path.home()
_DEFAULT_SCORE = HOME / 'Documents/Claude/Projects/MoneyMachine/agents/copy_score.json'
SCORE_PATH = Path(os.environ.get('PAISAL_COPY_SCORE_PATH', _DEFAULT_SCORE))

DATA_API = 'https://data-api.polymarket.com'
TIMEOUT  = 15

# Ground truth: Rule 2 target
TARGET_ROI_PCT = 10.0


def curl_json(url: str, params: dict) -> list | dict | None:
    """data-api via curl (Python 3.14 SSL issue workaround)."""
    full = f"{url}?{urlencode(params)}"
    try:
        out = subprocess.check_output(
            ['curl', '-sS', '--max-time', str(TIMEOUT), full],
            stderr=subprocess.DEVNULL,
        )
        return json.loads(out)
    except Exception:
        return None


def parse_ts(s: str | float | int | None) -> float | None:
    if s is None or s == '':
        return None
    if isinstance(s, (int, float)):
        return float(s)
    try:
        return datetime.fromisoformat(str(s).replace('Z', '+00:00')).timestamp()
    except Exception:
        return None


def first_copy_ts(entry: dict) -> float | None:
    tss = []
    for o in entry.get('recent_copy_outcomes') or []:
        t = parse_ts(o.get('ts'))
        if t is not None:
            tss.append(t)
    return min(tss) if tss else None


def has_taker_history(addr: str, before_ts: float | None) -> bool:
    """Rule 1a: any taker trade at all (optionally before cutoff)."""
    res = curl_json(f"{DATA_API}/trades",
                    {'user': addr, 'takerOnly': 'true', 'limit': 50})
    if not isinstance(res, list) or not res:
        return False
    if before_ts is None:
        return True
    for r in res:
        t = parse_ts(r.get('timestamp'))
        if t is not None and t < before_ts:
            return True
    return False


def was_active_7d_before(addr: str, before_ts: float) -> bool:
    """Rule 1b: ≥1 TRADE in the 7d prior to first_copy_ts."""
    start = int(before_ts - 7 * 86400)
    end   = int(before_ts)
    res = curl_json(f"{DATA_API}/activity",
                    {'user': addr, 'type': 'TRADE',
                     'start': start, 'end': end, 'limit': 1})
    return isinstance(res, list) and len(res) > 0


def closed_rois_before(addr: str, before_ts: float | None) -> list[float]:
    """
    Rule 2 signal: list of realizedPnl/totalBought for closed positions
    dated strictly BEFORE before_ts. Paginates up to 200 rows.
    """
    rois: list[float] = []
    for off in (0, 50, 100, 150):
        res = curl_json(f"{DATA_API}/closed-positions",
                        {'user': addr, 'limit': 50, 'offset': off,
                         'sortBy': 'TIMESTAMP', 'sortDirection': 'DESC'})
        if not isinstance(res, list) or not res:
            break
        for p in res:
            if before_ts is not None:
                t = parse_ts(p.get('timestamp'))
                if t is None or t >= before_ts:
                    continue
            bought = float(p.get('totalBought') or 0)
            rpnl   = float(p.get('realizedPnl') or 0)
            if bought > 0:
                rois.append(rpnl / bought)
        if len(res) < 50:
            break
    return rois


def classify(rois: list[float], stat: str, thresh_pct: float) -> bool | None:
    if not rois:
        return None  # no data
    v = statistics.mean(rois) if stat == 'mean' else statistics.median(rois)
    return (v * 100.0) >= thresh_pct


def main() -> None:
    cs = json.loads(SCORE_PATH.read_text())
    scores = cs.get('scores', cs)

    # Pull per-wallet ground truth + features.
    wallets = []
    for addr, s in scores.items():
        if not isinstance(s, dict):
            continue
        cr = int(s.get('copy_resolved', 0) or 0)
        if cr < 1:
            continue
        inv = float(s.get('total_invested', 0) or 0)
        ret = float(s.get('total_returned', 0) or 0)
        pnl = float(s.get('copy_pnl', 0) or 0)
        actual_roi = float(s.get('avg_roi_pct', 0) or 0)
        fct = first_copy_ts(s)
        wallets.append({
            'addr': addr, 'cr': cr, 'inv': inv, 'ret': ret, 'pnl': pnl,
            'actual_roi': actual_roi, 'first_copy_ts': fct,
            'actual_pass': actual_roi >= TARGET_ROI_PCT,
        })

    print(f"Source: {SCORE_PATH}")
    print(f"Wallets in backtest: {len(wallets)}")
    print(f"Actual profitable (avg_roi_pct >= {TARGET_ROI_PCT}%): "
          f"{sum(1 for w in wallets if w['actual_pass'])}/{len(wallets)}")
    print()
    print("Fetching Polymarket data-api features per wallet (temporally gated)...")
    print()

    # Per-wallet feature extraction
    for i, w in enumerate(wallets, 1):
        addr, fct = w['addr'], w['first_copy_ts']
        w['taker_ok']  = has_taker_history(addr, fct)
        w['active_ok'] = was_active_7d_before(addr, fct) if fct else False
        w['rois']      = closed_rois_before(addr, fct)
        w['n_closed']  = len(w['rois'])
        sys.stdout.write(
            f"  [{i:2}/{len(wallets)}] {addr[:10]}  "
            f"first_copy={datetime.fromtimestamp(fct, tz=timezone.utc).strftime('%Y-%m-%d') if fct else '—':<10}  "
            f"taker={'Y' if w['taker_ok'] else 'N'}  "
            f"active={'Y' if w['active_ok'] else 'N'}  "
            f"n_closed={w['n_closed']:>3}  "
            f"actual_roi={w['actual_roi']:+6.1f}%  "
            f"{'PROFIT' if w['actual_pass'] else 'LOSS '}\n"
        )
        sys.stdout.flush()

    # Rule-1 gate (binary, not swept)
    def r1_pass(w):
        return w['taker_ok'] and w['active_ok']

    # Knob sweep for Rule 2
    combos = [
        ('mean',   5),  ('median', 5),
        ('mean',  10),  ('median', 10),
        ('mean',  20),  ('median', 20),
    ]

    print()
    print("=" * 112)
    print("KNOB SWEEP — Rules 1+2 vs no-filter baseline")
    print("=" * 112)
    print(f"{'STAT':<7}{'N_MIN':<6}{'PASS':<6}{'TP':<4}{'FP':<4}{'FN':<4}{'TN':<4}"
          f"{'PREC':>7}{'REC':>7}   {'$IN_KEPT':>10}{'$OUT_KEPT':>11}"
          f"{'$PNL_KEPT':>11}{'ROI_KEPT':>10}   NO_DATA")
    print("-" * 112)

    # baseline: no filter
    base_inv = sum(w['inv'] for w in wallets)
    base_ret = sum(w['ret'] for w in wallets)
    base_pnl = sum(w['pnl'] for w in wallets)
    base_roi = (base_pnl / base_inv * 100.0) if base_inv > 0 else 0.0
    print(f"{'—':<7}{'—':<6}{len(wallets):<6}"
          f"{'—':<4}{'—':<4}{'—':<4}{'—':<4}"
          f"{'—':>7}{'—':>7}   "
          f"${base_inv:>8.2f}  ${base_ret:>8.2f}  ${base_pnl:>+8.2f}"
          f"  {base_roi:>+7.2f}%   (baseline: no filter)")

    for stat, n_min in combos:
        tp = fp = fn = tn = no_data = 0
        pass_inv = pass_ret = pass_pnl = 0.0
        pass_count = 0
        for w in wallets:
            if not r1_pass(w):
                # Rule 1 fails → we wouldn't have copied → count as drop
                if w['actual_pass']: fn += 1
                else:                tn += 1
                continue
            if w['n_closed'] < n_min:
                no_data += 1
                # treat as drop (no data → we can't assert ≥10%)
                if w['actual_pass']: fn += 1
                else:                tn += 1
                continue
            r2 = classify(w['rois'], stat, TARGET_ROI_PCT)
            if r2:
                pass_count += 1
                pass_inv += w['inv']; pass_ret += w['ret']; pass_pnl += w['pnl']
                if w['actual_pass']: tp += 1
                else:                fp += 1
            else:
                if w['actual_pass']: fn += 1
                else:                tn += 1
        prec = (tp / (tp + fp)) if (tp + fp) else 0.0
        rec  = (tp / (tp + fn)) if (tp + fn) else 0.0
        roi_kept = (pass_pnl / pass_inv * 100.0) if pass_inv > 0 else 0.0
        print(f"{stat:<7}{n_min:<6}{pass_count:<6}"
              f"{tp:<4}{fp:<4}{fn:<4}{tn:<4}"
              f"{prec*100:>6.1f}%{rec*100:>6.1f}%   "
              f"${pass_inv:>8.2f}  ${pass_ret:>8.2f}  ${pass_pnl:>+8.2f}"
              f"  {roi_kept:>+7.2f}%   {no_data}")

    print("=" * 112)
    print("\nLegend:")
    print("  TP = rule passes AND wallet was actually profitable (avg_roi_pct ≥ 10%)")
    print("  FP = rule passes but wallet lost / <10%  (we would STILL copy a bad one)")
    print("  FN = rule drops but wallet was actually profitable  (edge missed)")
    print("  TN = rule drops AND wallet was unprofitable  (correctly filtered)")
    print("  NO_DATA = Rule 1 passed but <N_MIN pre-copy closed positions (counted as drop)")
    print("  $PNL_KEPT = net $ we would have captured copying ONLY the pass-list")


if __name__ == '__main__':
    main()
