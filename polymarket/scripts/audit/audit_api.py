#!/usr/bin/env python3
"""Ground-truth the new top-5 (post phantom-filter) and old top-5 (pre-fix) vs.
Polymarket's data-api. Compares:
  - /value           → current portfolio equity ($)
  - /public-profile  → volume, pnl, trade count from Polymarket's own books
  - /positions       → currently held unresolved positions (count, aggregate value)
  - /activity        → recent trade count in last 24h

If the NEW top-5 are legitimate, their /value should be reasonable (not $0)
and /public-profile.pnl should be directionally consistent with our closed_pnl.

If the OLD top-5 were phantom-farmers, their /value should be far below what
our daemon reported as closed_pnl — confirming the phantom-share diagnosis.
"""
import json, subprocess, urllib.parse
from pathlib import Path

BASE = 'https://data-api.polymarket.com'

def _curl(url):
    try:
        out = subprocess.run(['curl', '-sS', '--max-time', '15',
                              '-H', 'User-Agent: paisal-audit/1.0', url],
                             capture_output=True, text=True, timeout=20)
        if out.returncode != 0:
            return {'_error': out.stderr.strip() or f'curl rc={out.returncode}'}
        return json.loads(out.stdout)
    except Exception as e:
        return {'_error': str(e)}

NEW_TOP5 = [
    ('burnwall',       '0xcdb9d27afab5527d3962932e26f1fad152ec9e76'),
    ('nirre55',        '0xaf28fd24b76894f43dec66a9e9be2e76e4e6e26e'),  # guess; will re-read
    ('seneca111111',   '0xfd7a3cb8'),
    ('meta-pro',       '0x43b11dc8'),
    ('15m-money',      '0xa7acc121'),
]
OLD_TOP5 = [
    ('Tomitii',    '0x63ccc57b15b498ee7a4555bbc65beb38b30fcecd'),
    ('0xd2a2…',    '0xd2a2c1bafd59be4dc4abc780b58768a80419e3d2'),
    ('0xa233…',    '0xa233c4023b1208b65a1306b186e47e97ce66575c'),
    ('Imorpheus',  '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'),
    ('ekomOkyant', '0x09aedca3605e725655e314a29b28910e0ec555bc'),
]

def _get(path, **params):
    qs = urllib.parse.urlencode(params)
    url = f'{BASE}{path}?{qs}' if qs else f'{BASE}{path}'
    return _curl(url)

def audit(addr):
    addr = addr.lower()
    val = _get('/value', user=addr)
    prof = _get('/public-profile', address=addr)
    pos = _get('/positions', user=addr, limit=500, sizeThreshold=1)
    return {
        'value': val,
        'profile': prof,
        'n_positions': len(pos) if isinstance(pos, list) else 'err',
        'open_pos_value': (sum(float(p.get('currentValue',0)) for p in pos)
                            if isinstance(pos, list) else 'err'),
    }

# Fill missing addrs from the live wilson_leader.json
leader = json.load(open('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/wilson_leader.json'))
top = leader['ranked_by_wilson'][:5]
NEW_TOP5 = [(w.get('username') or w['name'], w['addr']) for w in top]

print(f"{'LABEL':<16}  {'ADDR':<12}  {'API /value':>12}  {'API pnl':>10}  {'API vol':>10}  {'pos#':>4}  {'open$':>8}  {'DAEMON pnl':>12}")
print('-' * 110)
# Build daemon pnl map
dmap = {w['addr'].lower(): w for w in leader['ranked_by_wilson']}
before = json.load(open('/tmp/wilson_leader_BEFORE.json'))
bmap   = {w['addr'].lower(): w for w in before['ranked_by_wilson']}

def fmt(x, p='+.2f'):
    if x is None or x == 'err': return '?'
    try:    return format(float(x), p)
    except: return '?'

print('─── NEW TOP-5 (post phantom-filter) ───')
for label, addr in NEW_TOP5:
    a = audit(addr)
    val = a['value']
    val_n = val[0].get('value') if isinstance(val, list) and val else val.get('value', val.get('_error','?'))
    prof_pnl = a['profile'].get('profit') if isinstance(a['profile'], dict) else '?'
    prof_vol = a['profile'].get('volume') if isinstance(a['profile'], dict) else '?'
    daemon_pnl = dmap.get(addr.lower(), {}).get('closed_pnl', '?')
    print(f"{label:<16}  {addr[:10]:<12}  ${fmt(val_n):>10}  ${fmt(prof_pnl):>8}  ${fmt(prof_vol,'.0f'):>8}  "
          f"{a['n_positions']:>4}  ${fmt(a['open_pos_value'],'.0f'):>6}  ${fmt(daemon_pnl):>10}")

print('\n─── OLD TOP-5 (pre-fix, now filtered out) ───')
for label, addr in OLD_TOP5:
    a = audit(addr)
    val = a['value']
    val_n = val[0].get('value') if isinstance(val, list) and val else val.get('value', val.get('_error','?'))
    prof_pnl = a['profile'].get('profit') if isinstance(a['profile'], dict) else '?'
    prof_vol = a['profile'].get('volume') if isinstance(a['profile'], dict) else '?'
    old_daemon_pnl = bmap.get(addr.lower(), {}).get('closed_pnl', '?')
    new_daemon_pnl = dmap.get(addr.lower(), {}).get('closed_pnl', '(filtered)')
    print(f"{label:<16}  {addr[:10]:<12}  ${fmt(val_n):>10}  ${fmt(prof_pnl):>8}  ${fmt(prof_vol,'.0f'):>8}  "
          f"{a['n_positions']:>4}  ${fmt(a['open_pos_value'],'.0f'):>6}  ${fmt(old_daemon_pnl):>10}  "
          f"(now: {new_daemon_pnl if new_daemon_pnl == '(filtered)' else fmt(new_daemon_pnl)})")
