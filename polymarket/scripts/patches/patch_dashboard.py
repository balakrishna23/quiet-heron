import math

path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/dashboard.py'
with open(path, 'r') as f:
    c = f.read()
orig = len(c)
changes = []

# ── Change 1: Replace "You" row (reads funder_stats) with journal-based data ─
old1_inner = '# My Wallet row'
si = c.find(old1_inner)
if si < 0:
    print('MISS: My Wallet row comment not found')
else:
    # Walk back to start of comment line (includes the # ── prefix)
    si = c.rfind('\n', 0, si) + 1
    # Find end of the block: lb_body += _my_row
    end_inner = 'lb_body += _my_row'
    ei = c.find(end_inner, si)
    if ei < 0:
        print('MISS: lb_body += _my_row not found')
    else:
        end_pos = c.find('\n', ei) + 1
        print(f'Block 1: bytes {si}-{end_pos}')

        replacement1 = (
            '# \u2500\u2500 My Wallet row \u2014 pinned at bottom of leaderboard \u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\n'
            '# Read from copy_trade_journal.jsonl (already loaded above) rather than\n'
            '# funder_stats from wilson_leader.json which only sees on-chain trades\n'
            '# where token_id->condition_id mapping was available at agent start.\n'
            '_my_wins   = len(wins)\n'
            '_my_losses = len(losses)\n'
            '_my_total  = _my_wins + _my_losses\n'
            'if _my_total > 0:\n'
            '    _my_wr   = _my_wins / _my_total\n'
            '    _my_pnl  = total_pnl\n'
            '    _my_dep  = total_dep\n'
            '    _my_roi  = (_my_pnl / _my_dep * 100) if _my_dep > 0 else 0.0\n'
            '    # Wilson lower bound (95% CI)\n'
            '    _z = 1.96\n'
            '    _ph = _my_wr\n'
            '    _my_ws = ((_ph + _z*_z/(2*_my_total)\n'
            '               - _z * math.sqrt((_ph*(1-_ph) + _z*_z/(4*_my_total))/_my_total))\n'
            '              / (1 + _z*_z/_my_total))\n'
            '    _conf    = (\' <span class="dim" title="\' + str(_my_total)\n'
            '               + \' resolved \u2014 need 8+ for reliable Wilson">(\' + str(_my_total) + \' trades)</span>\')\\\n'
            '               if _my_total < 8 else ""\n'
            '    _pnl_cls  = "pos" if _my_pnl >= 0 else "neg"\n'
            '    _pnl_sgn  = "+" if _my_pnl > 0 else ""\n'
            '    _roi_cls  = "pos" if _my_roi > 0 else ("neg" if _my_roi < 0 else "")\n'
            '    _roi_sgn  = "+" if _my_roi > 0 else ""\n'
            '    _my_pnl_h = f\'<span class="{_pnl_cls}">{_pnl_sgn}${_my_pnl:,.2f}</span>\'\n'
            '    _my_roi_h = f\'<span class="{_roi_cls}">{_roi_sgn}{_my_roi:.1f}%</span>\'\n'
            '    _my_row   = (\n'
            '        \'        <tr style="background:#0d1f30;border-top:2px solid #1f6feb">\'\n'
            '        f\'<td style="border-right:2px solid #30363d">&#128100;</td>\'\n'
            '        f\'<td class="mono" style="border-right:2px solid #30363d"><strong>You</strong>{_conf}</td>\'\n'
            '        f\'<td style="border-right:2px solid #30363d"><div class="bar-wrap"><div class="bar" style="width:{min(_my_ws*100,100):.1f}%"></div><span>{_my_ws:.3f}</span></div></td>\'\n'
            '        f\'<td class="their">{_my_wr*100:.1f}%</td>\'\n'
            '        f\'<td class="their">{_my_wins} / {_my_total}</td>\'\n'
            '        f\'<td class="their">{_my_roi_h}</td>\'\n'
            '        f\'<td class="their" style="border-right:2px solid #30363d">{_my_pnl_h}</td>\'\n'
            '        \'<td class="ours" colspan="6" style="color:#8b949e;font-style:italic;text-align:center">\u2014 your copy-trade results (journal) \u2014</td>\'\n'
            '        \'</tr>\'\n'
            '    )\n'
            '    lb_body += _my_row\n'
        )
        c = c[:si] + replacement1 + c[end_pos:]
        changes.append('1. "You" row now reads from journal wins/losses/pnl')

# ── Change 2: Replace _our_form_raw source (funder_stats) with journal ───────
old2 = (
    '# Build our own wallet\'s last-15 from on-chain funder_stats (same source as "You" row)\n'
    '_fs_rf = leader.get("funder_stats", {}).get("recent_form", "")\n'
    '_our_form_raw = list(_fs_rf)[-15:]        # str "WLW" -> [\'W\',\'L\',\'W\']\n'
    '_our_wins_15 = _our_form_raw.count("W")'
)
new2 = (
    '# Build our own wallet\'s last-15 from the copy_trade_journal (same source as "You" row)\n'
    '_sorted_resolved = sorted(resolved, key=lambda e: e.get("ts", ""))\n'
    '_our_form_raw = ["W" if e.get("event") == "WIN" else "L" for e in _sorted_resolved][-15:]\n'
    '_our_wins_15 = _our_form_raw.count("W")'
)
if old2 in c:
    c = c.replace(old2, new2, 1)
    changes.append('2. _our_form_raw now derived from journal')
else:
    # Try looser match without the arrow comment
    old2b = (
        '_fs_rf = leader.get("funder_stats", {}).get("recent_form", "")\n'
        '_our_form_raw = list(_fs_rf)[-15:]'
    )
    if old2b in c:
        idx2 = c.find(old2b)
        # Find start of line
        line_start = c.rfind('\n', 0, idx2) + 1
        end2 = c.find('\n', c.find('_our_wins_15', idx2)) + 1
        replacement2 = (
            '# Build our own wallet\'s last-15 from the copy_trade_journal (same source as "You" row)\n'
            '_sorted_resolved = sorted(resolved, key=lambda e: e.get("ts", ""))\n'
            '_our_form_raw = ["W" if e.get("event") == "WIN" else "L" for e in _sorted_resolved][-15:]\n'
            '_our_wins_15 = _our_form_raw.count("W")\n'
        )
        c = c[:line_start] + replacement2 + c[end2:]
        changes.append('2. _our_form_raw now derived from journal (fallback match)')
    else:
        changes.append('2. MISS: _our_form_raw funder_stats line')

with open(path, 'w') as f:
    f.write(c)

print('Changes applied:')
for ch in changes:
    print(' ', ch)
print(f'File: {orig} -> {len(c)} ({len(c)-orig:+d})')
