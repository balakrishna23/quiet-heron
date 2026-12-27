path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/agent_copy_trade.py'
with open(path, 'r') as f:
    c = f.read()
orig = len(c)

# Find start of the second journal scan block (unique comment line)
start_marker = '    # \u2500\u2500 Rebuild consec_loss_streak / cooldown_until from journal \u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\n'
end_marker   = '        log.warning(f"  \u26a0 consec_loss_streak rebuild failed: {_cs_rebuild_err}")\n'

si = c.find(start_marker)
ei = c.find(end_marker, si)

if si < 0:
    # Try without leading dashes — the actual character might differ
    # Let's look by byte
    print('start marker not found, trying fallback')
    start_marker2 = '    # \xe2\x94\x80\xe2\x94\x80 Rebuild consec_loss_streak'
    si = c.find(start_marker2)
    print(f'fallback si={si}')
else:
    print(f'start at byte {si}, end_marker at byte {ei}')

if si >= 0 and ei >= 0:
    end_pos = ei + len(end_marker)
    replacement = (
        '    # \u2500\u2500 Rebuild consec_loss_streak / cooldown_until from in-memory outcomes \u2500\u2500\u2500\u2500\u2500\n'
        '    # Use _jw_outcomes already built in the copy_scores rebuild above \u2014 no\n'
        '    # second file scan needed. Journal is the crash-safe source of truth.\n'
        '    COOLDOWN_SEC_STARTUP        = 7200   # must match _record_copy_outcome\n'
        '    COOLDOWN_LOSS_COUNT_STARTUP = 2\n'
        '    try:\n'
        '        _cs_rebuilt_count = 0\n'
        '        for _csaddr, _csouts in _jw_outcomes.items():\n'
        '            if not _csouts:\n'
        '                continue\n'
        '            _sorted_outs = sorted(_csouts, key=lambda _x: _x.get("ts", ""))\n'
        '            _cs_streak = 0\n'
        '            for _oc in reversed(_sorted_outs):\n'
        '                if _oc.get("win") == 0:\n'
        '                    _cs_streak += 1\n'
        '                else:\n'
        '                    break\n'
        '            if _cs_streak == 0 or _csaddr not in copy_scores:\n'
        '                continue\n'
        '            _cs_entry = copy_scores[_csaddr]\n'
        '            _cs_disk_streak   = _cs_entry.get("consec_loss_streak", 0)\n'
        '            _cs_disk_cooldown = _cs_entry.get("cooldown_until", 0.0)\n'
        '            if _cs_streak > _cs_disk_streak:\n'
        '                _cs_entry["consec_loss_streak"] = _cs_streak\n'
        '                if _cs_streak >= COOLDOWN_LOSS_COUNT_STARTUP and _cs_disk_cooldown <= time.time():\n'
        '                    _cs_entry["cooldown_until"] = time.time() + COOLDOWN_SEC_STARTUP\n'
        '                    _cs_nm = _cs_entry.get("name", _csaddr[:12])\n'
        '                    log.warning(\n'
        '                        f"  \U0001f504 Rebuilt cooldown for {_cs_nm[:18]}: "\n'
        '                        f"streak {_cs_disk_streak}\u2192{_cs_streak}, cooldown 2h"\n'
        '                    )\n'
        '                    _cs_rebuilt_count += 1\n'
        '        if _cs_rebuilt_count:\n'
        '            log.info(f"  \U0001f504 Rebuilt streaks/cooldowns for {_cs_rebuilt_count} wallet(s)")\n'
        '            try:\n'
        '                _save_copy_scores(copy_scores)\n'
        '            except Exception:\n'
        '                pass\n'
        '    except Exception as _cs_rebuild_err:\n'
        '        log.warning(f"  \u26a0 consec_loss_streak rebuild failed: {_cs_rebuild_err}")\n'
    )
    c = c[:si] + replacement + c[end_pos:]
    with open(path, 'w') as f:
        f.write(c)
    print(f'2 OK: size {orig} -> {len(c)} ({len(c)-orig:+d})')
else:
    print(f'MISS: si={si} ei={ei}')
    # Show surrounding context for debugging
    idx = c.find('_cs_journal_path = os.path.join')
    if idx >= 0:
        print('context:', repr(c[max(0,idx-300):idx+50]))
