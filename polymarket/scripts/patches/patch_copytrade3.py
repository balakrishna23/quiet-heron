path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/agent_copy_trade.py'
with open(path, 'r') as f:
    c = f.read()
orig = len(c)

# ── Locate the second journal scan block by unique interior text ─────────────
inner = 'Rebuild consec_loss_streak / cooldown_until from journal'
hi = c.find(inner)
if hi < 0:
    print('MISS: header text not found')
    exit(1)

# Walk back to start of the comment line
si = c.rfind('\n', 0, hi) + 1      # first char of the '    # ── Rebuild...' line

# Walk forward to end of the except clause's last log line
end_inner = 'consec_loss_streak rebuild failed'
ei = c.find(end_inner, si)
if ei < 0:
    print('MISS: end marker not found')
    exit(1)
end_pos = c.find('\n', ei) + 1      # include the newline

print(f'Replacing bytes {si}-{end_pos} ({end_pos - si} chars)')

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

print(f'2 OK: {orig} -> {len(c)} ({len(c) - orig:+d})')
