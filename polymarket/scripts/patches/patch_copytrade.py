import os, json

path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/agent_copy_trade.py'
with open(path, 'r') as f:
    c = f.read()

orig_len = len(c)
changes = []

# ── Change 1: _get_market_meta → use safe_get instead of requests.get ──────
old1 = (
    '            r = requests.get(\n'
    '                f"{_CW_GAMMA_API}/markets",\n'
    '                params={"clob_token_ids": token_id},\n'
    '                timeout=3,\n'
    '                headers={"User-Agent": "Mozilla/5.0"},\n'
    '            )\n'
    '            if r.ok:'
)
new1 = (
    '            r = safe_get(\n'
    '                f"{_CW_GAMMA_API}/markets",\n'
    '                params={"clob_token_ids": token_id},\n'
    '                timeout=3, tag="cw-meta",\n'
    '            )\n'
    '            if r and r.ok:'
)
if old1 in c:
    c = c.replace(old1, new1, 1)
    changes.append('1. _get_market_meta -> safe_get')
else:
    changes.append('1. MISS: _get_market_meta requests.get')

# ── Change 2: Replace second journal scan with in-memory streak computation ─
old2 = (
    '    # \u2500\u2500 Rebuild consec_loss_streak / cooldown_until from journal \u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\n'
    '    # copy_score.json persists these fields, but if the agent crashes between\n'
    '    # _record_copy_outcome and _save_copy_scores (or the file is corrupted),\n'
    '    # the cooldown state is lost. Reconstruct the trailing loss streak from the\n'
    '    # journal and re-derive cooldown_until. Journal is authoritative.\n'
    '    COOLDOWN_SEC_STARTUP        = 7200   # must match _record_copy_outcome\n'
    '    COOLDOWN_LOSS_COUNT_STARTUP = 2\n'
    '    try:\n'
    '        _cs_journal_path = os.path.join(os.path.dirname(__file__), "copy_trade_journal.jsonl")\n'
    '        if os.path.exists(_cs_journal_path):\n'
    '            # Collect ordered WIN/LOSS events per wallet (deduped by token_id)\n'
    '            _cs_events_by_wallet: dict = {}\n'
    '            _cs_seen: dict = {}  # addr \u2192 set of token_ids\n'
    '            with open(_cs_journal_path) as _csf:\n'
    '                for _csline in _csf:\n'
    '                    _csline = _csline.strip()\n'
    '                    if not _csline:\n'
    '                        continue\n'
    '                    try:\n'
    '                        _cse = json.loads(_csline)\n'
    '                    except Exception:\n'
    '                        continue\n'
    '                    _csev = _cse.get("event", "")\n'
    '                    if _csev not in ("WIN", "LOSS"):\n'
    '                        continue\n'
    '                    _csaddr = (_cse.get("source_wallet") or _cse.get("wallet_addr") or "").lower()\n'
    '                    if not _csaddr:\n'
    '                        continue\n'
    '                    _cstok = _cse.get("token_id", "") or ""\n'
    '                    # Dedup: same (wallet, token_id) pair \u2192 skip duplicate settlement\n'
    '                    if _cstok:\n'
    '                        if _csaddr not in _cs_seen:\n'
    '                            _cs_seen[_csaddr] = set()\n'
    '                        if _cstok in _cs_seen[_csaddr]:\n'
    '                            continue\n'
    '                        _cs_seen[_csaddr].add(_cstok)\n'
    '                    _csts = _cse.get("ts") or _cse.get("timestamp") or ""\n'
    '                    _cs_events_by_wallet.setdefault(_csaddr, []).append((_csts, _csev))\n'
    '\n'
    '            _cs_rebuilt_count = 0\n'
    '            for _csaddr, _csevents in _cs_events_by_wallet.items():\n'
    '                _csevents.sort(key=lambda x: x[0])\n'
    '                # Count trailing consecutive losses\n'
    '                _cs_streak = 0\n'
    '                for _, _csev in reversed(_csevents):\n'
    '                    if _csev == "LOSS":\n'
    '                        _cs_streak += 1\n'
    '                    else:\n'
    '                        break\n'
    '                # Compare with what\'s persisted in copy_scores\n'
    '                _cs_entry = copy_scores.get(_csaddr, {})\n'
    '                _cs_disk_streak = _cs_entry.get("consec_loss_streak", 0)\n'
    '                _cs_disk_cooldown = _cs_entry.get("cooldown_until", 0.0)\n'
    '\n'
    '                # Trust the larger of journal vs disk streak (journal may have\n'
    '                # events that weren\'t persisted to copy_score.json before crash)\n'
    '                if _cs_streak > _cs_disk_streak:\n'
    '                    if _csaddr in copy_scores:\n'
    '                        copy_scores[_csaddr]["consec_loss_streak"] = _cs_streak\n'
    '                    else:\n'
    '                        # Wallet has outcomes in journal but no copy_scores entry\n'
    '                        # \u2014 this shouldn\'t happen, but be safe\n'
    '                        continue\n'
    '                    # If streak meets threshold and no active cooldown exists,\n'
    '                    # apply cooldown from now (conservative: we don\'t know when\n'
    '                    # the last loss happened, so cooldown starts fresh)\n'
    '                    if _cs_streak >= COOLDOWN_LOSS_COUNT_STARTUP and _cs_disk_cooldown <= time.time():\n'
    '                        copy_scores[_csaddr]["cooldown_until"] = time.time() + COOLDOWN_SEC_STARTUP\n'
    '                        _cs_name = copy_scores[_csaddr].get("name", _csaddr[:12])\n'
    '                        log.warning(\n'
    '                            f"  \U0001f504 Rebuilt cooldown for {_cs_name[:18]}: "\n'
    '                            f"streak {_cs_disk_streak}\u2192{_cs_streak}, "\n'
    '                            f"cooldown set for 2h from now"\n'
    '                        )\n'
    '                        _cs_rebuilt_count += 1\n'
    '\n'
    '            if _cs_rebuilt_count:\n'
    '                log.info(f"  \U0001f504 Rebuilt consec_loss_streak/cooldown for {_cs_rebuilt_count} wallet(s)")\n'
    '                try:\n'
    '                    _save_copy_scores(copy_scores)\n'
    '                except Exception:\n'
    '                    pass\n'
    '    except Exception as _cs_rebuild_err:\n'
    '        log.warning(f"  \u26a0 consec_loss_streak rebuild failed: {_cs_rebuild_err}")'
)
new2 = (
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
    '        log.warning(f"  \u26a0 consec_loss_streak rebuild failed: {_cs_rebuild_err}")'
)
if old2 in c:
    c = c.replace(old2, new2, 1)
    changes.append('2. second journal scan -> in-memory streak computation')
else:
    changes.append('2. MISS: second journal scan block (checking excerpt...)')
    # Show context around marker for debugging
    marker = '_cs_journal_path = os.path.join(os.path.dirname(__file__), "copy_trade_journal.jsonl")'
    idx = c.find(marker)
    if idx >= 0:
        print(f'  marker found at byte {idx}')
        print(repr(c[max(0,idx-200):idx+100]))
    else:
        print('  marker not found at all')

# ── Change 3a: Replace _funder_res_offset = 0 with persisted load/save ──────
old3a = '_funder_res_offset = 0  # lines already processed from funder_resolutions.jsonl'
new3a = (
    '_FUNDER_RES_OFFSET_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "funder_res_offset.json")\n'
    '\n'
    '\n'
    'def _load_funder_res_offset() -> int:\n'
    '    try:\n'
    '        with open(_FUNDER_RES_OFFSET_FILE) as _fro_f:\n'
    '            return int(json.load(_fro_f).get("offset", 0))\n'
    '    except Exception:\n'
    '        return 0\n'
    '\n'
    '\n'
    'def _save_funder_res_offset(offset: int) -> None:\n'
    '    try:\n'
    '        _fro_tmp = _FUNDER_RES_OFFSET_FILE + ".tmp"\n'
    '        with open(_fro_tmp, "w") as _fro_f:\n'
    '            json.dump({"offset": offset}, _fro_f)\n'
    '        os.replace(_fro_tmp, _FUNDER_RES_OFFSET_FILE)\n'
    '    except Exception:\n'
    '        pass\n'
    '\n'
    '\n'
    '_funder_res_offset = _load_funder_res_offset()  # persisted across restarts'
)
if old3a in c:
    c = c.replace(old3a, new3a, 1)
    changes.append('3a. _funder_res_offset persistence helpers')
else:
    changes.append('3a. MISS: _funder_res_offset = 0')

# ── Change 3b: After offset update, persist it to disk ──────────────────────
old3b = (
    '                    _funder_res_offset += 1\n'
    '                    # Update offset for lines that had no matching position\n'
    '                    _funder_res_offset = len(all_lines)'
)
new3b = (
    '                    _funder_res_offset += 1\n'
    '                    # Update offset for lines that had no matching position\n'
    '                    _funder_res_offset = len(all_lines)\n'
    '                    _save_funder_res_offset(_funder_res_offset)'
)
if old3b in c:
    c = c.replace(old3b, new3b, 1)
    changes.append('3b. _save_funder_res_offset() after update')
else:
    changes.append('3b. MISS: _funder_res_offset = len(all_lines)')

with open(path, 'w') as f:
    f.write(c)

print('Changes applied:')
for ch in changes:
    print(' ', ch)
print(f'File: {orig_len} -> {len(c)} bytes ({len(c)-orig_len:+d})')
