path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/agent_copy_trade.py'
with open(path, 'r') as f:
    src = f.read()

# Replace the sort block to also filter: only copy HF trades (duration <= 15 min)
old = ('            # Process buys — HF (short-duration) markets first, then by WR\n'
       '            # 5-min market at position 1, 60-min at position 2, unknown duration last\n'
       '            buy_signals.sort(key=lambda s: (\n'
       '                _market_duration_mins(s.get("question", "")) or 9999,  # shorter first\n'
       '                -s.get("source_wr", 0)                                 # higher WR first within same duration\n'
       '            ))')

new = ('            # HF-only filter: only copy trades with known short duration (≤15 min)\n'
       '            # Longer-horizon and unknown-duration markets are skipped entirely\n'
       '            HF_MAX_DURATION_MINS = 15\n'
       '            buy_signals = [\n'
       '                s for s in buy_signals\n'
       '                if (_market_duration_mins(s.get("question", "")) or 9999) <= HF_MAX_DURATION_MINS\n'
       '            ]\n'
       '            # Sort HF signals: shortest duration first, then higher WR\n'
       '            buy_signals.sort(key=lambda s: (\n'
       '                _market_duration_mins(s.get("question", "")) or 9999,\n'
       '                -s.get("source_wr", 0)\n'
       '            ))')

if old in src:
    src = src.replace(old, new, 1)
    with open(path, 'w') as f:
        f.write(src)
    print("✅ HF-only filter + priority sort applied.")
else:
    print("⚠ Target not found.")
