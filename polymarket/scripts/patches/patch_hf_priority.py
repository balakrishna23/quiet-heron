path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/agent_copy_trade.py'
with open(path, 'r') as f:
    src = f.read()

old = '            # Process buys with circuit breaker + portfolio cap + repeat block\n            buy_signals.sort(key=lambda s: s.get("source_wr", 0), reverse=True)'

new = ('            # Process buys — HF (short-duration) markets first, then by WR\n'
       '            # 5-min market at position 1, 60-min at position 2, unknown duration last\n'
       '            buy_signals.sort(key=lambda s: (\n'
       '                _market_duration_mins(s.get("question", "")) or 9999,  # shorter first\n'
       '                -s.get("source_wr", 0)                                 # higher WR first within same duration\n'
       '            ))')

if old in src:
    src = src.replace(old, new, 1)
    with open(path, 'w') as f:
        f.write(src)
    print("✅ HF priority sort applied.")
else:
    print("⚠ Target string not found — may already be patched or code changed.")
