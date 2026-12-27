path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/wilson_chain_discover.py'
with open(path, 'r') as f:
    c = f.read()
orig = len(c)

# Miss 2: backfill http_url — use index-based replacement
idx = c.find('    http_url = HTTP_PRIMARY\n')
if idx >= 0:
    c = c[:idx] + '    http_url = HTTP_RPCS[0]\n' + c[idx+len('    http_url = HTTP_PRIMARY\n'):]
    print('2 OK')
else:
    print('2 still missing')

# Miss 5: HFChainWatcher http_url — fix the assignment line
idx = c.find('        self._http_url  = HTTP_PRIMARY\n')
if idx >= 0:
    c = c[:idx] + '        self._http_url  = HTTP_RPCS[0]\n' + c[idx+len('        self._http_url  = HTTP_PRIMARY\n'):]
    print('5 OK')
else:
    print('5 still missing')

# Miss 6b: closed_pnl += pnl — check actual following context
marker = '                closed_pnl += pnl\n'
idx = c.find(marker)
if idx >= 0:
    after = c[idx+len(marker):idx+len(marker)+50]
    print('6b context after:', repr(after))
    # Insert trade_pnls.append right after the line
    insert = '                trade_pnls.append(pnl)  # Sharpe/Sortino below\n'
    c = c[:idx+len(marker)] + insert + c[idx+len(marker):]
    print('6b OK')
else:
    print('6b missing entirely')

with open(path, 'w') as f:
    f.write(c)
print(f'Size: {orig} -> {len(c)} ({len(c)-orig:+d})')
