import re, pathlib

BASE   = pathlib.Path('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents')
LOG    = BASE.parent / 'logs' / 'copytrade.log'

CHAIN_RE = re.compile(r'\u26a1 INSTANT chain signal:\s+(\S+)\s+\u2192')
FILL_RE  = re.compile(r'(?:GTC\s*limit\s*placed|\u2705.*(?:filled|placed|order))', re.IGNORECASE)
LEADER_RE = re.compile(r'\U0001f3af Leader #\d+:\s+(\S+)\s+Wilson=([\d.]+)\s*\((\d+)')

# Read last 400 lines
with open(LOG) as f:
    lines = f.readlines()[-400:]

last_leader = None
fill_count = 0
chain_count = 0
for line in lines:
    if CHAIN_RE.search(line):
        chain_count += 1
        m = CHAIN_RE.search(line)
        last_leader = m.group(1).lower()[:12]
    elif LEADER_RE.search(line):
        m = LEADER_RE.search(line)
        last_leader = m.group(1)
    elif FILL_RE.search(line):
        fill_count += 1
        print(f'FILL leader={last_leader!r}: {line.strip()[:80]}')

print(f'\nchain signals matched: {chain_count}')
print(f'fills matched: {fill_count}')
# Also show what the raw bytes look like for a chain signal line
for line in lines[-200:]:
    if 'INSTANT chain signal' in line:
        print(f'\nraw bytes: {repr(line[:60])}')
        print(f'CHAIN_RE match: {bool(CHAIN_RE.search(line))}')
        break
