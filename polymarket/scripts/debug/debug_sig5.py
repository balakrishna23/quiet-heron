import pathlib, re

LOG = pathlib.Path('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/logs/copytrade.log')
TS_RE = re.compile(r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}')

with open(LOG) as f:
    lines = f.readlines()

# Find all chain signal lines and show whether they have timestamps
chain_lines = [(i, l) for i, l in enumerate(lines) if 'INSTANT chain signal' in l]
print(f'Total INSTANT chain signal lines: {len(chain_lines)}')
for i, l in chain_lines[:10]:
    has_ts = bool(TS_RE.match(l))
    print(f'  line {i}: has_ts={has_ts}  {repr(l[:80])}')
