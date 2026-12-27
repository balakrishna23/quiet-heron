import re, pathlib
from datetime import datetime, timezone, timedelta

LOG = pathlib.Path('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/logs/copytrade.log')
LOG_TS_RE = re.compile(r'^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),\d+')
FILL_RE   = re.compile(r'(?:GTC\s*limit\s*placed|\u2705.*(?:filled|placed|order))', re.IGNORECASE)
CHAIN_RE  = re.compile(r'\u26a1 INSTANT chain signal:\s+(\S+)\s+\u2192')

cutoff = datetime.now(timezone.utc) - timedelta(minutes=35)

# Read entire log, find all fill lines and show context
with open(LOG) as f:
    lines = f.readlines()

print(f'Total lines: {len(lines)}')

for i, line in enumerate(lines):
    m = LOG_TS_RE.match(line)
    if not m:
        continue
    ts_str = m.group(1)
    naive = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
    ts = naive.astimezone().astimezone(timezone.utc)
    if ts < cutoff:
        continue
    if FILL_RE.search(line):
        print(f'\n=== FILL at {ts_str} ===')
        # Show 10 lines before and 2 after
        start = max(0, i-10)
        for j, ctx in enumerate(lines[start:i+3], start=start):
            marker = '>>>' if j == i else '   '
            # only show if ts is recent enough
            print(f'{marker} {ctx.rstrip()[:100]}')
