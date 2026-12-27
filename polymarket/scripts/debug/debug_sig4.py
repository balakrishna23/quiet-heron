import re, pathlib
from datetime import datetime, timezone, timedelta

LOG = pathlib.Path('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/logs/copytrade.log')

# Exact copies from dashboard.py
LOG_TS_RE    = re.compile(r'^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),\d+')
LEADER_RE    = re.compile(r'\U0001f3af Leader #\d+:\s+(\S+)\s+Wilson=([\d.]+)\s*\((\d+)')
CHAIN_RE     = re.compile(r'\u26a1 INSTANT chain signal:\s+(\S+)\s+\u2192')
SKIP_MKT_RE  = re.compile(r'Skip\s+"([^"]+)":\s*(.+)$')
SKIP_DUP_RE  = re.compile(r'Skip: already in this market\s+"([^"]+)"')
SKIP_HELD_RE = re.compile(r'Skip: position held\s+"([^"]+)"')
SKIP_BATCH_RE= re.compile(r'Skip: batch dedup\s+"([^"]+)"')
FILL_RE      = re.compile(r'(?:GTC\s*limit\s*placed|GTD\s*limit\s*placed|\u2705.*(?:filled|placed|order))', re.IGNORECASE)
SKIP_MINSIZE_RE = re.compile(r'Skip: (?:order|limit-discount) below market minimum(?:\s+"([^"]+)")?')
SKIP_NOCLIENT_RE= re.compile(r'Skip: no client for polymarket')
SKIP_GENERIC_RE = re.compile(r'\u23ed\s*Skip:\s*(.+?)(?:\s*\u2014\s*PolyApi.*)?$')

def parse_ts(line):
    m = LOG_TS_RE.match(line)
    if not m: return None
    try:
        naive = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
        return naive.astimezone().astimezone(timezone.utc)
    except: return None

cutoff = datetime.now(timezone.utc) - timedelta(minutes=35)

def tail_lines(path, max_bytes=600_000):
    try:
        with open(path, 'rb') as f:
            f.seek(0, 2); size = f.tell()
            f.seek(max(0, size - max_bytes))
            data = f.read()
        return data.decode('utf-8', errors='replace').splitlines()[1:]
    except: return []

lines = tail_lines(LOG)
last_leader = None
events = []
for line in lines:
    ts = parse_ts(line)
    if ts is None or ts < cutoff:
        continue
    if CHAIN_RE.search(line):
        m = CHAIN_RE.search(line)
        addr = m.group(1).lower()
        last_leader = addr[:12]
        continue
    if LEADER_RE.search(line):
        last_leader = LEADER_RE.search(line).group(1)
        continue
    # Check fills
    if FILL_RE.search(line):
        events.append(('FILL', last_leader, line.strip()[:80]))
        continue
    # Check skips
    for pat, kind in [(SKIP_HELD_RE,'held'),(SKIP_BATCH_RE,'batch'),(SKIP_DUP_RE,'dup'),
                      (SKIP_MKT_RE,'mkt'),(SKIP_NOCLIENT_RE,'noclient'),
                      (SKIP_MINSIZE_RE,'minsize'),(SKIP_GENERIC_RE,'generic')]:
        if pat.search(line):
            events.append(('SKIP', last_leader, f'{kind}: {line.strip()[:60]}'))
            break

print('Events (leader, type, snippet):')
for kind, leader, snippet in events:
    print(f'  {kind:5} leader={leader!r:20} {snippet[:70]}')
print(f'\nTotal: {len(events)} events, last_leader at end: {last_leader!r}')
