path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/wilson_chain_discover.py'
with open(path, 'r') as f:
    c = f.read()

orig_len = len(c)
changes = []

# 1. Fix unique_makers → unique_wallets in _stats dict
old = '    "unique_makers":    0,'
new = '    "unique_wallets":   0,'
if old in c: c = c.replace(old, new, 1); changes.append('1. unique_makers→unique_wallets')
else: changes.append('1. MISS: unique_makers')

# 2. Fix http_url = HTTP_PRIMARY in _backfill_resolutions
old = '    http_url = HTTP_PRIMARY\n    # Get current block'
new = '    http_url = HTTP_RPCS[0]\n    # Get current block'
if old in c: c = c.replace(old, new, 1); changes.append('2. backfill http_url')
else: changes.append('2. MISS: backfill http_url')

# 3. Update _BACKFILL_RPCS to use the full round-robin pool
old = '    _BACKFILL_RPCS = [HTTP_PRIMARY, HTTP_FALLBACK, "https://polygon-bor-rpc.publicnode.com"]'
new = '    _BACKFILL_RPCS = HTTP_RPCS  # use full round-robin pool'
if old in c: c = c.replace(old, new, 1); changes.append('3. BACKFILL_RPCS pool')
else: changes.append('3. MISS: BACKFILL_RPCS')

# 4. Fix _get_ctf_contract to use HTTP_RPCS[0]
old = '        w3 = Web3(Web3.HTTPProvider(HTTP_PRIMARY, request_kwargs={"timeout": 10}))\n        _ctf_resolution_contract = w3.eth.contract'
new = '        w3 = Web3(Web3.HTTPProvider(HTTP_RPCS[0], request_kwargs={"timeout": 10}))\n        _ctf_resolution_contract = w3.eth.contract'
if old in c: c = c.replace(old, new, 1); changes.append('4. ctf_contract HTTP_RPCS[0]')
else: changes.append('4. MISS: ctf_contract')

# 5. Fix HFChainWatcher.__init__ http_url
old = '        self._http_url  = HTTP_PRIMARY\n        # Persistent HTTP session'
new = '        self._http_url  = HTTP_RPCS[0]\n        # Persistent HTTP session'
if old in c: c = c.replace(old, new, 1); changes.append('5. HFChainWatcher http_url')
else: changes.append('5. MISS: HFChainWatcher http_url')

# 6a. Initialize trade_pnls before position building
old = '        # \u2500\u2500 Build position-level PnL (accounts for sells) \u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500'
new = '        trade_pnls = []  # accumulated in scoring loop; used for Sharpe/Sortino\n        # \u2500\u2500 Build position-level PnL (accounts for sells) \u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500'
if old in c: c = c.replace(old, new, 1); changes.append('6a. init trade_pnls')
else: changes.append('6a. MISS: trade_pnls init (check box-drawing chars)')

# 6b. Collect pnl into trade_pnls in main scoring loop
old = '                closed_pnl += pnl\n        total = wins + losses'
new = '                closed_pnl += pnl\n                trade_pnls.append(pnl)  # Sharpe/Sortino below\n        total = wins + losses'
if old in c: c = c.replace(old, new, 1); changes.append('6b. collect pnl in loop')
else: changes.append('6b. MISS: collect pnl')

# 6c. Remove duplicate second trade_pnls computation loop
# Find the section marker and the end of the duplicate loop
import re
dup_pattern = r'        # Sharpe / Sortino \u2014 per-position PnL series\n        trade_pnls = \[\].*?trade_pnls\.append\(pos\["sell_proceeds"\] \+ net_sh \* payout - pos\["buy_cost"\]\)'
m = re.search(dup_pattern, c, re.DOTALL)
if m:
    c = c[:m.start()] + '        # Sharpe / Sortino \u2014 trade_pnls collected in scoring loop above' + c[m.end():]
    changes.append('6c. remove duplicate trade_pnls loop')
else:
    changes.append('6c. MISS: duplicate loop pattern')

# 7a. Replace _seen_blocks set init with monotonic counter
old = "            _seen_blocks = set()  # Track blocks we've seen to update _stats only once per block"
new = '            _last_stats_block = 0  # monotonic \u2014 counts each new block exactly once'
if old in c: c = c.replace(old, new, 1); changes.append('7a. _seen_blocks init')
else: changes.append('7a. MISS: _seen_blocks init')

# 7b. Replace _seen_blocks check with monotonic comparison
old = (
    '                    # Track blocks for stats (increment only once per block)\n'
    '                    if block_num not in _seen_blocks:\n'
    '                        _seen_blocks.add(block_num)\n'
    '                        _stats["blocks_processed"] += 1'
)
new = (
    '                    # Track blocks for stats (monotonic \u2014 each new block counted once)\n'
    '                    if block_num > _last_stats_block:\n'
    '                        _last_stats_block = block_num\n'
    '                        _stats["blocks_processed"] += 1'
)
if old in c: c = c.replace(old, new, 1); changes.append('7b. _seen_blocks usage')
else: changes.append('7b. MISS: _seen_blocks usage')

# 8a. Remove inline import time in _ws_loop event handler
old = (
    "                    # Use current time as timestamp (eth_subscribe logs don't include block timestamp)\n"
    '                    import time\n'
    '                    block_ts = time.time()'
)
new = (
    "                    # Use current time as timestamp (eth_subscribe logs don't include block timestamp)\n"
    '                    block_ts = time.time()'
)
if old in c: c = c.replace(old, new, 1); changes.append('8a. remove inline import (ws_loop)')
else: changes.append('8a. MISS: inline import ws_loop')

# 8b. Remove inline import time in _fill_gap
old = '        # Process trade events\n        import time\n        block_ts = time.time()'
new = '        # Process trade events\n        block_ts = time.time()'
if old in c: c = c.replace(old, new, 1); changes.append('8b. remove inline import (_fill_gap)')
else: changes.append('8b. MISS: inline import _fill_gap')

with open(path, 'w') as f:
    f.write(c)

print('Changes applied:')
for ch in changes:
    print(' ', ch)
print(f'File: {orig_len} -> {len(c)} bytes ({len(c)-orig_len:+d})')
