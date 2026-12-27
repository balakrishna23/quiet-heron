#!/usr/bin/env python3
"""Verify wilson_leader.json top-5 against Polymarket data-api /trades."""
import json, time, subprocess, sys

# 24h scoring window — matches wilson_chain_discover's default
END_TS   = int(time.time())
START_TS = END_TS - 86400

WALLETS = [
    ('Tomitii',    '0x63ccc57b15b498ee7a4555bbc65beb38b30fcecd'),
    ('0xd2a2...',  '0xd2a2c1bafd59be4dc4abc780b58768a80419e3d2'),
    ('0xa233...',  '0xa233c4023b1208b65a1306b186e47e97ce66575c'),
    ('Imorpheus',  '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'),
    ('ekomOkyant', '0x09aedca3605e725655e314a29b28910e0ec555bc'),
]

LEADER = json.load(open('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/wilson_leader.json'))
by_addr = {w['addr'].lower(): w for w in LEADER['ranked_by_wilson']}

# Also pull closed_pnl from /value endpoint per wallet (Polymarket aggregated PnL)
# and /positions for held vs resolved breakdown.

def fetch_trades(addr):
    """Fetch ALL trades for addr via pagination."""
    all_trades = []
    offset = 0
    while True:
        url = (f'https://data-api.polymarket.com/trades'
               f'?user={addr}&limit=500&offset={offset}&takerOnly=false')
        raw = subprocess.run(
            ['curl', '-s', '-m', '20', '-H', 'User-Agent: Mozilla/5.0', url],
            capture_output=True, text=True,
        ).stdout
        try:
            batch = json.loads(raw)
        except Exception:
            break
        if not isinstance(batch, list) or not batch:
            break
        batch = [t for t in batch if isinstance(t, dict)]
        if not batch:
            break
        all_trades.extend(batch)
        if len(batch) < 500:
            break
        offset += 500
        if offset > 20000:   # safety cap
            break
    return all_trades

def summarize_24h(trades):
    in_window = [t for t in trades if int(t.get('timestamp', 0)) >= START_TS]
    buys  = [t for t in in_window if t.get('side') == 'BUY']
    sells = [t for t in in_window if t.get('side') == 'SELL']
    unique_cids = set(t.get('conditionId', '') for t in in_window if t.get('conditionId'))
    usd_buy  = sum(float(t.get('size', 0)) * float(t.get('price', 0)) for t in buys)
    usd_sell = sum(float(t.get('size', 0)) * float(t.get('price', 0)) for t in sells)
    return {
        'api_trades_24h': len(in_window),
        'api_buys':       len(buys),
        'api_sells':      len(sells),
        'api_unique_cids_24h': len(unique_cids),
        'api_usd_buy':    usd_buy,
        'api_usd_sell':   usd_sell,
    }

print(f'Window: {time.strftime("%Y-%m-%d %H:%M", time.localtime(START_TS))} → '
      f'{time.strftime("%Y-%m-%d %H:%M", time.localtime(END_TS))}')
print('=' * 120)

for label, addr in WALLETS:
    internal = by_addr.get(addr.lower(), {})
    wins   = internal.get('wins', 0)
    total  = internal.get('total', 0)
    wr     = internal.get('win_rate', 0)
    pnl    = internal.get('closed_pnl', 0)
    roi    = internal.get('avg_roi_pct', 0)

    trades = fetch_trades(addr)
    api    = summarize_24h(trades)

    print(f'\n{label:12}  {addr}')
    print(f'  INTERNAL : wins={wins:4}  total={total:4}  wr={wr:6.2%}  closed_pnl={pnl:+9.2f}  avg_roi={roi:+.1f}%')
    print(f'  API      : trades_24h={api["api_trades_24h"]:4}  BUYs={api["api_buys"]:4}  SELLs={api["api_sells"]:4}  '
          f'unique_cids={api["api_unique_cids_24h"]:4}  buy_notional=${api["api_usd_buy"]:,.0f}  sell_notional=${api["api_usd_sell"]:,.0f}')
    # Each "total" (resolved trade) = 1 cid where the wallet had a closed position that resolved.
    # "unique_cids_24h" from trades API = number of markets this wallet traded.
    # These should be >= total (since not every traded market has resolved yet).
    if api['api_unique_cids_24h'] >= total:
        print(f'  ✅ unique_cids ({api["api_unique_cids_24h"]}) >= resolved total ({total}) — consistent')
    else:
        print(f'  ⚠️  unique_cids ({api["api_unique_cids_24h"]}) < resolved total ({total}) — investigate')
