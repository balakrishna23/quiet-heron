#!/usr/bin/env python3
"""Run phantom-share audit across all 5 top wallets, print comparison table."""
import subprocess, re, json
from pathlib import Path

WALLETS = [
    ('Tomitii',    '0x63ccc57b15b498ee7a4555bbc65beb38b30fcecd'),
    ('0xd2a2…',    '0xd2a2c1bafd59be4dc4abc780b58768a80419e3d2'),
    ('0xa233…',    '0xa233c4023b1208b65a1306b186e47e97ce66575c'),
    ('Imorpheus',  '0x93b110ff31deb58847e841b3cbc6535b3e7b746e'),
    ('ekomOkyant', '0x09aedca3605e725655e314a29b28910e0ec555bc'),
]

leader = json.load(open('/sessions/sharp-tender-ritchie/mnt/MoneyMachine/agents/wilson_leader.json'))
by_addr = {w['addr'].lower(): w for w in leader['ranked_by_wilson']}

print(f"{'WALLET':<12}  {'REPORTED':>10}  {'DAEMON':>10}  {'CHAIN-TRUE':>11}  {'PHANTOM':>10}  {'IMPOSS':>6}  {'CLEAN':>6}")
print('-' * 80)

for label, addr in WALLETS:
    out = subprocess.run(
        ['python3', '/sessions/sharp-tender-ritchie/mnt/MoneyMachine/audit_dual_side.py', addr],
        capture_output=True, text=True, timeout=300,
    ).stdout
    # Extract numbers
    def grab(pat):
        m = re.search(pat, out)
        return m.group(1) if m else '?'
    daemon_pnl = grab(r'daemon-style PnL:\s+\$([\-+0-9,\.]+)')
    true_pnl   = grab(r"chain-bounded 'true' PnL:\s+\$([\-+0-9,\.]+)")
    divergence = grab(r'divergence \(over-credit by daemon\):\s+\$([\-+0-9,\.]+)')
    impossible = grab(r'cids with physical impossibility.*?(\d+)')
    clean      = grab(r'cids clean:\s+(\d+)')
    reported   = by_addr.get(addr.lower(), {}).get('closed_pnl', 0)
    print(f"{label:<12}  ${reported:>+8.2f}   {daemon_pnl:>10}  {true_pnl:>11}  {divergence:>10}  {impossible:>6}  {clean:>6}")
